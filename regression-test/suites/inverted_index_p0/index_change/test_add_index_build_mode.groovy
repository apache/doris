// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_add_index_build_mode", "inverted_index") {
    def timeout = 300000

    // Waits until the latest schema change job of the table is FINISHED.
    def waitSchemaChange = { tableName ->
        long deadline = System.currentTimeMillis() + timeout
        while (true) {
            def jobs = sql """SHOW ALTER TABLE COLUMN WHERE TableName = "${tableName}" ORDER BY CreateTime DESC LIMIT 1"""
            if (jobs.toString().contains("FINISHED")) {
                return
            }
            assertTrue(System.currentTimeMillis() < deadline, "schema change of ${tableName} timed out: ${jobs}")
            sleep(1000)
        }
    }

    // Waits until every build index job of the table is FINISHED or CANCELLED.
    def waitBuildIndexJobs = { tableName ->
        long deadline = System.currentTimeMillis() + timeout
        while (true) {
            def jobs = sql """SHOW BUILD INDEX WHERE TableName = "${tableName}" """
            if (jobs.every { it[7] == "FINISHED" || it[7] == "CANCELLED" }) {
                return
            }
            assertTrue(System.currentTimeMillis() < deadline, "build index of ${tableName} timed out: ${jobs}")
            sleep(1000)
        }
    }

    // MATCH on a segment without the index fails instead of falling back to a scan, so a query shows
    // whether the data it reads is indexed.
    sql "SET enable_match_without_inverted_index = false"

    // BUILD DEFERRED: only data written after the ALTER is indexed until BUILD INDEX builds the rest.
    sql "DROP TABLE IF EXISTS test_add_index_build_deferred"
    sql """
        CREATE TABLE test_add_index_build_deferred (
            k INT,
            msg STRING,
            note STRING
        ) DUPLICATE KEY(k)
        PARTITION BY RANGE(k) (PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (200))
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO test_add_index_build_deferred VALUES (1, 'apple', 'a'), (2, 'banana', 'b'), (3, 'apple', 'c')"
    sql """ALTER TABLE test_add_index_build_deferred ADD INDEX idx_msg (msg) USING INVERTED
            PROPERTIES ("parser" = "none") BUILD DEFERRED"""
    waitSchemaChange("test_add_index_build_deferred")
    sql "INSERT INTO test_add_index_build_deferred VALUES (101, 'apple', 'd'), (102, 'cherry', 'e')"

    order_qt_deferred_new_data "SELECT k FROM test_add_index_build_deferred WHERE k >= 100 AND msg MATCH_ANY 'apple'"
    test {
        sql "SELECT k FROM test_add_index_build_deferred WHERE k < 100 AND msg MATCH_ANY 'apple'"
        exception "execute_match"
    }

    if (isCloudMode()) {
        sql "BUILD INDEX ON test_add_index_build_deferred PARTITION (p1)"
    } else {
        sql "BUILD INDEX idx_msg ON test_add_index_build_deferred PARTITION (p1)"
    }
    waitBuildIndexJobs("test_add_index_build_deferred")
    order_qt_deferred_after_build "SELECT k FROM test_add_index_build_deferred WHERE msg MATCH_ANY 'apple'"

    // A deferred index can not share a statement with a clause that changes the existing data.
    test {
        sql """ALTER TABLE test_add_index_build_deferred ADD COLUMN extra INT,
                ADD INDEX idx_note (note) USING INVERTED BUILD DEFERRED"""
        exception "BUILD DEFERRED can not be combined"
    }

    // BUILD IMMEDIATE: the existing data is indexed once the jobs of the statement finish.
    sql "DROP TABLE IF EXISTS test_add_index_build_immediate"
    sql """
        CREATE TABLE test_add_index_build_immediate (
            k INT,
            msg STRING
        ) DUPLICATE KEY(k)
        PARTITION BY RANGE(k) (PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (200))
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO test_add_index_build_immediate VALUES (1, 'apple'), (2, 'banana'), (101, 'apple'), (102, 'cherry')"
    sql """CREATE INDEX idx_msg ON test_add_index_build_immediate (msg) USING INVERTED
            PROPERTIES ("parser" = "none") BUILD IMMEDIATE"""
    waitSchemaChange("test_add_index_build_immediate")
    waitBuildIndexJobs("test_add_index_build_immediate")
    order_qt_immediate_existing_data "SELECT k FROM test_add_index_build_immediate WHERE msg MATCH_ANY 'apple'"
}
