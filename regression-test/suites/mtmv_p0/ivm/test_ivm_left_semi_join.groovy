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

suite("test_ivm_left_semi_join") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_semi_mv"
    sql "DROP TABLE IF EXISTS ivm_semi_left"
    sql "DROP TABLE IF EXISTS ivm_semi_right"
    sql """
        CREATE TABLE ivm_semi_left (id INT NOT NULL, k INT, v INT)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true")
    """
    sql """
        CREATE TABLE ivm_semi_right (id INT NOT NULL, k INT)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true")
    """
    sql "INSERT INTO ivm_semi_left VALUES (1, 10, 100), (2, 20, 200), (3, NULL, 300)"
    sql "INSERT INTO ivm_semi_right VALUES (101, 10), (102, 10), (103, NULL)"
    def definition = """
        SELECT l.id, l.k, l.v FROM ivm_semi_left l
        LEFT SEMI JOIN ivm_semi_right r ON l.k = r.k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_semi_mv BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ("replication_num"="1")
        AS ${definition}
    """
    sql "REFRESH MATERIALIZED VIEW ivm_semi_mv COMPLETE"
    waitingMTMVTaskFinishedByMvName("ivm_semi_mv")
    def compareResult = { String name ->
        quickTest(name, "SELECT id, k, v FROM ivm_semi_mv ORDER BY id", "${definition} ORDER BY l.id")
    }
    def refreshAndCompare = { String name ->
        sql "REFRESH MATERIALIZED VIEW ivm_semi_mv INCREMENTAL"
        waitingMTMVTaskFinishedByMvName("ivm_semi_mv")
        compareResult(name)
        quickTest("${name}_method", """
            SELECT IvmRefreshMethod FROM tasks('type'='mv')
            WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'ivm_semi_mv'
            ORDER BY CAST(TaskId AS BIGINT) DESC LIMIT 1
        """, "SELECT 'INCREMENTAL'")
    }
    compareResult("baseline")
    // Deleting one of two matches keeps key 10. The first match for key 20 adds its left row.
    sql "DELETE FROM ivm_semi_right WHERE id = 101"
    sql "INSERT INTO ivm_semi_right VALUES (201, 20)"
    refreshAndCompare("duplicate_and_first_match")
    sql "DELETE FROM ivm_semi_right WHERE id = 102"
    refreshAndCompare("last_match")
    // The left insert for key 20 sees the old match. The right delta must retract it.
    // The left update for id 2 retracts its old match and the right delta must add its new match.
    sql "INSERT INTO ivm_semi_left VALUES (1, 25, 110), (2, 30, 220), (5, 20, 500)"
    sql "DELETE FROM ivm_semi_right WHERE id = 201"
    sql "INSERT INTO ivm_semi_right VALUES (301, 25), (302, 30)"
    refreshAndCompare("both_sides_change")
    sql "INSERT INTO ivm_semi_left VALUES (1, 25, 111)"
    refreshAndCompare("left_payload_update")
}
