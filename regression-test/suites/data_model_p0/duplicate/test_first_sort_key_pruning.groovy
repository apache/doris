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

import org.apache.doris.regression.action.ProfileAction

suite("test_first_sort_key_pruning", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_first_sort_key_pruning"
    sql """
        CREATE TABLE test_first_sort_key_pruning (
            k1 INT NULL, k2 INT NOT NULL, k3 INT NOT NULL, k4 INT NOT NULL, v INT NOT NULL
        ) DUPLICATE KEY(k1, k2, k3, k4)
        DISTRIBUTED BY HASH(k2) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "light_schema_change" = "true")
    """
    // The profile check needs all five bytes of each non-NULL INT (marker plus value).
    setBeConfigTemporary([segments_key_bounds_truncation_threshold: -1,
                          random_segments_key_bounds_truncation: false]) {
        sql "INSERT INTO test_first_sort_key_pruning VALUES (NULL, 7, 90, 1, 1), (-2, 1, 90, 1, 2), (-2, 8, 90, 1, 3)"
        sql "INSERT INTO test_first_sort_key_pruning VALUES (5, 2, 80, 1, 4), (5, 8, 80, 1, 5)"
        sql "INSERT INTO test_first_sort_key_pruning VALUES (10, 2, 99, 1, 6)"
    }

    order_qt_first_key "SELECT k1,k2,v FROM test_first_sort_key_pruning WHERE k1 IN (-2, 10) ORDER BY k1,k2,v"
    order_qt_first_null "SELECT k1,k2,v FROM test_first_sort_key_pruning WHERE k1 IS NULL ORDER BY k1,k2,v"
    order_qt_second_key_only "SELECT k1,k2,v FROM test_first_sort_key_pruning WHERE k2 = 2 ORDER BY k1,k2,v"
    order_qt_no_matching_rowset "SELECT k1,k2,v FROM test_first_sort_key_pruning WHERE k1 > 10 ORDER BY k1,k2,v"

    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "SET enable_parallel_scan = false"
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    def profiles = new ProfileAction(context)
    def checkPrunedSegments = { String predicate, long expected ->
        String token = UUID.randomUUID().toString()
        sql "/* ${token} */ SELECT v FROM test_first_sort_key_pruning WHERE ${predicate}"
        String profile = profiles.getProfileBySql(token, ["NumSegmentPrunedByKeyBounds"])
        def counter = profile =~ /(?m)^\s*- NumSegmentPrunedByKeyBounds: (\d+)$/
        assertTrue(counter.find(), profile)
        assertEquals(expected, counter.group(1).toLong())
    }
    // Three INSERTs produce three segments; only the middle one can contain k1 = 5.
    checkPrunedSegments("k1 = 5", 2)
    checkPrunedSegments("k2 = 2", 0)
    sql "SET enable_profile = false"

    // Dropping a suffix key keeps the first integer's encoding. Dropping the first key is
    // different: pre-ALTER bounds for k1 must never reject results on the new first key, k2.
    sql "ALTER TABLE test_first_sort_key_pruning DROP COLUMN k4"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName = 'test_first_sort_key_pruning' ORDER BY CreateTime DESC LIMIT 1"
        time 120
    }
    order_qt_suffix_drop "SELECT k1,k2,v FROM test_first_sort_key_pruning WHERE k1 < 5 ORDER BY k1,k2,v"

    sql "ALTER TABLE test_first_sort_key_pruning DROP COLUMN k1"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName = 'test_first_sort_key_pruning' ORDER BY CreateTime DESC LIMIT 1"
        time 120
    }
    order_qt_first_key_drop "SELECT k2,v FROM test_first_sort_key_pruning WHERE k2 = 7 ORDER BY k2,v"
}
