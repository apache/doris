// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

suite("test_group_join_fusion_strict_cast") {
    sql "DROP TABLE IF EXISTS gj_cast_left"
    sql "DROP TABLE IF EXISTS gj_cast_right"
    sql """
        CREATE TABLE gj_cast_left (k INT NOT NULL, v VARCHAR(16) NOT NULL)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        """
    sql """
        CREATE TABLE gj_cast_right (k INT NOT NULL, v VARCHAR(16) NOT NULL)
        DUPLICATE KEY(k, v) DISTRIBUTED BY HASH(v) BUCKETS 3
        PROPERTIES ("replication_num" = "1")
        """

    sql "INSERT INTO gj_cast_left VALUES (1, '5'), (1, '6'), (2, 'bad')"
    sql "INSERT INTO gj_cast_right VALUES (1, '7'), (1, '8'), (3, 'bad')"

    sql "SET agg_phase = 1"
    sql "SET eager_aggregation_mode = -1"
    sql "SET disable_join_reorder = true"
    sql "SET enable_bucketed_hash_agg = false"
    sql "SET enable_bucket_shuffle_join = true"
    sql "SET parallel_pipeline_task_num = 1"
    sql "SET enable_strict_cast = true"
    sql "SET runtime_filter_mode = 'OFF'"
    sql "SET enable_spill = false"
    sql "SET enable_force_spill = false"
    sql "SET enable_sql_cache = false"

    // Bucket shuffle puts the unmatched values in the same join instance as the
    // matching rows. Duplicates on both sides exercise join multiplicity.
    for (def input : ["l", "r"]) {
        def query = """
            SELECT l.k, SUM(CAST(${input}.v AS INT))
            FROM gj_cast_left l JOIN [shuffle] gj_cast_right r ON l.k = r.k
            GROUP BY l.k
            ORDER BY l.k
            """

        sql "SET experimental_enable_group_join_fusion = false"
        def reference = sql query

        sql "SET experimental_enable_group_join_fusion = true"
        explain {
            sql query
            contains "VGROUP JOIN"
            contains "BUCKET_SHUFFLE"
        }
        assertEquals(reference, sql(query))
    }
}
