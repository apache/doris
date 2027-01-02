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

suite("test_group_join_fusion_duplicate_aggregate_outputs") {
    sql "DROP TABLE IF EXISTS gj_duplicate_left"
    sql "DROP TABLE IF EXISTS gj_duplicate_right"
    sql """
        CREATE TABLE gj_duplicate_left (id INT NOT NULL, k INT, v INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 3
        PROPERTIES ("replication_num" = "1")
        """
    sql "CREATE TABLE gj_duplicate_right LIKE gj_duplicate_left"
    sql "INSERT INTO gj_duplicate_left VALUES (1, 1, 10), (2, 1, 20), (3, 2, NULL), (4, 3, 30)"
    sql "INSERT INTO gj_duplicate_right VALUES (1, 1, 1), (2, 1, 2), (3, 2, 3), (4, 4, 40)"

    sql "SET agg_phase = 1"
    sql "SET eager_aggregation_mode = -1"
    sql "SET enable_spill = false"
    sql "SET enable_force_spill = false"
    sql "SET enable_sql_cache = false"

    // Keep COUNT between the two sums so a misplaced output slot changes the result.
    def checkAliases = { String input, boolean expectFusion ->
        def query = """
            SELECT k, SUM(x) AS sx, COUNT(*) AS cnt, SUM(y) AS sy
            FROM (
                SELECT l.k, ${input} AS x, ${input} AS y
                FROM gj_duplicate_left l JOIN [shuffle] gj_duplicate_right r ON l.k = r.k
            ) joined
            GROUP BY k
            ORDER BY k
            """

        sql "SET experimental_enable_group_join_fusion = false"
        def reference = sql query
        sql "SET experimental_enable_group_join_fusion = true"
        explain {
            sql query
            if (expectFusion) {
                contains "VGROUP JOIN"
            } else {
                contains "VHASH JOIN"
                contains "VAGGREGATE"
                notContains "VGROUP JOIN"
            }
        }
        assertEquals(reference, sql(query))
    }

    // Raw aliases can be inlined. Keep the projection for a shared calculation.
    checkAliases("l.v", true)
    checkAliases("l.v + r.v", false)
}
