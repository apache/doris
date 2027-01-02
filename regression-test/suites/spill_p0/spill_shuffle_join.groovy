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

suite("spill_shuffle_join") {
    sql "DROP TABLE IF EXISTS spill_shuffle_fact"
    sql "DROP TABLE IF EXISTS spill_shuffle_dim"

    sql """
        CREATE TABLE spill_shuffle_fact (
            k BIGINT NOT NULL,
            v BIGINT NOT NULL
        )
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 5
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        CREATE TABLE spill_shuffle_dim (
            k BIGINT NOT NULL,
            d BIGINT NOT NULL
        )
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 7
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        INSERT INTO spill_shuffle_fact
        SELECT CAST(number % 20000 AS BIGINT), CAST(number AS BIGINT)
        FROM numbers("number" = "200000")
    """

    sql """
        INSERT INTO spill_shuffle_dim
        SELECT CAST(number AS BIGINT), CAST(number * 3 AS BIGINT)
        FROM numbers("number" = "20000")
    """

    def analyticSortQuery = """
        WITH
          j1 AS (
              SELECT f.k, f.v
              FROM spill_shuffle_fact f
              JOIN [shuffle] spill_shuffle_dim b ON f.k = b.k
          ),
          ranked AS (
              SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS rn
              FROM j1
          ),
          top1 AS (
              SELECT k, v FROM ranked WHERE rn = 1
          )
        SELECT COUNT(*) AS total_rows, COUNT(c.d) AS matched_rows
        FROM top1
        LEFT JOIN [shuffle] spill_shuffle_dim c ON top1.k = c.k
    """

    def aggQuery = """
        WITH
          j1 AS (
              SELECT f.k, f.v
              FROM spill_shuffle_fact f
              JOIN [shuffle] spill_shuffle_dim b ON f.k = b.k
          ),
          agg AS (
              SELECT k, MAX(v) AS max_v
              FROM j1
              GROUP BY k
          )
        SELECT COUNT(*) AS total_rows, COUNT(c.d) AS matched_rows
        FROM agg
        LEFT JOIN [shuffle] spill_shuffle_dim c ON agg.k = c.k
    """

    // Verify both the legacy BE local-exchange planner (enable_local_shuffle_planner=false)
    // and the FE local-exchange planner (enable_local_shuffle_planner=true).
    for (boolean useFePlanner : [false, true]) {
        sql "SET enable_sql_cache = false"
        sql "SET disable_join_reorder = true"
        sql "SET runtime_filter_mode = 'OFF'"
        sql "SET enable_cte_materialize = false"
        sql "SET enable_bucket_shuffle_join = false"
        sql "SET enable_parallel_scan = false"
        sql "SET parallel_pipeline_task_num = 3"
        sql "SET enable_local_shuffle = true"
        sql "SET enable_local_shuffle_planner = ${useFePlanner}"

        sql "SET enable_spill = false"
        def expectedSort = sql analyticSortQuery
        assertEquals(20000L, expectedSort[0][0] as long)
        assertEquals(20000L, expectedSort[0][1] as long)

        def expectedAgg = sql aggQuery
        assertEquals(20000L, expectedAgg[0][0] as long)
        assertEquals(20000L, expectedAgg[0][1] as long)

        sql "SET enable_spill = true"
        def actualSort = sql analyticSortQuery
        assertEquals(expectedSort, actualSort,
            "SpillSortSinkOperatorX with enable_local_shuffle_planner=${useFePlanner} should match enable_spill=false")

        def actualAgg = sql aggQuery
        assertEquals(expectedAgg, actualAgg,
            "PartitionedAggSinkOperatorX with enable_local_shuffle_planner=${useFePlanner} should match enable_spill=false")
    }
}
