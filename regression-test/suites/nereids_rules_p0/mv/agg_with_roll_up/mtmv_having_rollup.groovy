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

suite("mtmv_having_rollup") {
    String db = context.config.getDbNameByFile(context.file)
    sql "use ${db}"
    sql "set pre_materialized_view_rewrite_strategy = TRY_IN_RBO"
    sql "set enable_materialized_view_rewrite = true"

    sql "DROP MATERIALIZED VIEW IF EXISTS mtmv_having_rollup_filtered"
    sql "DROP MATERIALIZED VIEW IF EXISTS mtmv_having_rollup_unfiltered"
    sql "DROP TABLE IF EXISTS mtmv_having_rollup_input"
    sql """
        CREATE TABLE mtmv_having_rollup_input (g INT NOT NULL, m INT NOT NULL)
        DUPLICATE KEY(g, m)
        DISTRIBUTED BY HASH(g) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO mtmv_having_rollup_input VALUES (1, 1), (1, 1), (1, 2)"
    sql """
        CREATE MATERIALIZED VIEW mtmv_having_rollup_filtered
        BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT g, m, COUNT(*) AS n
        FROM mtmv_having_rollup_input GROUP BY g, m HAVING n >= 2
    """
    waitingMTMVTaskFinished(getJobName(db, "mtmv_having_rollup_filtered"))
    sql "sync"

    def coarseHaving = """
        SELECT g, COUNT(*) AS n FROM mtmv_having_rollup_input GROUP BY g HAVING COUNT(*) >= 2
    """
    // g=1 has three input rows, but the view only retains the two rows from subgroup m=1.
    // Require rejection for this reason, not merely that the optimizer did not choose the view.
    explain {
        sql("memo plan ${coarseHaving}")
        contains(".mtmv_having_rollup_filtered fail")
        contains("Cannot roll up a materialized view filtered on aggregate output")
    }

    // Directly reading the stored COUNT at the same grouping grain is still valid.
    mv_rewrite_success_without_check_chosen("""
        SELECT g, m, COUNT(*) AS n FROM mtmv_having_rollup_input GROUP BY g, m HAVING COUNT(*) >= 2
    """, "mtmv_having_rollup_filtered")

    sql """
        CREATE MATERIALIZED VIEW mtmv_having_rollup_unfiltered
        BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT g, m, COUNT(*) AS n
        FROM mtmv_having_rollup_input GROUP BY g, m
    """
    waitingMTMVTaskFinished(getJobName(db, "mtmv_having_rollup_unfiltered"))
    mv_rewrite_success_without_check_chosen("""
        SELECT g, COUNT(*) AS n FROM mtmv_having_rollup_input GROUP BY g
    """, "mtmv_having_rollup_unfiltered")
}
