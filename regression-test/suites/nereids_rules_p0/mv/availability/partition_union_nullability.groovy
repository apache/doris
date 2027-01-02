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

suite("partition_union_nullability") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_materialized_view_rewrite = true"
    sql "SET enable_materialized_view_union_rewrite = true"
    sql "SET pre_materialized_view_rewrite_strategy = NOT_IN_RBO"

    sql "DROP MATERIALIZED VIEW IF EXISTS mtmv_union_nullability_mv"
    sql "DROP TABLE IF EXISTS mtmv_union_nullability_fact"
    sql "DROP TABLE IF EXISTS mtmv_union_nullability_dim"
    sql "DROP TABLE IF EXISTS mtmv_union_nullability_lookup"

    sql """
        CREATE TABLE mtmv_union_nullability_fact (
            row_id INT NOT NULL,
            dim_id INT NULL,
            event_date DATE NOT NULL,
            selected_flag INT NOT NULL
        )
        DUPLICATE KEY(row_id)
        PARTITION BY RANGE(event_date) (
            FROM ('2026-02-01') TO ('2026-02-05') INTERVAL 1 DAY
        )
        DISTRIBUTED BY HASH(row_id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        CREATE TABLE mtmv_union_nullability_dim (
            dim_id INT NOT NULL,
            marker VARCHAR(16) NOT NULL,
            metric INT NOT NULL,
            decimal_value DECIMAL(12, 2) NOT NULL,
            active_date DATE NOT NULL
        )
        DUPLICATE KEY(dim_id)
        DISTRIBUTED BY HASH(dim_id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        INSERT INTO mtmv_union_nullability_dim VALUES
        (1, 'd1', 10, 10.50, '2026-01-01'),
        (2, 'd2', 20, 20.25, '2026-01-02'),
        (3, 'd3', 30, 30.75, '2026-01-03')
    """

    sql """
        INSERT INTO mtmv_union_nullability_fact VALUES
        (1, 1, '2026-02-01', 1),
        (2, 2, '2026-02-01', 1),
        (3, 9, '2026-02-01', 1),
        (4, 3, '2026-02-01', 0),
        (5, 1, '2026-02-02', 1),
        (6, 3, '2026-02-02', 1),
        (7, 9, '2026-02-02', 1)
    """

    sql """
        CREATE MATERIALIZED VIEW mtmv_union_nullability_mv
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL
        PARTITION BY(event_date)
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1", "grace_period" = "0")
        AS
        SELECT f.event_date, f.row_id, f.selected_flag,
               d.dim_id AS matched_dim_id,
               d.marker AS dim_marker,
               d.metric AS dim_metric,
               d.decimal_value AS dim_decimal,
               d.active_date AS dim_active_date
        FROM mtmv_union_nullability_fact f
        LEFT JOIN mtmv_union_nullability_dim d ON f.dim_id = d.dim_id
        WHERE f.selected_flag = 1
    """
    waitingMTMVTaskFinishedByMvName("mtmv_union_nullability_mv")

    // Write into a new partition after initial refresh so transparent rewrite builds a VUNION
    // combining fresh MV partitions with the stale base-table partition.
    sql """
        INSERT INTO mtmv_union_nullability_fact VALUES
        (8, 1, '2026-02-03', 1),
        (9, 2, '2026-02-03', 1),
        (10, 3, '2026-02-03', 1),
        (11, 9, '2026-02-03', 1)
    """
    sql """
        CREATE TABLE mtmv_union_nullability_lookup (
            metric INT NOT NULL,
            keep_flag INT NOT NULL,
            tag VARCHAR(8) NOT NULL
        )
        DUPLICATE KEY(metric)
        DISTRIBUTED BY HASH(metric) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO mtmv_union_nullability_lookup VALUES (10, 1, 'x'), (20, 1, 'x'), (30, 0, 'y')"
    sql "SYNC"

    def unionQuery = """
        SELECT /*+ USE_MV(mtmv_union_nullability_mv) */
               f.event_date, f.row_id, d.marker, d.metric, d.decimal_value, d.active_date, f.selected_flag
        FROM mtmv_union_nullability_fact f
        INNER JOIN mtmv_union_nullability_dim d ON f.dim_id = d.dim_id
        WHERE f.event_date >= '2026-02-01'
          AND f.event_date < '2026-02-04'
          AND f.selected_flag = 1
    """

    explain {
        sql unionQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "CBO."
    }
    order_qt_union_rewrite_not_in_rbo unionQuery

    // Exercise a parent hash join probing on a narrowed numeric column with a non-trivial null-rejecting
    // filter over a block that contains both matched rows and unmatched (NULL) rows in the MV,
    // plus a selective lookup filter so RuntimeFilterPruner retains the join runtime filter.
    def probeQuery = """
        SELECT /*+ USE_MV(mtmv_union_nullability_mv) */
               f.event_date, f.row_id, d.metric
        FROM mtmv_union_nullability_fact f
        INNER JOIN mtmv_union_nullability_dim d ON f.dim_id = d.dim_id
        INNER JOIN mtmv_union_nullability_lookup l ON d.metric = l.metric
        WHERE f.event_date >= '2026-02-01'
          AND f.event_date < '2026-02-04'
          AND f.selected_flag = 1
          AND d.metric > d.dim_id
          AND l.keep_flag = 1
    """
    explain {
        sql probeQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "CBO."
        contains "-> dim_metric"
        contains "runtime filters:"
    }
    order_qt_union_rewrite_probe_not_in_rbo probeQuery

    // Exercise TopN filter pushdown over a narrowed column with a non-storage null-rejecting guard.
    def topnQuery = """
        SELECT /*+ USE_MV(mtmv_union_nullability_mv) */
               f.event_date, f.row_id, d.metric
        FROM mtmv_union_nullability_fact f
        INNER JOIN mtmv_union_nullability_dim d ON f.dim_id = d.dim_id
        WHERE f.event_date >= '2026-02-01'
          AND f.event_date < '2026-02-04'
          AND f.selected_flag = 1
          AND d.metric > d.dim_id
        ORDER BY d.metric, f.row_id
        LIMIT 2
    """
    explain {
        sql topnQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "CBO."
    }
    qt_union_rewrite_topn_not_in_rbo topnQuery

    // Exercise outer/inferred filter pushdown protection through Project[NonNullable] under FORCE_IN_RBO.
    def filterPushdownQuery = """
        SELECT /*+ USE_MV(mtmv_union_nullability_mv) */
               f.event_date, f.row_id, d.marker
        FROM mtmv_union_nullability_fact f
        INNER JOIN mtmv_union_nullability_dim d ON f.dim_id = d.dim_id
        INNER JOIN mtmv_union_nullability_lookup l ON d.metric = l.metric
        WHERE f.event_date >= '2026-02-01'
          AND f.event_date < '2026-02-04'
          AND f.selected_flag = 1
          AND d.metric > d.dim_id
          AND l.tag = 'x'
          AND concat(d.marker, l.tag) = 'd1x'
    """

    // Exercise virtual-column CSE guard: repeated NonNullable over nullable MV column must not be
    // extracted into a scan virtual column while safe sibling expressions remain eligible.
    def cseQuery = """
        SELECT /*+ USE_MV(mtmv_union_nullability_mv) */
               f.event_date, f.row_id,
               d.metric AS m1, d.metric AS m2,
               concat(d.marker, md5(cast(f.row_id as varchar))) AS tag1,
               md5(cast(f.row_id as varchar)) AS tag2
        FROM mtmv_union_nullability_fact f
        INNER JOIN mtmv_union_nullability_dim d ON f.dim_id = d.dim_id
        INNER JOIN mtmv_union_nullability_lookup l ON d.metric = l.metric
        WHERE f.event_date >= '2026-02-01'
          AND f.event_date < '2026-02-04'
          AND f.selected_flag = 1
          AND d.metric > d.dim_id
          AND l.keep_flag = 1
    """

    sql "SET pre_materialized_view_rewrite_strategy = FORCE_IN_RBO"
    explain {
        sql unionQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "RBO."
    }
    order_qt_union_rewrite_force_in_rbo unionQuery

    explain {
        sql probeQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "RBO."
        contains "-> dim_metric"
        contains "runtime filters:"
    }
    order_qt_union_rewrite_probe_force_in_rbo probeQuery

    qt_union_rewrite_topn_force_in_rbo topnQuery

    explain {
        sql filterPushdownQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "RBO."
    }
    order_qt_union_rewrite_filter_pushdown_force_in_rbo filterPushdownQuery

    sql "SET experimental_enable_virtual_slot_for_cse = true"
    explain {
        sql cseQuery
        contains "VUNION"
        contains "mtmv_union_nullability_mv(mtmv_union_nullability_mv)"
        contains "RBO."
        contains "-> dim_metric"
        notContains "VIRTUAL COLUMNS:"
    }
    order_qt_union_rewrite_cse_force_in_rbo cseQuery
    sql "SET experimental_enable_virtual_slot_for_cse = false"

    sql "SET enable_materialized_view_rewrite = false"
    order_qt_base_query unionQuery
    order_qt_base_probe_query probeQuery
    qt_base_topn_query topnQuery
    order_qt_base_filter_pushdown_query filterPushdownQuery
    order_qt_base_cse_query cseQuery
}
