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

suite("datasketches_hll_union_roll_up") {
    String db = context.config.getDbNameByFile(context.file)
    sql "use ${db}"
    sql "set runtime_filter_mode=OFF"
    sql "SET ignore_shape_nodes='PhysicalDistribute,PhysicalProject'"

    // sk1: lgK=8, {0..6}; sk2: lgK=8, {20..29}
    def sk1Base64 = "AgEHCAMIBwjL18IEK/L7BoYv+Q11gWYHgbxdBntl5gj8LUIK"
    def sk2Base64 = "AwEHCAUIAAkKAAAAIjvrBcS1nwfGGWoEyHokBO8t9wc1qTEENkcJB7hWqQxZf9QNnuSbGA=="

    sql "DROP TABLE IF EXISTS ds_hll_mv_events"
    sql """
        CREATE TABLE ds_hll_mv_events (
            event_ts DATETIME NOT NULL,
            k INT NOT NULL,
            sk STRING
        )
        DUPLICATE KEY(event_ts, k)
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        INSERT INTO ds_hll_mv_events VALUES
            ('2026-11-26 10:01:00', 1, from_base64('${sk1Base64}')),
            ('2026-11-26 10:02:00', 1, from_base64('${sk2Base64}')),
            ('2026-11-26 10:15:00', 1, NULL),
            ('2026-11-26 10:03:00', 2, from_base64('${sk1Base64}')),
            ('2026-11-26 11:05:00', 1, from_base64('${sk2Base64}')),
            ('2026-11-26 11:06:00', 3, NULL)
    """
    // Replicate rows so base-table scan is much larger than the minute-level MV (HLL union is idempotent).
    sql """
        INSERT INTO ds_hll_mv_events
        SELECT event_ts, k, sk FROM ds_hll_mv_events CROSS JOIN numbers("number" = "50")
    """
    sql "analyze table ds_hll_mv_events with sync"

    def createMvAndAnalyze = { mvName, mvSql ->
        sql "DROP MATERIALIZED VIEW IF EXISTS ${mvName}"
        sql """
            CREATE MATERIALIZED VIEW ${mvName}
            BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
            DISTRIBUTED BY RANDOM BUCKETS 2
            PROPERTIES ('replication_num' = '1')
            AS ${mvSql}
        """
        waitingMTMVTaskFinished(getJobName(db, mvName))
        sql "analyze table ${mvName} with sync"
        sql "sync"
    }

    // 1) Hourly datasketches_hll_union_agg rolled up from minute-level datasketches_hll_union MV
    def mvNoArg = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k,
            datasketches_hll_union(sk) AS sk_union
        FROM ds_hll_mv_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
    """
    def hourlyAggQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk)) AS BIGINT) AS uv
        FROM ds_hll_mv_events
        GROUP BY date_trunc(event_ts, 'hour'), k
        ORDER BY hour_ts, k
    """
    sql "SET enable_materialized_view_rewrite = false"
    order_qt_hourly_agg_before "${hourlyAggQuery}"
    sql "SET enable_materialized_view_rewrite = true"
    createMvAndAnalyze("mv_ds_hll_min_no_arg", mvNoArg)
    mv_rewrite_success(hourlyAggQuery, "mv_ds_hll_min_no_arg")
    order_qt_hourly_agg_after "${hourlyAggQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_min_no_arg"

    // 2) Cascading datasketches_hll_union -> datasketches_hll_union
    def hourlyUnionQuery = """
        SELECT
            hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(u)) AS BIGINT) AS uv
        FROM (
            SELECT
                date_trunc(event_ts, 'hour') AS hour_ts,
                k,
                datasketches_hll_union(sk) AS u
            FROM ds_hll_mv_events
            GROUP BY date_trunc(event_ts, 'hour'), k
        ) t
        GROUP BY hour_ts, k
        ORDER BY hour_ts, k
    """
    sql "SET enable_materialized_view_rewrite = false"
    order_qt_hourly_cascade_before "${hourlyUnionQuery}"
    sql "SET enable_materialized_view_rewrite = true"
    createMvAndAnalyze("mv_ds_hll_min_cascade", mvNoArg)
    mv_rewrite_success(hourlyUnionQuery, "mv_ds_hll_min_cascade")
    order_qt_hourly_cascade_after "${hourlyUnionQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_min_cascade"

    // 3) Kq <= Kmv succeeds; Kq > Kmv and no-arg query vs Kmv < 21 fail
    def mvK12 = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k,
            datasketches_hll_union(sk, 12, 'HLL_8') AS sk_union
        FROM ds_hll_mv_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
    """
    def queryK8 = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk, 8)) AS BIGINT) AS uv
        FROM ds_hll_mv_events
        GROUP BY date_trunc(event_ts, 'hour'), k
        ORDER BY hour_ts, k
    """
    sql "SET enable_materialized_view_rewrite = false"
    order_qt_kq_le_kmv_before "${queryK8}"
    sql "SET enable_materialized_view_rewrite = true"
    createMvAndAnalyze("mv_ds_hll_k12_ok", mvK12)
    mv_rewrite_success(queryK8, "mv_ds_hll_k12_ok")
    order_qt_kq_le_kmv_after "${queryK8}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_k12_ok"

    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_k12_reject"
    sql """
        CREATE MATERIALIZED VIEW mv_ds_hll_k12_reject
        BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS ${mvK12}
    """
    waitingMTMVTaskFinishedWithoutAnalyze(getJobName(db, "mv_ds_hll_k12_reject"))
    sql "sync"

    def queryK16 = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk, 16)) AS BIGINT) AS uv
        FROM ds_hll_mv_events
        GROUP BY date_trunc(event_ts, 'hour'), k
    """
    mv_rewrite_fail(queryK16, "mv_ds_hll_k12_reject")
    mv_rewrite_fail(hourlyAggQuery, "mv_ds_hll_k12_reject")
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_k12_reject"

    // 4) MV using datasketches_hll_union_agg cannot roll up
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_union_agg_reject"
    sql """
        CREATE MATERIALIZED VIEW mv_ds_hll_union_agg_reject
        BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k,
            datasketches_hll_union_agg(sk) AS uv
        FROM ds_hll_mv_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
    """
    waitingMTMVTaskFinishedWithoutAnalyze(getJobName(db, "mv_ds_hll_union_agg_reject"))
    sql "sync"
    mv_rewrite_fail(hourlyAggQuery, "mv_ds_hll_union_agg_reject")
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_union_agg_reject"

    // 5) VARCHAR base column derives STRING MTMV output column and rolls up without truncation
    sql "DROP TABLE IF EXISTS ds_hll_mv_varchar_events"
    sql """
        CREATE TABLE ds_hll_mv_varchar_events (
            event_ts DATETIME NOT NULL,
            k INT NOT NULL,
            sk VARCHAR(65533)
        )
        DUPLICATE KEY(event_ts, k)
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO ds_hll_mv_varchar_events
        SELECT event_ts, k, CAST(sk AS VARCHAR(65533)) FROM ds_hll_mv_events
    """
    sql "analyze table ds_hll_mv_varchar_events with sync"

    def mvVarcharSql = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k,
            datasketches_hll_union(sk) AS sk_union
        FROM ds_hll_mv_varchar_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
    """
    def varcharAggQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk)) AS BIGINT) AS uv
        FROM ds_hll_mv_varchar_events
        GROUP BY date_trunc(event_ts, 'hour'), k
        ORDER BY hour_ts, k
    """
    sql "SET enable_materialized_view_rewrite = false"
    order_qt_varchar_agg_before "${varcharAggQuery}"
    sql "SET enable_materialized_view_rewrite = true"
    createMvAndAnalyze("mv_ds_hll_varchar_min", mvVarcharSql)
    order_qt_desc_mv_varchar "DESC mv_ds_hll_varchar_min"
    mv_rewrite_success(varcharAggQuery, "mv_ds_hll_varchar_min")
    order_qt_varchar_agg_after "${varcharAggQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_varchar_min"

    // 6) Dense lgK=16 HLL_8 sketch (> 65533 bytes) in a non-first STRING MTMV column
    // Header layout (40B little-endian): preInts=10, serVer=1, family=7, lgK=16, lgArr=0,
    // flags=COMPACT|OUT_OF_ORDER (24), curMin=0, mode=(HLL_8<<2)|HLL (10), hip=0.0,
    // kxq0=32768.0 (all registers=1) or 16384.0 (all registers=2), kxq1=0.0, numAtCurMin=0, auxCount=0.
    def denseK16Reg1 = "concat(from_base64('CgEHEAAYAAoAAAAAAAAAAAAAAAAAAOBAAAAAAAAAAAAAAAAAAAAAAA=='), repeat(unhex('01'), 65536))"
    def denseK16Reg2 = "concat(from_base64('CgEHEAAYAAoAAAAAAAAAAAAAAAAAANBAAAAAAAAAAAAAAAAAAAAAAA=='), repeat(unhex('02'), 65536))"

    sql "DROP TABLE IF EXISTS ds_hll_mv_dense_events"
    sql """
        CREATE TABLE ds_hll_mv_dense_events (
            event_ts DATETIME NOT NULL,
            k INT NOT NULL,
            sk STRING
        )
        DUPLICATE KEY(event_ts, k)
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO ds_hll_mv_dense_events VALUES
            ('2026-11-26 10:01:00', 1, ${denseK16Reg1}),
            ('2026-11-26 10:02:00', 1, ${denseK16Reg2}),
            ('2026-11-26 10:03:00', 2, ${denseK16Reg1})
    """
    sql """
        INSERT INTO ds_hll_mv_dense_events
        SELECT event_ts, k, sk FROM ds_hll_mv_dense_events CROSS JOIN numbers("number" = "20")
    """
    sql "analyze table ds_hll_mv_dense_events with sync"

    def mvDenseSql = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k,
            datasketches_hll_union(sk, 16, 'HLL_8') AS sk_union
        FROM ds_hll_mv_dense_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
    """
    def denseAggQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk, 12)) AS BIGINT) AS uv
        FROM ds_hll_mv_dense_events
        GROUP BY date_trunc(event_ts, 'hour'), k
        ORDER BY hour_ts, k
    """
    def denseCascadeQuery = """
        SELECT
            hour_ts,
            k,
            OCTET_LENGTH(u) AS u_bytes,
            datasketches_hll_downsample(u, 12, 'HLL_4') = u AS is_k12_hll4,
            CAST(ROUND(datasketches_hll_union_agg(u, 12)) AS BIGINT) AS uv
        FROM (
            SELECT
                date_trunc(event_ts, 'hour') AS hour_ts,
                k,
                datasketches_hll_union(sk, 6 + 6, concat('hll_', '4')) AS u
            FROM ds_hll_mv_dense_events
            GROUP BY date_trunc(event_ts, 'hour'), k
        ) t
        GROUP BY hour_ts, k, u
        ORDER BY hour_ts, k
    """
    def denseTooHighKQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk, 18)) AS BIGINT) AS uv
        FROM ds_hll_mv_dense_events
        GROUP BY date_trunc(event_ts, 'hour'), k
    """
    sql "SET enable_materialized_view_rewrite = false"
    order_qt_dense_agg_before "${denseAggQuery}"
    order_qt_dense_cascade_before "${denseCascadeQuery}"
    sql "SET enable_materialized_view_rewrite = true"

    createMvAndAnalyze("mv_ds_hll_dense_k16", mvDenseSql)
    order_qt_dense_mv_octet_len "SELECT k, MAX(OCTET_LENGTH(sk_union)) AS mv_bytes FROM mv_ds_hll_dense_k16 GROUP BY k ORDER BY k"
    mv_rewrite_success(denseAggQuery, "mv_ds_hll_dense_k16")
    order_qt_dense_agg_after "${denseAggQuery}"
    mv_rewrite_success(denseCascadeQuery, "mv_ds_hll_dense_k16")
    order_qt_dense_cascade_after "${denseCascadeQuery}"
    mv_rewrite_fail(denseTooHighKQuery, "mv_ds_hll_dense_k16")
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_dense_k16"

    // 7) Column-0 datasketches_hll_union is narrowed to VARCHAR(65533) by MTMV schema derivation.
    // ASCII-safe (< 0x80) dense lgK=16 HLL_8 sketches (65576 bytes) refresh without strict-mode
    // errors because BindSink wraps column 0 in Substring(..., 1, 65533), silently truncating the
    // stored sketch to 65533 bytes. All MV rewrite paths (DataSketchesHllRollupHandler,
    // DirectRollupHandler, and direct substitution) must reject that lossy scan slot so valid
    // base-table queries do not read a truncated sketch.
    // Header (40B little-endian): kxq0=256.0 (all registers=8) or kxq0=128.0 (all registers=9).
    def denseK16Reg8 = "concat(from_base64('CgEHEAAYAAoAAAAAAAAAAAAAAAAAAHBAAAAAAAAAAAAAAAAAAAAAAA=='), repeat(unhex('08'), 65536))"
    def denseK16Reg9 = "concat(from_base64('CgEHEAAYAAoAAAAAAAAAAAAAAAAAAGBAAAAAAAAAAAAAAAAAAAAAAA=='), repeat(unhex('09'), 65536))"

    sql "DROP TABLE IF EXISTS ds_hll_mv_dense_col0_events"
    sql """
        CREATE TABLE ds_hll_mv_dense_col0_events (
            event_ts DATETIME NOT NULL,
            k INT NOT NULL,
            sk STRING
        )
        DUPLICATE KEY(event_ts, k)
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO ds_hll_mv_dense_col0_events VALUES
            ('2026-11-26 10:01:00', 1, ${denseK16Reg8}),
            ('2026-11-26 10:02:00', 1, ${denseK16Reg9}),
            ('2026-11-26 10:03:00', 2, ${denseK16Reg8})
    """
    sql """
        INSERT INTO ds_hll_mv_dense_col0_events
        SELECT event_ts, k, sk FROM ds_hll_mv_dense_col0_events CROSS JOIN numbers("number" = "20")
    """
    sql "analyze table ds_hll_mv_dense_col0_events with sync"

    def mvDenseCol0Sql = """
        SELECT
            datasketches_hll_union(sk, 16, 'HLL_8') AS sk_union,
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k
        FROM ds_hll_mv_dense_col0_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
    """
    def denseCol0AggQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            CAST(ROUND(datasketches_hll_union_agg(sk, 12)) AS BIGINT) AS uv
        FROM ds_hll_mv_dense_col0_events
        GROUP BY date_trunc(event_ts, 'hour'), k
        ORDER BY hour_ts, k
    """
    def denseCol0SameCallRollupQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            k,
            OCTET_LENGTH(datasketches_hll_union(sk, 16, 'HLL_8')) AS u_bytes
        FROM ds_hll_mv_dense_col0_events
        GROUP BY date_trunc(event_ts, 'hour'), k
        ORDER BY hour_ts, k
    """
    def denseCol0DirectQuery = """
        SELECT
            date_trunc(event_ts, 'hour') AS hour_ts,
            date_trunc(event_ts, 'minute') AS min_ts,
            k,
            OCTET_LENGTH(datasketches_hll_union(sk, 16, 'HLL_8')) AS u_bytes
        FROM ds_hll_mv_dense_col0_events
        GROUP BY date_trunc(event_ts, 'hour'), date_trunc(event_ts, 'minute'), k
        ORDER BY hour_ts, min_ts, k
    """
    createMvAndAnalyze("mv_ds_hll_dense_col0_k16", mvDenseCol0Sql)
    order_qt_desc_mv_dense_col0 "DESC mv_ds_hll_dense_col0_k16"
    order_qt_dense_col0_mv_octet_len "SELECT k, MAX(OCTET_LENGTH(sk_union)) AS mv_bytes FROM mv_ds_hll_dense_col0_k16 GROUP BY k ORDER BY k"
    mv_rewrite_fail(denseCol0AggQuery, "mv_ds_hll_dense_col0_k16")
    order_qt_dense_col0_agg_after "${denseCol0AggQuery}"
    mv_rewrite_fail(denseCol0SameCallRollupQuery, "mv_ds_hll_dense_col0_k16")
    order_qt_dense_col0_same_call_after "${denseCol0SameCallRollupQuery}"
    mv_rewrite_fail(denseCol0DirectQuery, "mv_ds_hll_dense_col0_k16")
    order_qt_dense_col0_direct_after "${denseCol0DirectQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_dense_col0_k16"

    // 7b) Wrapped expression COALESCE(datasketches_hll_union(...), '') in column 0 is also
    // narrowed to VARCHAR(65533) and truncated on refresh; same-granularity direct substitution
    // must reject it, while a non-narrowed INT MV storing OCTET_LENGTH(datasketches_hll_union(...))
    // can still rewrite safely.
    def mvDenseCol0WrappedSql = """
        SELECT
            COALESCE(datasketches_hll_union(sk, 16, 'HLL_8'), '') AS sk_wrapped,
            k
        FROM ds_hll_mv_dense_col0_events
        GROUP BY k
    """
    def denseCol0WrappedQuery = """
        SELECT
            k,
            OCTET_LENGTH(COALESCE(datasketches_hll_union(sk, 16, 'HLL_8'), '')) AS u_bytes
        FROM ds_hll_mv_dense_col0_events
        GROUP BY k
        ORDER BY k
    """
    createMvAndAnalyze("mv_ds_hll_dense_col0_wrapped", mvDenseCol0WrappedSql)
    order_qt_dense_col0_wrapped_mv_octet_len "SELECT k, MAX(OCTET_LENGTH(sk_wrapped)) AS mv_bytes FROM mv_ds_hll_dense_col0_wrapped GROUP BY k ORDER BY k"
    mv_rewrite_fail(denseCol0WrappedQuery, "mv_ds_hll_dense_col0_wrapped")
    order_qt_dense_col0_wrapped_after "${denseCol0WrappedQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_dense_col0_wrapped"

    def mvDenseCol0LenSql = """
        SELECT
            OCTET_LENGTH(datasketches_hll_union(sk, 16, 'HLL_8')) AS u_bytes,
            k
        FROM ds_hll_mv_dense_col0_events
        GROUP BY k
    """
    def denseCol0LenQuery = """
        SELECT
            k,
            OCTET_LENGTH(datasketches_hll_union(sk, 16, 'HLL_8')) AS u_bytes
        FROM ds_hll_mv_dense_col0_events
        GROUP BY k
        ORDER BY k
    """
    createMvAndAnalyze("mv_ds_hll_dense_col0_len", mvDenseCol0LenSql)
    mv_rewrite_success(denseCol0LenQuery, "mv_ds_hll_dense_col0_len")
    order_qt_dense_col0_len_after "${denseCol0LenQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_dense_col0_len"

    // 7c) Outer RollUpTrait aggregate MAX(datasketches_hll_union(...)) in column 0 is also
    // narrowed to VARCHAR(65533) and truncated on refresh; descendant check must still run
    // even though MAX itself implements RollUpTrait.
    sql "DROP TABLE IF EXISTS ds_hll_mv_dense_col0_dim"
    sql """
        CREATE TABLE ds_hll_mv_dense_col0_dim (
            k INT NOT NULL,
            grp INT NOT NULL
        )
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO ds_hll_mv_dense_col0_dim VALUES (1, 11), (2, 22)"
    sql "analyze table ds_hll_mv_dense_col0_dim with sync"

    def mvDenseCol0MaxSql = """
        SELECT
            MAX(s.u) AS sk_max,
            d.grp AS grp
        FROM (
            SELECT
                k,
                date_trunc(event_ts, 'minute') AS min_ts,
                datasketches_hll_union(sk, 16, 'HLL_8') AS u
            FROM ds_hll_mv_dense_col0_events
            GROUP BY k, date_trunc(event_ts, 'minute')
        ) s
        INNER JOIN ds_hll_mv_dense_col0_dim d ON s.k = d.k
        GROUP BY d.grp
    """
    def denseCol0MaxQuery = """
        SELECT
            d.grp,
            OCTET_LENGTH(MAX(s.u)) AS u_bytes
        FROM (
            SELECT
                k,
                date_trunc(event_ts, 'minute') AS min_ts,
                datasketches_hll_union(sk, 16, 'HLL_8') AS u
            FROM ds_hll_mv_dense_col0_events
            GROUP BY k, date_trunc(event_ts, 'minute')
        ) s
        INNER JOIN ds_hll_mv_dense_col0_dim d ON s.k = d.k
        GROUP BY d.grp
        ORDER BY d.grp
    """
    createMvAndAnalyze("mv_ds_hll_dense_col0_max", mvDenseCol0MaxSql)
    order_qt_dense_col0_max_mv_octet_len "SELECT grp, MAX(OCTET_LENGTH(sk_max)) AS mv_bytes FROM mv_ds_hll_dense_col0_max GROUP BY grp ORDER BY grp"
    mv_rewrite_fail(denseCol0MaxQuery, "mv_ds_hll_dense_col0_max")
    order_qt_dense_col0_max_after "${denseCol0MaxQuery}"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_ds_hll_dense_col0_max"
}
