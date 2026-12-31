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

// Dedicated regression for the join types surfaced at the SQL level for SPM plan
// fixing (design: mark joins, LEFT NULL_AWARE ANTI):
//   - [LEFT|RIGHT] [SEMI|ANTI] MARK JOIN ... [MARK_CONDITION(<equality>)] MARK_SLOT <name>
//   - LEFT NULL_AWARE ANTI JOIN ...
//
// The mark slot is a three-valued boolean (true / false / null) output column that
// can be referenced by its MARK_SLOT name. Each query below is executed and the
// result is compared (order_qt), so both planning and execution semantics of the new
// join types are covered.
suite("test_join_new_types_p0", "p0") {

    String db = "test_join_new_types_p0"
    sql "DROP DATABASE IF EXISTS ${db}"
    sql "CREATE DATABASE ${db}"
    sql "USE ${db}"

    sql """CREATE TABLE t1 (a INT, b INT) DISTRIBUTED BY HASH(a) BUCKETS 3
          PROPERTIES ('replication_num' = '1')"""
    sql """CREATE TABLE t2 (c INT) DISTRIBUTED BY HASH(c) BUCKETS 3
          PROPERTIES ('replication_num' = '1')"""
    sql "INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30), (NULL, 40)"
    sql "INSERT INTO t2 VALUES (1), (3), (NULL), (4)"

    sql "set enable_nereids_planner=true"
    sql "set enable_fallback_to_original_planner=false"

    // ===== LEFT SEMI MARK JOIN (mark column = did the right side match) =====
    order_qt_left_semi_mark """
        SELECT a, b, m FROM t1 LEFT SEMI MARK JOIN t2 MARK_SLOT m ON t1.a = t2.c
        ORDER BY a NULLS LAST, b
    """

    // ===== RIGHT SEMI MARK JOIN (preserved side is the right input t1) =====
    order_qt_right_semi_mark """
        SELECT a, b, m FROM t2 RIGHT SEMI MARK JOIN t1 MARK_SLOT m ON t1.a = t2.c
        ORDER BY a NULLS LAST, b, m
    """

    // ===== LEFT ANTI MARK JOIN (mark column = NOT matched) =====
    order_qt_left_anti_mark """
        SELECT a, b, m FROM t1 LEFT ANTI MARK JOIN t2 MARK_SLOT m ON t1.a = t2.c
        ORDER BY a NULLS LAST, b
    """

    // ===== RIGHT ANTI MARK JOIN (preserved side is the right input t1) =====
    order_qt_right_anti_mark """
        SELECT a, b, m FROM t2 RIGHT ANTI MARK JOIN t1 MARK_SLOT m ON t1.a = t2.c
        ORDER BY a NULLS LAST, b, m
    """

    // ===== LEFT SEMI MARK JOIN with an explicit (equality) MARK_CONDITION =====
    order_qt_left_semi_mark_cond """
        SELECT a, b, m FROM t1 LEFT SEMI MARK JOIN t2
            MARK_CONDITION(t1.a = t2.c) MARK_SLOT m
            ON t1.a = t2.c
        ORDER BY a NULLS LAST, b
    """

    // ===== LEFT NULL_AWARE ANTI JOIN (three-valued NOT IN semantics; a NULL in the
    // build set makes NOT IN never TRUE, so the build side is filtered to non-null) =====
    order_qt_null_aware_anti """
        SELECT a, b FROM t1 LEFT NULL_AWARE ANTI JOIN
            (SELECT c FROM t2 WHERE c IS NOT NULL) t2n ON t1.a = t2n.c
        ORDER BY a NULLS LAST, b
    """

    sql """CREATE TABLE t3 (a INT, b INT) DISTRIBUTED BY HASH(a) BUCKETS 1
          PROPERTIES ('replication_num' = '1')"""
    sql "INSERT INTO t3 VALUES (NULL, 3)"
    test {
        sql """SELECT l.a, l.b FROM t1 l LEFT NULL_AWARE ANTI JOIN t3 r
            ON l.a = r.a AND l.b = r.b"""
        exception "NULL_AWARE ANTI JOIN supports only one hash equality"
    }

    test {
        sql """SELECT l.a, l.b, m FROM t1 l LEFT SEMI MARK JOIN t3 r
            MARK_CONDITION(l.a = r.a AND l.b = r.b) MARK_SLOT m ON TRUE"""
        exception "MARK-only hash join supports only one cross-input equality"
    }

    sql "SET disable_join_reorder=true"
    order_qt_right_semi_mark_only """
        SELECT a,b,m FROM t2 RIGHT SEMI MARK JOIN t1
            MARK_CONDITION(t1.a=t2.c) MARK_SLOT m ON TRUE
        ORDER BY a NULLS LAST,b
    """
    order_qt_right_semi_mark_nested_loop """
        SELECT a,b,m FROM t2 RIGHT SEMI MARK JOIN t1 MARK_SLOT m ON t2.c < t1.a
        ORDER BY a NULLS LAST,b
    """
    sql "SET disable_join_reorder=false"
    test {
        sql """SELECT a,b,m FROM t1 CROSS MARK JOIN t2
            MARK_CONDITION(t1.a=t2.c) MARK_SLOT m"""
        exception "CROSS MARK JOIN does not support MARK_CONDITION"
    }

    // ===== CROSS MARK JOIN (a mark join with no hash/other/mark conjunct at all) =====
    // This is the shape the SPM decompiler emits for a folded uncorrelated EXISTS /
    // NOT EXISTS SELECT-list boolean (Q6/Q8 in the SPM repro doc): the mark join carries
    // only a mark slot, the right input is the reduced "exists" source and no ON clause
    // is allowed (CROSS join). The parser rebuilds a CROSS_JOIN node + mark slot.

    // Q6 shape: EXISTS (SELECT ...) - the right source always produces one row (t2 is
    // non-empty), so every left row carries mark = TRUE.
    order_qt_cross_mark_exists """
        SELECT a, b, ifnull(m, FALSE) AS n FROM t1
            CROSS MARK JOIN (SELECT 1 FROM t2 LIMIT 1) t2e MARK_SLOT m
        ORDER BY a NULLS LAST, b
    """

    // Q8 shape: NOT EXISTS (SELECT ...) - the right source is the count-based "empty"
    // probe (count(*) over t2 filtered to zero rows), which produces NO row when t2 is
    // non-empty, so every left row is preserved with mark = FALSE.
    order_qt_cross_mark_not_exists """
        SELECT a, b, ifnull(m, FALSE) AS n FROM t1
            CROSS MARK JOIN
                (SELECT * FROM (SELECT count(*) AS cnt FROM t2) t2c WHERE (cnt = 0)) t2n
                MARK_SLOT m
        ORDER BY a NULLS LAST, b
    """

    // A WHERE predicate on the build side must not turn a nonempty build into
    // an empty one that manufactures a false mark row.
    sql "SET enable_spm_rewrite=false"
    sql "DROP TABLE IF EXISTS t_mark_where_l"
    sql "DROP TABLE IF EXISTS t_mark_where_r"
    sql """CREATE TABLE t_mark_where_l(a INT) DUPLICATE KEY(a)
        DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """CREATE TABLE t_mark_where_r(c INT) DUPLICATE KEY(c)
        DISTRIBUTED BY HASH(c) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO t_mark_where_l VALUES(1)"
    sql "INSERT INTO t_mark_where_r VALUES(-1)"
    order_qt_cross_mark_where_empty """
        SELECT l.a, IFNULL(m,FALSE) FROM t_mark_where_l l
            CROSS MARK JOIN t_mark_where_r r MARK_SLOT m WHERE r.c > 0
    """
    order_qt_cross_mark_where_pass """
        SELECT l.a, IFNULL(m,FALSE) FROM t_mark_where_l l
            CROSS MARK JOIN t_mark_where_r r MARK_SLOT m WHERE r.c < 0
    """
    // The null-extended row from an originally empty build still participates in WHERE.
    order_qt_cross_mark_where_null """
        SELECT l.a, IFNULL(m,FALSE) FROM t_mark_where_l l
            CROSS MARK JOIN (SELECT * FROM t_mark_where_r WHERE c > 0) r MARK_SLOT m
        WHERE r.c IS NULL
    """

    // An empty CROSS MARK build is null-extended even if the source column is NOT NULL.
    sql "DROP TABLE IF EXISTS t_mark_not_null"
    sql """CREATE TABLE t_mark_not_null(c INT NOT NULL) DUPLICATE KEY(c)
        DISTRIBUTED BY HASH(c) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO t_mark_not_null VALUES(-1)"
    order_qt_cross_mark_not_null_build """
        SELECT l.a, r.c, m FROM t_mark_where_l l
            CROSS MARK JOIN (SELECT c FROM t_mark_not_null WHERE c > 0) r MARK_SLOT m
    """
    order_qt_cross_mark_not_null_where """
        SELECT l.a, r.c, m FROM t_mark_where_l l
            CROSS MARK JOIN (SELECT c FROM t_mark_not_null WHERE c > 0) r MARK_SLOT m
        WHERE r.c IS NULL
    """
    order_qt_cross_mark_not_null_nonempty """
        SELECT l.a, r.c, m FROM t_mark_where_l l CROSS MARK JOIN t_mark_not_null r MARK_SLOT m
    """

    // ASSERT_ROWS reassociation must not turn an empty inner-join result into a false mark.
    sql "DROP TABLE IF EXISTS t_mark_asserted"
    sql """CREATE TABLE t_mark_asserted(x INT) DUPLICATE KEY(x)
        DISTRIBUTED BY HASH(x) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO t_mark_asserted VALUES(0)"
    sql "SET disable_join_reorder=true"
    order_qt_cross_mark_assert_reject """
        SELECT l.a, m FROM t_mark_where_l l CROSS MARK JOIN t_mark_not_null r MARK_SLOT m
        INNER JOIN ASSERT_ROWS (SELECT x FROM t_mark_asserted) a ON r.c > a.x
    """
    order_qt_cross_mark_assert_pass """
        SELECT l.a, m FROM t_mark_where_l l CROSS MARK JOIN t_mark_not_null r MARK_SLOT m
        INNER JOIN ASSERT_ROWS (SELECT x FROM t_mark_asserted) a ON r.c < a.x
    """
    sql "SET disable_join_reorder=false"

    // LEADING must not replace the mark join with an ordinary CROSS JOIN.
    // Do not project m: otherwise losing its slot can fail analysis instead of losing rows.
    sql "DROP TABLE IF EXISTS t_mark_empty_leading"
    sql """CREATE TABLE t_mark_empty_leading(c INT) DUPLICATE KEY(c)
        DISTRIBUTED BY HASH(c) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    order_qt_cross_mark_leading_native """
        SELECT l.a FROM t_mark_where_l l CROSS MARK JOIN t_mark_empty_leading r MARK_SLOT m
    """
    order_qt_cross_mark_leading_hint """
        SELECT /*+ LEADING(l r) */ l.a FROM t_mark_where_l l
            CROSS MARK JOIN t_mark_empty_leading r MARK_SLOT m
    """

    // Runtime filters from the fixed parent hash join must not make the marked build empty.
    sql "SET disable_join_reorder=true"
    sql "SET enable_runtime_filter_prune=false"
    sql "SET runtime_filter_mode=OFF"
    order_qt_cross_mark_parent_rf_off """
        SELECT l.a,m FROM t_mark_where_l l CROSS MARK JOIN t_mark_not_null r MARK_SLOT m
            INNER JOIN [BROADCAST] t_mark_asserted s ON COALESCE(r.c,0)=s.x
    """
    sql "SET runtime_filter_mode=GLOBAL"
    order_qt_cross_mark_parent_rf_on """
        SELECT l.a,m FROM t_mark_where_l l CROSS MARK JOIN t_mark_not_null r MARK_SLOT m
            INNER JOIN [BROADCAST] t_mark_asserted s ON COALESCE(r.c,0)=s.x
    """
    order_qt_cross_mark_parent_rf_empty_build """
        SELECT l.a,m FROM t_mark_where_l l CROSS MARK JOIN t_mark_empty_leading r MARK_SLOT m
            INNER JOIN [BROADCAST] t_mark_asserted s ON COALESCE(r.c,0)=s.x
    """
    sql "INSERT INTO t_mark_asserted VALUES(NULL)"
    order_qt_cross_mark_parent_rf_null_safe """
        SELECT l.a,m FROM t_mark_where_l l CROSS MARK JOIN t_mark_not_null r MARK_SLOT m
            INNER JOIN [BROADCAST] t_mark_asserted s ON r.c <=> s.x
    """
    // INTERSECT uses NULL-equal membership, unlike an ordinary equality join.
    // Filtering the only right row of CROSS MARK would manufacture (NULL,false).
    sql "DROP TABLE IF EXISTS t_mark_set_source"
    sql "DROP TABLE IF EXISTS t_mark_set_build"
    sql """CREATE TABLE t_mark_set_source(c INT NULL, m BOOLEAN) DUPLICATE KEY(c)
        DISTRIBUTED BY HASH(c) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """CREATE TABLE t_mark_set_build(c INT) DUPLICATE KEY(c)
        DISTRIBUTED BY HASH(c) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO t_mark_set_source VALUES (NULL,false),(2,false),(3,false)"
    sql "INSERT INTO t_mark_set_build VALUES (-1)"
    sql "SET disable_nereids_rules='REORDER_INTERSECT'"
    sql "SET runtime_filter_type='IN'"
    String setQuery = """SELECT c,m FROM t_mark_set_source
        INTERSECT SELECT r.c,m FROM t_mark_where_l l
        CROSS MARK JOIN t_mark_set_build r MARK_SLOT m"""
    sql "SET runtime_filter_mode=OFF"
    order_qt_cross_mark_set_rf_off setQuery
    sql "SET runtime_filter_mode=GLOBAL"
    order_qt_cross_mark_set_rf_on setQuery
    sql "SET disable_nereids_rules=''"
    sql "SET disable_join_reorder=false"
    // RAND is a single outer-row probe, not an authored volatile MARK condition.
    sql "DROP TABLE IF EXISTS t_mark_volatile_build"
    sql """CREATE TABLE t_mark_volatile_build(id INT, k DOUBLE NULL) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO t_mark_volatile_build VALUES (1,2),(2,NULL)"
    order_qt_volatile_mark_nullable """
        SELECT random() IN (SELECT k FROM t_mark_volatile_build),
               random() NOT IN (SELECT k FROM t_mark_volatile_build)
        FROM t_mark_where_l
    """
    order_qt_volatile_mark_nonmatching """
        SELECT random() IN (SELECT k FROM t_mark_volatile_build WHERE k IS NOT NULL),
               random() NOT IN (SELECT k FROM t_mark_volatile_build WHERE k IS NOT NULL)
        FROM t_mark_where_l
    """
    order_qt_volatile_mark_empty """
        SELECT random() IN (SELECT k FROM t_mark_volatile_build WHERE id < 0),
               random() NOT IN (SELECT k FROM t_mark_volatile_build WHERE id < 0)
        FROM t_mark_where_l
    """
}
