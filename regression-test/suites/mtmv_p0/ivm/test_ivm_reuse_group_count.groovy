suite("test_ivm_reuse_group_count") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"

    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_nonnull_scalar"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_nonnull_join"
    sql "DROP TABLE IF EXISTS ivm_nonnull_base"
    sql "DROP TABLE IF EXISTS ivm_nonnull_right"
    sql """
        CREATE TABLE ivm_nonnull_base (id INT NOT NULL, n BIGINT NOT NULL, v INT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "changelog.enable" = "true", "changelog.need_historical_value" = "true")
    """
    sql "CREATE TABLE ivm_nonnull_right LIKE ivm_nonnull_base"
    sql "INSERT INTO ivm_nonnull_base VALUES (1, 10, NULL), (2, 20, 5)"
    sql "INSERT INTO ivm_nonnull_right VALUES (1, 100, NULL)"
    sql """
        CREATE MATERIALIZED VIEW ivm_nonnull_scalar
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ("replication_num" = "1")
        AS SELECT SUM(n) AS sn, AVG(n) AS an, COUNT(*) AS c, SUM(v) AS sv FROM ivm_nonnull_base
    """
    def joinQuery = """
        SELECT l.id, COUNT(*) AS total_rows, COUNT(l.n) AS left_count, COUNT(r.n) AS right_count,
               SUM(l.n) AS sn, SUM(r.n) AS sr, AVG(r.n) AS ar
        FROM ivm_nonnull_base l LEFT JOIN ivm_nonnull_right r ON l.id = r.id GROUP BY l.id
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nonnull_join
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ("replication_num" = "1")
        AS ${joinQuery}
    """
    def refresh = { mode ->
        sql "REFRESH MATERIALIZED VIEW ivm_nonnull_scalar ${mode}"
        sql "REFRESH MATERIALIZED VIEW ivm_nonnull_join ${mode}"
        waitingMTMVTaskFinishedByMvName("ivm_nonnull_scalar")
        waitingMTMVTaskFinishedByMvName("ivm_nonnull_join")
    }
    refresh("COMPLETE")

    sql "UPDATE ivm_nonnull_base SET n = 12, v = NULL WHERE id = 2"
    explain {
        sql "REFRESH MATERIALIZED VIEW ivm_nonnull_scalar INCREMENTAL"
        contains "partial_sum(__DORIS_IVM_DML_FACTOR_COL__)"
        contains "partial_sum(if(v IS NULL"
        notContains "partial_sum(if(n IS NULL"
    }
    refresh("INCREMENTAL")
    sql "SET show_hidden_columns = true"
    order_qt_updated """
        SELECT sn, an, c, sv, __DORIS_IVM_AGG_COUNT_COL__, __DORIS_IVM_AGG_0_COUNT_COL__,
               __DORIS_IVM_AGG_3_COUNT_COL__ FROM ivm_nonnull_scalar
    """
    sql "SET show_hidden_columns = false"
    order_qt_unmatched "SELECT * FROM ivm_nonnull_join"

    sql "DELETE FROM ivm_nonnull_base WHERE id IN (1, 2)"
    refresh("INCREMENTAL")
    order_qt_empty "SELECT * FROM ivm_nonnull_scalar"
    order_qt_deleted "SELECT * FROM ivm_nonnull_join"

    sql "INSERT INTO ivm_nonnull_base VALUES (1, 0, 4), (2, 8, NULL)"
    refresh("INCREMENTAL")
    order_qt_reinsert "SELECT * FROM ivm_nonnull_scalar"
    order_qt_base "SELECT SUM(n), AVG(n), COUNT(*), SUM(v) FROM ivm_nonnull_base"
    order_qt_join "SELECT * FROM ivm_nonnull_join"
    order_qt_join_base joinQuery

    sql "INSERT INTO ivm_nonnull_right VALUES (2, 200, NULL)"
    explain {
        sql "PHYSICAL PLAN REFRESH MATERIALIZED VIEW ivm_nonnull_join INCREMENTAL WITH ALL STREAMS"
        contains "PhysicalHashAggregate"
        contains "AS `__DORIS_IVM_DELTA_GROUP_COUNT_COL__`"
        contains "AS `__DORIS_IVM_AGG_2_COUNT_COL__`"
        notContains "__DORIS_IVM_AGG_1_COUNT_COL__"
    }
    sql "REFRESH MATERIALIZED VIEW ivm_nonnull_join INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_nonnull_join")
    order_qt_matched "SELECT * FROM ivm_nonnull_join"
    order_qt_matched_base joinQuery
}
