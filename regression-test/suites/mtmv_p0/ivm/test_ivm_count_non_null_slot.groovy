suite("test_ivm_count_non_null_slot") {
    sql "set enable_materialized_view_rewrite = false"
    sql "set enable_dml_materialized_view_rewrite = false"
    sql "drop materialized view if exists ivm_count_slot_mv"
    sql "drop table if exists ivm_count_slot_l"
    sql "drop table if exists ivm_count_slot_r"
    sql """
        CREATE TABLE ivm_count_slot_l (k INT NOT NULL)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "changelog.enable" = "true", "changelog.need_historical_value" = "true")
    """
    sql """
        CREATE TABLE ivm_count_slot_r (k INT NOT NULL)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "changelog.enable" = "true", "changelog.need_historical_value" = "true")
    """
    sql "insert into ivm_count_slot_l values (1), (2)"
    sql "insert into ivm_count_slot_r values (1)"
    sql """
        CREATE MATERIALIZED VIEW ivm_count_slot_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT COUNT(*) AS total_rows, COUNT(l.k) AS left_keys, COUNT(r.k) AS right_keys
        FROM ivm_count_slot_l l LEFT JOIN ivm_count_slot_r r ON l.k = r.k
    """
    refreshIvm("ivm_count_slot_mv", "REFRESH MATERIALIZED VIEW ivm_count_slot_mv INCREMENTAL")
    waitingMTMVTaskFinishedByMvName("ivm_count_slot_mv")
    order_qt_unmatched "SELECT total_rows, left_keys, right_keys FROM ivm_count_slot_mv"

    sql "insert into ivm_count_slot_r values (2)"
    refreshIvm("ivm_count_slot_mv", "REFRESH MATERIALIZED VIEW ivm_count_slot_mv INCREMENTAL")
    waitingMTMVTaskFinishedByMvName("ivm_count_slot_mv")
    order_qt_matched "SELECT total_rows, left_keys, right_keys FROM ivm_count_slot_mv"

    explain {
        sql "PHYSICAL PLAN REFRESH MATERIALIZED VIEW ivm_count_slot_mv INCREMENTAL WITH ALL STREAMS"
        contains "PhysicalHashAggregate"
        contains "AS `__DORIS_IVM_DELTA_GROUP_COUNT_COL__`"
        contains "AS `__DORIS_IVM_AGG_2_COUNT_COL__`"
        notContains "__DORIS_IVM_AGG_1_COUNT_COL__"
    }
}
