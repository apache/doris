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

// AUTO RANGE PARTITION on a nullable column. NULL orders below every value, so NULL rows live in the
// partition whose range starts at the type's minimum, 0000-01-01 (named p00000101000000).
suite("test_auto_range_partition_nullable") {
    def db = context.dbName
    // name and range of every partition of a table
    def partitionsSql = { String table ->
        """ select PARTITION_NAME, PARTITION_DESCRIPTION from information_schema.partitions
            where TABLE_SCHEMA = '${db}' and TABLE_NAME = '${table}' order by PARTITION_NAME """
    }

    sql "drop table if exists auto_range_nullable"
    sql """
        create table auto_range_nullable (
            k0 int not null,
            d date null
        )
        duplicate key(k0)
        auto partition by range (date_trunc(d, 'month')) ()
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """

    sql """ insert into auto_range_nullable values (1, null), (2, '2024-03-05'), (3, null), (4, '2024-04-30'); """
    order_qt_month_partitions partitionsSql("auto_range_nullable")
    order_qt_month_null_partition """ select k0, d from auto_range_nullable partition(p00000101000000) """

    // later NULLs and the type's minimum reuse the same partition
    sql """ insert into auto_range_nullable values (5, null), (6, '0000-01-15'); """
    order_qt_month_partitions_reused partitionsSql("auto_range_nullable")
    order_qt_month_null_partition_reused """ select k0, d from auto_range_nullable partition(p00000101000000) """

    // predicates: IS NULL finds the NULL rows (partition pruning keeps their partition), equality never matches NULL
    order_qt_month_is_null """ select k0 from auto_range_nullable where d is null """
    order_qt_month_is_not_null """ select k0 from auto_range_nullable where d is not null """
    order_qt_month_eq """ select k0 from auto_range_nullable where d = '2024-03-05' """

    // INSERT OVERWRITE with auto-detected partitions replaces the NULL partition like any other
    sql """ insert overwrite table auto_range_nullable partition(*) values (7, null); """
    order_qt_month_overwrite """ select k0, d from auto_range_nullable """

    // A daily DATE range is small enough for partition pruning to expand into its values: the NULL partition
    // [0000-01-01, 0000-01-02) expands to the single value 0000-01-01, and IS NULL must still keep it.
    sql "drop table if exists auto_range_nullable_day"
    sql """
        create table auto_range_nullable_day (
            k0 int not null,
            d date null
        )
        duplicate key(k0)
        auto partition by range (date_trunc(d, 'day')) ()
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """
    sql """ insert into auto_range_nullable_day values (1, null), (2, '0000-01-01'), (3, '2024-01-01'); """
    order_qt_day_partitions partitionsSql("auto_range_nullable_day")
    order_qt_day_is_null """ select k0 from auto_range_nullable_day where d is null """
    order_qt_day_is_not_null """ select k0 from auto_range_nullable_day where d is not null """
    order_qt_day_eq_min """ select k0 from auto_range_nullable_day where d = '0000-01-01' """
    order_qt_day_is_null_or_eq """ select k0 from auto_range_nullable_day where d is null or d = '2024-01-01' """
    // YEAR(d) is 0 on every non-NULL value of the NULL partition but NULL on its NULL row (k0 = 1), which shares
    // the partition with 0000-01-01 (k0 = 2): pruning must not fold YEAR(d) to the literal 0.
    order_qt_day_coalesce_year """
        select k0 from auto_range_nullable_day
        where coalesce(year(d), cast(-1 as smallint)) = cast(-1 as smallint) """
    order_qt_day_year_is_null """ select k0 from auto_range_nullable_day where year(d) is null """
    order_qt_day_year_eq_zero """ select k0 from auto_range_nullable_day where year(d) = 0 """
    // No value of the NULL partition satisfies these comparisons, but they are NULL, not FALSE, on its NULL row:
    // a parent that reads NULL (IS NULL, COALESCE) must still find that row.
    order_qt_day_cmp_is_null """ select k0 from auto_range_nullable_day where (d > '2025-01-01') is null """
    order_qt_day_coalesce_cmp """ select k0 from auto_range_nullable_day where coalesce(d > '2025-01-01', true) """
    order_qt_day_year_eq_is_null """ select k0 from auto_range_nullable_day where (year(d) = 2023) is null """
    order_qt_day_in_is_null """
        select k0 from auto_range_nullable_day where (d in ('2025-01-01', '2025-01-02')) is null """

    // In BE's calendar 0000-01-01 is a Sunday that date_trunc(.., 'week') leaves unchanged, and the first full
    // week starts on Monday 0000-01-02. The NULL partition ends there, so loading NULL and that week works in
    // either order and every row lands in the partition of its own week.
    sql "drop table if exists auto_range_nullable_week_null_first"
    sql """
        create table auto_range_nullable_week_null_first (
            k0 int not null,
            d date null
        )
        duplicate key(k0)
        auto partition by range (date_trunc(d, 'week')) ()
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """
    sql """ insert into auto_range_nullable_week_null_first values (1, null); """
    sql """ insert into auto_range_nullable_week_null_first values (2, '0000-01-08'), (3, '0000-01-01'); """
    order_qt_week_null_first_partitions partitionsSql("auto_range_nullable_week_null_first")
    order_qt_week_null_first_null_partition """
        select k0, d from auto_range_nullable_week_null_first partition(p00000101000000) """
    order_qt_week_null_first_eq """ select k0 from auto_range_nullable_week_null_first where d = '0000-01-08' """
    order_qt_week_null_first_is_null """ select k0 from auto_range_nullable_week_null_first where d is null """

    sql "drop table if exists auto_range_nullable_week_value_first"
    sql """
        create table auto_range_nullable_week_value_first (
            k0 int not null,
            d date null
        )
        duplicate key(k0)
        auto partition by range (date_trunc(d, 'week')) ()
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """
    sql """ insert into auto_range_nullable_week_value_first values (1, '0000-01-02'); """
    sql """ insert into auto_range_nullable_week_value_first values (2, null); """
    order_qt_week_value_first_partitions partitionsSql("auto_range_nullable_week_value_first")
    order_qt_week_value_first_rows """ select k0, d from auto_range_nullable_week_value_first """
    order_qt_week_value_first_is_null """ select k0 from auto_range_nullable_week_value_first where d is null """

    // BE's calendar has no 0000-02-29: 0000-03-05 is a Sunday in the week of Monday 0000-02-27, which ends on
    // 0000-03-06, so the row stays inside its partition's range and an equality on it still finds it.
    sql "drop table if exists auto_range_nullable_week_leap"
    sql """
        create table auto_range_nullable_week_leap (
            k0 int not null,
            d date null
        )
        duplicate key(k0)
        auto partition by range (date_trunc(d, 'week')) ()
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """
    sql """ insert into auto_range_nullable_week_leap values (1, '0000-02-28'), (2, '0000-03-05'), (3, '0000-03-06'); """
    order_qt_week_leap_partitions partitionsSql("auto_range_nullable_week_leap")
    order_qt_week_leap_eq """ select k0 from auto_range_nullable_week_leap where d = '0000-03-05' """
    order_qt_week_leap_range """ select k0 from auto_range_nullable_week_leap where d >= '0000-03-01' """

    // datetime with a sub-second scale and an hourly function
    sql "drop table if exists auto_range_nullable_dt"
    sql """
        create table auto_range_nullable_dt (
            k0 datetime(6) null
        )
        auto partition by range (date_trunc(k0, 'hour')) ()
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """
    sql """ insert into auto_range_nullable_dt values (null), ('2024-01-01 10:20:30.123456'); """
    order_qt_dt_partitions partitionsSql("auto_range_nullable_dt")
    order_qt_dt_is_null """ select k0 from auto_range_nullable_dt where k0 is null """

    // an explicit first partition with an open lower bound already holds NULL: nothing new is created
    sql "drop table if exists auto_range_nullable_lt"
    sql """
        create table auto_range_nullable_lt (
            k0 int not null,
            d datetime null
        )
        duplicate key(k0)
        auto partition by range (date_trunc(d, 'day')) (
            partition p_before values less than ('2020-01-01 00:00:00')
        )
        distributed by hash(k0) buckets 1
        properties("replication_num" = "1");
    """
    sql """ insert into auto_range_nullable_lt values (1, null), (2, '2024-01-01 00:00:00'); """
    order_qt_lt_partitions partitionsSql("auto_range_nullable_lt")
    order_qt_lt_before """ select k0, d from auto_range_nullable_lt partition(p_before) """
    // the same holds for the NULL row of a hand-written first partition
    order_qt_lt_cmp_is_null """
        select k0 from auto_range_nullable_lt where (d > '2025-01-01 00:00:00') is null """

    // NULL support covers the date and datetime types; nullable timestamp_ns and timestamptz stay rejected
    for (String type : ["timestamp_ns", "timestamptz(6)"]) {
        test {
            sql """
                create table auto_range_nullable_ts (
                    k0 ${type} null
                )
                auto partition by range (date_trunc(k0, 'day')) ()
                distributed by hash(k0) buckets 1
                properties("replication_num" = "1");
            """
            exception "AUTO RANGE PARTITION doesn't support NULL column of type"
        }
    }

    // allow_partition_column_nullable still forbids a nullable partition column when it is off
    sql "set allow_partition_column_nullable = false"
    try {
        test {
            sql """
                create table auto_range_nullable_off (
                    d date null
                )
                auto partition by range (date_trunc(d, 'month')) ()
                distributed by hash(d) buckets 1
                properties("replication_num" = "1");
            """
            exception "The partition column must be NOT NULL with allow_partition_column_nullable OFF"
        }
    } finally {
        sql "set allow_partition_column_nullable = true"
    }
}
