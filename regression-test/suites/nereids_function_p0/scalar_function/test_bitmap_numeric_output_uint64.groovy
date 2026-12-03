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

suite("test_bitmap_numeric_output_uint64", "p0") {
    // DESC exposes Doris types and nullability; this checkout has no typeof() SQL function.
    def checkTypes = { String tag, String query ->
        String view = "bitmap_numeric_output_type_${tag}"
        sql "drop view if exists ${view}"
        sql "create view ${view} as ${query}"
        quickRunTest("${tag}_types", "desc ${view}", false)
    }
    // BITMAP storage is NOT NULL; project NULL to exercise nullable expression paths.
    sql "drop view if exists bitmap_numeric_output_nullable_uint64"
    sql "drop table if exists bitmap_numeric_output_uint64"
    sql """create table bitmap_numeric_output_uint64 (
        id INT NOT NULL, b BITMAP BITMAP_UNION NOT NULL, b_nn BITMAP BITMAP_UNION NOT NULL
    ) aggregate key(id) distributed by hash(id) buckets 1 properties("replication_num"="1")"""
    sql """insert into bitmap_numeric_output_uint64
        select id, b, b from (
            select 1 id, bitmap_empty() b union all
            select 2, bitmap_empty() union all
            select 3, to_bitmap(0) union all
            select 4, to_bitmap('9223372036854775807') union all
            select 5, to_bitmap('9223372036854775808') union all
            select 6, to_bitmap('18446744073709551615') union all
            select 7, bitmap_from_string('20,30,9223372036854775808') union all
            select 8, bitmap_from_string('20,30,18446744073709551615') union all
            select 9, bitmap_from_string('18446744073709551615,20,20,18446744073709551615') union all
            select 10, bitmap_from_string('9223372036854775808,18446744073709551615')
        ) s"""
    sql """create view bitmap_numeric_output_nullable_uint64 as
        select id, if(id=1,cast(NULL as BITMAP),b) b, b_nn from bitmap_numeric_output_uint64"""

    def oldFold = sql "show variables like 'enable_fold_constant_by_be'"
    try {
        [true, false].each { fold ->
            sql "set enable_fold_constant_by_be=${fold}"
            [
                "bitmap_from_string('9223372036854775808')",
                "bitmap_from_string('18446744073709551615')",
                "bitmap_from_string('20,30,18446744073709551615')",
                "bitmap_from_string('0,9223372036854775807')",
                "bitmap_empty()",
                "cast(NULL as BITMAP)"
            ].eachWithIndex { bitmap, i ->
                String query = "select bitmap_min(${bitmap}) lo, bitmap_max(${bitmap}) hi"
                quickRunTest("extrema_${fold}_${i}", query)
                checkTypes("extrema_${fold}_${i}", query)
            }
            String stored = """select id, bitmap_min(b) lo, bitmap_max(b) hi,
                bitmap_min(b_nn) lo_nn, bitmap_max(b_nn) hi_nn,
                bitmap_to_array(b) a, bitmap_to_array(b_nn) a_nn,
                bitmap_to_string(bitmap_from_array(bitmap_to_array(b))) round_trip
                from bitmap_numeric_output_nullable_uint64 order by id"""
            quickRunTest("stored_${fold}", stored)
            checkTypes("stored_${fold}", stored)
            ["20,30,9223372036854775808", "9223372036854775808,18446744073709551615", ""].eachWithIndex { members, i ->
                String literal = """select bitmap_to_array(bitmap_from_string('${members}')) a,
                    bitmap_to_string(bitmap_from_array(bitmap_to_array(bitmap_from_string('${members}')))) round_trip"""
                quickRunTest("array_literal_${fold}_${i}", literal)
                checkTypes("array_literal_${fold}_${i}", literal)
            }
            quickRunTest("array_null_${fold}", "select bitmap_to_array(cast(NULL as BITMAP))")
            [
                "array(cast(0 as LARGEINT),cast('9223372036854775808' as LARGEINT),cast('18446744073709551615' as LARGEINT))",
                "cast(array() as ARRAY<LARGEINT>)",
                "cast(NULL as ARRAY<LARGEINT>)",
                "array(cast(1 as LARGEINT),NULL)",
                "array(cast(-1 as LARGEINT))",
                "array(cast('18446744073709551616' as LARGEINT))"
            ].eachWithIndex { array, i ->
                quickRunTest("constructor_${fold}_${i}", "select bitmap_to_string(bitmap_from_array(${array}))")
            }
            ["-1", "not-a-number", "18446744073709551616"].eachWithIndex { value, i ->
                quickRunTest("legacy_constructor_${fold}_${i}", """select
                    bitmap_to_string(bitmap_from_string('${value}')),
                    bitmap_to_string(to_bitmap('${value}'))""")
            }
            quickRunTest("legacy_negative_integer_${fold}", "select bitmap_to_string(to_bitmap(cast(-1 as BIGINT)))")
        }
    } finally {
        sql "set enable_fold_constant_by_be=${oldFold[0][1]}"
    }
    qt_bitmap_nonnullable_members """select id, member from bitmap_numeric_output_uint64
        lateral view explode_bitmap(b_nn) e as member order by id, member"""
    checkTypes("nonnullable_generator", """select member from bitmap_numeric_output_uint64
        lateral view explode_bitmap(b_nn) e as member""")
    checkTypes("nonnullable_outer_generator", """select member from bitmap_numeric_output_uint64
        lateral view explode_bitmap_outer(b_nn) e as member""")
    qt_bitmap_members """select id, member from bitmap_numeric_output_nullable_uint64
        lateral view explode_bitmap(b) e as member order by id, member"""
    qt_bitmap_outer_members """select id, member from bitmap_numeric_output_nullable_uint64
        lateral view explode_bitmap_outer(b) e as member order by id, member"""
    qt_bitmap_select_unnest """select unnest(b) member from bitmap_numeric_output_nullable_uint64
        where id=7 order by member"""
    qt_bitmap_from_unnest """select member from bitmap_numeric_output_nullable_uint64,
        unnest(b) e(member) where id=7 order by member"""
    qt_bitmap_outer_unnest """select id, member from bitmap_numeric_output_nullable_uint64
        left outer join unnest(b) e(member) on true order by id, member"""
    checkTypes("generator", """select member from bitmap_numeric_output_nullable_uint64
        lateral view explode_bitmap(b) e as member""")
    checkTypes("outer_generator", """select member from bitmap_numeric_output_nullable_uint64
        lateral view explode_bitmap_outer(b) e as member""")
    checkTypes("unnest", """select unnest(b) member from bitmap_numeric_output_nullable_uint64""")
    qt_bitmap_unnest_view "select member from bitmap_numeric_output_type_unnest order by member"
    checkTypes("from_unnest", """select member from bitmap_numeric_output_nullable_uint64,
        unnest(b) e(member)""")
    checkTypes("outer_unnest", """select member from bitmap_numeric_output_nullable_uint64
        left outer join unnest(b) e(member) on true""")
    qt_bitmap_filter_count """select count(*) from bitmap_numeric_output_nullable_uint64
        lateral view explode_bitmap(b) e as member where id=7 and member>25"""
    qt_bitmap_sum """select sum(member) from bitmap_numeric_output_nullable_uint64
        lateral view explode_bitmap(b) e as member where id=7"""
    qt_bitmap_repeated """select member, other from
        (select bitmap_from_string('20,9223372036854775808') b) s
        lateral view explode_bitmap(b) e as member
        lateral view explode(array(1,2)) a as other order by member, other"""
    sql """insert into bitmap_numeric_output_uint64
        select 11, b, b from (select bitmap_or(bitmap_from_array(array_range(4096)),
            bitmap_from_string('9223372036854775808,18446744073709551615')) b) s"""
    def oldBatch = sql "show variables like 'batch_size'"
    try {
        sql "set batch_size=1024"
        qt_bitmap_batch_boundaries """select count(*),count(distinct member),min(member),max(member),sum(member)
            from bitmap_numeric_output_nullable_uint64 lateral view explode_bitmap(b) e as member where id=11"""
    } finally {
        sql "set batch_size=${oldBatch[0][1]}"
    }

    sql "drop view if exists bitmap_numeric_output_consumer_view"
    sql """create view bitmap_numeric_output_consumer_view as
        select bitmap_max(b) value from bitmap_numeric_output_uint64 where id=6"""
    qt_consumer_view "select value from bitmap_numeric_output_consumer_view order by value"
    qt_consumer_view_type "desc bitmap_numeric_output_consumer_view"
    sql "drop table if exists bitmap_numeric_output_ctas"
    sql """create table bitmap_numeric_output_ctas distributed by hash(value) buckets 1
        properties("replication_num"="1") as
        select bitmap_max(b) value from bitmap_numeric_output_uint64 where id=6"""
    qt_consumer_ctas "select value from bitmap_numeric_output_ctas order by value"
    qt_consumer_ctas_type "desc bitmap_numeric_output_ctas"
    sql "drop table if exists bitmap_numeric_output_array_ctas"
    sql """create table bitmap_numeric_output_array_ctas distributed by hash(id) buckets 1
        properties("replication_num"="1") as
        select id,bitmap_to_array(b) a from bitmap_numeric_output_uint64 where id=10"""
    qt_consumer_array_ctas """select id,a,bitmap_to_string(bitmap_from_array(a))
        from bitmap_numeric_output_array_ctas order by id"""
    qt_consumer_array_ctas_type "desc bitmap_numeric_output_array_ctas"
    sql "drop table if exists bitmap_numeric_output_insert"
    sql """create table bitmap_numeric_output_insert (id INT, value LARGEINT)
        duplicate key(id) distributed by hash(id) buckets 1 properties("replication_num"="1")"""
    sql """insert into bitmap_numeric_output_insert select id,bitmap_max(b)
        from bitmap_numeric_output_uint64 where id=6"""
    qt_consumer_insert "select id,value from bitmap_numeric_output_insert order by id"
    qt_consumer_join """select t.id,t.value from bitmap_numeric_output_insert t
        join (select bitmap_max(b) value from bitmap_numeric_output_uint64 where id=6) s
        on t.value=s.value order by t.id"""
    String union = """select bitmap_max(b) value from bitmap_numeric_output_uint64 where id=6
        union all select cast('18446744073709551615' as LARGEINT)"""
    quickRunTest("consumer_union", "${union} order by value", false)
    checkTypes("consumer_union", union)
    String coalesce = """select coalesce(bitmap_max(b),cast('18446744073709551615' as LARGEINT)) value
        from bitmap_numeric_output_nullable_uint64 where id in (1,6)"""
    quickRunTest("consumer_coalesce", "${coalesce} order by value", false)
    checkTypes("consumer_coalesce", coalesce)
    def oldStrict = sql "show variables like 'enable_strict_cast'"
    try {
        sql "set enable_strict_cast=true"
        qt_consumer_small_cast "select cast(bitmap_min(bitmap_from_string('20')) as BIGINT),cast(cast(20 as LARGEINT) as BIGINT)"
        test {
            sql "select cast(bitmap_max(bitmap_from_string('18446744073709551615')) as BIGINT)"
            exception "out of range for type bigint"
        }
        test {
            sql "select cast(cast('18446744073709551615' as LARGEINT) as BIGINT)"
            exception "overflow"
        }
    } finally {
        sql "set enable_strict_cast=${oldStrict[0][1]}"
    }

}
