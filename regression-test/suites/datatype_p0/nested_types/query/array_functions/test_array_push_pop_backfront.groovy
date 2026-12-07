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

suite("test_array_push_pop_backfront", "p0") {
    qt_old_sql "SELECT 'array_pushback-pushfrony'"
    order_qt_old_sql "SELECT array_pushback(Null, 1);"
    order_qt_old_sql "SELECT array_pushback([1], 1);"
    order_qt_old_sql "SELECT array_pushback([Null], 1);"
    order_qt_old_sql "SELECT array_pushback([0.5, 0.7], 1);"
    order_qt_old_sql "SELECT array_pushback([1], -1);"
    order_qt_old_sql "SELECT array_pushback(['a', 'b'], 'cd');"
    order_qt_old_sql "SELECT array_pushback([], 1);"
    order_qt_old_sql "SELECT array_pushback([], -1);"

    order_qt_old_sql "SELECT array_pushfront(Null, 1);"
    order_qt_old_sql "SELECT array_pushfront([1], 1);"
    order_qt_old_sql "SELECT array_pushfront([Null], 1);"
    order_qt_old_sql "SELECT array_pushfront([0.5, 0.7], 1);"
    order_qt_old_sql "SELECT array_pushfront([1], -1);"
    order_qt_old_sql "SELECT array_pushfront(['a', 'b'], 'cd');"
    order_qt_old_sql "SELECT array_pushfront([], 1);"
    order_qt_old_sql "SELECT array_pushfront([], -1);"

    qt_old_sql "SELECT 'array_popback-popfront'"
    order_qt_old_sql "SELECT array_popback(Null);"
    order_qt_old_sql "SELECT array_popback([]);"
    order_qt_old_sql "SELECT array_popback([1]);"
    order_qt_old_sql "SELECT array_popback([1, 2, 3]);"
    order_qt_old_sql "SELECT array_popback([0.1, 0.2, 0.3]);"
    order_qt_old_sql "SELECT array_popback(['a', 'b', 'c']);"

    order_qt_old_sql "SELECT array_popfront(Null);"
    order_qt_old_sql "SELECT array_popfront([]);"
    order_qt_old_sql "SELECT array_popfront([1]);"
    order_qt_old_sql "SELECT array_popfront([1, 2, 3]);"
    order_qt_old_sql "SELECT array_popfront([0.1, 0.2, 0.3]);"
    order_qt_old_sql "SELECT array_popfront(['a', 'b', 'c']);"


    // nereids
    sql "set enable_nereids_planner=true;"
    sql "set enable_fallback_to_original_planner=false;"


    qt_nereid_sql "SELECT 'array_pushback-pushfront'"
    order_qt_nereid_sql "SELECT array_pushback(Null, 1);"
    order_qt_nereid_sql "SELECT array_pushback([1], 1);"
    order_qt_nereid_sql "SELECT array_pushback([Null], 1);"
    order_qt_nereid_sql "SELECT array_pushback([0.5, 0.7], 1);"
    order_qt_nereid_sql "SELECT array_pushback([1], -1);"
    order_qt_nereid_sql "SELECT array_pushback(['a', 'b'], 'cd');"
    order_qt_nereid_sql "SELECT array_pushback([], 1);"
    order_qt_nereid_sql "SELECT array_pushback([], -1);"

    order_qt_nereid_sql "SELECT array_pushfront(Null, 1);"
    order_qt_nereid_sql "SELECT array_pushfront([1], 1);"
    order_qt_nereid_sql "SELECT array_pushfront([Null], 1);"
    order_qt_nereid_sql "SELECT array_pushfront([0.5, 0.7], 1);"
    order_qt_nereid_sql "SELECT array_pushfront([1], -1);"
    order_qt_nereid_sql "SELECT array_pushfront(['a', 'b'], 'cd');"
    order_qt_nereid_sql "SELECT array_pushfront([], 1);"
    order_qt_nereid_sql "SELECT array_pushfront([], -1);"

    qt_nereid_sql "SELECT 'array_popback-popfront'"
    order_qt_nereid_sql "SELECT array_popback(Null);"
    order_qt_nereid_sql "SELECT array_popback([]);"
    order_qt_nereid_sql "SELECT array_popback([1]);"
    order_qt_nereid_sql "SELECT array_popback([1, 2, 3]);"
    order_qt_nereid_sql "SELECT array_popback([0.1, 0.2, 0.3]);"
    order_qt_nereid_sql "SELECT array_popback(['a', 'b', 'c']);"

    order_qt_nereid_sql "SELECT array_popfront(Null);"
    order_qt_nereid_sql "SELECT array_popfront([]);"
    order_qt_nereid_sql "SELECT array_popfront([1]);"
    order_qt_nereid_sql "SELECT array_popfront([1, 2, 3]);"
    order_qt_nereid_sql "SELECT array_popfront([0.1, 0.2, 0.3]);"
    order_qt_nereid_sql "SELECT array_popfront(['a', 'b', 'c']);"

    sql "DROP TABLE IF EXISTS test_array_push_extended_tbl"
    sql """
        CREATE TABLE IF NOT EXISTS test_array_push_extended_tbl (
            k INT NOT NULL,
            arr_int ARRAY<INT> NULL,
            arr_bool ARRAY<BOOLEAN> NULL,
            arr_nested ARRAY<ARRAY<INT>> NULL,
            arr_dec ARRAY<DECIMALV3(9,3)> NULL,
            arr_dt ARRAY<DATETIMEV2(3)> NULL,
            arr_str ARRAY<VARCHAR(20)> NULL
        )
        ENGINE=OLAP
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "storage_format" = "V2"
        )
    """
    sql """
        INSERT INTO test_array_push_extended_tbl VALUES
        (1, [10,20,30,40], [true,false,true], [[1,2],[3]], [1.125,2.250], ['2024-01-02 03:04:05.006','2024-02-03 04:05:06.007'], ['aa','bb']),
        (2, [7], [false], [[],[4,5]], [null,3.500], [null], ['cc',null]),
        (3, [], [], [], [], [], []),
        (4, [1,null,3], [null,true], [[null,8]], [4.000,null], ['2024-03-04 05:06:07.008'], [null]),
        (5, null, null, null, null, null, null)
    """

    order_qt_sql_const_null_pushfront """
        select number, array_pushfront(cast(null as array<int>), number)
        from numbers('number'='16') order by number
    """

    order_qt_sql_order """
        select k,
               array_pushback(arr_int, 100) as pushed_back,
               array_pushfront(arr_int, -100) as pushed_front
        from test_array_push_extended_tbl order by k
    """

    order_qt_sql_mixed_const """
        select 'const_right' as scenario, k, array_pushfront(arr_int, 888) as val
        from test_array_push_extended_tbl
        union all
        select 'const_array' as scenario, k, array_pushback(cast([11,22,33] as array<int>), k) as val
        from test_array_push_extended_tbl
        order by scenario, k
    """

    order_qt_sql_nested_array_element """
        select k,
               array_pushback(arr_nested, [99,100]) as pushed_back,
               array_pushfront(arr_nested, [-1]) as pushed_front
        from test_array_push_extended_tbl order by k
    """

    order_qt_sql_bool_array """
        select k,
               array_pushback(arr_bool, true) as pushed_back,
               array_pushfront(arr_bool, false) as pushed_front
        from test_array_push_extended_tbl order by k
    """

    order_qt_sql_null_elements """
        select k,
               array_pushback(arr_int, null) as int_back,
               array_pushfront(arr_bool, null) as bool_front,
               array_pushback(arr_dec, null) as dec_back,
               array_pushfront(arr_str, null) as str_front
        from test_array_push_extended_tbl order by k
    """

    order_qt_sql_empty_single """
        select array_pushfront(cast([] as array<int>), null) as empty_front,
               array_pushback(cast([5] as array<int>), null) as single_back,
               array_pushfront(cast([] as array<varchar(10)>), '') as empty_str_front
    """

    order_qt_sql_alias """
        select array_append([10,20,30], 40) as const_right,
               array_append([10,20,30], null) as null_right,
               array_append([[1,2],[3]], [9]) as nested_right
    """
}
