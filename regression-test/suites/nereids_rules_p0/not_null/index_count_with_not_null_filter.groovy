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

suite("test_index_count_with_not_null_filter") {
    def settings = ["enable_count_on_index_pushdown", "keep_is_not_null_num_nulls_threshold"].collectEntries { name ->
        [(name): sql("show variables like '${name}'")[0][1]]
    }
    try {
        sql "drop table if exists test_index_count_with_not_null_filter"
        sql """
            create table test_index_count_with_not_null_filter (
                id int not null,
                val int null,
                other int null,
                index idx_val(val) using inverted,
                index idx_other(other) using inverted
            ) duplicate key(id)
            distributed by hash(id) buckets 1
            properties("replication_num"="1")
        """
        sql """insert into test_index_count_with_not_null_filter values
                (1, 1, 100), (2, null, 200), (3, 3, null), (4, 1000, 400), (5, null, null)"""
        sql "analyze table test_index_count_with_not_null_filter with sync"
        sql "set keep_is_not_null_num_nulls_threshold=1"
        sql "set enable_count_on_index_pushdown=true"

        def explicit = "select count(val) from test_index_count_with_not_null_filter where val is not null"
        def projected = """
            select count(x) from
            (select val as x from test_index_count_with_not_null_filter where val is not null) t
        """
        def mixed = "select count(val), count(other), count(*) " +
                "from test_index_count_with_not_null_filter where val is not null"
        def literals = (1..300).collect { 2 * it - 1 }.join(",")
        def wideIn = "select count(val) from test_index_count_with_not_null_filter where val in (${literals})"
        [explicit, projected, mixed, wideIn].each { query ->
            explain {
                sql query
                contains "pushAggOp=COUNT_ON_INDEX"
            }
        }
        order_qt_explicit explicit
        order_qt_projected projected
        order_qt_mixed mixed
        order_qt_wide_in wideIn

        def isNull = "select count(val), count(*) from test_index_count_with_not_null_filter where val is null"
        def disjunction = "select count(val), count(other) from test_index_count_with_not_null_filter " +
                "where val is not null or other is not null"
        [isNull, disjunction].each { query ->
            explain {
                sql query
                notContains "pushAggOp=COUNT_ON_INDEX"
            }
        }
        order_qt_is_null isNull
        order_qt_disjunction disjunction

        sql "set enable_count_on_index_pushdown=false"
        order_qt_explicit_scan explicit
        order_qt_mixed_scan mixed
        order_qt_wide_in_scan wideIn

        sql "set enable_count_on_index_pushdown=true"
        sql "truncate table test_index_count_with_not_null_filter"
        sql "insert into test_index_count_with_not_null_filter values (1, null, null), (2, null, null)"
        order_qt_all_null explicit
        sql "truncate table test_index_count_with_not_null_filter"
        order_qt_empty explicit
    } finally {
        settings.each { name, value -> sql "set ${name}='${value}'" }
    }
}
