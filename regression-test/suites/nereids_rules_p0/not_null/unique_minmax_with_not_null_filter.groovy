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

suite("test_unique_minmax_with_not_null_filter") {
    def settings = ["enable_pushdown_minmax_on_unique", "disable_nereids_rules",
                    "keep_is_not_null_num_nulls_threshold"].collectEntries { name ->
        [(name): sql("show variables like '${name}'")[0][1]]
    }
    try {
        sql "drop table if exists test_unique_minmax_with_not_null_filter"
        sql """
            create table test_unique_minmax_with_not_null_filter (
                id int not null,
                val int null
            ) unique key(id)
            distributed by hash(id) buckets 1
            properties("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                       "enable_mow_light_delete"="false")
        """
        sql "insert into test_unique_minmax_with_not_null_filter values (1, 3), (2, null), (3, 9), (4, null)"
        sql "analyze table test_unique_minmax_with_not_null_filter with sync"
        sql "set disable_nereids_rules='REWRITE_SIMPLE_AGG_TO_CONSTANT'"
        sql "set keep_is_not_null_num_nulls_threshold=1"
        sql "set enable_pushdown_minmax_on_unique=true"

        def inferred = "select min(val), max(val) from test_unique_minmax_with_not_null_filter"
        def explicit = inferred + " where val is not null"
        def projected = """
            select min(x), max(x) from
            (select val as x from test_unique_minmax_with_not_null_filter where val is not null) t
        """
        [inferred, explicit, projected].each { query ->
            explain {
                sql query
                contains "pushAggOp=MINMAX"
                contains "__DORIS_DELETE_SIGN__"
                notContains "IS NOT NULL"
            }
        }
        order_qt_inferred inferred
        order_qt_explicit explicit
        order_qt_projected projected

        def otherColumn = "select min(val), max(id) from test_unique_minmax_with_not_null_filter " +
                "where val is not null"
        def extraPredicate = explicit + " and id > 1"
        [otherColumn, extraPredicate].each { query ->
            explain {
                sql query
                contains "pushAggOp=NONE"
            }
        }
        order_qt_other_column otherColumn
        order_qt_extra_predicate extraPredicate

        sql "set enable_pushdown_minmax_on_unique=false"
        explain {
            sql explicit
            contains "pushAggOp=NONE"
            contains "IS NOT NULL"
        }
        order_qt_scan_fallback explicit

        sql "set enable_pushdown_minmax_on_unique=true"
        sql "truncate table test_unique_minmax_with_not_null_filter"
        sql "insert into test_unique_minmax_with_not_null_filter values (1, null), (2, null)"
        order_qt_all_null explicit
        sql "truncate table test_unique_minmax_with_not_null_filter"
        order_qt_empty explicit
    } finally {
        settings.each { name, value -> sql "set ${name}='${value}'" }
    }
}
