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

suite("test_condition_cache_null_literal") {
    sql "set enable_sql_cache = false"
    sql "set enable_condition_cache = true"
    sql "drop table if exists condition_cache_null_literal"
    sql """
        create table condition_cache_null_literal (id int not null, n int, flag boolean)
        unique key(id) distributed by hash(id) buckets 1
        properties ("replication_num" = "1")
    """
    sql """
        insert into condition_cache_null_literal values
        (1, null, true), (2, -1, false), (3, 0, null), (4, 1, true), (5, 2, false),
        (6, null, null), (7, 0, true), (8, 3, false), (9, -1, null)
    """

    // Warm the segment cache with a predicate that matches no rows.
    order_qt_warm """
        select id from condition_cache_null_literal where n = case
            when flag then cast(null as int)
            when not flag then if(flag, cast(9 as int), cast(null as int))
            else coalesce(case when flag is not null then cast(9 as int) end, cast(null as int))
        end
    """

    def matchZero = """
        select id from condition_cache_null_literal where n <=> case
            when flag then cast(0 as int)
            when not flag then if(flag, cast(9 as int), cast(0 as int))
            else coalesce(case when flag is not null then cast(9 as int) end, cast(0 as int))
        end
    """
    order_qt_cached matchZero
    sql "set enable_condition_cache = false"
    order_qt_uncached matchZero
}
