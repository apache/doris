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

suite("agg_state_merge_stored_roll_up") {
    String db = context.config.getDbNameByFile(context.file)
    sql "set enable_agg_state = true"
    sql "set pre_materialized_view_rewrite_strategy = TRY_IN_RBO"
    sql "drop materialized view if exists stored_sum_union_mv"
    sql "drop table if exists stored_sum_rollup"
    sql """
        create table stored_sum_rollup (
            k int,
            chunk bigint,
            s agg_state<sum(bigint not null)> generic
        ) aggregate key(k, chunk)
        distributed by hash(k) buckets 1
        properties ("replication_num" = "1")
    """
    sql """
        insert into stored_sum_rollup
        select if(number = 0, 0, 1), number, sum_state(number)
        from numbers("number" = "4")
    """

    // A stored state keeps the scalar MERGE and grouped UNION in the rollup comparison.
    create_async_mv(db, "stored_sum_union_mv", """
        select k, sum_union(s) as u from stored_sum_rollup group by k
    """)
    String query = "select /*+ USE_MV(stored_sum_union_mv) */ sum_merge(s) from stored_sum_rollup"
    mv_rewrite_success(query, "stored_sum_union_mv")
    order_qt_all query
    mv_rewrite_success("${query} where k = 0", "stored_sum_union_mv")
    order_qt_zero "${query} where k = 0"
    mv_rewrite_success("${query} where k * k = 2", "stored_sum_union_mv")
    order_qt_empty "${query} where k * k = 2"
}
