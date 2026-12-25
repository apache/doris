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

suite("test_agg_state_union_nullable") {
    sql "set enable_agg_state=true"

    for (def phase : [1, 2]) {
        def hint = "/*+ SET_VAR(agg_phase=${phase}, parallel_pipeline_task_num=2, enable_sql_cache=false) */"
        // A global UNION with no input rows follows the nested aggregate's empty-set semantics.
        "order_qt_empty_${phase}"("""
            select ${hint} sum(number), sum_union(sum_state(number)) is null,
                   sum_finalize(sum_union(sum_state(number))),
                   avg_union(avg_state(number)) is null, min_union(min_state(number)) is null,
                   max_union(max_state(number)) is null, any_value_union(any_value_state(number)) is null,
                   group_concat_union(group_concat_state(cast(number as string))) is null,
                   count_union(count_state(number)) is null, count_finalize(count_union(count_state(number)))
            from numbers("number"="3") where number * number = 5
        """)
        // A true zero and cancellation both produce non-NULL states.
        "order_qt_zero_${phase}"("""
            select ${hint} sum_union(sum_state(number * 0)) is null,
                   sum_finalize(sum_union(sum_state(number * 0))),
                   sum_union(sum_state(number - 1)) is null,
                   sum_finalize(sum_union(sum_state(number - 1)))
            from numbers("number"="3")
        """)
        // The group has one input row but its state is SQL NULL.
        "order_qt_null_state_${phase}"("""
            select ${hint} k, count(*), count(s), sum_union(s) is null, sum_finalize(sum_union(s))
            from (
                select 1 k, sum_combine(number) s
                from numbers("number"="3") where number * number = 5
            ) t group by k
        """)
        // A SQL NULL state and SUM_STATE(NULL) have different representations.
        // Both must be ignored, including when every value in a group is missing.
        "order_qt_grouped_${phase}"("""
            select ${hint} k, sum(v),
                   sum_union(sum_state(v)) is null, sum_finalize(sum_union(sum_state(v))),
                   sum_union(s) is null, sum_finalize(sum_union(s)),
                   sum_union(m) is null, sum_finalize(sum_union(m)),
                   count_union(c) is null, count_finalize(count_union(c))
            from (
                select number div 2 k, if(number < 3, null, number - 3) v,
                       if(number < 3, null, sum_state(number - 3)) s,
                       if(number = 0, null, sum_state(if(number < 3, null, number - 3))) m,
                       if(number < 3, null, count_state(number)) c
                from numbers("number"="6")
            ) t group by k
        """)
    }
}
