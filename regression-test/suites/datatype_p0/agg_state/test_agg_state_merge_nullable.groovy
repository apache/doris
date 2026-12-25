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

suite("test_agg_state_merge_nullable") {
    sql "set enable_agg_state=true"

    for (def phase : [1, 2]) {
        def hint = "/*+ SET_VAR(agg_phase=${phase}, parallel_pipeline_task_num=2, enable_sql_cache=false) */"
        // No input rows. STDDEV also exercises states without a presence flag.
        "order_qt_empty_${phase}"("""
            select ${hint} sum(number), sum_merge(sum_state(number)), avg_merge(avg_state(number)),
                   min_merge(min_state(number)), max_merge(max_state(number)),
                   any_value_merge(any_value_state(number)), stddev_merge(stddev_state(number)),
                   group_concat_merge(group_concat_state(cast(number as string))),
                   count_merge(count_state(number)), sum0_merge(sum0_state(number))
            from numbers("number"="3") where number * number = 5
        """)
        // Both global aggregates emit one SQL NULL state, so the outer group exists.
        "order_qt_null_state_${phase}"("""
            select ${hint} k, count(*), count(s), count(u), sum_merge(s), sum_merge(u), stddev_merge(d)
            from (
                select 1 k, sum_combine(number) s, sum_union(sum_state(number)) u, stddev_combine(number) d
                from numbers("number"="3") where number * number = 5
            ) t group by k
        """)
        // Real zero, including cancellation, must be distinct from missing input.
        "order_qt_zero_${phase}"("""
            select ${hint} sum_merge(sum_state(number * 0)), sum_merge(sum_state(number - 1)),
                   count_merge(count_state(number)), sum0_merge(sum0_state(number - 1))
            from numbers("number"="3")
        """)
        // Compare SQL NULL states, serialized NULL inputs and mixtures with valid values.
        "order_qt_grouped_${phase}"("""
            select ${hint} k, sum(v), sum_merge(sum_state(v)), sum_merge(s), sum_merge(m),
                   count_merge(c), sum0_merge(z)
            from (
                select number div 2 k, if(number < 3, null, number - 3) v,
                       if(number < 3, null, sum_state(number - 3)) s,
                       if(number = 0, null, sum_state(if(number < 3, null, number - 3))) m,
                       if(number < 3, null, count_state(number)) c,
                       if(number < 3, null, sum0_state(number - 3)) z
                from numbers("number"="6")
            ) t group by k
        """)
    }
}
