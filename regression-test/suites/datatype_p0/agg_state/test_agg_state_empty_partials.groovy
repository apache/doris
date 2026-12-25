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

suite("test_agg_state_empty_partials") {
    sql "set enable_agg_state=true"

    for (def phase : [1, 2]) {
        def hint = "/*+ SET_VAR(agg_phase=${phase}, parallel_pipeline_task_num=2, enable_sql_cache=false) */"
        // An empty global aggregate emits one row, so the outer group is nonempty.
        "order_qt_group_${phase}"("""
            select ${hint} k, sum_merge(s), sum_finalize(sum_union(s)),
                   avg_merge(a), min_merge(mi), max_merge(ma), any_value_merge(v),
                   group_concat_merge(g), count_merge(c)
            from (
                select 1 k, sum_combine(number) s, avg_combine(number) a,
                       min_combine(number) mi, max_combine(number) ma, any_value_combine(number) v,
                       group_concat_combine(cast(number as string)) g, count_combine(number) c
                from numbers("number"="3") where number * number = 5
            ) t group by k
        """)
        "order_qt_empty_${phase}"("""
            select ${hint} sum(number), sum_finalize(sum_combine(number)),
                   sum_merge(sum_state(number)), sum_finalize(sum_union(sum_state(number))),
                   avg_finalize(avg_combine(number)),
                   min_finalize(min_combine(number)), max_finalize(max_combine(number)),
                   any_value_finalize(any_value_combine(number)),
                   group_concat_finalize(group_concat_combine(cast(number as string)))
            from numbers("number"="3") where number * number = 5
        """)
        // These aggregates skip NULL inputs themselves. Inspect the state before FINALIZE.
        "order_qt_empty_statistics_${phase}"("""
            select ${hint} regr_avgx_combine(number, number) is null,
                   regr_avgx_union(regr_avgx_state(number, number)) is null,
                   skew_union(skew_state(number)) is null, kurt_union(kurt_state(number)) is null,
                   regr_count_union(regr_count_state(number, number)) is null
            from numbers("number"="3") where number * number = 5
        """)
        // The first group has no valid sample. The second has one valid zero.
        "order_qt_grouped_statistics_${phase}"("""
            select ${hint} k, regr_avgx_combine(number, v) is null,
                   regr_avgx_union(regr_avgx_state(number, v)) is null,
                   regr_avgx_finalize(regr_avgx_combine(number, v)),
                   skew_combine(v) is null, skew_union(skew_state(v)) is null,
                   kurt_combine(v) is null, kurt_union(kurt_state(v)) is null,
                   regr_count_finalize(regr_count_combine(number, v))
            from (
                select number, number div 2 k, if(number < 3, null, number - 3) v
                from numbers("number"="4")
            ) t group by k
        """)
        // A single point has no slope, but merging the three points must recover y = 2x.
        "order_qt_single_point_${phase}"("""
            select ${hint} count(s), count(regr_slope_finalize(s)), regr_slope_merge(s),
                   regr_slope_finalize(regr_slope_union(s))
            from (
                select regr_slope_combine(number * 2, number) s
                from numbers("number"="3") group by number
            ) t
        """)
    }
}
