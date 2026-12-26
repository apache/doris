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

suite("test_agg_state_combine_nullable") {
    sql "set enable_agg_state=true"

    for (def phase : [1, 2]) {
        def hint = "/*+ SET_VAR(agg_phase=${phase}, parallel_pipeline_task_num=2, enable_sql_cache=false) */"
        // Check the state itself. FINALIZE alone cannot distinguish a NULL from an empty state.
        "order_qt_empty_${phase}"("""
            select ${hint} 1 as k, sum_combine(number) is null, sum_finalize(sum_combine(number)),
                   sum(number), avg_combine(number) is null, count_combine(number) is null,
                   count_finalize(count_combine(number))
            from numbers("number"="3") where number * number = 5
        """)
        "order_qt_all_null_${phase}"("""
            select ${hint} sum_combine(v) is null, sum_finalize(sum_combine(v)), sum(v),
                   avg_combine(v) is null, count_combine(v) is null, count_finalize(count_combine(v))
            from (select if(number < 3, null, number) v from numbers("number"="3")) t
        """)
        "order_qt_zero_${phase}"("""
            select ${hint} sum_combine(number * 0) is null, sum_finalize(sum_combine(number * 0)),
                   sum_combine(number - 1) is null, sum_finalize(sum_combine(number - 1))
            from numbers("number"="3")
        """)
        // The groups contain only NULLs, a zero plus NULL, cancelling values and a positive sum.
        "order_qt_grouped_${phase}"("""
            select ${hint} k, s is null, sum_finalize(s), expected, a is null, avg_finalize(a)
            from (
                select k, sum_combine(v) s, sum(v) expected, avg_combine(v) a
                from (
                    select number div 2 k,
                           case when number < 3 then null when number = 3 then 0
                                when number = 4 then -1 else number - 4 end v
                    from numbers("number"="8")
                ) t group by k
            ) states
        """)
    }
}
