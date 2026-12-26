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

suite("test_agg_state_nullable_input") {
    sql "set enable_agg_state = true"

    // k = 0 has a real zero, k = 1 has two values, and k = 2 has no match.
    def joined = """
        from numbers("number"="3") a
        left join (
            select number % 2 k, count_combine(number) c, sum_combine(number) s,
                   sum0_combine(number) z, min_combine(cast(number as string)) m,
                   sum_combine(if(number = 0, null, number)) n
            from numbers("number"="4")
            where number <> 2
            group by number % 2
        ) b on a.number = b.k
    """
    for (def phase : [1, 2]) {
        "order_qt_join_${phase}"("""
            select /*+ SET_VAR(agg_phase=${phase}) */ a.number,
                   count_merge(c), sum_merge(s), sum0_merge(z), min_merge(m), sum_merge(n),
                   count_union(c) is null, count_finalize(count_union(c)),
                   sum_union(s) is null, sum_union(n) is null, sum_finalize(sum_union(n))
            ${joined}
            group by a.number
        """)

        // Mix a missing state, an internally empty SUM state and present values.
        "qt_mixed_${phase}"("""
            select /*+ SET_VAR(agg_phase=${phase}) */
                   count_merge(c), sum_merge(s), sum0_merge(z), min_merge(m), sum_merge(n),
                   count_finalize(count_union(c)), sum_finalize(sum_union(s)),
                   min_finalize(min_union(m)), sum_finalize(sum_union(n))
            ${joined}
        """)
    }

    // A scalar aggregate with rows, all of which have missing states.
    qt_missing """
        select count_merge(c), count_union(c) is null, count_finalize(count_union(c)),
               sum_merge(s), sum0_merge(z), min_merge(m)
        from (
            select if(number < 4, null, count_state(number)) c,
                   if(number < 4, null, sum_state(number)) s,
                   if(number < 4, null, sum0_state(number)) z,
                   if(number < 4, null, min_state(cast(number as string))) m
            from numbers("number"="4")
        ) t
    """

    // A valid state can travel in a nullable slot without any actual NULL rows.
    qt_nested """
        select sum_merge(nullable(s)), count_merge(nullable(c))
        from (
            select number % 2 k,
                   sum_union(if(number = 1, null, sum_state(number))) s,
                   count_union(if(number = 1, null, count_state(number))) c
            from numbers("number"="4")
            group by number % 2
        ) u
    """

    // ARRAY_AGG keeps NULL elements inside present states. Only the missing state is skipped.
    qt_null_element """
        select array_sort(array_agg_merge(s)), array_sort(array_agg_finalize(array_agg_union(s)))
        from (
            select if(number = 0, null, array_agg_state(if(number = 1, null, number))) s
            from numbers("number"="4")
        ) t
    """
}
