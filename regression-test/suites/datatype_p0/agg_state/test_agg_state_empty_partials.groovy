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
        // One local instance may see only NULL states. A real empty bitmap
        // must participate in the intersection.
        for (def withEmpty : [false, true]) {
            def other = withEmpty ? "bitmap_intersect_state(bitmap_empty())" : "NULL"
            "order_qt_bitmap_${phase}_${withEmpty}"("""
                select ${hint} count(*), count(s), bitmap_to_array(bitmap_intersect_merge(s)),
                       bitmap_to_array(bitmap_intersect_finalize(bitmap_intersect_union(s)))
                from (
                    select if(number = 1, bitmap_intersect_state(to_bitmap(7)),
                              if(number = 2, ${other}, NULL)) s
                    from numbers("number"="8") group by number
                ) t
            """)
        }
    }

    sql "drop table if exists agg_state_empty_partials"
    sql """
        create table agg_state_empty_partials (
            k int, s agg_state<sum(bigint not null)> generic,
            n agg_state<sum(bigint null)> generic,
            b agg_state<bitmap_intersect(bitmap not null)> generic
        ) aggregate key(k) distributed by hash(k) buckets 1
        properties("replication_num"="1", "disable_auto_compaction"="true")
    """
    def emptyStates = """
        select sum_combine(number) s, sum_combine(nullable(number)) n,
               bitmap_intersect_combine(bitmap_empty()) b
        from numbers("number"="3") where number * number = 5
    """
    // Empty SUM_COMBINE produces SQL NULL. GENERIC columns require a serialized state.
    test {
        sql "insert into agg_state_empty_partials select 1, s, n, b from (${emptyStates}) t"
        exception "null value for not null column"
    }

    // UNION skips NULL inputs and materializes a storable empty state. Mix these
    // with zero, cancellation and nonempty states in separate rowsets below.
    for (def key : [1, 2, 3, 4]) {
        sql """
            insert into agg_state_empty_partials
            select ${key}, sum_union(s), sum_union(n), bitmap_intersect_union(b)
            from (${emptyStates}) t
        """
    }
    sql """
        insert into agg_state_empty_partials
        select 2, sum_state(number), sum_state(nullable(number)),
               bitmap_intersect_state(non_nullable(to_bitmap(7))) from numbers("number"="1")
        union all select 3, sum_state(cast(5 as bigint)), sum_state(nullable(cast(5 as bigint))),
               bitmap_intersect_state(bitmap_empty())
        union all select 4, sum_state(cast(7 as bigint)), sum_state(cast(null as bigint)),
               bitmap_intersect_state(non_nullable(to_bitmap(7)))
    """
    sql """
        insert into agg_state_empty_partials
        select 3, sum_state(cast(-5 as bigint)), sum_state(nullable(cast(-5 as bigint))),
               bitmap_intersect_state(non_nullable(to_bitmap(7)))
    """
    def readStates = """
        select k, sum_merge(s), sum_finalize(sum_union(s)), sum_merge(n), sum_finalize(sum_union(n)),
               bitmap_to_array(bitmap_intersect_merge(b)),
               bitmap_to_array(bitmap_intersect_finalize(bitmap_intersect_union(b)))
        from agg_state_empty_partials group by k
    """
    order_qt_before readStates
    if (!isCloudMode()) {
        trigger_and_wait_compaction("agg_state_empty_partials", "full")
    }
    order_qt_after readStates
}
