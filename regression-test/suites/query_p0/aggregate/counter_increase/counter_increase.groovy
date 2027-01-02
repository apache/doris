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

suite("counter_increase") {
    // Random distribution over several buckets, and rows out of time order: one series is spread
    // over many partial states whose times interleave.
    sql "drop table if exists counter_increase_samples"
    sql """
        create table counter_increase_samples (
            series varchar(20),
            ts     datetime(3),
            v      double null
        )
        duplicate key (series, ts)
        distributed by random buckets 4
        properties("replication_num" = "1")
    """
    sql "insert into counter_increase_samples values ('reset', '2026-01-01 00:03:00', 20), ('steady', '2026-01-01 00:00:00.001', 1)"
    sql "insert into counter_increase_samples values ('reset', '2026-01-01 00:01:00', 100), ('steady', '2026-01-01 00:00:00.003', 4)"
    sql "insert into counter_increase_samples values ('reset', '2026-01-01 00:04:00', 50), ('steady', '2026-01-01 00:00:00.002', 2)"
    sql "insert into counter_increase_samples values ('reset', '2026-01-01 00:02:00', 150), ('single', '2026-01-01 00:00:00', 7)"
    sql """
        insert into counter_increase_samples values
            ('duplicate', '2026-01-01 00:00:00', 100), ('duplicate', '2026-01-01 00:01:00', 90),
            ('duplicate', '2026-01-01 00:01:00', 150), ('duplicate', '2026-01-01 00:02:00', 20),
            ('gaps', '2026-01-01 00:00:00', 1), ('gaps', '2026-01-01 00:01:00', null),
            ('gaps', '2026-01-01 00:02:00', 'nan'), ('gaps', '2026-01-01 00:03:00', 5),
            ('null', '2026-01-01 00:00:00', null)
    """

    order_qt_group_by "select series, counter_increase(v, ts) from counter_increase_samples group by series"

    // The total over several counters: one state per series, then the sum.
    qt_total """
        select sum(increase) from (
            select counter_increase(v, ts) increase from counter_increase_samples group by series
        ) t
    """

    qt_empty "select counter_increase(v, ts) from counter_increase_samples where series = 'none'"

    order_qt_window """
        select ts, v, counter_increase(v, ts) over (
            order by ts rows between 1 preceding and current row) step,
            counter_increase(v, ts) over (order by ts) running
        from counter_increase_samples where series = 'reset'
    """

    order_qt_distinct """
        select series, counter_increase(distinct v, ts) from counter_increase_samples group by series
    """

    // The combinators for partial states, within a query.
    order_qt_state """
        select series, counter_increase_merge(state) from (
            select series, counter_increase_state(v, ts) state from counter_increase_samples
        ) t group by series
    """

    // States stored in a table: every state misses the samples between its own.
    sql "set enable_agg_state = true"
    sql "drop table if exists counter_increase_states"
    sql """
        create table counter_increase_states (
            series varchar(20),
            state  agg_state<counter_increase(double, datetime(3))> generic
        )
        aggregate key (series)
        distributed by hash(series) buckets 1
        properties("replication_num" = "1")
    """
    sql """
        insert into counter_increase_states
        select series, counter_increase_state(v, ts) from counter_increase_samples where minute(ts) in (1, 3)
    """
    sql """
        insert into counter_increase_states
        select series, counter_increase_state(v, ts) from counter_increase_samples where minute(ts) not in (1, 3)
    """
    order_qt_stored_state """
        select series, counter_increase_merge(state) from counter_increase_states group by series
    """

    // Integer values, and the other types of time.
    qt_time_types """
        select counter_increase(cast(v as bigint), ts),
               counter_increase(v, cast(ts as timestamptz(3))),
               counter_increase(v, cast(ts as timestamp_ns))
        from counter_increase_samples where series = 'reset'
    """
    qt_date """
        select counter_increase(v, d) from (
            select cast(1 as double) v, cast('2026-01-01' as date) d
            union all select 5, cast('2026-01-02' as date)
        ) t
    """

    test {
        sql "select counter_increase(series, ts) from counter_increase_samples"
        exception "The value argument of counter_increase must be numeric"
    }
    test {
        sql "select counter_increase(v, v) from counter_increase_samples"
        exception "The time argument of counter_increase must be DATE, DATETIME, TIMESTAMP_NS or TIMESTAMPTZ"
    }
}
