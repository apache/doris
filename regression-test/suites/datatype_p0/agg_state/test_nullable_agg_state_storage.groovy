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

suite("test_nullable_agg_state_storage") {
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_state_input"
    sql """
        create table nullable_state_input (k int, g int, v int)
        duplicate key(k, g) distributed by hash(k) buckets 1
        properties("replication_num"="1")
    """
    sql """
        insert into nullable_state_input values
            (1, 1, null), (1, 2, null), (2, 1, null), (2, 2, 7), (3, 1, 0), (4, 1, null)
    """

    sql "drop table if exists nullable_state_stored"
    sql """
        create table nullable_state_stored (
            k int,
            s agg_state<sum(int)> generic null,
            a agg_state<avg(int)> generic,
            c agg_state<count(int)> generic not null,
            n agg_state<sum(int)> generic not null
        ) aggregate key(k) distributed by hash(k) buckets 1
        properties("replication_num"="1", "disable_auto_compaction"="true")
    """
    qt_nullability """
        select column_name, is_nullable from information_schema.columns
        where table_schema = database() and table_name = 'nullable_state_stored'
        order by ordinal_position
    """
    // Each group produces a state. Equal keys are aggregated again during the load.
    sql """
        insert into nullable_state_stored
        select k, sum_combine(v), avg_union(avg_state(v)), count_combine(v), sum_state(ifnull(max(v), 0))
        from nullable_state_input group by k, g
    """
    String readStates = """
        select k, s is null, sum_finalize(s), a is null, avg_finalize(a),
               c is null, count_finalize(c), n is null, sum_finalize(n)
        from nullable_state_stored order by k
    """
    qt_loaded readStates

    // Key 4 receives both STATE and COMBINE results for NULL across rowsets.
    sql """
        insert into nullable_state_stored
        select k, sum_state(v), avg_state(v), count_state(v), sum_state(ifnull(v, 0))
        from nullable_state_input where k = 4
    """
    sql """
        insert into nullable_state_stored
        select k, sum_combine(v), avg_combine(v), count_combine(v), sum_state(ifnull(max(v), 0))
        from nullable_state_input group by k
    """
    sql "insert into nullable_state_stored values (5, null, null, count_state(cast(null as int)), sum_state(0))"
    qt_merged readStates
    trigger_and_wait_compaction("nullable_state_stored", "full")
    qt_compacted readStates
    qt_finalize "select sum_merge(s), avg_merge(a), sum_merge(n) from nullable_state_stored"

    test {
        sql """
            insert into nullable_state_stored
            select k, sum_combine(v), avg_combine(v), count_combine(v), sum_combine(v)
            from nullable_state_input where k = 1 group by k
        """
        exception "Insert has filtered data in strict mode"
    }

    test {
        sql "insert into nullable_state_stored values (6, null, null, count_state(1), sum_state(cast(null as int)))"
        exception "Insert has filtered data in strict mode"
    }

    // ARRAY and MAP retain NULL elements inside a present state.
    sql "drop table if exists nullable_state_complex"
    sql """
        create table nullable_state_complex (
            k int, a agg_state<array_agg(int)> generic, m agg_state<map_agg(int,int)> generic
        ) aggregate key(k) distributed by hash(k) buckets 1
        properties("replication_num"="1")
    """
    sql """
        insert into nullable_state_complex values
            (1, array_agg_state(0), map_agg_state(0, 0)),
            (2, array_agg_state(3), map_agg_state(1, 2)),
            (3, array_agg_state(cast(null as int)), map_agg_state(1, cast(null as int)))
    """
    qt_complex """
        select k, a is null, array_agg_finalize(a), m is null, map_agg_finalize(m)
        from nullable_state_complex order by k
    """
}
