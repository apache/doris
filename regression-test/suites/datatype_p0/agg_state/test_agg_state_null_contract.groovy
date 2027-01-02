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

suite("test_agg_state_null_contract") {
    sql "set enable_agg_state=true"
    sql "drop table if exists state_null_invalid"
    for (def signature : ["count(int)", "sum0(int)", "ndv(int)", "array_agg(int)", "map_agg(int,int)"]) {
        test {
            sql """
                create table state_null_invalid (
                    k int, s agg_state<${signature}> generic null
                ) aggregate key(k) distributed by hash(k) buckets 1
                properties("replication_num"="1")
            """
            exception "requires NOT NULL"
        }
    }
    // A single sample contributes to the regression even when its slope is undefined.
    qt_states """
        select number, sum_state(v) is null, sum_finalize(sum_state(v)),
               count_state(v) is null, count_finalize(count_state(v)),
               array_agg_finalize(array_agg_state(v)), avg_weighted_state(v, w) is null,
               regr_slope_state(v, w) is null, regr_slope_finalize(regr_slope_state(v, w)),
               skew_state(v) is null, kurt_state(v) is null
        from (
            select number, if(number = 0, null, number - 1) v, if(number = 2, null, number) w
            from numbers("number" = "4")
        ) t order by number
    """
    qt_partials """
        select count(s), count(regr_slope_finalize(s)), regr_slope_merge(s)
        from (
            select regr_slope_state(v * 2, v) s
            from (select if(number = 0, null, number) v from numbers("number"="4")) t
        ) states
    """
    for (def dist : ["hash", "random"]) {
        def distribution = dist == "hash" ? "hash(k)" : "random"
        sql "drop table if exists state_contract_${dist}"
        sql """
            create table state_contract_${dist} (
                k int, c agg_state<count(int)> generic,
                s agg_state<sum(int)> generic null,
                u agg_state<sum(int not null)> generic null
            ) aggregate key(k) distributed by ${distribution} buckets 2
            properties("replication_num"="1", "disable_auto_compaction"="true")
        """
        "qt_columns_${dist}"("""
            select column_name, is_nullable from information_schema.columns
            where table_schema = database() and table_name = 'state_contract_${dist}'
            order by ordinal_position
        """)
        for (def batch in [1, 2]) {
            sql """
                insert into state_contract_${dist}
                select k, count_state(v), sum_state(v), null from (
                    select cast(number as int) k,
                           if(number = 0, null, cast(number - 1 as int)) v
                    from numbers("number"="3")
                ) t
            """
            "qt_read_${dist}_${batch}"("""
                select k, c is null, count_finalize(c), s is null, sum_finalize(s), u is null
                from state_contract_${dist} order by k
            """)
        }
        "qt_count_${dist}"("select count(c), count(s), count(*) from state_contract_${dist}")
        test {
            sql "insert into state_contract_${dist} values (3, null, null, null)"
            exception "Insert has filtered data in strict mode"
        }
    }

    test {
        sql "alter table state_contract_hash modify column c agg_state<count(int)> generic null"
        exception "requires NOT NULL"
    }
    // Outer joins can still produce SQL NULL for a NOT NULL column. UNION and MERGE
    // over the missing state must agree with the aggregate over an empty input.
    qt_missing """
        select count(r.c), count_finalize(count_union(r.c)), count_merge(r.c),
               sum_union(r.s) is null, sum_merge(r.s)
        from (select 99 as k) l left join state_contract_hash r on l.k = r.k
    """
    qt_empty """
        select count_finalize(count_combine(k)), sum_combine(k) is null, sum_finalize(sum_combine(k))
        from state_contract_hash where k = 99
    """
}
