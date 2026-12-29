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

suite("topn_lazy_nested_limit") {
    sql "drop table if exists topn_lazy_nested_limit"
    sql """
        create table topn_lazy_nested_limit (
            id int not null,
            s int not null,
            rank_value int not null,
            v varchar(32) null
        ) duplicate key(id)
        distributed by hash(id) buckets 1
        properties("replication_num" = "1", "light_schema_change" = "true")
    """
    sql """
        insert into topn_lazy_nested_limit
        select number + 7, ((number + 7) * 7) % 19, ((number + 7) * 13) % 29,
               if((number + 7) % 13 = 0, null, concat('l-', cast(number + 7 as string)))
        from numbers("number" = "40")
    """

    def nested = """
        select id, v, v as v_copy
        from (select * from topn_lazy_nested_limit order by s, id limit 17 offset 1) q
        order by rank_value, id limit 48
    """
    // Run the same SQL through both sort phases without reusing the first result.
    sql "set enable_sql_cache = false"
    // Only the inner TopN qualifies. Both rank_value and v can be read after it.
    sql "set topn_lazy_materialization_threshold = 47"
    sql "set sort_phase_num = 1"
    qt_gather_plan "explain shape plan ${nested}"
    qt_gather_result nested

    // The left branch fetches after the inner TopN. The right branch still fetches after its own TopN.
    def siblings = """
        * from (
            (${nested})
            union all
            (select id, v, v as v_copy from topn_lazy_nested_limit order by rank_value desc, id limit 10)
        ) u order by id
    """
    explain {
        sql "shape plan select ${siblings}"
        multiContains("PhysicalLazyMaterialize[", 2)
    }
    check_sqls_result_equal(
        "select /*+ SET_VAR(topn_lazy_materialization_threshold=0) */ ${siblings}",
        "select ${siblings}"
    )

    // Keep a real empty array, an unmatched row and a non-empty array after the offset.
    sql "drop table if exists topn_lazy_nested_right"
    sql """
        create table topn_lazy_nested_right (id int not null, arr array<int> not null)
        duplicate key(id) distributed by hash(id) buckets 1
        properties("replication_num" = "1", "light_schema_change" = "true")
    """
    sql "insert into topn_lazy_nested_right values (8, []), (10, [1])"
    def joined = """
        select l.id, r.arr from topn_lazy_nested_limit l
        left join topn_lazy_nested_right r on l.id = r.id
        order by l.id limit 17 offset 1
    """
    check_sqls_result_equal(
        "select /*+ SET_VAR(topn_lazy_materialization_threshold=0) */ * from (${joined}) q order by id desc limit 48",
        "select /*+ SET_VAR(topn_lazy_materialization_threshold=47) */ * from (${joined}) q order by id desc limit 48"
    )

    // The final limit qualifies even though the local stage keeps 18 rows.
    sql "set topn_lazy_materialization_threshold = 17"
    sql "set sort_phase_num = 2"
    qt_merge_plan "explain shape plan ${nested}"
    qt_merge_result nested

    // Select l.s to avoid a projection that blocks TopN pushdown through the join.
    // The pushed-down TopN fetches s for ids 7, 8, 9. Only keys 11 and 18 match on the right.
    def joinByFetchedKey = """
        l.id, l.s, r.id from topn_lazy_nested_limit l
        left join topn_lazy_nested_limit r on l.s = r.id
        order by l.id limit 3
    """
    explain {
        sql "shape plan select ${joinByFetchedKey}"
        contains "PhysicalLazyMaterialize[materializedSlots:(l.id) lazySlots:(l.s)]"
    }
    check_sqls_result_equal(
        "select /*+ SET_VAR(topn_lazy_materialization_threshold=0) */ ${joinByFetchedKey}",
        "select ${joinByFetchedKey}"
    )

    sql "set enable_topn_expr_pullup = true"
    def withExpr = """
        select id, v_upper, v_upper as v_copy
        from (select id, rank_value, upper(v) as v_upper
              from topn_lazy_nested_limit order by s, id limit 17 offset 1) q
        order by rank_value, id limit 48
    """
    qt_expr_plan "explain shape plan ${withExpr}"
    qt_expr_result withExpr
}
