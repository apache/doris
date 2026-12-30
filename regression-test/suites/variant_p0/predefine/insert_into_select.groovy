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

suite("regression_test_variant_predefine_insert_into_select", "variant_type"){
    def variantV2Function = "parse_to_variant"
    def table_name = "insert_into_select"
    sql "DROP TABLE IF EXISTS ${table_name}_var"
    sql "DROP TABLE IF EXISTS ${table_name}_str"
    sql """
        CREATE TABLE IF NOT EXISTS ${table_name}_var (
            k bigint,
            v variant<'a' : int, 'b' : array<int>, 'c' : double>
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 3
        properties("replication_num" = "1");
    """
    sql """
        CREATE TABLE IF NOT EXISTS ${table_name}_str (
            k bigint,
            v string
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 3
        properties("replication_num" = "1");
    """

    sql """insert into ${table_name}_var values (1, ${variantV2Function}('{"a" : 1, "b" : [1], "c": 1.0}'))"""
    sql """insert into ${table_name}_var values (2, ${variantV2Function}('{"a" : 2, "b" : [1], "c": 2.0}'))"""
    sql """insert into ${table_name}_var values (3, ${variantV2Function}('{"a" : 3, "b" : [3], "c": 3.0}'))"""
    sql """insert into ${table_name}_var values (4, ${variantV2Function}('{"a" : 4, "b" : [4], "c": 4.0}'))"""
    sql """insert into ${table_name}_var values (5, ${variantV2Function}('{"a" : 5, "b" : [5], "c": 5.0}'))"""
    sql """insert into ${table_name}_var values (6, ${variantV2Function}('{"a" : 6, "b" : [6], "c": 6.0, "d" : [{"x" : 6}, {"y" : "6"}]}'))"""
    sql """insert into ${table_name}_var values (7, ${variantV2Function}('{"a" : 7, "b" : [7], "c": 7.0, "e" : [{"x" : 7}, {"y" : "7"}]}'))"""
    sql """insert into ${table_name}_var values (8, ${variantV2Function}('{"a" : 8, "b" : [8], "c": 8.0, "f" : [{"x" : 8}, {"y" : "8"}]}'))"""

    sql """insert into ${table_name}_str select * from ${table_name}_var"""
    sql """insert into ${table_name}_var select k, ${variantV2Function}(v) from ${table_name}_str"""
    sql """insert into ${table_name}_var select * from ${table_name}_var"""
    qt_sql """select v["a"], v["b"], v["c"], v['d'], v['e'], v['f'] from  ${table_name}_var order by k"""
    qt_sql "select v from  ${table_name}_str order by k"
    qt_sql """insert into ${table_name}_var select k, ${variantV2Function}(v) from ${table_name}_str"""
    qt_sql """insert into ${table_name}_var select * from ${table_name}_var"""
    qt_sql """select v["a"], v["b"], v["c"], v['d'], v['e'], v['f'] from  insert_into_select_var order by k limit 215"""

    // Keep empty arrays distinct from absent paths when copying a complete VARIANT.
    def src = "${table_name}_array_src"
    def dst = "${table_name}_array_dst"
    sql "DROP TABLE IF EXISTS ${src}"
    sql "DROP TABLE IF EXISTS ${dst}"
    sql """
        CREATE TABLE ${src} (k INT, v VARIANT<'a':ARRAY<INT>, 'x.b':ARRAY<INT>>)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql "CREATE TABLE ${dst} LIKE ${src}"
    sql """INSERT INTO ${src} VALUES (1, JSON_PARSE('{"a":[]}'))"""
    sql """INSERT INTO ${src} VALUES
           (2, JSON_PARSE('{}')),
           (3, JSON_PARSE('{"a":null}')),
           (4, JSON_PARSE('{"a":[null],"x":{"b":[]}}')),
           (5, JSON_PARSE('{"a":[1]}'))"""
    sql "INSERT INTO ${dst} SELECT * FROM ${src}"
    [src, dst].each { table ->
        qt_empty_array """SELECT k, CAST(v AS STRING), CAST(v['a'] AS STRING),
                                 CAST(v['x'] AS STRING) FROM ${table} ORDER BY k"""
    }

    // A dotted empty child must not displace a scalar that the values index still sees.
    sql "SET enable_sql_cache=false"
    sql "SET enable_query_cache=false"
    sql "SET enable_condition_cache=false"
    sql "SET enable_inverted_index_query_cache=false"
    for (int limit : [0, 64]) {
        def prefix = "${table_name}_prefix_${limit}"
        sql "DROP TABLE IF EXISTS ${prefix}"
        sql """CREATE TABLE ${prefix} (k INT,
               v VARIANT<'a.b':ARRAY<INT>, PROPERTIES("variant_max_subcolumns_count"="${limit}",
                         "variant_enable_doc_mode"="false",
                         "variant_doc_materialization_min_rows"="0",
                         "variant_enable_nested_group"="false")>,
               INDEX values_idx(v) USING INVERTED PROPERTIES("variant_index_scope"="values","parser"="english"))
               DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
               PROPERTIES("replication_num"="1","variant_escape_dots_in_keys"="false",
                          "inverted_index_storage_format"="SNII")"""
        sql """INSERT INTO ${prefix} VALUES
               (1, parse_to_variant('{"a":"sentinel","a.b":[]}')),
               (2, parse_to_variant('{"a.b":[]}')),
               (3, parse_to_variant('{"a":"sentinel","a.b":[7]}')),
               (4, parse_to_variant('{"a":"sentinel","a.b":[],"a.c":1}')),
               (5, parse_to_variant('{"a":"sentinel"}'))"""
        qt_prefix """SELECT k, CAST(v AS STRING), CAST(v['a'] AS STRING),
                            CAST(v['a']['b'] AS STRING) FROM ${prefix} ORDER BY k"""
        for (boolean indexed : [true, false]) {
            sql "SET enable_inverted_index_query=${indexed}"
            sql "SET enable_match_without_inverted_index=${!indexed}"
            qt_match_prefix "SELECT k FROM ${prefix} WHERE v MATCH_ANY 'sentinel' ORDER BY k"
        }
    }
}
