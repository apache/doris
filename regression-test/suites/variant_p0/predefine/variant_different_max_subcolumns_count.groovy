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

suite("variant_different_max_subcolumns_count", "p0") {
    
    
    def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
    def table_name = "variant_different_max_subcolumns_count"
    sql """ set debug_variant_enable_doc_mode = false """
    sql """ set debug_variant_enable_typed_paths_to_sparse = false """
    sql "DROP TABLE IF EXISTS ${table_name}"
    sql """ 
        CREATE TABLE IF NOT EXISTS ${table_name} (
            k bigint,
            v variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "0")>,
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        properties("replication_num" = "1", "disable_auto_compaction" = "true");
    """

    sql """INSERT INTO ${table_name} values(1, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}')), (2, ${variantV2Function}('{"c": 2.2}'))"""
    sql """INSERT INTO ${table_name} values(3, ${variantV2Function}('{"a": "3", "b": "world", "c": 3.3}'))"""
    sql """INSERT INTO ${table_name} values(4, ${variantV2Function}('{"b": "world", "c": 4.4}'))"""
    sql """INSERT INTO ${table_name} values(5, ${variantV2Function}('{"a": "5", "c": 5.5}'))"""

    qt_sql "select v['a'], v['b'], v['c'], * from ${table_name} order by k"
    trigger_and_wait_compaction(table_name, "full", 1800)
    qt_sql "select v['a'], v['b'], v['c'], * from ${table_name} order by k"

    sql "DROP TABLE IF EXISTS ${table_name}"
    // keep v2 with materialized typed subcolumns (false) and add v4 under true so compaction compares both layouts
    sql "set debug_variant_enable_typed_paths_to_sparse = false"
    sql """
        CREATE TABLE IF NOT EXISTS ${table_name} (
            k bigint,
            v variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "0")>,
            v2 variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "1")>,
            v3 variant
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        properties("replication_num" = "1", "disable_auto_compaction" = "true");
    """
    sql "set debug_variant_enable_typed_paths_to_sparse = true"
    sql """ALTER TABLE ${table_name} ADD COLUMN v4 variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "1")>"""
    waitForSchemaChangeDone {
        sql """SHOW ALTER TABLE COLUMN WHERE TableName = '${table_name}' ORDER BY CreateTime DESC LIMIT 1"""
        time 600
    }
    sql "set debug_variant_enable_typed_paths_to_sparse = false"

    sql """INSERT INTO ${table_name} values(1, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'))"""
    sql """INSERT INTO ${table_name} values(2, ${variantV2Function}('{"c": 2.2}'), ${variantV2Function}('{"c": 2.2}'), ${variantV2Function}('{"c": 2.2}'), ${variantV2Function}('{"c": 2.2}'))"""
    sql """INSERT INTO ${table_name} values(3, ${variantV2Function}('{"a": "3", "b": "world", "c": 3.3}'), ${variantV2Function}('{"a": "3", "b": "world", "c": 3.3}'), ${variantV2Function}('{"a": "3", "b": "world", "c": 3.3}'), ${variantV2Function}('{"a": "3", "b": "world", "c": 3.3}'))"""
    sql """INSERT INTO ${table_name} values(4, ${variantV2Function}('{"b": "world", "c": 4.4}'), ${variantV2Function}('{"b": "world", "c": 4.4}'), ${variantV2Function}('{"b": "world", "c": 4.4}'), ${variantV2Function}('{"b": "world", "c": 4.4}'))"""
    sql """INSERT INTO ${table_name} values(5, ${variantV2Function}('{"a": "5", "c": 5.5}'), ${variantV2Function}('{"a": "5", "c": 5.5}'), ${variantV2Function}('{"a": "5", "c": 5.5}'), ${variantV2Function}('{"a": "5", "c": 5.5}'))"""
    sql """INSERT INTO ${table_name} values(6, ${variantV2Function}('{"a" : "5", "b" : "world"}'), ${variantV2Function}('{"a" : "5", "b" : "world"}'), ${variantV2Function}('{"a" : "5", "b" : "world"}'), ${variantV2Function}('{"a" : "5", "b" : "world"}'))"""
    sql """INSERT INTO ${table_name} values(7, ${variantV2Function}('{"a" : "1"}'), ${variantV2Function}('{"a" : "1"}'), ${variantV2Function}('{"a" : "1"}'), ${variantV2Function}('{"a" : "1"}'))"""
    sql """INSERT INTO ${table_name} values(8, ${variantV2Function}('{"b" : "1"}'), ${variantV2Function}('{"b" : "1"}'), ${variantV2Function}('{"b" : "1"}'), ${variantV2Function}('{"b" : "1"}'))"""

    qt_sql "select v['a'], v['b'], v['c'], v2['a'], v2['b'], v2['c'], v3['a'], v3['b'], v3['c'], v4['a'], v4['b'], v4['c'], * from ${table_name} order by k"

    trigger_and_wait_compaction(table_name, "full", 1800)
    qt_sql "select v['a'], v['b'], v['c'], v2['a'], v2['b'], v2['c'], v3['a'], v3['b'], v3['c'], v4['a'], v4['b'], v4['c'], * from ${table_name} order by k"
    
    sql "DROP TABLE IF EXISTS ${table_name}"
    sql """
        CREATE TABLE IF NOT EXISTS ${table_name} (
            k bigint,
            v variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "0")>,
            v2 variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "1")>,
            v3 variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "3")>,
            v4 variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "5")>,
            v5 variant<'a' : int, 'b' : string, properties("variant_max_subcolumns_count" = "7")>
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        properties("replication_num" = "1", "disable_auto_compaction" = "true");
    """
    sql """INSERT INTO ${table_name} values(1, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'))"""
    sql """INSERT INTO ${table_name} values(2, ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'))"""
    sql """INSERT INTO ${table_name} values(3, ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'))"""
    sql """INSERT INTO ${table_name} values(1, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1}'))"""
    sql """INSERT INTO ${table_name} values(2, ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'), ${variantV2Function}('{"c": 2.2, "d": 2.2}'))"""
    sql """INSERT INTO ${table_name} values(3, ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"e": "3", "f": "world", "g": 3.3, "h": 3.3}'))"""

    qt_sql "select v['a'], v2['b'], v3['c'], v4['d'], v5['e'], v5['g'], * from ${table_name} order by k"

    trigger_and_wait_compaction(table_name, "full", 1800)
    qt_sql "select v['a'], v2['b'], v3['c'], v4['d'], v5['e'], v5['g'], * from ${table_name} order by k"

    sql """ INSERT INTO ${table_name} values(4, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'))"""
    sql """ INSERT INTO ${table_name} values(5, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'))"""
    sql """ INSERT INTO ${table_name} values(6, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'))"""
    sql """ INSERT INTO ${table_name} values(7, ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'), ${variantV2Function}('{"a": "1", "b": "hello", "c": 1.1, "d": 1.1, "e": "3", "f": "world", "g": 3.3, "h": 3.3}'))"""


    qt_sql "select v['a'], v2['b'], v3['c'], v4['d'], v5['e'], v5['g'], * from ${table_name} order by k"
    trigger_and_wait_compaction(table_name, "full", 1800)
    qt_sql "select v['a'], v2['b'], v3['c'], v4['d'], v5['e'], v5['g'], * from ${table_name} order by k"

}
