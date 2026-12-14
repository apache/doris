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

suite("regression_test_variant_hirachinal", "variant_type"){
    def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
    def set_be_config = { key, value ->
        String backend_id;
        def backendId_to_backendIP = [:]
        def backendId_to_backendHttpPort = [:]
        getBackendIpHttpPort(backendId_to_backendIP, backendId_to_backendHttpPort);

        backend_id = backendId_to_backendIP.keySet()[0]
        def (code, out, err) = update_be_config(backendId_to_backendIP.get(backend_id), backendId_to_backendHttpPort.get(backend_id), key, value)
        logger.info("update config: code=" + code + ", out=" + out + ", err=" + err)
    }
 
    def table_name = "var_rs"
    sql "DROP TABLE IF EXISTS ${table_name}"

    sql "set debug_variant_enable_doc_mode = false"
    sql """
            CREATE TABLE IF NOT EXISTS ${table_name} (
                k bigint,
                v variant<properties("variant_max_subcolumns_count" = "0")>
            )
            DUPLICATE KEY(`k`)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            properties("replication_num" = "1", "disable_auto_compaction" = "false");
        """
    sql """insert into ${table_name} values (-3, ${variantV2Function}('{"a":1,"b":1.5,"c":[1,2,3]}'))"""
    sql """insert into  ${table_name} select * from (select -2, ${variantV2Function}('{"a": 11245, "b" : [123, {"xx" : 1}], "c" : {"c" : 456, "d" : "null", "e" : 7.111}}') as json_str
            union all select -1, ${variantV2Function}('{"a": 1123}') as json_str union all select *, ${variantV2Function}('{"a" : 1234, "xxxx" : "kaana"}') as json_str from numbers("number" = "4096"))t order by 1 limit 4098 ;"""
    qt_sql "select k, sort_json_object_keys(cast(v as json)) from ${table_name} order by k limit 10"
    qt_sql "select cast(v['c'] as json) from ${table_name} where k = -3 or k = -2 order by k"
    qt_sql "select v['b'] from ${table_name} where k = -3 or k = -2"
    sql """insert into ${table_name} values (-3, ${variantV2Function}('{"c" : 12345}'))"""
    order_qt_sql1 "select cast(v['c'] as json) from var_rs where k = -3 or k = -2 or k = -4 or (k = 1 and v['c'] = 1024) order by k"
    order_qt_sql2 "select cast(v['c'] as json) from var_rs where k = -3 or k = -2 or k = 1 order by k, cast(v['c'] as text) limit 3"


    table_name = "var_rs2" 
    sql "DROP TABLE IF EXISTS ${table_name}"

    sql """
        CREATE TABLE IF NOT EXISTS ${table_name} (
            k bigint,
            v variant<properties("variant_max_subcolumns_count" = "2")>
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        properties("replication_num" = "1", "disable_auto_compaction" = "false");
    """

    sql """insert into ${table_name} values (1, ${variantV2Function}('{"a": 1, "b": 2, "c" : {"d" : 2}}')), (2, ${variantV2Function}('{"a": 3, "b": 4}'));"""
    sql """insert into ${table_name} values (3, ${variantV2Function}('{"c": {"d": 6}}'));"""

    qt_sql """select v['c'] from ${table_name} order by k;"""

    sql "DROP TABLE IF EXISTS ${table_name}"

    // typed paths to sparse is internal: only the session variable sets it
    sql "set debug_variant_enable_typed_paths_to_sparse = true"
    sql """
        CREATE TABLE IF NOT EXISTS ${table_name} (
            k bigint,
            v variant<'c.d' : decimal(10, 5), properties("variant_max_subcolumns_count" = "2")>
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        properties("replication_num" = "1", "disable_auto_compaction" = "false");
    """
    sql "set debug_variant_enable_typed_paths_to_sparse = false"

    sql """insert into ${table_name} values (1, ${variantV2Function}('{"a": 1, "b": 2, "c" : {"d" : 2}}')), (2, ${variantV2Function}('{"a": 3, "b": 4}'));"""
    sql """insert into ${table_name} values (3, ${variantV2Function}('{"c": {"d": 6}}'));"""
    sql """insert into ${table_name} values (4, NULL);"""
    sql """insert into ${table_name} values (5, ${variantV2Function}('{}'));"""

    qt_sql """select v['c'] from ${table_name} order by k;"""
    qt_sql """select v from ${table_name} order by k;"""

    sql "DROP TABLE IF EXISTS t"
    sql """create table t(a int, v variant, vn variant not null) PROPERTIES ("replication_allocation" = "tag.location.default: 1");"""
    sql """insert into t values(1, ${variantV2Function}('{}'), ${variantV2Function}('{}'));"""
    sql """insert into t values(2, ${variantV2Function}('{}'), ${variantV2Function}('{}'));"""
    sql """insert into t values(3, NULL, ${variantV2Function}('{"a" : 1, "b" : 2, "c" : 3, "d" : 4}'));"""
    qt_sql """select * from t order by a;"""
    qt_sql """select * from t where v is null;"""

    sql "DROP TABLE IF EXISTS ${table_name}"
    sql """
        CREATE TABLE ${table_name} (
            `k` bigint NULL,
            `v` variant<PROPERTIES ("variant_max_subcolumns_count" = "1")> NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(`k`) BUCKETS 1
        PROPERTIES (
        "replication_allocation" = "tag.location.default: 1"
        );
    """
    sql """insert into ${table_name} values (1, ${variantV2Function}('{"a": 1}')), (2, ${variantV2Function}('{"a" : 1, "profile" : {"name" : "John", "age" : 30}, "profile_id" : 123}'));"""
    sql """insert into ${table_name} values (3, ${variantV2Function}('{"a": 1}')), (4, ${variantV2Function}('{"a" : 1, "profile" : {"name" : "John", "age" : 30}, "profile2" : 123}')); """
    qt_sql """select v['profile'] from ${table_name} order by k;"""
}
