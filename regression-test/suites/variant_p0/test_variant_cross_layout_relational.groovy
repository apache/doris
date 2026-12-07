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

suite("test_variant_cross_layout_relational", "p0,nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "SET group_commit = 'off_mode'"
        sql "SET debug_variant_enable_doc_mode = false"
        def rows = """(1, parse_to_variant('{"a":{"items":[10,null,20]},"g":"x","n":2,"payload":{"x":1}}')),
            (2, parse_to_variant('{"a":{"items":[]},"g":"y","n":3,"payload":"{\\\\"x\\\\":1}"}')),
            (3, parse_to_variant('{"g":"x","n":5}')),
            (4, parse_to_variant('{"a":{"items":[null]},"g":"x","n":7}'))"""
        for (def layout : ["sparse", "doc"]) {
            def tableName = "variant_relational_layout_${layout}"
            def properties = layout == "doc"
                    ? '"variant_enable_doc_mode"="true", "variant_doc_hash_shard_count"="3", "variant_doc_materialization_min_rows"="1000"'
                    : '"variant_max_subcolumns_count"="1"'
            sql "DROP TABLE IF EXISTS ${tableName}"
            sql """CREATE TABLE ${tableName} (id INT,
                v VARIANT<PROPERTIES(${properties}, "variant_enable_nested_group"="false")>)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES("replication_num"="1", "variant_escape_dots_in_keys"="false")"""
            sql "INSERT INTO ${tableName} VALUES ${rows}"

            qt_layout_array_lengths """SELECT id, json_length(v['a']['items']),
                v['payload']['x'] FROM ${tableName} ORDER BY id"""
            qt_layout_array_positions """SELECT id, pos, item FROM
                (SELECT id, CAST(v['a']['items'] AS ARRAY<INT>) AS items FROM ${tableName}) t
                LATERAL VIEW posexplode(items) p AS pos, item ORDER BY id, pos"""
        }
        qt_layout_join_group_topn """SELECT l.v['g'], COUNT(*),
            SUM(CAST(r.v['n'] AS INT))
            FROM variant_relational_layout_sparse l
            JOIN variant_relational_layout_doc r ON l.id = r.id AND l.v['g'] = r.v['g']
            GROUP BY l.v['g'] ORDER BY SUM(CAST(r.v['n'] AS INT)) DESC, l.v['g'] LIMIT 1"""
    }
}
