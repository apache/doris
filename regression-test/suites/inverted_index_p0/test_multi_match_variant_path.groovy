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

suite("test_multi_match_variant_path") {
    sql "DROP TABLE IF EXISTS test_multi_match_variant_path"
    sql """
        CREATE TABLE test_multi_match_variant_path (
            id INT,
            v VARIANT<PROPERTIES("variant_max_subcolumns_count"="2048")>,
            values_only VARIANT<PROPERTIES("variant_max_subcolumns_count"="2048")>,
            sparse_v VARIANT<PROPERTIES("variant_max_subcolumns_count"="0")>,
            s STRING, raw_text STRING,
            INDEX vi(v) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english"),
            INDEX pi(v) USING INVERTED PROPERTIES("parser"="english"),
            INDEX vo(values_only) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english"),
            INDEX sp(sparse_v) USING INVERTED PROPERTIES("parser"="english"),
            INDEX si(s) USING INVERTED PROPERTIES("parser"="english")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII")
    """
    // Row 3 matches only y. Row 4 splits the terms between x and s.
    sql """INSERT INTO test_multi_match_variant_path SELECT id, doc, doc, doc, body, body FROM (
        SELECT 1 id, parse_to_variant('{"x":"alpha beta","y":"other"}') doc, 'other' body
        UNION ALL SELECT 2, parse_to_variant('{"x":"other","y":"other"}'), 'alpha beta'
        UNION ALL SELECT 3, parse_to_variant('{"x":"other","y":"alpha beta"}'), 'other'
        UNION ALL SELECT 4, parse_to_variant('{"x":"alpha","y":"other"}'), 'beta'
    ) src"""
    qt_single """SELECT id FROM test_multi_match_variant_path
                 WHERE multi_match(v['x'], 'any', 'alpha beta') ORDER BY id"""
    qt_any """SELECT id FROM test_multi_match_variant_path
              WHERE multi_match(v['x'], s, 'any', 'alpha beta') ORDER BY id"""
    qt_all """SELECT id FROM test_multi_match_variant_path
              WHERE multi_match(s, v['x'], 'all', 'alpha beta') ORDER BY id"""
    qt_paths """SELECT id FROM test_multi_match_variant_path
                WHERE multi_match(v['x'], v['y'], 'all', 'alpha beta') ORDER BY id"""
    qt_root_path """SELECT id FROM test_multi_match_variant_path
                    WHERE multi_match(v, v['x'], 'any', 'alpha beta') ORDER BY id"""

    // A values index cannot answer a path query. Neither side may be silently dropped.
    for (cols in ["values_only['x'], s", "s, values_only['x']", "v['x'], raw_text"]) {
        test {
            sql "SELECT id FROM test_multi_match_variant_path WHERE multi_match(${cols}, 'any', 'alpha beta')"
            exception "multi_match with VARIANT requires an inverted index on every search column"
        }
    }
    test {
        sql "SELECT id FROM test_multi_match_variant_path WHERE multi_match(sparse_v['x'], s, 'all', 'alpha beta')"
        exception "multi_match requires a materialized string path"
    }
}
