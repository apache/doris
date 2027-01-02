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
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII",
                   "disable_auto_compaction"="true")
    """
    // Row 3 matches only y. Row 4 splits the terms between x and s.
    sql """INSERT INTO test_multi_match_variant_path SELECT id, doc,
        parse_to_variant(IF(id = 3, '{"x":"alpha beta"}', '{"x":"other"}')), doc, body, IF(id = 1, 'any', body) FROM (
        SELECT 1 id, parse_to_variant('{"x":"alpha beta","y":"other"}') doc, 'other' body
        UNION ALL SELECT 2, parse_to_variant('{"x":"other","y":"other"}'), 'alpha beta'
        UNION ALL SELECT 3, parse_to_variant('{"x":"other","y":"alpha beta"}'), 'other'
        UNION ALL SELECT 4, parse_to_variant('{"x":"alpha","y":"other"}'), 'beta'
    ) src"""
    qt_single """SELECT id FROM test_multi_match_variant_path
                 WHERE multi_match(v['x'], 'any', 'alpha beta') ORDER BY id"""
    qt_folded_path_mode """SELECT id FROM test_multi_match_variant_path
                           WHERE multi_match(v['x'], concat('a', 'ny'), 'alpha beta') ORDER BY id"""
    qt_folded_string_mode """SELECT id FROM test_multi_match_variant_path
                             WHERE multi_match(s, concat('a', 'ny'), 'alpha beta') ORDER BY id"""
    qt_fixed_mode """SELECT id FROM test_multi_match_variant_path
                     WHERE raw_text = 'any' AND s = 'other'
                       AND multi_match(v['x'], s, raw_text, 'alpha beta') ORDER BY id"""
    qt_string_mode """SELECT id FROM test_multi_match_variant_path
                      WHERE raw_text = 'any' AND multi_match(s, raw_text, 'other') ORDER BY id"""
    qt_unfolded """SELECT /*+ SET_VAR(enable_fold_constant_by_be=false) */ id
                   FROM test_multi_match_variant_path WHERE multi_match(v['x'], 'any',
                       substring('alpha', cast(map_size(map('x', 1)) AS INT), 5)) ORDER BY id"""
    test {
        sql "EXPLAIN SELECT id FROM test_multi_match_variant_path WHERE multi_match(v['x'], 'any', s)"
        exception "multi_match requires a constant mode and query"
    }
    qt_any """SELECT id FROM test_multi_match_variant_path
              WHERE multi_match(v['x'], s, 'any', 'alpha beta') ORDER BY id"""
    qt_all """SELECT id FROM test_multi_match_variant_path
              WHERE multi_match(s, v['x'], 'all', 'alpha beta') ORDER BY id"""
    qt_path_phrase """SELECT id FROM test_multi_match_variant_path
                      WHERE multi_match(v['x'], s, 'phrase', 'alpha beta') ORDER BY id"""
    qt_paths """SELECT id FROM test_multi_match_variant_path
                WHERE multi_match(v['x'], v['y'], 'all', 'alpha beta') ORDER BY id"""
    qt_path_alias """SELECT id FROM (SELECT id, v['x'] AS x, s FROM test_multi_match_variant_path) p
                     WHERE multi_match(x, s, 'any', 'alpha beta') ORDER BY id"""
    // Rows 1 and 4 match only the path. Row 3 matches only the other root.
    qt_root_path """SELECT id FROM test_multi_match_variant_path
                    WHERE multi_match(values_only, v['x'], 'any', 'alpha beta') ORDER BY id"""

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

    // The second rowset has no x. Only s can contribute row 5.
    sql """INSERT INTO test_multi_match_variant_path (id, v, s)
           VALUES (5, parse_to_variant('{"y":"other"}'), 'alpha')"""
    qt_absent_path """SELECT id FROM test_multi_match_variant_path
                      WHERE multi_match(v['x'], s, 'any', 'alpha') ORDER BY id"""
    qt_absent_only """SELECT id FROM test_multi_match_variant_path
                      WHERE multi_match(v['x'], 'any', 'alpha') ORDER BY id"""
    qt_not_absent """SELECT id FROM test_multi_match_variant_path
                     WHERE NOT multi_match(v['missing'], 'any', 'alpha') ORDER BY id"""
}
