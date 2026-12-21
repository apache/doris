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

suite("test_variant_sparse_stats_index_binding") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_condition_cache = false"
    // Inherited and field_pattern indexes both cover just the physical leaf.
    [
        ["inherited", "", 1, '"parser" = "unicode"'],
        ["template", "'a':INT,", 0, '"field_pattern" = "a"']
    ].each { tag, declaration, maxSubcolumns, indexProperties ->
        sql "DROP TABLE IF EXISTS test_variant_sparse_stats_index_binding"
        sql """
            CREATE TABLE test_variant_sparse_stats_index_binding (
                id INT,
                v VARIANT<${declaration} PROPERTIES(
                    "variant_max_subcolumns_count" = "${maxSubcolumns}",
                    "variant_max_sparse_column_statistics_size" = "1",
                    "variant_doc_hash_shard_count" = "1",
                    "variant_doc_materialization_min_rows" = "0",
                    "variant_enable_doc_mode" = "false",
                    "variant_enable_typed_paths_to_sparse" = "false"
                )>,
                body STRING,
                INDEX idx_v (v) USING INVERTED PROPERTIES (${indexProperties}),
                INDEX idx_body (body) USING INVERTED PROPERTIES ("parser" = "unicode")
            )
            DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "V2"
            )
        """
        sql "SET enable_inverted_index_query = true"
        if (tag == "inherited") {
            // Both rows have a, so it is materialized and inherits idx_v. Only b and c go to sparse.
            sql """
                INSERT INTO test_variant_sparse_stats_index_binding VALUES
                    (1, parse_to_variant('{"a":"apple","b":10}'), 'cherry'),
                    (2, parse_to_variant('{"a":"banana","c":20}'), 'apple')
            """
            qt_search """
                SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE SEARCH('v.a:apple') ORDER BY id
            """
            // The capped path needs reconstruction. Searching body alone would silently lose id 1.
            test {
                sql """SELECT id FROM test_variant_sparse_stats_index_binding
                       WHERE multi_match(CAST(v['a'] AS STRING), body, 'any', 'apple')"""
                exception "multi_match requires a usable inverted index for every field"
            }
            // The truncated statistics cannot prove that an unlisted field is absent.
            test {
                sql """SELECT id FROM test_variant_sparse_stats_index_binding
                       WHERE multi_match(CAST(v['missing'] AS STRING), body, 'any', 'apple')"""
                exception "multi_match requires a usable inverted index for every field"
            }
            // No field iterator survives the cast, but a NULL query still matches nothing.
            qt_multi_match_null_no_iterator """
                SELECT COUNT(*) FROM test_variant_sparse_stats_index_binding
                WHERE multi_match(CAST(v['a'] AS STRING), 'any', NULL)
            """
            test {
                sql """SELECT id FROM test_variant_sparse_stats_index_binding
                       WHERE multi_match(CAST(v['a'] AS STRING), 'invalid', NULL)"""
                exception "parameter query type incorrect for function multi_match"
            }
            qt_multi_match_null """
                SELECT COUNT(*) FROM test_variant_sparse_stats_index_binding
                WHERE multi_match(CAST(v['a'] AS STRING), body, 'any', NULL)
            """
            sql "TRUNCATE TABLE test_variant_sparse_stats_index_binding"

            // With complete statistics both indexed fields contribute to the union.
            sql """
                INSERT INTO test_variant_sparse_stats_index_binding VALUES
                    (1, parse_to_variant('{"a":"apple"}'), 'cherry'),
                    (2, parse_to_variant('{"a":"banana"}'), 'apple')
            """
            qt_multi_match_complete """
                SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE multi_match(CAST(v['a'] AS STRING), body, 'any', 'apple') ORDER BY id
            """
            qt_multi_match_absent """
                SELECT COUNT(*) FROM test_variant_sparse_stats_index_binding
                WHERE multi_match(CAST(v['missing'] AS STRING), 'any', 'apple')
            """
            qt_multi_match_absent_with_body """
                SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE multi_match(CAST(v['missing'] AS STRING), body, 'any', 'apple') ORDER BY id
            """
            // Only the new segment has an index for missing. The older one still contributes body.
            sql """
                INSERT INTO test_variant_sparse_stats_index_binding VALUES
                    (3, parse_to_variant('{"missing":"apple"}'), 'cherry')
            """
            qt_multi_match_mixed_segments """
                SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE multi_match(CAST(v['missing'] AS STRING), body, 'any', 'apple') ORDER BY id
            """
            sql "TRUNCATE TABLE test_variant_sparse_stats_index_binding"
        }

        // b fills the statistics. The physical a leaf is NULL in rows 3 and 4, but row 3
        // reconstructs a from a.child. SEARCH still needs the numeric type of the leaf.
        sql """
            INSERT INTO test_variant_sparse_stats_index_binding (id, v) VALUES
                (1, parse_to_variant('{"a":5,"b":10}')),
                (2, parse_to_variant('{"a":6}')),
                (3, parse_to_variant('{"a":{"child":30}}')),
                (4, parse_to_variant('{"c":40}'))
        """
        quickRunTest("${tag}_search_numeric", """
            SELECT id FROM test_variant_sparse_stats_index_binding
            WHERE SEARCH('v.a:5') ORDER BY id
        """)
        for (def enabled : [true, false]) {
            sql "SET enable_inverted_index_query = ${enabled}"
            quickRunTest("${tag}_index_${enabled}_is_null", """
                SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE v['a'] IS NULL ORDER BY id
            """)
            quickRunTest("${tag}_index_${enabled}_is_not_null", """
                SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE v['a'] IS NOT NULL ORDER BY id
            """)
        }

        if (tag == "template") {
            // The recorded child makes index type inference return VARIANT, but
            // the direct field_pattern index still contains only the scalar leaf.
            sql "TRUNCATE TABLE test_variant_sparse_stats_index_binding"
            sql """INSERT INTO test_variant_sparse_stats_index_binding (id, v) VALUES
                (1, parse_to_variant('{"a":5}')), (2, parse_to_variant('{"a":6}')),
                (3, parse_to_variant('{"a":{"child":30}}')), (4, parse_to_variant('{"c":40}'))"""
            sql "SET enable_inverted_index_query = true"
            qt_recorded_child_null """SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE v['a'] IS NULL ORDER BY id"""
            qt_recorded_child_not_null """SELECT id FROM test_variant_sparse_stats_index_binding
                WHERE v['a'] IS NOT NULL ORDER BY id"""
        }

        if (tag == "inherited") {
            // 8192 BIGINT values fill one 64 KiB page. The next eight rows have only
            // a.child, so the second page of a is all NULL even though the subtree is present.
            sql "TRUNCATE TABLE test_variant_sparse_stats_index_binding"
            sql """
                INSERT INTO test_variant_sparse_stats_index_binding (id, v)
                SELECT number, parse_to_variant(CASE
                    WHEN number = 0 THEN '{"a":10000000000,"b":10}'
                    WHEN number < 8192 THEN '{"a":10000000000}'
                    ELSE '{"a":{"child":30}}'
                END)
                FROM numbers("number" = "8200")
            """
            sql "SET enable_inverted_index_query = false"
            for (def enabled : [true, false]) {
                sql "SET enable_expr_zonemap_filter = ${enabled}"
                quickRunTest("zone_map_${enabled}", """
                    SELECT COUNT(*), MAX(id) FROM test_variant_sparse_stats_index_binding
                    WHERE v['a'] IS NOT NULL
                """)
            }
            sql "SET enable_expr_zonemap_filter = true"
        }
    }
}
