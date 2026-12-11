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

// CREATE INDEX changes table metadata without building an index for historical rowsets.
// Verify the stored document kinds and extracted values so JSON-looking scalar strings
// cannot satisfy the historical subpath fixture.
suite("test_variant_search_historical_rowset_index", "p0,nonConcurrent") {
    // V1 INSERT parses JSON with the table's properties; parse_to_variant returns Variant(0),
    // which branch-4.2 cannot cast to the table's Variant(2048). V2 needs explicit JSON parsing.
    def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
    def shardCountProperty = variantV2Function ? "variant_doc_hash_shard_count" : "variant_sparse_hash_shard_count"
    // Cloud requires this flag and a non-tokenized index for metadata-only creation.
    // A tokenized index uses full schema change and rebuilds the historical rowsets.
    sql "SET enable_add_index_for_new_data = true"
    sql "SET debug_variant_enable_doc_mode = false"
    sql "SET debug_variant_doc_materialization_min_rows = 0"
    sql "SET group_commit = 'off_mode'"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "DROP TABLE IF EXISTS test_variant_search_historical_rowset_index"
    sql """
        CREATE TABLE test_variant_search_historical_rowset_index (
            id INT,
            title TEXT,
            v VARIANT<PROPERTIES(
                "variant_max_subcolumns_count"="1",
                "${shardCountProperty}"="3", "variant_enable_nested_group"="false"
            )>,
            INDEX idx_title(title) USING INVERTED
                PROPERTIES("parser"="unicode", "support_phrase"="true")
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES(
            "replication_num"="1",
            "inverted_index_storage_format"="V2",
            "disable_auto_compaction"="true"
        )
    """
    sql """INSERT INTO test_variant_search_historical_rowset_index VALUES
        (1, 'miss', ${variantV2Function}('{"missing":"hit","rare":"needle"}')),
        (2, 'hit', ${variantV2Function}('{}')),
        (3, 'miss', ${variantV2Function}('{"missing":"miss"}')),
        (4, 'hit', ${variantV2Function}('{"missing":"hit"}'))"""
    sql "SYNC"
    sql """CREATE INDEX idx_v ON test_variant_search_historical_rowset_index(v)
        USING INVERTED PROPERTIES("parser"="none")"""
    sql "SYNC"

    // V1 variant_type reports a field-type schema, while V2 reports the value kind.
    // Inspect the JSON value kind in both modes, preserving the object-versus-string guard.
    qt_historical_values """
        SELECT id, LOWER(JSON_TYPE(CAST(v AS JSON), '\$')), CAST(v['missing'] AS STRING)
        FROM test_variant_search_historical_rowset_index ORDER BY id
    """
    qt_historical_row_matches """
        SELECT id FROM test_variant_search_historical_rowset_index
        WHERE CAST(v['missing'] AS STRING) = 'hit' ORDER BY id
    """
    qt_historical_title """
        SELECT id FROM test_variant_search_historical_rowset_index
        WHERE SEARCH('title:hit') ORDER BY id
    """

    def checkUnavailable = {
        ["standard", "lucene"].each { mode ->
            def options = '{"mode":"' + mode + '","default_operator":"OR"}'
            [false, true].each { cache ->
                sql "SET enable_inverted_index_query_cache = ${cache}"
                // A failed evaluation must not leave a partial result in the cache.
                ["cold", "repeat"].each { round ->
                    ["v.missing:hit", "title:hit OR v.missing:hit",
                     "NOT v.missing:hit", "v.missing:h*"].each { dsl ->
                        test {
                            sql """SELECT id FROM test_variant_search_historical_rowset_index
                                WHERE SEARCH('${dsl}', '${options}') ORDER BY id"""
                            exception "SEARCH index unavailable for Variant field 'v.missing'"
                        }
                    }
                    ["v.missing:hit", "title:hit OR v.missing:hit"].each { dsl ->
                        test {
                            sql """SELECT id, score() AS s
                                FROM test_variant_search_historical_rowset_index
                                WHERE SEARCH('${dsl}', '${options}')
                                ORDER BY s DESC LIMIT 20"""
                            exception "SEARCH index unavailable for Variant field 'v.missing'"
                        }
                    }
                }
            }
        }
    }
    checkUnavailable()

    sql """INSERT INTO test_variant_search_historical_rowset_index VALUES
        (5, 'miss', ${variantV2Function}('{"missing":"hit","rare":"needle"}')),
        (6, 'miss', ${variantV2Function}('{"missing":"miss"}'))"""
    sql "SYNC"
    qt_mixed_values """
        SELECT id, LOWER(JSON_TYPE(CAST(v AS JSON), '\$')), CAST(v['missing'] AS STRING)
        FROM test_variant_search_historical_rowset_index ORDER BY id
    """
    qt_mixed_row_matches """
        SELECT id FROM test_variant_search_historical_rowset_index
        WHERE title = 'hit' OR CAST(v['missing'] AS STRING) = 'hit' ORDER BY id
    """
    checkUnavailable()

    ["standard", "lucene"].each { mode ->
        def options = '{"mode":"' + mode + '","default_operator":"OR"}'
        [false, true].each { cache ->
            sql "SET enable_inverted_index_query_cache = ${cache}"
            ["cold", "repeat"].each { round ->
                def prefix = "${mode}_${cache}_${round}"
                // Pruning the historical rowset leaves the newly written, executable index.
                quickTest("${prefix}_new_rows", """
                    SELECT id FROM test_variant_search_historical_rowset_index
                    WHERE id >= 5 AND SEARCH('v.missing:hit', '${options}') ORDER BY id
                """)
                quickTest("${prefix}_new_rows_scored", """
                    SELECT id FROM (
                        SELECT id, score() AS s
                        FROM test_variant_search_historical_rowset_index
                        WHERE id >= 5 AND SEARCH('v.missing:hit', '${options}')
                        ORDER BY s DESC LIMIT 20
                    ) scored ORDER BY id
                """)
                // An absent path remains a valid empty match, including in the old rowset.
                quickTest("${prefix}_absent", """
                    SELECT id FROM test_variant_search_historical_rowset_index
                    WHERE SEARCH('v.absent:hit', '${options}') ORDER BY id
                """)
                quickTest("${prefix}_not_absent", """
                    SELECT id FROM test_variant_search_historical_rowset_index
                    WHERE SEARCH('NOT v.absent:hit', '${options}') ORDER BY id
                """)
            }
        }
    }

    def checkSparse = { phase ->
        sql "SET describe_extend_variant_column=true"
        def fields = sql("DESC test_variant_search_historical_rowset_index").collect { it[0] }
        assertTrue(fields.contains("v.missing"), fields.toString())
        assertFalse(fields.contains("v.rare"), fields.toString())
        quickTest("${phase}_sparse_reference", """
            SELECT id FROM test_variant_search_historical_rowset_index
            WHERE CAST(v['rare'] AS STRING) = 'needle' ORDER BY id
        """)
        test {
            sql """SELECT id FROM test_variant_search_historical_rowset_index
                   WHERE SEARCH('v.rare:needle') ORDER BY id"""
            exception "SEARCH index unavailable for Variant field 'v.rare'"
        }
        sql "SET enable_match_without_inverted_index=true"
        for (def useIndex : [true, false]) {
            sql "SET enable_inverted_index_query=${useIndex}"
            quickTest("${phase}_sparse_match_${useIndex}", """
                SELECT id FROM test_variant_search_historical_rowset_index
                WHERE CAST(v['rare'] AS STRING) MATCH_ANY 'needle' ORDER BY id
            """)
        }
        sql "SET enable_inverted_index_query=true"
    }
    checkSparse("mixed")

    // Rewrite the unindexed historical rows and the indexed newer rows together.
    setBeConfigTemporary([enable_ordered_data_compaction: false,
                          enable_vertical_compaction: true,
                          enable_vertical_compact_variant_subcolumns: true]) {
        trigger_and_wait_compaction("test_variant_search_historical_rowset_index", "full")
    }
    sql "SET enable_inverted_index_query_cache = false"
    qt_compacted_variant_matches """
        SELECT id FROM test_variant_search_historical_rowset_index
        WHERE SEARCH('v.missing:hit') ORDER BY id
    """
    qt_compacted_variant_dsl_not """
        SELECT id FROM test_variant_search_historical_rowset_index
        WHERE SEARCH('NOT v.missing:hit') ORDER BY id
    """
    qt_compacted_variant_sql_not """
        SELECT id FROM test_variant_search_historical_rowset_index
        WHERE NOT SEARCH('v.missing:hit') ORDER BY id
    """
    checkSparse("compacted")
}
