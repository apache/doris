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

suite("test_cte_match_filter_inline") {
    sql "SET enable_cte_materialize = true"
    sql "SET inline_cte_referenced_threshold = 1"
    sql "SET cte_inline_mode = -1"
    sql "DROP TABLE IF EXISTS cte_match_filter_inline_tbl"
    sql """
        CREATE TABLE cte_match_filter_inline_tbl (
            k1 INT,
            msg VARCHAR(100),
            INDEX idx_msg (msg) USING INVERTED PROPERTIES ("parser" = "english")
        ) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO cte_match_filter_inline_tbl VALUES (1, 'hello world'), (2, 'other text')"

    def directMatchQuery = """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
    """
    explain {
        sql "shape plan ${directMatchQuery}"
        multiContains("PhysicalCteProducer", 1)
        multiContains("PhysicalCteConsumer", 2)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
        contains("filter(c.__DORIS_CTE_MATCH_")
    }

    def transitiveMatchQuery = """
        WITH base AS (SELECT * FROM cte_match_filter_inline_tbl),
             c AS (SELECT k1, msg AS renamed_msg FROM base)
        SELECT k1 FROM c WHERE renamed_msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
        UNION ALL
        SELECT k1 FROM base WHERE k1 = 1
    """
    explain {
        sql "shape plan ${transitiveMatchQuery}"
        multiContains("PhysicalCteProducer", 2)
        // Two readers of c, plus the reader of base inside c and the final UNION ALL arm.
        multiContains("PhysicalCteConsumer", 4)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
        contains("filter(c.__DORIS_CTE_MATCH_")
    }

    sql "DROP TABLE IF EXISTS cte_match_filter_array_tbl"
    sql """
        CREATE TABLE cte_match_filter_array_tbl (
            id INT,
            tags ARRAY<STRING>,
            INDEX idx_tags (tags) USING INVERTED
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "inverted_index_storage_format" = "SNII")
    """
    sql "INSERT INTO cte_match_filter_array_tbl VALUES (1, ['pear']), (2, ['apple'])"

    sql "DROP TABLE IF EXISTS cte_match_filter_phrase_tbl"
    sql """
        CREATE TABLE cte_match_filter_phrase_tbl (
            id INT,
            msg VARCHAR(100),
            INDEX idx_msg (msg) USING INVERTED PROPERTIES ("parser" = "english", "support_phrase" = "true")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "inverted_index_storage_format" = "SNII")
    """
    sql "INSERT INTO cte_match_filter_phrase_tbl VALUES (5, 'quick brown fox')"

    def selectedPhraseQuery = """
        WITH c AS (SELECT id, msg FROM cte_match_filter_phrase_tbl)
        SELECT id, (msg MATCH_PHRASE 'quick fox brown ~2') AS hit
        FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2'
        UNION ALL SELECT id, FALSE FROM c
    """
    // A transposition matches with slop 2 on this index. A repeated row-wise search would miss it.
    def dependentPhrase = """
        WITH base AS (SELECT id, msg FROM cte_match_filter_phrase_tbl),
             c AS (
                 SELECT id, msg, (msg MATCH_PHRASE 'quick fox brown ~2') AS hit FROM base WHERE id > 0
             )
        SELECT 'positive', id, hit FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2'
        UNION ALL SELECT 'dependent', id, FALSE FROM c
        UNION ALL SELECT 'base', id, FALSE FROM base
    """
    def readerTopnPhrase = """
        WITH c AS (SELECT id, msg FROM cte_match_filter_phrase_tbl)
        SELECT q.id, (q.msg MATCH_PHRASE 'quick fox brown ~2') AS hit
        FROM (
            SELECT id, msg FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2' ORDER BY id LIMIT 1
        ) q
        UNION ALL SELECT id, FALSE FROM c
    """
    def groupedPhrase = """
        WITH c AS (SELECT id, msg FROM cte_match_filter_phrase_tbl)
        SELECT q.id, (q.msg MATCH_PHRASE 'quick fox brown ~2') AS hit
        FROM (
            SELECT id, msg FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2' GROUP BY id, msg
        ) q
        UNION ALL SELECT id, FALSE FROM c
    """
    def separateReaderPhrase = """
        WITH c AS (SELECT id, msg FROM cte_match_filter_phrase_tbl)
        SELECT 'selected', id, (msg MATCH_PHRASE 'quick fox brown ~2') FROM c
        UNION ALL SELECT 'filtered', id, TRUE FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2'
        UNION ALL SELECT 'unfiltered', id, FALSE FROM c
    """
    def analyzerPhrase = """
        WITH c AS (SELECT id, msg FROM cte_match_filter_phrase_tbl)
        SELECT 'positive', id FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2' USING ANALYZER 'english'
        UNION ALL SELECT 'negative', id FROM c
            WHERE NOT (msg MATCH_PHRASE 'quick fox brown ~2' USING ANALYZER 'ENGLISH')
        UNION ALL SELECT 'unfiltered', id FROM c
    """
    def producerTopnPhrase = """
        WITH c AS (
            SELECT id, msg FROM cte_match_filter_phrase_tbl ORDER BY ABS(id) DESC, id LIMIT 1
        )
        SELECT 'positive', id FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2'
        UNION ALL SELECT 'unfiltered', id FROM c
    """
    def oldFallback = sql("SELECT @@enable_match_without_inverted_index")[0][0]
    def oldIndexQuery = sql("SELECT @@enable_inverted_index_query")[0][0]
    try {
        sql "SET enable_inverted_index_query = true"
        // Require index results even when a row-wise evaluator could return the same rows.
        sql "SET enable_match_without_inverted_index = false"
        order_qt_direct_match directMatchQuery
        order_qt_transitive_index_match transitiveMatchQuery
        order_qt_filtered_dependency_match """
            WITH base AS (SELECT k1, msg FROM cte_match_filter_inline_tbl),
                 c AS (SELECT k1, msg FROM base WHERE k1 > 0)
            SELECT k1 FROM c WHERE msg MATCH_PHRASE 'hello world'
            UNION ALL SELECT k1 FROM c
            UNION ALL SELECT k1 FROM base
        """
        // Row 1 must still reach base, but the filter on c excludes it from both readers of c.
        order_qt_filtered_dependency_rows """
            WITH base AS (SELECT k1, msg FROM cte_match_filter_inline_tbl),
                 c AS (SELECT k1, msg AS renamed FROM base WHERE k1 > 1)
            SELECT 'matched' AS branch, k1 FROM c WHERE renamed MATCH_PHRASE 'hello world'
            UNION ALL SELECT 'dependent', k1 FROM c
            UNION ALL SELECT 'base', k1 FROM base
        """
        order_qt_selected_phrase_index_only selectedPhraseQuery
        order_qt_dependent_phrase_index_only dependentPhrase
        order_qt_reader_topn_phrase_index_only readerTopnPhrase
        order_qt_grouped_phrase_index_only groupedPhrase
        order_qt_separate_reader_phrase_index_only separateReaderPhrase
        order_qt_analyzer_phrase_index_only analyzerPhrase
        order_qt_producer_topn_phrase_index_only producerTopnPhrase
        order_qt_array_match """
            WITH c AS (SELECT id, tags FROM cte_match_filter_array_tbl)
            SELECT id FROM c WHERE tags MATCH_ANY 'pear'
            UNION ALL SELECT id FROM c
        """

        // The positional index accepts the transposition with slop 2. Both readers must use that result.
        sql "SET enable_match_without_inverted_index = true"
        order_qt_selected_phrase_with_fallback selectedPhraseQuery
        order_qt_dependent_phrase_with_fallback dependentPhrase
        order_qt_reader_topn_phrase_with_fallback readerTopnPhrase
        order_qt_grouped_phrase_with_fallback groupedPhrase
        order_qt_separate_reader_phrase_with_fallback separateReaderPhrase
        order_qt_analyzer_phrase_with_fallback analyzerPhrase
        order_qt_producer_topn_phrase_with_fallback producerTopnPhrase
        order_qt_complementary_phrase_match """
            WITH c AS (SELECT id, msg FROM cte_match_filter_phrase_tbl)
            SELECT 'negative' AS branch, id FROM c WHERE NOT (msg MATCH_PHRASE 'quick fox brown ~2')
            UNION ALL SELECT 'positive', id FROM c WHERE msg MATCH_PHRASE 'quick fox brown ~2'
            UNION ALL SELECT 'unfiltered', id FROM c
        """
    } finally {
        sql "SET enable_match_without_inverted_index = ${oldFallback}"
        sql "SET enable_inverted_index_query = ${oldIndexQuery}"
    }

    order_qt_renamed_match """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, msg AS renamed_msg FROM c) s
        WHERE renamed_msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
    """

    order_qt_transitive_match transitiveMatchQuery

    order_qt_union_all_duplicates """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 1
    """

    order_qt_match_on_other_scan """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE k1 = 1
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
        UNION ALL
        SELECT k1 FROM cte_match_filter_inline_tbl WHERE msg MATCH_PHRASE 'hello world'
    """

    order_qt_computed_operand """
        WITH c AS (
            SELECT k1, CONCAT(msg, ' suffix') AS derived_msg FROM cte_match_filter_inline_tbl
        )
        SELECT k1 FROM c WHERE derived_msg MATCH 'hello suffix' OR k1 = 1
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
    """

    order_qt_mixed_match_consumers """
        WITH c AS (
            SELECT k1, msg, CONCAT(msg, ' suffix') AS derived_msg FROM cte_match_filter_inline_tbl
        )
        SELECT k1 FROM c WHERE msg MATCH 'hello' OR k1 = 1
        UNION ALL SELECT k1 FROM c WHERE derived_msg MATCH 'hello suffix' OR k1 = 2
        UNION ALL SELECT k1 FROM c
    """

    def projectedAndComputedMatch = """
        WITH c AS (
            SELECT k1, msg, CONCAT(msg, ' suffix') AS derived_msg FROM cte_match_filter_inline_tbl
        )
        SELECT 'projected', k1 FROM c WHERE msg MATCH 'hello'
        UNION ALL SELECT 'computed', k1 FROM c WHERE derived_msg MATCH 'hello suffix' OR k1 = 2
        UNION ALL SELECT 'unfiltered', k1 FROM c
    """
    explain {
        sql "shape plan ${projectedAndComputedMatch}"
        contains("filter(c.__DORIS_CTE_MATCH_")
        contains("c.derived_msg MATCH_ANY")
    }
    order_qt_projected_and_computed_match projectedAndComputedMatch

    // TopN picks (2, 'other text'). Filtering before the limit would incorrectly admit row 1.
    def topnMatchQuery = """
        WITH c AS (
            SELECT k1, msg FROM cte_match_filter_inline_tbl ORDER BY ABS(k1) DESC, k1 LIMIT 1
        )
        SELECT k1 FROM c WHERE msg MATCH 'hello' OR k1 = -1
        UNION ALL SELECT k1 FROM c
    """
    explain {
        sql "shape plan ${topnMatchQuery}"
        contains("PhysicalCteProducer")
        contains("PhysicalTopN")
        // Count both the regular and the lazy-materializing OLAP scan.
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_match_above_topn topnMatchQuery
    order_qt_matching_text_above_topn """
        WITH c AS (
            SELECT k1, msg FROM cte_match_filter_inline_tbl ORDER BY ABS(k1) DESC, k1 LIMIT 1
        )
        SELECT k1 FROM c WHERE msg MATCH 'other' OR k1 = -1
        UNION ALL SELECT k1 FROM c
    """

    def projectedTopnQuery = """
        WITH c AS (
            SELECT k1, msg FROM cte_match_filter_inline_tbl ORDER BY ABS(k1) DESC, k1 LIMIT 1
        )
        SELECT 'hello' AS branch, k1 FROM c WHERE msg MATCH 'hello'
        UNION ALL SELECT 'other', k1 FROM c WHERE msg MATCH 'other'
        UNION ALL SELECT 'unfiltered', k1 FROM c
    """
    explain {
        sql "shape plan ${projectedTopnQuery}"
        multiContains("PhysicalCteProducer", 1)
        multiContains("PhysicalCteConsumer", 3)
        multiContains("filter(c.__DORIS_CTE_MATCH_", 2)
        contains("PhysicalTopN")
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_projected_match_above_topn projectedTopnQuery

    sql "DROP TABLE IF EXISTS cte_match_filter_sample_tbl"
    sql """
        CREATE TABLE cte_match_filter_sample_tbl (
            p INT,
            id INT,
            msg VARCHAR(100)
        ) DUPLICATE KEY(p, id)
        PARTITION BY LIST(p) (
            PARTITION p1 VALUES IN (1),
            PARTITION p2 VALUES IN (2)
        )
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO cte_match_filter_sample_tbl VALUES
        (1, 1, 'hello world'), (1, 2, 'other text'), (2, 3, 'hello world'), (2, 4, 'other text')
    """
    // Sampling must see both tablets' row counts to stop after the first one.
    waitRowCountReady(context.dbName, "cte_match_filter_sample_tbl", 4)
    def seededSampleQuery = """
        WITH c AS (
            SELECT p, id, msg FROM cte_match_filter_sample_tbl TABLESAMPLE(1 ROWS) REPEATABLE 0
        )
        SELECT COUNT(DISTINCT IF(branch IN (1, 2), branch, NULL)), COUNT(*)
        FROM (
            SELECT 0 AS branch, id FROM c WHERE msg MATCH 'hello' OR id = -1
            UNION ALL SELECT 1, id FROM c WHERE p = 1
            UNION ALL SELECT 2, id FROM c WHERE p = 2
            UNION ALL SELECT 3, id FROM c
        ) u
    """
    explain {
        sql "shape plan ${seededSampleQuery}"
        contains("PhysicalCteProducer")
        multiContains("PhysicalOlapScan[cte_match_filter_sample_tbl]", 1)
    }
    order_qt_seeded_sample seededSampleQuery

    // An unused producer must not change the materialization of its dependencies.
    explain {
        sql """
            shape plan
            WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl TABLESAMPLE(1 ROWS)),
                 unused AS (SELECT k1 FROM c WHERE msg MATCH 'hello')
            SELECT COUNT(*) FROM c l JOIN c r ON l.k1 = r.k1
        """
        contains("PhysicalCteProducer")
    }

    order_qt_reachable_producer """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl),
             used AS (SELECT k1 FROM c WHERE msg MATCH 'hello')
        SELECT k1 FROM used
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
    """

    order_qt_set_output_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, msg FROM c UNION ALL SELECT k1, msg FROM c) u
        WHERE u.msg MATCH 'hello' OR u.k1 = -1
    """

    order_qt_cast_alias_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, CAST(msg AS STRING) AS renamed_msg FROM c) s
        WHERE renamed_msg MATCH 'hello' OR k1 = -1
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
    """

    order_qt_join_condition_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT l.k1 FROM c l JOIN c r ON l.k1 = r.k1 AND l.msg MATCH 'hello'
    """

    def joinWhereMatch = """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT l.k1, r.k1 FROM c l JOIN c r ON 3 - l.k1 = r.k1
        WHERE l.msg MATCH 'hello'
    """
    explain {
        sql "shape plan ${joinWhereMatch}"
        multiContains("PhysicalCteProducer", 1)
        multiContains("PhysicalCteConsumer", 2)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
        contains("__DORIS_CTE_MATCH_")
    }
    order_qt_join_where_match joinWhereMatch

    order_qt_left_join_where_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT l.k1, r.k1 FROM c l LEFT JOIN c r ON l.k1 = r.k1 + 1
        WHERE l.msg MATCH 'hello'
    """

    sql "DROP TABLE IF EXISTS cte_match_filter_join_tbl"
    sql "CREATE TABLE cte_match_filter_join_tbl LIKE cte_match_filter_inline_tbl"
    sql "INSERT INTO cte_match_filter_join_tbl VALUES (1, 'hello world'), (2, 'world'), (3, 'nothing here')"

    // Applying MATCH to the left input or dropping it also returns (2, 3).
    order_qt_right_join_condition_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_join_tbl)
        SELECT l.k1, r.k1 FROM c l JOIN c r ON l.k1 + 1 = r.k1 AND r.msg MATCH 'world'
    """

    // The first row matches the text, the second satisfies the key condition, and the third satisfies neither.
    order_qt_nonpushable_join_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_join_tbl)
        SELECT l.k1, r.k1 FROM c l LEFT JOIN c r
        ON l.k1 = r.k1 AND (l.msg MATCH 'hello' OR l.k1 = 2)
    """

    // Row 2 matches ANY but not ALL. The second ANY consumer reuses the first Boolean.
    order_qt_distinct_match_outputs """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_join_tbl)
        SELECT 'any', k1 FROM c WHERE msg MATCH 'hello world'
        UNION ALL SELECT 'repeat', k1 FROM c WHERE msg MATCH 'hello world' AND k1 = 2
        UNION ALL SELECT 'all', k1 FROM c WHERE msg MATCH_ALL 'hello world'
        UNION ALL SELECT 'unfiltered', k1 FROM c
    """

    def windowMatchQuery = """
        WITH c AS (
            SELECT k1, msg, ROW_NUMBER() OVER (ORDER BY k1) AS rn FROM cte_match_filter_inline_tbl
        )
        SELECT k1, rn FROM c WHERE msg MATCH 'hello'
        UNION ALL SELECT k1, rn FROM c
    """
    explain {
        sql "shape plan ${windowMatchQuery}"
        contains("PhysicalCteProducer")
        multiContains("PhysicalWindow", 1)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_match_with_shared_window windowMatchQuery

    def guardedMatchQuery = """
        WITH b AS (SELECT k1, msg FROM cte_match_filter_inline_tbl),
             c AS (SELECT k1, msg, RAND() AS r FROM b)
        SELECT k1, COUNT(DISTINCT IF(branch IN (0, 1), r, NULL))
        FROM (
            SELECT 0 AS branch, k1, r FROM c WHERE msg MATCH 'hello'
            UNION ALL SELECT 1, k1, r FROM c
            UNION ALL SELECT 2, k1, CAST(0 AS DOUBLE) FROM b
        ) u
        GROUP BY k1
    """
    explain {
        sql "shape plan ${guardedMatchQuery}"
        multiContains("PhysicalCteProducer", 2)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_match_with_shared_nondeterministic_dependency guardedMatchQuery

    sql "INSERT INTO cte_match_filter_inline_tbl VALUES (3, NULL)"
    def sharedNullsAndVisibleSchema = """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT * FROM c WHERE NOT (msg MATCH 'hello')
        UNION ALL SELECT * FROM c WHERE msg IS NULL
        UNION ALL SELECT * FROM c WHERE msg MATCH 'hello' OR k1 = 3
        UNION ALL SELECT * FROM c WHERE msg MATCH 'hello'
    """
    explain {
        sql "shape plan ${sharedNullsAndVisibleSchema}"
        contains("__DORIS_CTE_MATCH_")
    }
    order_qt_shared_nulls_and_visible_schema sharedNullsAndVisibleSchema

    sql "DROP TABLE IF EXISTS cte_match_filter_keyword_tbl"
    sql """
        CREATE TABLE cte_match_filter_keyword_tbl (
            k1 INT,
            msg VARCHAR(100),
            INDEX idx_keyword (msg) USING INVERTED PROPERTIES ("parser" = "none")
        ) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO cte_match_filter_keyword_tbl VALUES (1, 'hello world'), (2, 'hello')"
    sql "SET enable_inverted_index_query = false"
    try {
        order_qt_keyword_direct_match """
            WITH c AS (SELECT k1, msg FROM cte_match_filter_keyword_tbl)
            SELECT k1 FROM c WHERE msg MATCH 'hello'
            UNION ALL SELECT k1 FROM c
        """
        order_qt_keyword_cast_keeps_consumer_analyzer """
            WITH c AS (SELECT k1, CAST(msg AS STRING) AS s FROM cte_match_filter_keyword_tbl)
            SELECT k1 FROM c WHERE s MATCH 'hello' OR k1 = -1
            UNION ALL SELECT k1 FROM c
        """
        order_qt_unindexed_cast_preserves_explicit_analyzer """
            WITH c AS (SELECT id, CAST(msg AS STRING) AS s FROM cte_match_filter_sample_tbl)
            SELECT id FROM c WHERE s MATCH 'hello' USING ANALYZER english OR id = -1
            UNION ALL SELECT id FROM c
        """
    } finally {
        sql "SET enable_inverted_index_query = true"
    }

    sql "SET enable_match_without_inverted_index = true"
    sql "DROP TABLE IF EXISTS cte_match_filter_prefix_tbl"
    sql """
        CREATE TABLE cte_match_filter_prefix_tbl (
            id INT,
            msg VARCHAR(100),
            INDEX idx_keyword (msg) USING INVERTED PROPERTIES ("parser" = "none", "ignore_above" = "5")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "inverted_index_storage_format" = "SNII")
    """
    sql "INSERT INTO cte_match_filter_prefix_tbl VALUES (1, 'hello world'), (2, 'help')"
    // The keyword index omits 'hello world', but both stored strings match the prefix.
    order_qt_nested_keyword_prefix_match """
        WITH c AS (SELECT id, msg FROM cte_match_filter_prefix_tbl)
        SELECT id FROM c WHERE msg MATCH_PHRASE_PREFIX 'hel' OR id = -1
        UNION ALL SELECT id FROM c
    """

    sql "DROP TABLE IF EXISTS cte_match_filter_no_phrase_tbl"
    sql """
        CREATE TABLE cte_match_filter_no_phrase_tbl (
            id INT,
            msg VARCHAR(100),
            INDEX idx_text (msg) USING INVERTED PROPERTIES ("parser" = "english", "support_phrase" = "false")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "inverted_index_storage_format" = "SNII")
    """
    sql "INSERT INTO cte_match_filter_no_phrase_tbl VALUES (1, 'hello world'), (2, 'help')"
    order_qt_nested_match_without_phrase_index_support """
        WITH c AS (SELECT id, msg FROM cte_match_filter_no_phrase_tbl)
        SELECT id FROM c WHERE msg MATCH_PHRASE 'hello world' OR id = -1
        UNION ALL SELECT id FROM c
    """

    sql "DROP TABLE IF EXISTS cte_match_filter_short_circuit_tbl"
    sql """
        CREATE TABLE cte_match_filter_short_circuit_tbl (
            id INT,
            msg VARCHAR(100)
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO cte_match_filter_short_circuit_tbl VALUES (2, 'hello')"
    sql "SET short_circuit_evaluation = true"
    sql "SET enable_match_without_inverted_index = false"
    order_qt_nested_match_in_skipped_if_branch """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT id FROM c WHERE IF(id = 1, msg MATCH 'hello', id > 0)
        UNION ALL SELECT id FROM c
    """

    sql "SET short_circuit_evaluation = false"
    order_qt_match_with_null_contradiction """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT id FROM c WHERE msg IS NULL AND msg MATCH 'hello'
        UNION ALL SELECT id FROM c
    """

    order_qt_join_on_match_with_null_contradiction """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT l.id FROM c l JOIN c r
        ON l.id = r.id AND l.msg IS NULL AND l.msg MATCH 'hello'
        UNION ALL SELECT id FROM c
    """

    order_qt_child_filter_match_with_null_contradiction """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT id FROM (SELECT id, msg FROM c WHERE msg IS NULL) s WHERE s.msg MATCH 'hello'
        UNION ALL SELECT id FROM c
    """

    order_qt_join_on_null_where_match """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT l.id FROM c l JOIN c r ON l.id = r.id AND l.msg IS NULL
        WHERE l.msg MATCH 'hello'
        UNION ALL SELECT id FROM c
    """

    order_qt_join_on_match_where_null """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT l.id FROM c l JOIN c r ON l.id = r.id AND l.msg MATCH 'hello'
        WHERE l.msg IS NULL
        UNION ALL SELECT id FROM c
    """

    order_qt_having_null_after_match """
        WITH c AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl)
        SELECT MIN(id) FROM c WHERE msg MATCH 'hello' GROUP BY msg HAVING msg IS NULL
        UNION ALL SELECT id FROM c
    """

    order_qt_shared_cte_null_after_match """
        WITH b AS (SELECT id, msg FROM cte_match_filter_short_circuit_tbl),
             c AS (SELECT id, msg FROM b WHERE msg MATCH 'hello')
        SELECT id FROM c WHERE msg IS NULL
        UNION ALL SELECT id FROM c WHERE msg IS NULL
        UNION ALL SELECT id FROM b
    """

    // A surviving MATCH would require the disabled row-wise fallback on this unindexed table.
    sql "DROP TABLE IF EXISTS cte_match_filter_conflict_tbl"
    sql """
        CREATE TABLE cte_match_filter_conflict_tbl (
            id INT,
            msg VARCHAR(100) NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO cte_match_filter_conflict_tbl VALUES (2, 'hello')"
    order_qt_split_match_conflict """
        WITH c AS (SELECT id, msg FROM cte_match_filter_conflict_tbl)
        SELECT id FROM (SELECT id, msg AS m FROM c WHERE NOT (msg MATCH 'hello')) s
        WHERE m MATCH 'hello'
        UNION ALL SELECT id FROM c
    """

    order_qt_having_match_conflict """
        WITH c AS (SELECT id, msg FROM cte_match_filter_conflict_tbl)
        SELECT MIN(id) FROM c WHERE msg MATCH 'hello'
        GROUP BY msg HAVING NOT (msg MATCH 'hello')
        UNION ALL SELECT id FROM c
    """
}
