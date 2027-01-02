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

import java.util.regex.Pattern

import org.apache.doris.regression.action.ProfileAction

// The order in which a column's indexes were declared must not decide what a query can use.
// Two places where it did:
//   1) LIKE / REGEXP carry no analyzer, so they were handed to the lowest-id tokenized index. An
//      ordinary index declared before the gram index then declined the gram query, and the
//      predicate quietly ran as a scan: the same rows, none of the acceleration.
//   2) MATCH_PHRASE ... USING ANALYZER names a positional index, but phrase support was judged on
//      whichever tokenized index came first. A docs-only index in that place -- and a gram index
//      is docs-only by default -- made a valid query fail.
suite("test_gram_index_order", "p0") {
    def runId = UUID.randomUUID().toString().replace("-", "")
    def sparseTok = "gram_order_sparse_tok_${runId}"
    def sparseAna = "gram_order_sparse_${runId}"
    def positionalAna = "gram_order_positional_${runId}"
    def likeTbl = "t_gram_order_like"
    def gramPhraseTbl = "t_gram_order_phrase_gram"
    def englishPhraseTbl = "t_gram_order_phrase_english"
    def gramOnlyTbl = "t_gram_order_search_gram"

    def idsOf = { String query ->
        return sql(query).collect { it[0] as Integer }.sort()
    }
    // A counter may be rendered as "18" or as "12.0K (12000)", and both forms must be parseable.
    def parseProfileCounter = { String profileString, String name ->
        def exact = Pattern.compile(Pattern.quote(name) + ":\\s*[^\\(\\n]*\\((\\d+)\\)").matcher(profileString)
        if (exact.find()) {
            return Long.parseLong(exact.group(1))
        }
        def plain = Pattern.compile(Pattern.quote(name) + ":\\s*(\\d+)").matcher(profileString)
        assertTrue(plain.find(), "${name} is not parseable from profile")
        return Long.parseLong(plain.group(1))
    }

    sql "SET enable_sql_cache=false"
    // Both passes of every parity check must really scan; see test_gram_regexp_like for why the
    // condition cache would otherwise let them share one filter result.
    sql "SET enable_condition_cache=false"
    // With function push-down on, LIKE becomes a storage-layer predicate and never reaches the
    // index, so the profile assertion below would see nothing pruned.
    sql "SET enable_function_pushdown=false"

    def dropTables = {
        sql "DROP STREAM IF EXISTS gram_order_stream"
        [likeTbl, gramPhraseTbl, englishPhraseTbl, gramOnlyTbl].each { sql "DROP TABLE IF EXISTS ${it}" }
    }
    def cleanup = {
        dropTables()
        sql "DROP INVERTED INDEX ANALYZER IF EXISTS ${sparseAna}"
        sql "DROP INVERTED INDEX ANALYZER IF EXISTS ${positionalAna}"
        sql "DROP INVERTED INDEX TOKENIZER IF EXISTS ${sparseTok}"
    }
    onFail { cleanup() }

    dropTables()
    sql """
        CREATE INVERTED INDEX TOKENIZER ${sparseTok}
        PROPERTIES (
            "type" = "ngram",
            "mode" = "sparse",
            "min_gram" = "3",
            "max_gram" = "16",
            "density" = "0.25"
        )
    """
    sql """
        CREATE INVERTED INDEX ANALYZER ${sparseAna}
        PROPERTIES ("tokenizer" = "${sparseTok}")
    """
    sql """
        CREATE INVERTED INDEX ANALYZER ${positionalAna}
        PROPERTIES ("tokenizer" = "standard")
    """
    waitAnalyzerReady(sparseAna)
    waitAnalyzerReady(positionalAna)

    // 1) An ordinary english index declared first, so it holds the lower index id.
    sql """
        CREATE TABLE ${likeTbl} (
            id INT,
            msg VARCHAR(512),
            INDEX idx_msg_en   (msg) USING INVERTED PROPERTIES ("parser" = "english"),
            INDEX idx_msg_gram (msg) USING INVERTED PROPERTIES ("analyzer" = "${sparseAna}")
        ) ENGINE=OLAP
        DUPLICATE KEY(id, msg)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "inverted_index_storage_format" = "SNII"
        )
    """
    sql """INSERT INTO ${likeTbl} VALUES
        (1, 'rpc error: code = Unavailable desc = error reading from server'),
        (2, 'user_id="eacb47f6-967d-11f0-b88d-8eb93cba8bdb" user_currency="USD"'),
        (3, 'Convert conversion successful'),
        (4, 'mobile POST 10.68.3.18:8080 error'),
        (5, NULL),
        (6, ''),
        (7, 'ab'),
        (8, 'GET /images/x.gif HTTP/1.0'),
        (9, 'CODE = UNAVAILABLE'),
        (10, 'context deadline exceeded'),
        (11, 'failed to charge card: rpc error'),
        (12, 'timeout after error error error')"""
    sql "sync"
    sql """INSERT INTO ${likeTbl} VALUES
        (13, 'rpc error: code = Internal desc = boom'),
        (14, 'mobile client upload'),
        (15, 'abc'),
        (16, 'Sending Quote: 12.5'),
        (17, 'progress 100% done'),
        (18, '   '),
        (19, 'MiXeD CaSe UnAvAiLaBlE')"""
    sql "sync"

    // The leading IN exceeds the scan-key budget, so the seek stops at id. The
    // second index on msg still needs LIKE to prune within that coarse range.
    sql "SET enable_short_key_string_prefix_pruning=true"
    sql "SET max_scan_key_num=1"
    // Snapshot scans use a wrapper whose local index list is empty. The base
    // tablets still have the same gram index, so both scans must retain LIKE.
    sql """
        CREATE STREAM gram_order_stream ON TABLE ${likeTbl}
        PROPERTIES ("type" = "append_only", "show_initial_rows" = "false")
    """
    def snapshot = "gram_order_stream@snapshot()"
    def prefix = "id IN (1,3) AND msg LIKE 'rpc error: code%'"
    [likeTbl, snapshot].each { source ->
        explain {
            sql "SELECT id FROM ${source} WHERE ${prefix}"
            contains ">= 'rpc error: code'"
            contains "< 'rpc error: codf'"
            contains "like 'rpc error: code%'"
        }
    }
    def profileAction = new ProfileAction(context)
    [
        ["like", likeTbl, "msg LIKE '%Sending Quote%'", [16]],
        ["regexp", likeTbl, "msg REGEXP 'context deadline exceeded'", [10]],
        ["prefix", likeTbl, prefix, [1]],
        ["snapshot", snapshot, prefix, [1]],
    ].each { label, source, predicate, expected ->
        def query = "SELECT id FROM ${source} WHERE ${predicate}".toString()
        sql "SET enable_inverted_index_query=false"
        def withoutIndex = idsOf(query)
        sql "SET enable_inverted_index_query=true"
        def withIndex = idsOf(query)
        assertEquals(expected, withoutIndex, "[${label}] scalar answer")
        assertEquals(withoutIndex, withIndex, "[${label}] the index changed the answer")

        // The same rows are not enough: the gram index declared second must actually prune.
        def tag = "gram_order_${label}".toString()
        sql "set enable_profile=true"
        sql "set profile_level=2"
        sql "/* ${tag} */ ${query}"
        def profileString = profileAction.getProfileBySql(tag,
                ["RowsGramIndexFiltered", "GramIndexCandidateRows"])
        sql "set enable_profile=false"
        def filtered = parseProfileCounter(profileString, "RowsGramIndexFiltered")
        log.info("[${label}] RowsGramIndexFiltered=${filtered}".toString())
        assertTrue(filtered > 0,
                "[${label}] with an ordinary index declared first the gram index must still prune, "
                        + "RowsGramIndexFiltered=${filtered}")
    }

    sql "SET max_scan_key_num=default"

    // 2) A docs-only index declared before a positional one: the gram index, docs-only by
    // default, and for contrast an ordinary english index made docs-only explicitly.
    [
        [gramPhraseTbl,
         """INDEX idx_msg_docs (msg) USING INVERTED PROPERTIES ("analyzer" = "${sparseAna}")"""],
        [englishPhraseTbl,
         """INDEX idx_msg_docs (msg) USING INVERTED PROPERTIES ("parser" = "english", "support_phrase" = "false")"""],
    ].each { entry ->
        def tbl = entry[0]
        sql """
            CREATE TABLE ${tbl} (
                id INT,
                msg VARCHAR(512),
                ${entry[1]},
                INDEX idx_msg_positional (msg) USING INVERTED PROPERTIES (
                    "analyzer" = "${positionalAna}", "support_phrase" = "true")
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "SNII"
            )
        """
        sql """INSERT INTO ${tbl} VALUES
            (1, 'request ok here'), (2, 'ok request'), (3, 'nothing'), (4, 'a request ok'),
            (5, NULL)"""
        sql "sync"
        [
            "msg MATCH_PHRASE 'request ok' USING ANALYZER ${positionalAna}",
            "msg MATCH_PHRASE_PREFIX 'request o' USING ANALYZER ${positionalAna}",
        ].each { predicate ->
            def query = "SELECT id FROM ${tbl} WHERE ${predicate}".toString()
            sql "SET enable_inverted_index_query=false"
            def withoutIndex = idsOf(query)
            sql "SET enable_inverted_index_query=true"
            def withIndex = idsOf(query)
            assertEquals([1, 4], withoutIndex, "[${tbl}] scalar answer for ${predicate}")
            assertEquals(withoutIndex, withIndex, "[${tbl}] index answer for ${predicate}")
        }
    }

    // 3) SEARCH is never answered by a gram index. A gram index only accelerates LIKE / REGEXP: a
    // SEARCH value is cut by the current analyzer while a sparse segment records the density it
    // solved for itself, and SEARCH has no row fallback, so a gram answer could silently miss
    // rows. A binding that lands on a gram index is refused with a clear error; one that lands on
    // an ordinary tokenized index -- the english index declared first above -- keeps working.
    sql "SET enable_inverted_index_query=true"
    sql """
        CREATE TABLE ${gramOnlyTbl} (
            id INT,
            msg VARCHAR(512),
            INDEX idx_msg_gram (msg) USING INVERTED PROPERTIES ("analyzer" = "${sparseAna}")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "inverted_index_storage_format" = "SNII"
        )
    """
    sql """INSERT INTO ${gramOnlyTbl} VALUES (1, 'context deadline exceeded'), (2, 'request ok')"""
    sql "sync"
    test {
        sql "SELECT id FROM ${gramOnlyTbl} WHERE search('msg:deadline')"
        exception "gram index"
    }
    assertEquals([10], idsOf("SELECT id FROM ${likeTbl} WHERE search('msg:deadline')".toString()))

    sql "SET enable_inverted_index_query=true"
    cleanup()
}
