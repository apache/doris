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

// BM25 statistics of a merge-on-write table leave out the rows a query does not return: rows a
// later load overwrote or deleted, and rows written with the delete sign. Each case compares the
// scores with those of a duplicate-key table loaded with the rows a query returns, on every index
// storage format: after the loads; after a cumulative compaction, which keeps the rows with the
// delete sign; after a load that rewrites rows; after a full compaction, which drops the hidden
// rows; and after BUILD INDEX on rows loaded before the index existed. After the loads they are
// also compared without the searcher cache.
suite("test_bm25_score_delete_sign_statistics", "p0") {
    // SEARCH needs the pushdown, which the fuzzy session variables of the pipelines may turn off.
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_common_expr_pushdown_for_inverted_index = true"

    def scores = { String table ->
        def rows = sql """
            SELECT id, score()
            FROM ${table}
            WHERE SEARCH('content:jobs OR content:try') ORDER BY score() DESC LIMIT 100000
        """
        def byId = [:]
        rows.each { byId[it[0]] = it[1] }
        return byId
    }
    // The second query of `actualTable` scores with the norm length sums the first kept with its
    // indexes.
    def assertSameScores = { String expectedTable, String actualTable, String state ->
        def expected = scores(expectedTable)
        assertTrue(expected.size() > 0)
        for (query in ["first query", "second query"]) {
            def actual = scores(actualTable)
            assertEquals(expected.size(), actual.size())
            def differing = expected.findAll { id, score -> actual[id] != score }
            assertTrue(differing.isEmpty(),
                    "${state}, ${query}: ${differing.size()} rows score differently, "
                            + "e.g. ${differing.take(3).collect { id, score -> "id ${id}: ${actual[id]} vs ${score}" }}")
        }
    }
    def createTable = { String table, String keys, String format, boolean withIndex ->
        def mergeOnWrite = keys.startsWith("UNIQUE") ? '"enable_unique_key_merge_on_write" = "true",' : ""
        def index = withIndex ? """, INDEX idx_content (content) USING INVERTED
                PROPERTIES("parser" = "english", "support_phrase" = "true")""" : ""
        sql "DROP TABLE IF EXISTS ${table}"
        sql """
            CREATE TABLE ${table} (
                id BIGINT,
                content TEXT NULL
                ${index}
            ) ENGINE=OLAP
            ${keys}
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1",
                ${mergeOnWrite}
                "inverted_index_storage_format" = "${format}",
                "disable_auto_compaction" = "true"
            );
        """
    }
    // Short documents, whose lengths the norms of every format hold exactly, and NULLs; rows a
    // later load overwrites, which the delete bitmap hides; and rows deleted with the delete sign,
    // as CDC loads and DELETE write them. The overwriting and deleting rows come in two loads each,
    // so that each tablet holds the five small loads after the first that a cumulative compaction
    // needs before it merges them.
    def load = { String table ->
        sql """
            INSERT INTO ${table}
            SELECT number, if(number % 9 = 0, NULL,
                              concat_ws(' ', if(number % 3 = 0, 'jobs', 'work'),
                                        if(number % 4 = 0, 'try', 'rest'),
                                        repeat('alpha ', cast(number % 5 AS INT))))
            FROM numbers('number' = '600')
        """
        for (half in ["number < 50", "number >= 50"]) {
            sql """
                INSERT INTO ${table}
                SELECT number * 5, concat_ws(' ', 'jobs again', repeat('beta ', cast(number % 4 AS INT)))
                FROM numbers('number' = '100') WHERE ${half}
            """
        }
        sql "SET show_hidden_columns = true"
        for (half in ["number < 40", "number >= 40"]) {
            sql """
                INSERT INTO ${table} (id, content, __DORIS_DELETE_SIGN__)
                SELECT number * 7 + 1, concat_ws(' ', 'jobs deleted', repeat('gamma ', cast(number % 3 AS INT))), 1
                FROM numbers('number' = '80') WHERE ${half}
            """
        }
        sql "SET show_hidden_columns = false"
        sql "DELETE FROM ${table} WHERE id % 11 = 2"
    }
    // The rowsets of each tablet of `table`, with the versions [start, end] each holds.
    def tabletRowsets = { String table ->
        def backendIdToIp = [:]
        def backendIdToHttpPort = [:]
        getBackendIpHttpPort(backendIdToIp, backendIdToHttpPort)
        return sql_return_maparray("SHOW TABLETS FROM ${table}").collect { tablet ->
            def (code, out, err) = be_show_tablet_status(backendIdToIp["${tablet.BackendId}"],
                    backendIdToHttpPort["${tablet.BackendId}"], tablet.TabletId)
            assertEquals(0, code)
            def rowsets = parseJson(out.trim()).rowsets
            def versions = rowsets.collect { rowset ->
                def matched = rowset =~ /^\[(\d+)-(\d+)\]/
                assertTrue(matched.find(), "no versions in rowset ${rowset}")
                [matched.group(1).toLong(), matched.group(2).toLong()]
            }
            [tablet: tablet.TabletId, rowsets: rowsets, versions: versions]
        }
    }
    // A compaction with nothing to merge leaves a tablet as it was, and the comparison after it
    // would score the same rowsets again. A cumulative compaction leaves a rowset that spans loads.
    def assertCumulativeCompacted = { String table ->
        tabletRowsets(table).each { tablet ->
            assertTrue(tablet.versions.any { it[0] >= 2 && it[1] > it[0] },
                    "the cumulative compaction of ${table} merged no loads of tablet "
                            + "${tablet.tablet}: ${tablet.rowsets}")
        }
    }
    // A full compaction leaves a rowset that holds both the cumulative compaction's output, from
    // version 2, and the last load.
    def assertFullCompacted = { String table ->
        tabletRowsets(table).each { tablet ->
            def last = tablet.versions.collect { it[1] }.max()
            assertTrue(tablet.versions.any { it[0] <= 2 && it[1] == last && it[1] > 2 },
                    "the full compaction of ${table} rewrote no rowset of tablet "
                            + "${tablet.tablet}: ${tablet.rowsets}")
        }
    }
    def waitBuildIndex = { String table ->
        for (int waited = 0; waited < 300; ++waited) {
            def jobs = sql """SHOW BUILD INDEX WHERE TableName = "${table}" ORDER BY JobId"""
            if (jobs.size() > 0) {
                def state = jobs[jobs.size() - 1][7]
                assertTrue(state != "CANCELLED", "BUILD INDEX on ${table} was cancelled: ${jobs}")
                if (state == "FINISHED") {
                    return
                }
            }
            sleep(1000)
        }
        assertTrue(false, "BUILD INDEX on ${table} did not finish")
    }

    for (format in ["V2", "V3"]) {
        def suffix = format.toLowerCase()
        def mow = "test_bm25_score_delete_sign_statistics_mow_${suffix}"
        def visible = "test_bm25_score_delete_sign_statistics_visible_${suffix}"
        createTable(mow, "UNIQUE KEY(id)", format, true)
        createTable(visible, "DUPLICATE KEY(id)", format, true)
        load(mow)
        sql "INSERT INTO ${visible} SELECT id, content FROM ${mow}"
        sql "sync"

        assertSameScores(visible, mow, "${format}, after the loads")
        // Without the searcher cache the statistics open readers of their own and sum the norms of
        // the hidden rows themselves.
        sql "SET enable_inverted_index_searcher_cache = false"
        try {
            assertSameScores(visible, mow, "${format}, after the loads, without the searcher cache")
        } finally {
            sql "UNSET VARIABLE enable_inverted_index_searcher_cache"
        }
        trigger_and_wait_compaction(mow, "cumulative")
        assertCumulativeCompacted(mow)
        assertSameScores(visible, mow, "${format}, after a cumulative compaction")
        // A load that rewrites rows with what they hold hides the copies earlier loads wrote, and
        // gives the full compaction a second rowset to merge with the cumulative compaction's
        // output; the rows a query returns stay those of `visible`.
        sql "INSERT INTO ${mow} SELECT id, content FROM ${mow} WHERE id % 5 = 1"
        assertSameScores(visible, mow, "${format}, after rows are rewritten")
        trigger_and_wait_compaction(mow, "full")
        assertFullCompacted(mow)
        assertSameScores(visible, mow, "${format}, after a full compaction")

        if (!isCloudMode()) {
            // The index is built on rows already loaded, the rows written with the delete sign among
            // them.
            def built = "test_bm25_score_delete_sign_statistics_built_${suffix}"
            createTable(built, "UNIQUE KEY(id)", format, false)
            load(built)
            sql """
                ALTER TABLE ${built} ADD INDEX idx_content (content) USING INVERTED
                PROPERTIES("parser" = "english", "support_phrase" = "true")
            """
            sql "BUILD INDEX idx_content ON ${built}"
            waitBuildIndex(built)
            assertSameScores(visible, built, "${format}, after BUILD INDEX")
        }
    }

    order_qt_scores """
        SELECT id, score() FROM test_bm25_score_delete_sign_statistics_mow_v3
        WHERE SEARCH('content:jobs') AND id < 60 ORDER BY score() DESC LIMIT 100
    """
}
