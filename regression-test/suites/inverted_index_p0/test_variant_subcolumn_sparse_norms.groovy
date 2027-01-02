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

// With inverted_index_sparse_norms_for_variant on, a variant path index of storage format V3 keeps
// its BM25 norms only for the rows that hold the path (.nrs) instead of one byte for every row
// (.nrm). Scores must not change: the same rows loaded with the config off, on, and switched on
// between two loads give the same score() results, also on a merge-on-write table with deleted
// rows, whose statistics subtract the norms of the hidden rows. An ordinary column index keeps
// dense norms.
// It changes BE settings, so it must not share the cluster with other suites.
suite("test_variant_subcolumn_sparse_norms", "p0,nonConcurrent") {
    if (isCloudMode()) {
        return
    }

    // The same queries run again after compaction without a change to the visible version.
    sql """ set enable_sql_cache = false """
    sql """ set enable_query_cache = false """
    sql """ set enable_match_without_inverted_index = false """
    sql """ set debug_variant_enable_typed_paths_to_sparse = false """
    sql """ set debug_variant_enable_doc_mode = false """
    // The short batches must materialize o_text. A zero subcolumn limit leaves it unindexed.
    sql """ set debug_variant_doc_materialization_min_rows = 0 """

    // Rows without s_note leave gaps that dense norms fill with the default byte. The values hold
    // 1 to 30 words, so some lengths are above 23, where the norm byte rounds the length.
    def insertFirstBatch = { tableName ->
        sql """ insert into ${tableName} values
            (1, 'alpha database server', parse_to_variant('{"s_host":"alpha database server", "o_text":"alpha"}')),
            (2, 'beta server cluster', parse_to_variant('{"s_host":"beta server cluster", "s_note":"alpha", "o_text":"alpha beta"}')),
            (3, 'alpha', parse_to_variant('{"s_note":"alpha alpha beta", "o_text":"gamma"}')),
            (4, 'gamma', parse_to_variant('{"other":"alpha"}')),
            (5, 'delta', parse_to_variant('{"s_note":"alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta", "o_text":"alpha alpha"}')),
            (6, 'epsilon', parse_to_variant('{"s_host":"", "o_text":"beta"}'))
        """
    }
    def insertSecondBatch = { tableName ->
        sql """ insert into ${tableName} values
            (7, 'alpha beta', parse_to_variant('{"s_note":"beta alpha", "s_host":"alpha"}')),
            (8, 'zeta', parse_to_variant('{"other":"beta"}')),
            (9, 'alpha', parse_to_variant('{"s_note":"alpha gamma gamma gamma gamma gamma", "o_text":"alpha gamma"}')),
            (10, 'eta', parse_to_variant('{"s_host":"server alpha server", "o_text":"delta"}')),
            (11, 'theta', parse_to_variant('{"o_text":"alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma delta alpha beta gamma"}')),
            (12, 'iota', parse_to_variant('{"s_note":"alpha"}'))
        """
    }
    def createDuplicateTable = { tableName ->
        sql "DROP TABLE IF EXISTS ${tableName}"
        sql """
            CREATE TABLE ${tableName} (
                id INT,
                content TEXT,
                v variant<
                    's_*' : text,
                    PROPERTIES("variant_max_subcolumns_count"="2048")
                >,
                INDEX idx_content (content) USING INVERTED PROPERTIES(
                    "parser"="english",
                    "support_phrase"="true"
                ),
                INDEX idx_v_s (v) USING INVERTED PROPERTIES(
                    "parser"="english",
                    "support_phrase"="true",
                    "field_pattern"="s_*"
                ),
                INDEX idx_v (v) USING INVERTED PROPERTIES(
                    "parser"="english",
                    "support_phrase"="true"
                )
            ) ENGINE=OLAP DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "V3"
            )
        """
    }

    // the field_pattern index (s_note), the whole-column index's copy (o_text), a phrase, and an
    // ordinary column
    def scoreQueries = { tableName ->
        return [
            """ select id, round(score(), 4) from ${tableName}
                where cast(v["s_note"] as string) match_any "alpha"
                order by score() desc, id limit 20 """,
            """ select id, round(score(), 4) from ${tableName}
                where cast(v["s_host"] as string) match_phrase "alpha database"
                order by score() desc, id limit 20 """,
            """ select id, round(score(), 4) from ${tableName}
                where cast(v["o_text"] as string) match_any "alpha gamma"
                order by score() desc, id limit 20 """,
            """ select id, round(score(), 4) from ${tableName}
                where content match_any "alpha"
                order by score() desc, id limit 20 """,
        ]
    }
    def scoresOf = { tableName -> scoreQueries(tableName).collect { query -> sql query } }

    def backendIdToIp = [:]
    def backendIdToHttpPort = [:]
    getBackendIpHttpPort(backendIdToIp, backendIdToHttpPort)
    def rowsetsOf = { tableName ->
        def tablet = sql_return_maparray("show tablets from ${tableName}")[0]
        def (code, out, err) = http_client("GET", String.format(
                "http://%s:%s/api/show_nested_index_file?tablet_id=%s",
                backendIdToIp.get(tablet.BackendId), backendIdToHttpPort.get(tablet.BackendId),
                tablet.TabletId))
        logger.info("show_nested_index_file of ${tableName} code=${code}, out=${out}, err=${err}")
        assertEquals(0, code)
        return parseJson(out.trim()).rowsets
    }
    // For every index suffix, whether its files include a name ending with `extension`, over all
    // segments of the table.
    def filesBySuffixOf = { rowsets, extension ->
        def found = [:]
        for (def rowset in rowsets) {
            for (def segment in rowset.segments) {
                for (def index in segment.indices) {
                    def hasFile = index.files.any { file -> file.name.endsWith(extension) }
                    found[index.index_suffix] = (found[index.index_suffix] ?: false) || hasFile
                }
            }
        }
        return found
    }
    def anyVariantPath = { found -> found.any { suffix, hasFile -> suffix != "" && hasFile } }

    setBeConfigTemporary([
            inverted_index_skip_norms_for_variant: false,
            inverted_index_sparse_norms_for_variant: false
    ]) {
        // dense norms, the baseline
        createDuplicateTable("test_variant_sparse_norms_dense")
        insertFirstBatch("test_variant_sparse_norms_dense")
        insertSecondBatch("test_variant_sparse_norms_dense")
        sql " sync "
        def denseScores = scoresOf("test_variant_sparse_norms_dense")

        order_qt_dense_s_note """ ${scoreQueries("test_variant_sparse_norms_dense")[0]} """
        order_qt_dense_s_host_phrase """ ${scoreQueries("test_variant_sparse_norms_dense")[1]} """
        order_qt_dense_o_text """ ${scoreQueries("test_variant_sparse_norms_dense")[2]} """
        order_qt_dense_content """ ${scoreQueries("test_variant_sparse_norms_dense")[3]} """

        setBeConfigTemporary([inverted_index_sparse_norms_for_variant: true]) {
            // sparse norms for every segment
            createDuplicateTable("test_variant_sparse_norms_sparse")
            insertFirstBatch("test_variant_sparse_norms_sparse")
            insertSecondBatch("test_variant_sparse_norms_sparse")
            sql " sync "

            def sparseRowsets = rowsetsOf("test_variant_sparse_norms_sparse")
            def nrs = filesBySuffixOf(sparseRowsets, ".nrs")
            def nrm = filesBySuffixOf(sparseRowsets, ".nrm")
            logger.info("sparse table: .nrs by suffix ${nrs}, .nrm by suffix ${nrm}")
            assertTrue(anyVariantPath(nrs))
            assertFalse(anyVariantPath(nrm))
            // the ordinary column index keeps dense norms
            assertEquals(true, nrm[""])
            assertEquals(false, nrs[""])

            order_qt_sparse_s_note """ ${scoreQueries("test_variant_sparse_norms_sparse")[0]} """
            order_qt_sparse_s_host_phrase """ ${scoreQueries("test_variant_sparse_norms_sparse")[1]} """
            order_qt_sparse_o_text """ ${scoreQueries("test_variant_sparse_norms_sparse")[2]} """
            order_qt_sparse_content """ ${scoreQueries("test_variant_sparse_norms_sparse")[3]} """
            assertEquals(denseScores, scoresOf("test_variant_sparse_norms_sparse"))
        }

        // one dense segment and one sparse segment in the same tablet
        createDuplicateTable("test_variant_sparse_norms_mixed")
        insertFirstBatch("test_variant_sparse_norms_mixed")
        setBeConfigTemporary([inverted_index_sparse_norms_for_variant: true]) {
            insertSecondBatch("test_variant_sparse_norms_mixed")
        }
        sql " sync "
        // The API lists visible rowsets in version order. Skip the initial empty rowset.
        def inputs = rowsetsOf("test_variant_sparse_norms_mixed").findAll { !it.segments.isEmpty() }
        assertEquals(2, inputs.size())
        def firstNrm = filesBySuffixOf([inputs[0]], ".nrm")
        def secondNrs = filesBySuffixOf([inputs[1]], ".nrs")
        assertTrue(anyVariantPath(firstNrm))
        assertTrue(anyVariantPath(secondNrs))
        order_qt_mixed_s_note """ ${scoreQueries("test_variant_sparse_norms_mixed")[0]} """
        order_qt_mixed_o_text """ ${scoreQueries("test_variant_sparse_norms_mixed")[2]} """
        assertEquals(denseScores, scoresOf("test_variant_sparse_norms_mixed"))

        // Sparse writing is off again. Linking the original segments would keep the .nrs files.
        trigger_and_wait_compaction("test_variant_sparse_norms_mixed", "full", 120)
        def output = rowsetsOf("test_variant_sparse_norms_mixed")
        assertEquals(1, output.size())
        assertFalse(inputs*.rowset_id.contains(output[0].rowset_id))
        assertEquals(1, output[0].segments.size())
        def rebuiltNrm = filesBySuffixOf(output, ".nrm")
        assertEquals(firstNrm.keySet() + secondNrs.keySet(), rebuiltNrm.keySet())
        rebuiltNrm.each { suffix, found -> assertTrue(found, "Missing .nrm for index suffix '${suffix}'") }
        assertFalse(filesBySuffixOf(output, ".nrs").containsValue(true))

        def compactedScores = scoresOf("test_variant_sparse_norms_mixed")
        logger.info("Full compaction ${inputs*.rowset_id} -> ${output[0].rowset_id}, scores ${compactedScores}")
        assertEquals(denseScores, compactedScores)

        // A merge-on-write table with deleted rows: the statistics subtract the norm lengths of the
        // hidden rows, which read the norms of single rows.
        def createMowTable = { tableName ->
            sql "DROP TABLE IF EXISTS ${tableName}"
            sql """
                CREATE TABLE ${tableName} (
                    id INT,
                    content TEXT,
                    v variant<
                        's_*' : text,
                        PROPERTIES("variant_max_subcolumns_count"="2048")
                    >,
                    INDEX idx_content (content) USING INVERTED PROPERTIES(
                        "parser"="english",
                        "support_phrase"="true"
                    ),
                    INDEX idx_v_s (v) USING INVERTED PROPERTIES(
                        "parser"="english",
                        "support_phrase"="true",
                        "field_pattern"="s_*"
                    ),
                    INDEX idx_v (v) USING INVERTED PROPERTIES(
                        "parser"="english",
                        "support_phrase"="true"
                    )
                ) ENGINE=OLAP UNIQUE KEY(id)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES (
                    "replication_allocation" = "tag.location.default: 1",
                    "disable_auto_compaction" = "true",
                    "enable_unique_key_merge_on_write" = "true",
                    "enable_mow_light_delete" = "false",
                    "inverted_index_storage_format" = "V3"
                )
            """
        }
        createMowTable("test_variant_sparse_norms_mow_dense")
        insertFirstBatch("test_variant_sparse_norms_mow_dense")
        insertSecondBatch("test_variant_sparse_norms_mow_dense")
        sql "delete from test_variant_sparse_norms_mow_dense where id in (3, 9)"
        sql " sync "
        def mowDenseScores = scoresOf("test_variant_sparse_norms_mow_dense")
        order_qt_mow_dense_s_note """ ${scoreQueries("test_variant_sparse_norms_mow_dense")[0]} """
        order_qt_mow_dense_o_text """ ${scoreQueries("test_variant_sparse_norms_mow_dense")[2]} """

        setBeConfigTemporary([inverted_index_sparse_norms_for_variant: true]) {
            createMowTable("test_variant_sparse_norms_mow_sparse")
            insertFirstBatch("test_variant_sparse_norms_mow_sparse")
            insertSecondBatch("test_variant_sparse_norms_mow_sparse")
            sql "delete from test_variant_sparse_norms_mow_sparse where id in (3, 9)"
            sql " sync "
            def mowRowsets = rowsetsOf("test_variant_sparse_norms_mow_sparse")
            assertTrue(anyVariantPath(filesBySuffixOf(mowRowsets, ".nrs")))
            order_qt_mow_sparse_s_note """ ${scoreQueries("test_variant_sparse_norms_mow_sparse")[0]} """
            order_qt_mow_sparse_o_text """ ${scoreQueries("test_variant_sparse_norms_mow_sparse")[2]} """
            assertEquals(mowDenseScores, scoresOf("test_variant_sparse_norms_mow_sparse"))
        }
    }
}
