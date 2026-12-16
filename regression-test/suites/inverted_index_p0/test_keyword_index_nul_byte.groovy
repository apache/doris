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

// A keyword (untokenized) inverted index cannot hold a value with a NUL byte, so it leaves such a
// value out, as it does one over ignore_above, instead of failing the load, the compaction or the
// BUILD INDEX that writes it. A query value with a NUL byte is answered from the rows. A CHAR value
// is indexed as it reads back, up to its first NUL.
suite("test_keyword_index_nul_byte", "p0") {
    // 'j\0o\0e\0@\0' (UTF-16LE): NULs in the middle and at the end.
    def midNul = "UNHEX('6A006F0065004000')"
    def leadNul = "CONCAT(UNHEX('00'), 'lead')"
    def trailNul = "CONCAT('trail', UNHEX('00'))"

    def predicates = [
        "v = 'clean@x.com'",
        "v = 'trail'",
        "v = 'lead'",
        "v = ${trailNul}",
        "v = ${leadNul}",
        "v = ${midNul}",
        "v = CONCAT('c', UNHEX('00'), 'd')",
        "v IN ('clean@x.com', ${trailNul})",
        "v IN ('trail', 'j')",
        "v NOT IN ('clean@x.com', ${midNul})",
        "v != 'clean@x.com'",
        "v IS NULL",
        "v IS NOT NULL",
    ]

    // Every predicate answers the same with and without the index.
    def verify = { String tbl, String tag, List preds ->
        for (p in preds) {
            def withIndex = sql """ SELECT /*+ SET_VAR(enable_inverted_index_query=true,
                    inverted_index_skip_threshold=100) */ id FROM ${tbl} WHERE ${p} ORDER BY id """
            def withoutIndex = sql """ SELECT /*+ SET_VAR(enable_inverted_index_query=false) */
                    id FROM ${tbl} WHERE ${p} ORDER BY id """
            assertEquals(withoutIndex, withIndex, "${tag}: ${p}")
            def count = sql """ SELECT /*+ SET_VAR(enable_inverted_index_query=true,
                    inverted_index_skip_threshold=100) */ COUNT(*) FROM ${tbl} WHERE ${p} """
            assertEquals(withoutIndex.size(), count[0][0] as int, "${tag}: count of ${p}")
        }
    }

    def createTable = { String tbl, String format, boolean withIndex ->
        sql "DROP TABLE IF EXISTS ${tbl}"
        sql """
            CREATE TABLE ${tbl} (
                id INT NOT NULL,
                v VARCHAR(100) NULL
                ${withIndex ? ", INDEX idx_v (v) USING INVERTED" : ""}
            ) ENGINE=OLAP
            UNIQUE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1",
                "enable_unique_key_merge_on_write" = "true",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "${format}"
            )
        """
    }

    // Loads the same rows into `table` by INSERT VALUES, INSERT SELECT and stream load (CSV with
    // a raw NUL byte, JSON with "\u0000"). Each batch mixes clean rows with NUL rows.
    def load = { String tbl, String src ->
        sql """ INSERT INTO ${tbl} VALUES
                (1, 'clean@x.com'), (2, ${midNul}), (3, ${leadNul}), (4, ${trailNul}),
                (5, NULL), (6, 'trail'), (7, 'lead') """
        sql """ INSERT INTO ${tbl} SELECT id, v FROM ${src} """

        streamLoad {
            table "${tbl}"
            set 'column_separator', ','
            set 'columns', 'id, v'
            inputStream new ByteArrayInputStream("10,clean@x.com\n11,c\u0000d\n".getBytes("UTF-8"))
            time 10000
            check { result, exception, startTime, endTime ->
                if (exception != null) {
                    throw exception
                }
                def json = parseJson(result)
                assertEquals("success", json.Status.toLowerCase(), result)
                assertEquals(2, json.NumberLoadedRows as int, result)
            }
        }
        streamLoad {
            table "${tbl}"
            set 'format', 'json'
            set 'read_json_by_line', 'true'
            inputStream new ByteArrayInputStream(
                    '{"id": 12, "v": "clean@x.com"}\n{"id": 13, "v": "e\\u0000f"}\n'.getBytes("UTF-8"))
            time 10000
            check { result, exception, startTime, endTime ->
                if (exception != null) {
                    throw exception
                }
                def json = parseJson(result)
                assertEquals("success", json.Status.toLowerCase(), result)
                assertEquals(2, json.NumberLoadedRows as int, result)
            }
        }
    }

    def source = "test_keyword_index_nul_byte_src"
    createTable(source, "V2", false)
    sql """ INSERT INTO ${source} VALUES (8, 'clean@x.com'), (9, ${midNul}) """

    for (format in ["V2", "V3"]) {
        def tag = format.toLowerCase()

        // 1. The index exists while the rows load: every load succeeds, and compaction too.
        def tbl = "test_keyword_index_nul_byte_${tag}"
        createTable(tbl, format, true)
        load(tbl, source)
        verify(tbl, "${tag}_load", predicates)
        // The rows are stored and read back unchanged, and 'trail' no longer finds 'trail\0'.
        quickTest("${tag}_rows", """ SELECT id, HEX(v) FROM ${tbl} ORDER BY id """)
        quickTest("${tag}_trail", """ SELECT id FROM ${tbl} WHERE v = 'trail' ORDER BY id """)
        trigger_and_wait_compaction(tbl, "full")
        verify(tbl, "${tag}_compacted", predicates)

        // 2. The index is added to a table that already holds the rows, some of them already
        // replaced by UPDATE (MOW keeps the old versions until compaction): BUILD INDEX succeeds.
        def late = "test_keyword_index_nul_byte_late_${tag}"
        createTable(late, format, false)
        load(late, source)
        sql """ UPDATE ${late} SET v = 'fixed@x.com' WHERE id = 9 """
        sql """ CREATE INDEX idx_v ON ${late} (v) USING INVERTED """
        wait_for_last_col_change_finish(late, 60000)
        build_index_on_table("idx_v", late)
        wait_for_last_build_index_finish(late, 60000)
        verify(late, "${tag}_built", predicates)
        trigger_and_wait_compaction(late, "full")
        verify(late, "${tag}_built_compacted", predicates)
    }

    // 3. A CHAR value reads back cut at its first NUL, and is indexed as it reads back.
    def charTbl = "test_keyword_index_nul_byte_char"
    sql "DROP TABLE IF EXISTS ${charTbl}"
    sql """
        CREATE TABLE ${charTbl} (
            id INT NOT NULL,
            v CHAR(8) NULL,
            INDEX idx_v (v) USING INVERTED
        ) ENGINE=OLAP
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "enable_unique_key_merge_on_write" = "true",
            "disable_auto_compaction" = "true"
        )
    """
    sql """ INSERT INTO ${charTbl} VALUES (1, 'ab'), (2, CONCAT('a', UNHEX('00'), 'b')) """
    sql """ INSERT INTO ${charTbl} VALUES (3, CONCAT('ab', UNHEX('00'))), (4, NULL), (5, ${midNul}) """
    def charPredicates = ["v = 'a'", "v = 'ab'", "v = 'j'", "v IN ('a', 'ab')", "v = CONCAT('a', UNHEX('00'), 'b')",
                          "v != 'ab'", "v IS NULL"]
    verify(charTbl, "char_load", charPredicates)
    qt_char_a """ SELECT id FROM ${charTbl} WHERE v = 'a' ORDER BY id """
    trigger_and_wait_compaction(charTbl, "full")
    verify(charTbl, "char_compacted", charPredicates)
}
