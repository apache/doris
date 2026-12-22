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

suite("test_dense_nullmap", "p0,nonConcurrent") {
    // Shared P0 must not change the format of unrelated flushes or compactions.
    // Only the isolated restart launcher enables dense writes and inspects physical pages.
    def phase = System.getenv("DORIS_DENSE_NULLMAP_PHASE")
    if (phase != null) {
        assertTrue(phase in ["write", "reopen"])
        def backends = sql_return_maparray("SHOW BACKENDS")
        assertEquals(1, backends.size())
        assertEquals(System.getenv("DORIS_DENSE_NULLMAP_BE_ID"), backends[0].BackendId.toString())
        assertEquals("127.0.0.1", backends[0].Host)
        def settings = sql_return_maparray("SHOW BACKEND CONFIG LIKE 'enable_experimental_dense_nullmap' FROM ${backends[0].BackendId}")
        assertEquals(1, settings.size())
        assertEquals(phase == "write" ? "true" : "false", settings[0].Value)
    }

    def createAndLoad = {
        sql "DROP TABLE IF EXISTS test_dense_nullmap"
        sql """
            CREATE TABLE test_dense_nullmap (
                id BIGINT NOT NULL,
                v INT NULL,
                w BIGINT NULL,
                b BOOLEAN NULL,
                d DOUBLE NULL,
                dt DATEV2 NULL,
                dec DECIMAL(18, 2) NULL,
                c CHAR(12) NULL,
                s VARCHAR(64) NULL,
                t STRING NULL,
                arr ARRAY<INT> NULL,
                INDEX idx_v(v) USING INVERTED,
                INDEX idx_w(w) USING INVERTED,
                INDEX idx_s(s) USING INVERTED
            ) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "disable_auto_compaction" = "true",
                "storage_format" = "V2",
                "storage_page_size" = "4096",
                "bloom_filter_columns" = "v,w,s"
            )
        """
        for (int part = 0; part < 2; ++part) {
            sql """
                INSERT INTO test_dense_nullmap
                SELECT number + ${part * 8193},
                       CASE WHEN number < 2048 THEN CAST(number - 1024 AS INT)
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, CAST(number AS INT), NULL)
                            ELSE IF(number < 7168, NULL, CAST(-number AS INT)) END,
                       CAST(CASE WHEN number < 2048 THEN number * 1000000000
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, number * -1000000000, NULL)
                            ELSE IF(number < 7168, NULL, number * 1000000000) END AS BIGINT),
                       CASE WHEN number < 2048 THEN (number % 3 = 0)
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, (number % 5 = 0), NULL)
                            ELSE IF(number < 7168, NULL, (number % 2 = 1)) END,
                       CASE WHEN number < 2048 THEN CAST(number AS DOUBLE) * 0.5
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, CAST(-number AS DOUBLE) * 0.25, NULL)
                            ELSE IF(number < 7168, NULL, CAST(number AS DOUBLE) * 1.5) END,
                       CASE WHEN number < 2048 THEN DATE_ADD(CAST('2024-01-01' AS DATEV2), INTERVAL CAST(number % 365 AS INT) DAY)
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, DATE_ADD(CAST('2025-01-01' AS DATEV2), INTERVAL CAST(number % 180 AS INT) DAY), NULL)
                            ELSE IF(number < 7168, NULL, CAST('2026-06-15' AS DATEV2)) END,
                       CASE WHEN number < 2048 THEN CAST(number AS DECIMAL(18, 2)) + 0.25
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, CAST(-number AS DECIMAL(18, 2)) - 0.75, NULL)
                            ELSE IF(number < 7168, NULL, CAST(number AS DECIMAL(18, 2))) END,
                       CASE WHEN number < 2048 THEN CONCAT('c', CAST(number % 17 AS STRING))
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, IF(number % 10 = 0, '', CONCAT('k', CAST(number % 11 AS STRING))), NULL)
                            ELSE IF(number < 7168, NULL, 'tail') END,
                       CASE WHEN number < 2048 THEN CONCAT('v_', CAST(number % 31 AS STRING))
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, IF(number % 8 = 0, '', CONCAT('m_', CAST(number % 29 AS STRING))), NULL)
                            ELSE IF(number < 7168, NULL, CONCAT('z_', CAST(number AS STRING))) END,
                       CASE WHEN number < 2048 THEN CONCAT('str_', CAST(number AS STRING))
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, CONCAT('alt_', CAST(number AS STRING)), NULL)
                            ELSE IF(number < 7168, NULL, CONCAT('end_', CAST(number AS STRING))) END,
                       CASE WHEN number < 2048 THEN ARRAY(CAST(number AS INT), NULL)
                            WHEN number < 4096 THEN NULL
                            WHEN number < 6144 THEN IF(number % 2 = 0, ARRAY(NULL, CAST(number AS INT)), ARRAY())
                            ELSE ARRAY(CAST(-number AS INT)) END
                FROM numbers("number" = "8193")
            """
        }

        sql "DROP TABLE IF EXISTS test_dense_nullmap_v3"
        sql """
            CREATE TABLE test_dense_nullmap_v3 (
                id BIGINT NOT NULL,
                v INT NULL,
                s VARCHAR(64) NULL,
                b BOOLEAN NULL
            ) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "disable_auto_compaction" = "true",
                "storage_format" = "V3",
                "storage_page_size" = "4096"
            )
        """
        sql """
            INSERT INTO test_dense_nullmap_v3
            SELECT number,
                   CASE WHEN number < 2048 THEN CAST(number - 1024 AS INT)
                        WHEN number < 4096 THEN NULL
                        WHEN number < 6144 THEN IF(number % 2 = 0, CAST(number AS INT), NULL)
                        ELSE IF(number < 7168, NULL, CAST(-number AS INT)) END,
                   CASE WHEN number < 2048 THEN CONCAT('v3_', CAST(number % 19 AS STRING))
                        WHEN number < 4096 THEN NULL
                        WHEN number < 6144 THEN IF(number % 2 = 0, CONCAT('h_', CAST(number AS STRING)), NULL)
                        ELSE IF(number < 7168, NULL, 'end') END,
                   CASE WHEN number < 4096 THEN (number % 2 = 0)
                        ELSE IF(number % 3 = 0, NULL, TRUE) END
            FROM numbers("number" = "8193")
        """

        // Keep NULL first. In separate dictionaries, neither the literal empty string nor
        // the leading-NUL value should be shadowed by a dictionary word for the NULL row.
        for (def format in ["V2", "V3"]) {
            sql "DROP TABLE IF EXISTS test_dense_nullmap_char_${format}"
            sql """
                CREATE TABLE test_dense_nullmap_char_${format} (
                    id INT NOT NULL,
                    c CHAR(4) NULL,
                    c_nul CHAR(4) NULL,
                    arr ARRAY<INT> NULL,
                    mp MAP<INT, INT> NULL
                ) DUPLICATE KEY(id)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1", "storage_format" = "${format}")
            """
            sql """
                INSERT INTO test_dense_nullmap_char_${format}
                SELECT number + 1,
                       CASE WHEN number = 0 THEN NULL WHEN number = 1 THEN '' ELSE 'a' END,
                       CASE WHEN number = 0 THEN NULL
                            WHEN number = 1 THEN UNHEX(CONCAT('005', CAST(number + 7 AS STRING)))
                            ELSE 'a' END,
                       CASE WHEN number = 0 THEN [] WHEN number = 1 THEN [11,22,33] ELSE [42] END,
                       CASE WHEN number = 0 THEN map() WHEN number = 1 THEN map(51,61,52,62)
                            ELSE map(53,63) END
                FROM numbers("number" = "3")
            """
        }
    }

    if (phase != "reopen") {
        createAndLoad()
    }
    if (phase == "write") {
        // Physical page inspection only: no need for these fixtures on a shared cluster.
        sql "DROP TABLE IF EXISTS test_dense_nullmap_decimal"
        sql """
            CREATE TABLE test_dense_nullmap_decimal (
                id INT NOT NULL, d32 DECIMAL(9, 2) NULL, d64 DECIMAL(18, 2) NOT NULL
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "storage_format" = "V3")
        """
        sql "INSERT INTO test_dense_nullmap_decimal VALUES (1, 12.34, -1234567890.12), (2, NULL, 0.01)"
        sql "DROP TABLE IF EXISTS test_dense_nullmap_scalars"
        sql """
            CREATE TABLE test_dense_nullmap_scalars (
                id INT NOT NULL, ip4 IPV4 NULL, ip6 IPV6 NOT NULL, u UUID NULL, ts TIMESTAMPTZ(3) NULL
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "storage_format" = "V3")
        """
        sql """
            INSERT INTO test_dense_nullmap_scalars VALUES
                (1, '192.0.2.23', '2001:db8::7', '00112233-4455-6677-8899-aabbccddeeff',
                 '2024-01-02 03:04:05.123 +02:00'),
                (2, NULL, '::1', NULL, NULL)
        """
        sql "DROP TABLE IF EXISTS test_dense_nullmap_objects"
        sql """
            CREATE TABLE test_dense_nullmap_objects (
                id INT NOT NULL, b BITMAP BITMAP_UNION NOT NULL, h HLL HLL_UNION NOT NULL,
                q QUANTILE_STATE QUANTILE_UNION NOT NULL
            ) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "storage_format" = "V3")
        """
        sql """INSERT INTO test_dense_nullmap_objects
               SELECT 1, to_bitmap(7), hll_empty(), quantile_state_empty()
               UNION ALL
               SELECT 2, bitmap_from_string('1,2,3,4,5,6,7,8'), hll_empty(), quantile_state_empty()"""
        sql "set enable_agg_state=true"
        sql "DROP TABLE IF EXISTS test_dense_nullmap_agg"
        sql """
            CREATE TABLE test_dense_nullmap_agg (
                id INT NOT NULL, st AGG_STATE<avg(INT NOT NULL)> GENERIC, v INT SUM NULL
            ) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "storage_format" = "V3")
        """
        sql "INSERT INTO test_dense_nullmap_agg SELECT 1, avg_state(CAST(1 AS INT)), 2"
        for (def format in ["V2", "V3"]) {
            sql "DROP TABLE IF EXISTS test_dense_nullmap_pages_${format}"
            sql """
                CREATE TABLE test_dense_nullmap_pages_${format} (
                    id INT NOT NULL, empty_items ARRAY<VARCHAR(8)>,
                    v VARIANT<properties("variant_max_subcolumns_count" = "3")>
                ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1", "storage_format" = "${format}")
            """
            sql """INSERT INTO test_dense_nullmap_pages_${format}
                   VALUES (1, [], parse_to_variant('{"a":1,"b":2,"c":3,"d":4}'))"""
        }
    }

    if (phase != null) {
        // SQL results alone cannot distinguish a dense segment from a legacy one.
        def manifest = new File(System.getenv("DORIS_DENSE_NULLMAP_MANIFEST"))
        def be = new File(System.getProperty("DORIS_HOME"), "output/be")
        def tool = new File(be, "lib/meta_tool")
        def runTool = { List options, int expectedExit ->
            def args = [tool.absolutePath, "--logtostderr"] + options
            def process = new ProcessBuilder(args).redirectErrorStream(true).start()
            def output = process.inputStream.text
            assertEquals(expectedExit, process.waitFor(), output)
            return output
        }
        def dump = { File segment, List options, int expectedExit = 0 ->
            runTool(["--operation=show_segment_data", "--file=" + segment.absolutePath] + options, expectedExit)
        }
        def segmentFiles = { String tableName ->
            def tablets = sql_return_maparray("SHOW TABLETS FROM ${tableName}")
            assertEquals(1, tablets.size())
            def tablet = tablets[0].TabletId
            def segments = []
            new File(be, "storage/data").eachDir { shard ->
                def dir = new File(shard, tablet.toString())
                if (dir.isDirectory()) {
                    dir.eachFileRecurse { if (it.name.endsWith(".dat")) segments.add(it) }
                }
            }
            assertFalse(segments.isEmpty())
            manifest.append(segments.collect { it.canonicalPath }.sort().join("\n") + "\n")
            return segments
        }
        def scan = ["--rows=0", "--scan_segment_pages=true"]
        def emptyDir = java.nio.file.Files.createTempDirectory(manifest.parentFile.toPath(), "empty_v2").toFile()
        try {
            runTool(["--operation=gen_empty_segment", "--output_path=" + emptyDir.absolutePath], 0)
            for (def options in [[], scan]) {
                def report = dump(new File(emptyDir, "empty.dat"), options)
                assertTrue(report.contains("Num Rows: 0") && report.contains("Num Columns: 0"), report)
                assertTrue(report.contains("Status: OK"), report)
            }
        } finally {
            emptyDir.deleteDir()
        }

        // Minimal SegmentFooterPBs with a valid trailer: the inspector must reject
        // missing metadata, not just a broken checksum. Never modify a live segment.
        def inspectFooter = { List fields, String reason, byte[] prefix, List options ->
            byte[] footer = fields as byte[]
            def crc = new java.util.zip.CRC32C()
            crc.update(footer)
            def segment = File.createTempFile("dense_nullmap_footer", ".dat", manifest.parentFile)
            try {
                segment.bytes = java.nio.ByteBuffer.allocate(prefix.length + footer.length + 12)
                        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
                        .put(prefix).put(footer).putInt(footer.length).putInt((int) crc.value)
                        .put("D0R1".getBytes("US-ASCII")).array()
                def report = dump(segment, options, reason == null ? 0 : 1)
                if (reason != null) {
                    assertTrue(report.contains(reason), report)
                }
                assertEquals(reason == null, report.contains("Status: OK"), report)
                return report
            } finally {
                segment.delete()
            }
        }
        def rejectFooter = { List fields, String reason ->
            // One padding byte gives the V3 metadata region a nonzero start.
            inspectFooter(fields, reason, new byte[1], scan)
        }
        // V2, one inline INT (ColumnMetaPB.type = 5) without indexes, one row.
        rejectFooter([0x08, 1, 0x12, 2, 0x18, 5, 0x18, 1], "missing ordinal index")
        // Only V2 with zero rows can omit all columns. V3 always needs a directory.
        rejectFooter([0x08, 1, 0x18, 1], "no column meta found in footer")
        rejectFooter([0x08, 2, 0x18, 0, 0x58, 1], "external meta num_columns is 0")
        // V3, one row, col_meta_region_start = 1 but no column_meta_entries.
        rejectFooter([0x08, 2, 0x18, 1, 0x58, 1], "external meta num_columns is 0")

        // STRUCT, ARRAY and MAP cannot be leaves. Even for zero rows, a nullable
        // container needs a TINYINT NULL stream after its fields or offsets.
        def child = { int type -> [0x52, 4, 0x18, type, 0x58, 0] } // children_columns, num_rows = 0
        def item = child(5) // INT
        def offsets = child(8) // UNSIGNED_BIGINT
        def containers = [(18): item, (19): item + offsets, (20): item + item + offsets]
        containers.each { type, children ->
            rejectFooter([0x08, 1, 0x12, 2, 0x18, type, 0x18, 1], "invalid container child count")
            def column = [0x18, type, 0x38, 1] + children // is_nullable = true, missing NULL stream
            rejectFooter([0x12, column.size()] + column + [0x18, 0], "invalid container child count")
            def wrongType = column + item
            rejectFooter([0x12, wrongType.size()] + wrongType + [0x18, 0], "invalid outer NULL stream")
        }

        // Most physical checks need only a footer; index and value reads also need a body.
        def checkedPage = { int type, List typedFooter, List body = [] ->
            byte[] bytes = ([8, type, 16, body.size()] + typedFooter) as byte[]
            def buffer = java.nio.ByteBuffer.allocate(body.size() + bytes.length + 8)
                    .order(java.nio.ByteOrder.LITTLE_ENDIAN)
            buffer.put(body as byte[]).put(bytes).putInt(bytes.length)
            def crc = new java.util.zip.CRC32C()
            crc.update(buffer.array(), 0, buffer.position())
            return buffer.putInt((int) crc.value).array()
        }
        // All length-delimited fields below fit in one byte.
        def field = { int tag, List bytes -> [tag, bytes.size()] + bytes }
        def dataFooter = { int tag, int value -> field(0x3a, [8, 0, 16, 1, 24, 0, tag, value]) }
        def offsetPage = { int tail -> checkedPage(1, dataFooter(32, tail)) } // next_array_item_ordinal
        def oneRow = { List column -> [8, 1] + field(0x12, column) + [0x18, 1] }
        def emptyPage = offsetPage(0)
        def ordinalFor = { byte[] page, int pos = 0, boolean direct = true ->
            def pointer = field(0x0a, [8, pos, 16, page.length])
            field(0x42, [8, 1] + field(0x3a, field(0x0a, pointer + [16, direct ? 1 : 0])))
        }
        def ordinal = ordinalFor(emptyPage)
        def emptyInt = field(0x52, [0x18, 5, 0x28, 6, 0x38, 1, 0x58, 0])
        def noCompression = [0x30, 2]
        def offsetStream = field(0x52, [0x18, 8, 0x28, 6, 0x58, 1] + noCompression + ordinal)
        for (def column in [[0x18, 19] + emptyInt + offsetStream,
                            [0x18, 20] + emptyInt + emptyInt + offsetStream]) {
            inspectFooter(oneRow(column), null, emptyPage, scan)
            inspectFooter(oneRow(column), "invalid terminal offset", offsetPage(1), scan)
            inspectFooter(oneRow(column), "invalid terminal offset", offsetPage(1), ["--rows=1"])
        }
        rejectFooter(oneRow([0x18, 18] + emptyInt), "STRUCT field")
        inspectFooter(oneRow([0x18, 5] + ordinal), "fail to find valid type encoding", emptyPage, scan)
        inspectFooter(oneRow([0x18, 5, 0x28, 10, 0x38, 1] + ordinal),
                      "Invalid ADAPTIVE_DENSE_NULLS", emptyPage, scan)

        def scalar = [0x18, 5, 0x28, 6] + ordinal
        // DataPageFooterPB.is_dense_null (5) requires a DATA_PAGE and the
        // wrapper (10), but the wrapper also permits compact fallback pages.
        def legacy = scalar + noCompression + [0x38, 1]
        def wrapped = [0x18, 5, 0x28, 10, 0x38, 1, 0xf0, 1, 6] + noCompression + ordinal
        inspectFooter(oneRow(legacy), "Dense NULL page", checkedPage(1, dataFooter(40, 1)), scan)
        inspectFooter(oneRow(wrapped), "invalid data page", checkedPage(3, dataFooter(40, 1)), scan)
        def compactPage = checkedPage(1, dataFooter(40, 0))
        def compact = inspectFooter(oneRow(wrapped), null, compactPage, scan)
        assertTrue(compact.contains("dense_null_pages=0"), compact)

        // The physical scan checks the footer, not the slot array. The two
        // three-byte varints below encode 65536 and 65537 respectively.
        def adaptiveInt = [0x18, 5, 0x28, 10, 0x38, 1, 0xf0, 1, 2] + noCompression
        def checkCount = { List countBytes, int denseFlag, int mapSize, List body, String reason ->
            def typed = field(0x3a, [8, 0, 16] + countBytes + [24, mapSize, 40, denseFlag])
            def data = checkedPage(1, typed, body)
            def rows = countBytes == [0] ? [1] : countBytes
            inspectFooter([8, 1] + field(0x12, adaptiveInt + ordinalFor(data)) + [24] + rows,
                          reason, data, scan)
        }
        checkCount([0], 1, 0, [], "Invalid dense NULL page row count 0")
        checkCount([128, 128, 4], 1, 0, [], null)
        checkCount([129, 128, 4], 1, 0, [], "Invalid dense NULL page row count 65537")
        checkCount([129, 128, 4], 0, 0, [], null)
        checkCount([1], 1, 2, [0, 0], "invalid dense NULL map size")
        checkCount([1], 1, 1, [], "invalid dense NULL map size")

        // A one-slot PLAIN page is valid on its own, but cannot cover two rows.
        def intPage = { int first ->
            checkedPage(1, field(0x3a, [8, first, 16, 1, 24, 0, 40, 1]), [1, 0, 0, 0, 42, 0, 0, 0])
        }
        def single = intPage(0)
        def inline = { List col, int rows -> [8, 1] + field(0x12, col) + [24, rows] }
        inspectFooter(inline(adaptiveInt + ordinalFor(single), 2), "invalid ordinal range", single, scan)

        // Ordinal keys are length-prefixed big-endian uint64, followed by
        // (offset, size) varints. All pointers in these tiny files fit in one byte.
        def indexed = { List pages, List keys, List refs, int role = 2, boolean typed = true ->
            def bytes = []
            def pointers = pages.collect { page ->
                def pointer = [bytes.size(), page.length]
                bytes.addAll(page.toList())
                pointer
            }
            def entries = []
            keys.eachWithIndex { key, i ->
                entries.addAll([8, 0, 0, 0, 0, 0, 0, 0, key] + pointers[refs[i]])
            }
            def indexPage = checkedPage(role, typed ? field(0x42, [8, keys.size(), 16, 1]) : [], entries)
            def index = ordinalFor(indexPage, bytes.size(), false)
            return [index, (bytes + indexPage.toList()) as byte[]]
        }
        def checkIndex = { List stream, int rows, String reason ->
            inspectFooter(inline(adaptiveInt + stream[0], rows), reason, stream[1], scan)
        }
        checkIndex(indexed([], [], []), 1, "does not cover row zero")
        checkIndex(indexed([], [], [], 1), 1, "invalid ordinal index page")
        checkIndex(indexed([], [], [], 2, false), 1, "invalid ordinal index page")
        checkIndex(indexed([intPage(1), intPage(2)], [1, 2], [0, 1]), 3, "does not cover row zero")
        checkIndex(indexed([single], [0, 1], [0, 0]), 2, "invalid ordinal range")
        checkIndex(indexed([single, intPage(1)], [0, 1], [0, 1]), 2, null)

        // One item total. Keep the terminal offset correct while varying
        // intermediate ends, including equal ends for empty collections.
        def checkEnds = { List ends, String reason ->
            def pages = []
            ends.eachWithIndex { next, i ->
                def extra = next == null ? [] : [32, next]
                pages.add(checkedPage(1, field(0x3a, [8, i, 16, 1, 24, 0] + extra)))
            }
            def keys = (0..<ends.size()).toList()
            def (index, bytes) = indexed(pages, keys, keys)
            def stream = field(0x52, [24, 8, 40, 6, 88, ends.size()] + noCompression + index)
            def element = field(0x52, adaptiveInt + [88, 1] + ordinalFor(single, bytes.length))
            byte[] prefix = (bytes.toList() + single.toList()) as byte[]
            for (def col in [[24, 19] + element + stream, [24, 20] + element + element + stream]) {
                inspectFooter(inline(col, ends.size()), reason, prefix, scan)
            }
        }
        checkEnds([1, 1], null)
        checkEnds([2, 1], "invalid offset page end")
        checkEnds([null, 1], "invalid offset page end")
        checkEnds([1, 0, 1], "invalid offset page end")

        // Real PLAIN cells in an external V3 directory, without changing the
        // FE's date conversion policy. DATE takes three bytes, DATEV2 four.
        def packedDate = (2024 << 9) | (2 << 5) | 29
        def dateBytes = [packedDate & 255, (packedDate >> 8) & 255, packedDate >> 16]
        def dateBody = [1, 0, 0, 0] + dateBytes
        def datePage = checkedPage(1, dataFooter(40, 0), dateBody)
        def dateV2Page = checkedPage(1, dataFooter(40, 0), dateBody + [0])
        def dateMeta = { int id, int type, List index ->
            [8, id, 16, id, 24, type, 40, 2, 56, 1, 88, 1] + noCompression + index
        }
        def dateV1Meta = dateMeta(0, 14, ordinalFor(datePage))
        def dateV2Meta = dateMeta(1, 28, ordinalFor(dateV2Page, datePage.length))
        def datePages = datePage.toList() + dateV2Page.toList()
        def directory = [8, 2, 24, 1, 88, datePages.size()] +
                field(0x62, [8, 0, 16, dateV1Meta.size()]) + field(0x62, [8, 1, 16, dateV2Meta.size()])
        def dates = inspectFooter(directory, null, (datePages + dateV1Meta + dateV2Meta) as byte[], ["--rows=1"])
        assertEquals(["[0] 2024-02-29", "[0] " + packedDate],
                     dates.readLines().collect { it.trim() }.findAll { it.startsWith("[0] ") })

        // Wrapped VARCHAR (17) with DICT (5). Both pointers have valid CRCs, so
        // the inspector must distinguish page roles without reading any values.
        def adaptiveDict = [0x18, 17, 0x28, 10, 0x38, 1, 0xf0, 1, 5] + noCompression
        def dictionary = { int codec -> checkedPage(3, field(0x4a, [8, codec])) }
        def checkDict = { byte[] data, byte[] dict, String reason ->
            def ref = field(0x4a, [8, data.length, 16, dict.length])
            byte[] prefix = (data.toList() + dict.toList()) as byte[]
            inspectFooter(oneRow(adaptiveDict + ordinalFor(data) + ref), reason, prefix, scan)
        }
        inspectFooter(oneRow(adaptiveDict + ordinal), "missing dictionary page", compactPage, scan)
        inspectFooter(oneRow([0x18, 17, 0x28, 5] + noCompression + ordinal), null, compactPage, scan)
        checkDict(dictionary(2), dictionary(2), "invalid data page")
        checkDict(checkedPage(1, []), dictionary(2), "invalid data page")
        for (def invalid in [compactPage, checkedPage(3, []), checkedPage(3, field(0x4a, [])),
                             dictionary(3), dictionary(5)]) { // PREFIX and DICT cannot supply words
            checkDict(compactPage, invalid, "invalid dictionary page")
        }
        for (def codec in [2, 8, 9]) { // PLAIN, PLAIN_V2, PLAIN_V3
            checkDict(compactPage, dictionary(codec), null)
        }
        inspectFooter(oneRow(scalar), "unknown compression type", emptyPage, scan)
        inspectFooter(oneRow(scalar + noCompression + field(0x42, [8, 0])),
                      "invalid column index type", emptyPage, scan)
        // A VARIANT (35) with no keys still needs one MAP offset per root row.
        def variantRoot = [0x18, 35, 0x28, 5] + noCompression + ordinal
        def bucket = { int count, List stream ->
            field(0x52, [0x18, 20, 0x58, count] + emptyInt + emptyInt + stream)
        }
        inspectFooter(oneRow(variantRoot + bucket(0, field(0x52, [0x18, 8, 0x28, 6, 0x58, 0]))),
                      "VARIANT MAP", emptyPage, scan)
        inspectFooter(oneRow(variantRoot + bucket(1, offsetStream)), null, emptyPage, scan)

        // AGG_STATE (36), function_name (19). Only a nullable argument selects
        // ARRAY storage here. The real avg state below is the scalar counterpart.
        def arrayState = [0x18, 36, 0x28, 2, 0x9a, 1, 9] + "array_agg".getBytes("US-ASCII").toList() +
                         emptyInt + offsetStream
        def stateReport = inspectFooter(oneRow(arrayState), null, emptyPage, scan)
        assertTrue(stateReport.contains("Sub-columns: 2") && stateReport.contains("summary pages=1 valid=1"), stateReport)
        inspectFooter(oneRow(arrayState + ordinal), "container aggregate state", emptyPage, scan)

        def inspectTable = { String tableName, List<String> expectedLayouts ->
            def segments = segmentFiles(tableName)
            segments.each { segment ->
                def output = dump(segment, scan)
                // A container can have no physical pages of its own. Match each summary
                // to the immediately preceding column header, not to its parent.
                def layouts = output.split(/(?m)^ *=== /).findResults { section ->
                    def encoding = section =~ /encoding=([A-Z0-9_]+)(?:\(([A-Z0-9_]+)\))?/
                    if (!encoding.find()) {
                        return null
                    }
                    def dense = section =~ /dense_null_pages=([0-9]+)/
                    def hasDense = dense.find() && dense.group(1).toInteger() > 0
                    assertEquals(hasDense, encoding.group(1) == "ADAPTIVE_DENSE_NULLS", section)
                    return hasDense ? "dense:" + encoding.group(2) : encoding.group(1)
                }
                logger.info("${phase} ${tableName}: ${segment} ${layouts}")
                assertEquals(expectedLayouts, layouts)
            }
            return segments
        }
        def arrays = inspectTable("test_dense_nullmap", [
            "BIT_SHUFFLE",
            "dense:BIT_SHUFFLE",
            "dense:BIT_SHUFFLE",
            "dense:RLE",
            "dense:BIT_SHUFFLE",
            "dense:BIT_SHUFFLE",
            "dense:BIT_SHUFFLE",
            "DICT_ENCODING", // CHAR keeps compact NULLs
            "dense:DICT_ENCODING",
            "dense:DICT_ENCODING",
            "UNKNOWN", // ARRAY outer meta uses DEFAULT_ENCODING
            "dense:BIT_SHUFFLE", // ARRAY item INT
            "BIT_SHUFFLE", // ARRAY length UNSIGNED_BIGINT
            "BIT_SHUFFLE" // ARRAY outer nullmap TINYINT
        ])
        inspectTable("test_dense_nullmap_v3", [
            "PLAIN",
            "dense:PLAIN",
            "dense:DICT_ENCODING",
            "dense:RLE"
        ])
        for (def format in ["V2", "V3"]) {
            def plain = format == "V2" ? "BIT_SHUFFLE" : "PLAIN"
            def dense = "dense:" + plain
            def files = inspectTable("test_dense_nullmap_char_${format}", [
                plain, "DICT_ENCODING", "DICT_ENCODING",
                "UNKNOWN", dense, "BIT_SHUFFLE", plain,
                "UNKNOWN", dense, dense, "BIT_SHUFFLE", plain
            ])
            // The flattened values alone cannot distinguish which parent was empty.
            assertEquals(1, files.size())
            def starts = dump(files[0], ["--rows=-1"]).split(/(?m)^ *=== /)
                    .findAll { it.contains("type=UNSIGNED_BIGINT,") }
                    .collect { section -> section.readLines().collect { it.trim() }.findAll { it.startsWith("[") } }
            assertEquals([["[0] 0", "[1] 0", "[2] 3"], ["[0] 0", "[1] 0", "[2] 2"]], starts)
            // Only ARRAY elements and MAP keys/values use two-digit integers in this fixture.
            def elements = { List options ->
                dump(files[0], options).findAll(/(?m)^ +\[\d+\] (\d\d)$/) { line, value -> value.toInteger() }
            }
            assertEquals([11, 22, 33, 42, 51, 52, 53, 61, 62, 63], elements(["--rows=-1"]))
            assertEquals([], elements(["--rows=1"]))
            assertEquals([11, 22, 33, 51, 52, 61, 62], elements(["--row_start=1", "--rows=1"]))
            assertEquals([42, 53, 63], elements(["--row_start=2", "--rows=1"]))
        }
        inspectTable("test_dense_nullmap_agg", ["PLAIN", "PLAIN_ENCODING_V3", "dense:PLAIN"])

        def decimals = segmentFiles("test_dense_nullmap_decimal")
        assertEquals(1, decimals.size())
        def values = dump(decimals[0], ["--rows=-1"])
        for (def expected in ["[0] 12.34", "[1] NULL", "[0] -1234567890.12", "[1] 0.01"]) {
            assertTrue(values.readLines().any { it.trim() == expected }, values)
        }

        def scalars = segmentFiles("test_dense_nullmap_scalars")
        assertEquals(1, scalars.size())
        def scalarScan = dump(scalars[0], scan)
        assertTrue(scalarScan.contains("Version: 2") && scalarScan.contains("Columns Checked: 5"), scalarScan)
        for (def type in ["IPV4", "IPV6", "UUID", "TIMESTAMPTZ"]) {
            assertTrue(scalarScan.contains("type=" + type + ","), scalarScan)
        }
        def scalarRows = dump(scalars[0], ["--rows=-1"]).readLines().collect { it.trim() }
        assertEquals(["[0] 1", "[0] 192.0.2.23", "[0] 2001:db8::7",
                      "[0] 00112233-4455-6677-8899-aabbccddeeff", "[0] 2024-01-02 01:04:05.123+00:00"],
                     scalarRows.findAll { it.startsWith("[0] ") })
        assertEquals(["[1] 2", "[1] NULL", "[1] ::1", "[1] NULL", "[1] NULL"],
                     scalarRows.findAll { it.startsWith("[1] ") })

        def objects = segmentFiles("test_dense_nullmap_objects")
        assertEquals(1, objects.size())
        def objectScan = dump(objects[0], scan)
        assertTrue(objectScan.contains("Columns Checked: 4"), objectScan)
        // The tool's default bitmap serializer uses SET + count + uint64 values,
        // even for 7 alone. Empty HLL is one byte, empty quantile has float 2048 first.
        def objectRows = dump(objects[0], ["--rows=-1"]).readLines().collect { it.trim() }
        assertEquals(["[0] '\\x05\\x01\\x07\\0\\0\\0\\0\\0\\0\\0'", "[0] '\\0'", "[0] '\\0\\0\\0E\\0'"],
                     objectRows.findAll { it.startsWith("[0] '") })
        // The 50-byte display limit fits six of the eight SET elements, in any order.
        def bitmap = objectRows.find { it.startsWith("[1] '\\x05\\x08") }
        assertTrue(bitmap != null && bitmap.endsWith("...'") && bitmap.count('\\0') == 42, objectRows.toString())

        // V2 stores the sparse stream after the VARIANT root, not under it.
        def v2 = segmentFiles("test_dense_nullmap_pages_V2")
        assertEquals(1, v2.size())
        def physical = dump(v2[0], scan)
        def rootStart = physical.indexOf("type=VARIANT")
        def sparseStart = physical.indexOf("__DORIS_VARIANT_SPARSE__")
        assertTrue(rootStart >= 0 && sparseStart > rootStart, physical)
        def v2Root = physical.substring(rootStart, sparseStart)
        assertTrue(v2Root.contains("summary pages=1 valid=1"), v2Root)
        assertFalse(v2Root.contains("Sub-columns:"), v2Root)
        assertTrue(physical.substring(sparseStart).contains("summary pages=1 valid=1"), physical)
        assertTrue(physical.contains("Status: OK"), physical)
        def display = dump(v2[0], ["--rows=1"], 1)
        assertTrue(display.contains("cannot display values") && display.contains("VARIANT"), display)

        def files = segmentFiles("test_dense_nullmap_pages_V3")
        assertEquals(1, files.size())
        def v3Display = dump(files[0], ["--rows=1"], 1)
        assertTrue(v3Display.contains("cannot display values") && v3Display.contains("VARIANT"), v3Display)
        def report = dump(files[0], scan)
        assertTrue(report.contains("__DORIS_VARIANT_SPARSE__"), report)
        // The empty element dictionary has no ordinal index. The VARIANT root has
        // both an ordinal index and physical children. Neither dictionary may be skipped.
        def dictionaries = report.findAll(/Dictionary Page: offset=(\d+), size=(\d+)/) {
            line, offset, size -> [offset.toLong(), size.toLong()]
        }
        assertTrue(dictionaries.size() >= 2, report)
        def root = report.substring(report.indexOf("type=VARIANT"), report.indexOf("__DORIS_VARIANT_SPARSE__"))
        assertTrue(root.contains("summary pages=1 valid=1"), root)
        assertTrue(root.contains("dict offset=" + dictionaries[1][0]), root)
        def withBadChecksum = { File source, long last, Closure check ->
            def copy = File.createTempFile("dense_nullmap_crc", ".dat", manifest.parentFile)
            try {
                copy.bytes = source.bytes
                new RandomAccessFile(copy, "rw").withCloseable { file ->
                    file.seek(last)
                    def crc = file.readUnsignedByte()
                    file.seek(last)
                    file.writeByte(crc ^ 1)
                }
                check(copy)
            } finally {
                copy.delete()
            }
        }
        dictionaries.take(2).each { page ->
            withBadChecksum(files[0], page[0] + page[1] - 1) { copy ->
                def failure = dump(copy, scan, 1)
                assertTrue(failure.contains("dict_bad=true"), failure)
            }
        }
        // 8193 rows fill one 64 KiB offset page and one final offset. Damage
        // only the latter: reading the first array [0, NULL] must not touch it.
        def arrayScan = dump(arrays[0], scan)
        def tail = arrayScan.substring(arrayScan.indexOf("type=ARRAY")) =~
                /page=1 ordinals=8192\.\.8192 offset=(\d+) size=(\d+)/
        assertTrue(tail.find(), arrayScan)
        withBadChecksum(arrays[0], tail.group(1).toLong() + tail.group(2).toLong() - 1) { copy ->
            def prefix = dump(copy, ["--rows=1"])
            def items = prefix.substring(prefix.indexOf("type=ARRAY"))
            assertTrue(items.contains("[0] 0") && items.contains("[1] NULL"), prefix)
            for (def options in [scan, ["--row_start=8192", "--rows=1"]]) {
                def failure = dump(copy, options, 1)
                assertTrue(failure.contains("invalid last offset page"), failure)
            }
        }
    }

    for (def format in ["V2", "V3"]) {
        // Keep comparisons on the CHAR slot rather than rewriting them to length(c).
        "qt_char_eq_${format}" """
            SELECT /*+ SET_VAR(disable_nereids_expression_rules='STRING_EMPTY_TO_LENGTH') */
                   id FROM test_dense_nullmap_char_${format} WHERE c = '' ORDER BY id
        """
        "qt_char_ne_${format}" """
            SELECT /*+ SET_VAR(disable_nereids_expression_rules='STRING_EMPTY_TO_LENGTH') */
                   id FROM test_dense_nullmap_char_${format} WHERE c <> '' ORDER BY id
        """
        "qt_char_gt_${format}" "SELECT id FROM test_dense_nullmap_char_${format} WHERE c > '' ORDER BY id"
        "qt_char_le_${format}" "SELECT id FROM test_dense_nullmap_char_${format} WHERE c <= '' ORDER BY id"
        "qt_char_a_${format}" "SELECT id FROM test_dense_nullmap_char_${format} WHERE c = 'a' ORDER BY id"
        "qt_char_nul_eq_${format}" """
            SELECT /*+ SET_VAR(disable_nereids_expression_rules='STRING_EMPTY_TO_LENGTH') */
                   id FROM test_dense_nullmap_char_${format} WHERE c_nul = '' ORDER BY id
        """
        "qt_char_nul_ne_${format}" """
            SELECT /*+ SET_VAR(disable_nereids_expression_rules='STRING_EMPTY_TO_LENGTH') */
                   id FROM test_dense_nullmap_char_${format} WHERE c_nul <> '' ORDER BY id
        """
    }

    qt_totals """
        SELECT COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v),
               COUNT(w), SUM(w), MIN(w), MAX(w),
               COUNT(b), SUM(IF(b, 1, 0)),
               COUNT(d), ROUND(SUM(d), 2),
               COUNT(dt), MIN(dt), MAX(dt),
               COUNT(dec), SUM(dec),
               COUNT(c), MIN(c), MAX(c),
               COUNT(s), SUM(LENGTH(s)),
               COUNT(t), SUM(LENGTH(t)),
               COUNT(arr), SUM(ARRAY_SIZE(arr))
        FROM test_dense_nullmap
    """
    // Swapping two non-NULL rows preserves totals. Check every id and all its
    // values, including NULL positions, on the same files after reopen.
    qt_alignment """
        WITH src AS (
            SELECT id, id % 8193 AS i, v, w, b, d, dt, dec, c, s, t, arr FROM test_dense_nullmap
        ), expected AS (
            SELECT id, v, w, b, d, dt, dec, c, s, t, arr,
                   CASE WHEN i < 2048 THEN i - 1024
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN i
                        WHEN i >= 7168 THEN -i END AS ev,
                   CASE WHEN i < 2048 OR i >= 7168 THEN i * 1000000000
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN i * -1000000000 END AS ew,
                   CASE WHEN i < 2048 THEN (i % 3 = 0)
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN (i % 5 = 0)
                        WHEN i >= 7168 THEN (i % 2 = 1) END AS eb,
                   CASE WHEN i < 2048 THEN CAST(i AS DOUBLE) * 0.5
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN CAST(-i AS DOUBLE) * 0.25
                        WHEN i >= 7168 THEN CAST(i AS DOUBLE) * 1.5 END AS ed,
                   CASE WHEN i < 2048 THEN DATE_ADD(CAST('2024-01-01' AS DATEV2), INTERVAL CAST(i % 365 AS INT) DAY)
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN DATE_ADD(CAST('2025-01-01' AS DATEV2), INTERVAL CAST(i % 180 AS INT) DAY)
                        WHEN i >= 7168 THEN CAST('2026-06-15' AS DATEV2) END AS edt,
                   CASE WHEN i < 2048 THEN CAST(i AS DECIMAL(18, 2)) + 0.25
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN CAST(-i AS DECIMAL(18, 2)) - 0.75
                        WHEN i >= 7168 THEN CAST(i AS DECIMAL(18, 2)) END AS edec,
                   CASE WHEN i < 2048 THEN CONCAT('c', CAST(i % 17 AS STRING))
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN IF(i % 10 = 0, '', CONCAT('k', CAST(i % 11 AS STRING)))
                        WHEN i >= 7168 THEN 'tail' END AS ec,
                   CASE WHEN i < 2048 THEN CONCAT('v_', CAST(i % 31 AS STRING))
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN IF(i % 8 = 0, '', CONCAT('m_', CAST(i % 29 AS STRING)))
                        WHEN i >= 7168 THEN CONCAT('z_', CAST(i AS STRING)) END AS es,
                   CASE WHEN i < 2048 THEN CONCAT('str_', CAST(i AS STRING))
                        WHEN i BETWEEN 4096 AND 6143 AND i % 2 = 0 THEN CONCAT('alt_', CAST(i AS STRING))
                        WHEN i >= 7168 THEN CONCAT('end_', CAST(i AS STRING)) END AS et,
                   CASE WHEN i < 2048 THEN ARRAY(CAST(i AS INT), NULL)
                        WHEN i BETWEEN 4096 AND 6143 THEN IF(i % 2 = 0, ARRAY(NULL, CAST(i AS INT)), ARRAY())
                        WHEN i >= 6144 THEN ARRAY(CAST(-i AS INT)) END AS earr
            FROM src
        )
        SELECT MIN(id), MAX(id), COUNT(DISTINCT id),
               SUM(IF((v <=> ev) AND (w <=> ew) AND (b <=> eb) AND (d <=> ed)
                      AND (dt <=> edt) AND (dec <=> edec) AND (c <=> ec)
                      AND (s <=> es) AND (t <=> et) AND (arr <=> earr), 0, 1))
        FROM expected
    """
    qt_nulls "SELECT id DIV 2048 AS p, v IS NULL AS n, COUNT(*) FROM test_dense_nullmap GROUP BY p, n ORDER BY p, n"
    qt_boundaries """
        SELECT id, v, w, b, d, dt, dec, c, s, t, arr FROM test_dense_nullmap
        WHERE id IN (0, 1024, 2047, 2048, 4095, 4096, 4097, 6143, 6144,
                     7167, 7168, 8191, 8192, 8193, 10241, 12289, 15361, 16385)
        ORDER BY id
    """
    qt_null_filter "SELECT COUNT(*), SUM(id) FROM test_dense_nullmap WHERE v IS NULL"
    qt_value_filter "SELECT COUNT(*), SUM(v), SUM(w), COUNT(s) FROM test_dense_nullmap WHERE v IS NOT NULL"
    qt_sparse "SELECT id, v, w, c, s FROM test_dense_nullmap WHERE v IN (-8192, -1) OR w = -4096000000000 OR s = 'z_8192' ORDER BY id"
    qt_zero "SELECT COUNT(*), MIN(id), MAX(id) FROM test_dense_nullmap WHERE v = 0"
    qt_empty_str "SELECT COUNT(*), MIN(id), MAX(id) FROM test_dense_nullmap WHERE s = '' OR c = ''"
    qt_v3 """
        SELECT COUNT(*), COUNT(v), SUM(v), COUNT(s), SUM(LENGTH(s)), COUNT(b), SUM(IF(b, 1, 0))
        FROM test_dense_nullmap_v3
    """
    qt_v3_sparse "SELECT id, v, s, b FROM test_dense_nullmap_v3 WHERE id IN (0, 2047, 2048, 4096, 4097, 7168, 8192) ORDER BY id"
}
