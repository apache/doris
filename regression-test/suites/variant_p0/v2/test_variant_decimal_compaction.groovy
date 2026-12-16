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

suite("test_variant_decimal_compaction", "p0,nonConcurrent") {
    // Full compaction keeps the visible version, so both queries must read storage.
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "SET enable_decimal256 = true"
    sql "DROP TABLE IF EXISTS test_variant_decimal_compaction"
    sql """
        CREATE TABLE test_variant_decimal_compaction (
            id INT,
            v VARIANT<PROPERTIES("variant_max_subcolumns_count" = "8",
                                 "variant_enable_doc_mode" = "false",
                                 "variant_doc_materialization_min_rows" = "0")>
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "variant_escape_dots_in_keys" = "true")
    """

    // Separate rowsets infer different scales for the same materialized paths.
    sql """
        INSERT INTO test_variant_decimal_compaction VALUES
            (1, JSON_OBJECT('n', CAST('1.23' AS DECIMAL(10, 2)),
                            'a', ARRAY(CAST('1.23' AS DECIMAL(10, 2)), NULL),
                            'wide', CAST('-999999999999999999999999999999999999.99' AS DECIMAL(38, 2))))
    """
    sql """
        INSERT INTO test_variant_decimal_compaction VALUES
            (2, JSON_OBJECT('n', CAST('1.2345' AS DECIMAL(10, 4)),
                            'a', ARRAY(CAST('1.2345' AS DECIMAL(10, 4)), NULL),
                            'wide', CAST('0.0001' AS DECIMAL(38, 4)))),
            (3, NULL)
    """

    // Materialized and sparse paths can render equal decimals with different trailing zeros.
    // Compare at the maximum input scale, with room for all 36 integer digits of the wide path.
    // The regression framework compares DECIMAL cells as doubles. Render normalized
    // scalars as strings so even the fractional digits of the wide value are checked.
    def query = '''
        WITH paths AS (
            SELECT id, v, CAST(v['n'] AS DECIMAL(16, 6)) AS n, VARIANT_TYPE(v['n']) AS n_type,
                   CAST(v['a'] AS ARRAY<DECIMAL(16, 6)>) AS a, VARIANT_TYPE(v['a'][1]) AS a_type,
                   CAST(v['wide'] AS DECIMAL(42, 6)) AS wide, VARIANT_TYPE(v['wide']) AS wide_type
            FROM test_variant_decimal_compaction
        )
        SELECT id, JSON_KEYS(v), CAST(n AS STRING), n_type, a, a_type,
               CAST(wide AS STRING), wide_type, v IS NULL,
               (CAST(JSON_EXTRACT(v, '$.n') AS DECIMAL(16, 6)) <=> n)
               AND (CAST(JSON_EXTRACT(v, '$.a') AS ARRAY<DECIMAL(16, 6)>) <=> a)
               AND (CAST(JSON_EXTRACT(v, '$.wide') AS DECIMAL(42, 6)) <=> wide) AS root_matches_paths
        FROM paths ORDER BY id
    '''
    qt_before query

    def tablet = sql_return_maparray("SHOW TABLETS FROM test_variant_decimal_compaction")[0]
    def backendIdToIp = [:]
    def backendIdToHttpPort = [:]
    getBackendIpHttpPort(backendIdToIp, backendIdToHttpPort)
    def rowsets = {
        def backendId = "${tablet.BackendId}"
        def (code, out, err) = be_show_tablet_status(backendIdToIp[backendId],
                backendIdToHttpPort[backendId], tablet.TabletId)
        assertEquals(0, code, err)
        return parseJson(out.trim()).rowsets
    }
    def inputs = rowsets()
    assertTrue(inputs.any { it.startsWith("[2-2] ") })
    assertTrue(inputs.any { it.startsWith("[3-3] ") })
    trigger_and_wait_compaction("test_variant_decimal_compaction", "full")
    assertTrue(rowsets().any { it ==~ /\[[012]-3\] .*/ })

    qt_after query

    // Merge the compacted paths with a fresh rowset that infers decimal paths again.
    sql """
        INSERT INTO test_variant_decimal_compaction VALUES
            (4, JSON_OBJECT('n', CAST('2.345678' AS DECIMAL(10, 6)),
                            'a', ARRAY(CAST('-2.345678' AS DECIMAL(10, 6)), NULL),
                            'wide', CAST('0.000001' AS DECIMAL(38, 6))))
    """
    qt_before_second_compaction query

    def secondInputs = rowsets()
    assertTrue(secondInputs.any { it ==~ /\[[012]-3\] .*/ })
    assertTrue(secondInputs.any { it.startsWith("[4-4] ") })
    trigger_and_wait_compaction("test_variant_decimal_compaction", "full")
    // A single segment confirms the rewrite merged the two inputs' segment data.
    def secondOutput = rowsets()
    assertTrue(secondOutput.any { it ==~ /\[[012]-4\] 1 DATA .*/ },
            "Expected one rewritten segment after the second full compaction: ${secondOutput}")

    qt_after_second_compaction query

    // SEARCH needs the numeric index after rewriting a higher-scale rowset first.
    sql "DROP TABLE IF EXISTS test_variant_decimal_search"
    sql """
        CREATE TABLE test_variant_decimal_search (
            id INT,
            v VARIANT<PROPERTIES("variant_max_subcolumns_count" = "8",
                                 "variant_enable_doc_mode" = "false",
                                 "variant_doc_materialization_min_rows" = "0")>,
            INDEX idx_v(v) USING INVERTED
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "variant_escape_dots_in_keys" = "true")
    """
    sql """
        INSERT INTO test_variant_decimal_search VALUES
            (1, JSON_OBJECT('n', CAST('2.3400' AS DECIMAL(10, 4)))),
            (2, JSON_OBJECT('n', CAST('7.8900' AS DECIMAL(10, 4))))
    """
    sql """
        INSERT INTO test_variant_decimal_search VALUES
            (3, JSON_OBJECT('n', CAST('-1.23' AS DECIMAL(10, 2))))
    """
    def searchQuery = """
        SELECT id, CAST(CAST(v['n'] AS DECIMAL(38, 4)) AS STRING)
        FROM test_variant_decimal_search WHERE SEARCH('v.n:*') ORDER BY id
    """
    qt_search_before searchQuery
    trigger_and_wait_compaction("test_variant_decimal_search", "full")
    qt_search_after searchQuery
}
