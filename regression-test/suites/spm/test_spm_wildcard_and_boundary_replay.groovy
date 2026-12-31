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

import org.apache.doris.regression.util.JdbcUtils

suite("test_spm_wildcard_and_boundary_replay", "spm") {
    sql "SET enable_sql_cache=false"
    sql "SET enable_spm_fallback=false"
    sql "DROP TABLE IF EXISTS spm_wildcard_t"
    sql """CREATE TABLE spm_wildcard_t (id INT, k INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "DROP TABLE IF EXISTS spm_wildcard_u"
    sql """CREATE TABLE spm_wildcard_u (id INT, `k + 1` INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_wildcard_t VALUES (1,1),(2,2),(3,-1)"
    sql "INSERT INTO spm_wildcard_u VALUES (1,100),(2,0)"

    def create = { String text ->
        sql('CREATE SESSION BASELINE PLAN "' + text + '"')[0][0] as Long
    }
    def hit = { String text, long id ->
        assertTrue(sql("EXPLAIN " + text).toString().contains("SPM baseline hit: id=${id},"))
    }

    def miss = { String text, long id ->
        assertFalse(sql("EXPLAIN " + text).toString().contains("SPM baseline hit: id=${id},"))
    }

    // INDEX is preserved in the frozen SQL; the unchanged bind now hits.
    // The caller's ORDER BY now resolves to u's column
    // instead of the computed label that s.* used to export.
    String bind = "SELECT s.* FROM (SELECT id, k + 1 FROM spm_wildcard_t INDEX spm_wildcard_t) s" +
            " JOIN spm_wildcard_u u ON s.id = u.id ORDER BY `k + 1` LIMIT 1"
    String caller = bind.replace("id, k + 1", "id, k + 2")
    sql "SET enable_spm_rewrite=false"
    qt_native_wildcard caller
    long id = create(bind)
    try {
        sql "SET enable_spm_rewrite=true"
        hit(bind, id)
        qt_original_raw_star bind
        assertFalse(sql("EXPLAIN " + caller).toString().contains("SPM baseline hit:"))
        qt_rejected_raw_star caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    // The qualified ORDER BY still binds to the base column, but s.* exposes
    // the changed derived header. The expanded frozen projection must realign it.
    String qualified = bind.replace("ORDER BY `k + 1`", "ORDER BY u.`k + 1`")
    String qualifiedCaller = qualified.replace("id, k + 1", "id, k + 2")
    long qualifiedId = create(qualified)
    try {
        hit(qualified, qualifiedId)
        hit(qualifiedCaller, qualifiedId)
        def (rows, meta) = JdbcUtils.executeToList(context.getConnection(), qualifiedCaller)
        assertEquals("k + 2", meta.getColumnLabel(2))
        qt_qualified_raw_star qualifiedCaller
    } finally {
        sql "DROP BASELINE PLAN ${qualifiedId}"
    }

    // A stable explicit output label still must be returned by the frozen path.
    String stable = qualified.replace("id, k + 1", "id, k + 1 AS v")
    String stableCaller = stable.replace("id, k + 1", "id, k + 2")
    long stableId = create(stable)
    try {
        hit(stableCaller, stableId)
        def (rows, meta) = JdbcUtils.executeToList(context.getConnection(), stableCaller)
        assertEquals("v", meta.getColumnLabel(2))
    } finally {
        sql "DROP BASELINE PLAN ${stableId}"
    }

    // ORDERED is an output-preserving wrapper around a derived SELECT. The
    // caller's computed column label must be visible through it.
    String hinted = "SELECT * FROM (SELECT /*+ ORDERED */ k + 1 FROM spm_wildcard_t) s"
    String hintedCaller = hinted.replace("k + 1", "k + 2")
    sql "SET enable_spm_rewrite=false"
    def (hintedNativeRows, hintedNativeMeta) = JdbcUtils.executeToList(context.getConnection(), hintedCaller)
    long hintedId = create(hinted)
    try {
        sql "SET enable_spm_rewrite=true"
        hit(hintedCaller, hintedId)
        def (hintedRows, hintedMeta) = JdbcUtils.executeToList(context.getConnection(), hintedCaller)
        assertEquals(hintedNativeRows.collect { it.toString() }.sort(),
                hintedRows.collect { it.toString() }.sort())
        assertEquals("k + 2", hintedNativeMeta.getColumnLabel(1))
        assertEquals(hintedNativeMeta.getColumnLabel(1), hintedMeta.getColumnLabel(1))
        order_qt_hint_star_label hintedCaller
    } finally {
        sql "DROP BASELINE PLAN ${hintedId}"
    }

    // The frozen INDEX path preserves the exact MARK_SLOT label. Unlike identifier
    // resolution, the exposed mark slot's column label retains its exact spelling.
    String mark = "SELECT * FROM spm_wildcard_t INDEX spm_wildcard_t" +
            " CROSS MARK JOIN spm_wildcard_u MARK_SLOT mixed"
    String markCaller = mark.replace("mixed", "Mixed")
    long markId = create(mark)
    try {
        hit(mark, markId)
        sql "SET enable_spm_rewrite=false"
        def (markNativeRows, markNativeMeta) = JdbcUtils.executeToList(context.getConnection(), markCaller)
        sql "SET enable_spm_rewrite=true"
        assertFalse(sql("EXPLAIN " + markCaller).toString().contains("SPM baseline hit:"))
        def (markRows, markMeta) = JdbcUtils.executeToList(context.getConnection(), markCaller)
        assertEquals(markNativeRows.collect { it.toString() }.sort(),
                markRows.collect { it.toString() }.sort())
        assertEquals("Mixed", markNativeMeta.getColumnLabel(markNativeMeta.getColumnCount()))
        assertEquals("Mixed", markMeta.getColumnLabel(markMeta.getColumnCount()))
        order_qt_mark_label_case markCaller
    } finally {
        sql "DROP BASELINE PLAN ${markId}"
    }

    // Exercise the complete capture and replay path, not merely the AST's
    // V1 fixes complex payloads and uncertified NULL roles. Changing a NULL element
    // to TRUE must not reuse the captured structure.
    for (def entry : [["literal", "[NULL]"],
            ["repeat", "array_repeat(NULL, 1)"],
            ["map_values", "map_values(map('a', NULL))"]]) {
        String query = "SELECT k, k > 0 OR element_at(a, 1) AS c" +
                " FROM (SELECT k, ${entry[1]} AS a FROM spm_wildcard_t) x ORDER BY k"
        String value = query.replace("NULL", "TRUE")
        long arrayId = create(query)
        try {
            miss(value, arrayId)
            "qt_derived_array_${entry[0]}_null"(query)
            "qt_derived_array_${entry[0]}_true"(value)
        } finally {
            sql "DROP BASELINE PLAN ${arrayId}"
        }
    }

    // Native and replay must both raise the row-count error; an ORDER BY LIMIT
    // inside ASSERT_ROWS would instead return a row successfully.
    String asserted = "SELECT * FROM ASSERT_ROWS" +
            " (SELECT k + 1 AS x FROM spm_wildcard_t WHERE k > 0) a ORDER BY x LIMIT 1"
    sql "SET enable_spm_rewrite=false"
    test {
        sql asserted
        exception "AssertOperator"
    }
    long assertId = create(asserted)
    try {
        sql "SET enable_spm_rewrite=true"
        hit(asserted, assertId)
        test {
            sql asserted
            exception "AssertOperator"
        }
    } finally {
        sql "DROP BASELINE PLAN ${assertId}"
    }
}
