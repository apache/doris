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

suite("test_spm_review_round25", "spm") {

    // The output-label contract of a manual plan and the
    // LIMIT contract of a replay whose own limit the positional merge cannot reach.
    //
    //  - #3: manual plans must keep explicit aliases. Derived labels follow the caller.
    //  - #4: top-level LIMIT / OFFSET VALUES are deliberately ignored by the match (a
    //    limit variant reuses the baseline), but the transfer is POSITIONAL. A manual
    //    plan may keep its own limit below a node the merge cannot align - DISTINCT over
    //    an inner limit - and replaying it for a caller asking a LARGER limit returned
    //    the captured row count. Such a candidate must be skipped instead.
    //  - #6: one 0/1 nullability digit per column grew a fingerprint entry without
    //    bound; the reviewer's ten 500-column example exceeded the column's
    //    VARCHAR(4096) and could not be persisted at all.
    // #1 (post-forwarded-DDL journal sync), #2 (fatal collision repair) and #5
    // (checkpoint leadership fence / promotion reload) need multi-FE interleavings: they

    sql """set enable_spm_rewrite = true"""
    sql """set enable_spm_fallback = false"""

    def ownBaselines = {
        sql("""SHOW BASELINE PLANS""").findAll { it[1].toString().contains("spm_r25_") }
    }
    def dropOwnBaselines = {
        ownBaselines().each { row ->
            sql """DROP BASELINE PLAN ${row[0]}"""
        }
    }
    dropOwnBaselines()

    def explainOf = { String query -> sql("""EXPLAIN ${query}""").toString() }
    def createBaseline = { String bind, String plan ->
        (sql('CREATE GLOBAL BASELINE PLAN "' + bind + '" WITH "' + plan + '"')[0][0] as Long)
    }
    def labelOf = { String query ->
        def (rows, meta) = JdbcUtils.executeToList(context.getConnection(), query)
        [meta.getColumnLabel(1), rows]
    }
    def assertFrozen = { long id ->
        def frozen = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id = ${id}")[0][0]
        assertTrue(frozen.toString() in ["1", "true"])
    }
    def fingerprintOf = { long id ->
        sql("""SELECT schema_fingerprint FROM __internal_schema.spm_baselines
            WHERE id = ${id}""")[0][0].toString()
    }

    // ==================== setup ====================
    sql """DROP TABLE IF EXISTS spm_r25_x"""
    sql """
        CREATE TABLE spm_r25_x (k INT)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql """INSERT INTO spm_r25_x VALUES (1)"""
    sql """DROP TABLE IF EXISTS spm_r25_l"""
    sql """
        CREATE TABLE spm_r25_l (k INT)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql """INSERT INTO spm_r25_l VALUES (1), (2)"""

    // A bare column and an explicit alias differ even when the visible name is identical.
    test {
        sql 'CREATE GLOBAL BASELINE PLAN "SELECT k FROM spm_r25_x" WITH "SELECT k AS k FROM spm_r25_x"'
        exception "explicit aliases must match"
    }
    String bind = "SELECT k + 1 AS amount FROM spm_r25_x"
    String plan = "SELECT /*+ ORDERED */ k + 1 AS amount FROM spm_r25_x"
    def mismatches = [plan.replace("amount", "other"), plan.replace("amount", "Amount"),
                      plan.replace(" AS amount", "")]
    mismatches.each { String changed ->
        test {
            sql 'CREATE SESSION BASELINE PLAN "' + bind + '" WITH "' + changed + '"'
            exception "explicit aliases must match"
        }
    }

    long labelId = createBaseline(bind, plan)
    assertFrozen(labelId)
    String caller = "SELECT k + 2 AS amount FROM spm_r25_x"
    assertTrue(explainOf(caller).contains("SPM baseline hit: id=${labelId},"))
    assertTrue(explainOf(caller.replace(" AS amount", " amount")).contains("SPM baseline hit: id=${labelId},"))
    assertEquals("amount", labelOf(caller)[0])
    assertFalse(explainOf(caller.replace("amount", "other")).contains("SPM baseline hit:"))
    assertFalse(explainOf(caller.replace("amount", "Amount")).contains("SPM baseline hit:"))
    assertFalse(explainOf(caller.replace(" AS amount", "")).contains("SPM baseline hit:"))

    // Capture with a manual hint, then check both the JDBC label and the rows after substitution.
    String derived = "SELECT k + 1 FROM spm_r25_x"
    String derivedPlan = plan.replace(" AS amount", "").replace("k + 1", "k+1")
    long derivedId = createBaseline(derived, derivedPlan)
    assertFrozen(derivedId)
    String variant = "SELECT k + 2 FROM spm_r25_x"
    assertTrue(explainOf(variant).contains("SPM baseline hit: id=${derivedId},"))
    assertFalse(explainOf("SELECT k + 2 AS `k + 2` FROM spm_r25_x").contains("SPM baseline hit:"))
    def replayed = labelOf(variant)
    sql "SET enable_spm_rewrite=false"
    try {
        assertEquals(labelOf(variant), replayed)
    } finally {
        sql "SET enable_spm_rewrite=true"
    }

    // ==================== #4: a manual plan may not change the operator tree ====================
    // A manual plan that keeps its own LIMIT below a DISTINCT has a DIFFERENT tree than
    // the bind (a DISTINCT plus a nested sort / cap the caller's query never had), so the
    // CREATE is now rejected: a caller asking a LARGER limit would silently receive the
    // captured one row. The runtime-side shape probe that skips such candidates persisted
    // by older versions is covered by SPMRound25SafetyTest.
    String limitedBind = "SELECT k FROM spm_r25_l LIMIT 1"
    String distinctPlan =
            "SELECT DISTINCT k FROM (SELECT k FROM spm_r25_l ORDER BY k LIMIT 1) s"
    test {
        sql 'CREATE GLOBAL BASELINE PLAN "' + limitedBind + '" WITH "' + distinctPlan + '"'
        exception "align"
    }
    // no candidate was stored: both the exact query and the larger limit run their own tree
    String limitedBindExplain = explainOf(limitedBind)
    assertTrue(!limitedBindExplain.contains("SPM baseline hit"),
            "a rejected CREATE leaves no candidate: " + limitedBindExplain)
    def limitedRows = sql(limitedBind)
    assertEquals(1, limitedRows.size(), "the caller's own LIMIT must be honored: " + limitedRows)
    assertEquals([1], limitedRows*.get(0).sort(),
            "the caller's own plan returns the first row: " + limitedRows)

    // the larger caller limit: with no captured candidate it must return its own two rows
    String largerLimit = "SELECT k FROM spm_r25_l LIMIT 2"
    String largerExplain = explainOf(largerLimit)
    assertTrue(!largerExplain.contains("SPM baseline hit"),
            "no candidate may serve the larger limit: " + largerExplain)
    def largerRows = sql(largerLimit)
    assertEquals(2, largerRows.size(),
            "the caller's own limit must be honored (two rows, not the captured one)")
    assertEquals([1, 2], largerRows*.get(0).sort(),
            "both rows must come from the caller's own plan: " + largerRows)

    // ==================== #6: a wide multi-table fingerprint stays persistable ====================
    // the reviewer's example: ten 500-column tables. One 0/1 digit per column per table
    // added ~5000 characters - more than the fingerprint column (VARCHAR(4096)) - and the
    // CREATE failed even though the query is perfectly valid.
    def wideColumns = { int count -> (0..<count).collect { "c${it} INT" }.join(", ") }
    for (int table = 0; table < 10; table++) {
        sql """DROP TABLE IF EXISTS spm_r25_w${table}"""
        sql """CREATE TABLE spm_r25_w${table} (${wideColumns(500)})
            DUPLICATE KEY(c0)
            DISTRIBUTED BY HASH(c0) BUCKETS 1
            PROPERTIES("replication_num" = "1")"""
    }
    String wideQuery = "SELECT 1 FROM " + (0..<10).collect { "spm_r25_w${it}" }.join(", ")
    long wideId = createBaseline(wideQuery, wideQuery)
    String wideFingerprint = fingerprintOf(wideId)
    assertTrue(wideFingerprint.length() < 4096,
            "the fingerprint of ten 500-column tables must fit VARCHAR(4096), got "
                    + wideFingerprint.length())
    assertEquals(10, wideFingerprint.split(";").findAll { it.startsWith("spm_r25_w") }.size(),
            "one entry per table: " + wideFingerprint)
    assertEquals(10, wideFingerprint.split(";").findAll { it.contains("|olap-schema:") }.size(),
            "native OLAP dependencies use base-index/schema versions: " + wideFingerprint)
    String wideQueryExplain = explainOf(wideQuery)
    assertTrue(wideQueryExplain.contains("SPM baseline hit: id=${wideId}"),
            "the wide baseline must be usable: " + wideQueryExplain)
}
