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

suite("test_spm_review_round12", "spm") {

    // End-to-end checks for
    //  - caller time zones can change while sql_mode still participates in matching
    //  - the SHOW BASELINE PLANS LIKE literal decoding: a pattern with an escaped quote
    //    ('%a''''b%' -> %a''b%) must reach PatternMatcher decoded and find the stored SQL

    sql """set enable_spm_rewrite = true"""
    sql """set enable_spm_fallback = false"""

    sql """DROP TABLE IF EXISTS spm_r12_t"""
    sql """
        CREATE TABLE spm_r12_t (k INT, s VARCHAR(16))
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql """INSERT INTO spm_r12_t VALUES (1, 'a''b'), (2, 'xy'), (3, 'z')"""

    def ownBaselines = {
        sql("""SHOW BASELINE PLANS""").findAll { it[1].toString().contains("spm_r12_") }
    }
    def dropOwnBaselines = {
        ownBaselines().each { row ->
            sql """DROP BASELINE PLAN ${row[0]}"""
        }
    }
    dropOwnBaselines()
    awaitUntil(60, 0.2) { ownBaselines().isEmpty() }

    def explainOf = { String query -> sql("""EXPLAIN ${query}""").toString() }
    def createBaseline = { String text ->
        (sql('CREATE GLOBAL BASELINE PLAN "' + text + '" WITH "' + text + '"')[0][0] as Long)
    }

    // ==================== R12-2: hint payloads are part of the baseline match ====================

    String plain = "SELECT k, from_unixtime(k) AS dt FROM spm_r12_t ORDER BY k"
    String tzPlus = plain.replace("SELECT ", "SELECT /*+ SET_VAR(time_zone='+08:00') */ ")
    long tzPlusId = createBaseline(tzPlus)
    for (String caller : [tzPlus, tzPlus.replace("+08:00", "-08:00"), plain]) {
        String plan = explainOf(caller)
        assertTrue(plan.contains("SPM baseline hit: id=${tzPlusId},"), plan)
        def actual = sql(caller)
        sql "SET enable_spm_rewrite=false"
        try {
            assertEquals(sql(caller), actual)
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    }

    // A different sql_mode must still prevent reuse.
    String modeConcat = "SELECT /*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */ k FROM spm_r12_t WHERE k > 0 ORDER BY k"
    long modeConcatId = createBaseline(modeConcat)
    String modeConcatExplain = explainOf(modeConcat)
    assertTrue(modeConcatExplain.contains("SPM baseline hit: id=${modeConcatId}"),
            "the identical sql_mode hint must still replay: " + modeConcatExplain)
    String modeOther = "SELECT /*+ SET_VAR(sql_mode='ONLY_FULL_GROUP_BY') */ k FROM spm_r12_t WHERE k > 0 ORDER BY k"
    String modeOtherExplain = explainOf(modeOther)
    assertFalse(modeOtherExplain.contains("SPM baseline hit: id=${modeConcatId}"),
            "a different sql_mode must not match: " + modeOtherExplain)

    assertFalse(explainOf("SELECT k FROM spm_r12_t WHERE k > 0 ORDER BY k")
            .contains("SPM baseline hit: id=${modeConcatId},"))

    // ==================== R12-3: SHOW BASELINE PLANS LIKE decodes the literal ====================

    // The bind text stores the doubled quote exactly as typed ('a''b'); the LIKE literal
    // '%a''''b%' decodes to the pattern %a''b% and must find that row. Before the fix the
    // pattern kept its escape characters and never matched.
    String quotedSql = "SELECT k FROM spm_r12_t WHERE s = 'a''b' ORDER BY k"
    long quotedId = createBaseline(quotedSql)
    List<List<Object>> likeHit = sql("SHOW BASELINE PLANS LIKE '%a''''b%'")
    assertTrue(likeHit.any { it[0].toString() == quotedId.toString() },
            "the decoded pattern must find the baseline storing 'a''b', got: " + likeHit)
    List<List<Object>> likeAny = sql("SHOW BASELINE PLANS LIKE '%spm_r12_t%'")
    assertTrue(likeAny.any { it[0].toString() == quotedId.toString() },
            "a plain pattern must keep working, got: " + likeAny)

    // ==================== deterministic results ====================

    order_qt_spm12_tz_hint """SELECT k FROM spm_r12_t ORDER BY k"""
    order_qt_spm12_like_quote """SELECT k FROM spm_r12_t WHERE s = 'a''b' ORDER BY k"""
}
