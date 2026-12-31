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

suite("test_spm_derived_alias_and_hint_identity", "spm") {
    sql "SET enable_sql_cache=false"
    sql "SET enable_spm_fallback=false"
    sql "DROP TABLE IF EXISTS spm_alias_hint_identity_t"
    sql """CREATE TABLE spm_alias_hint_identity_t (k INT, `k + 1` INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_alias_hint_identity_t VALUES (1,100),(2,0)"

    def create = { String text ->
        sql('CREATE SESSION BASELINE PLAN "' + text + '"')[0][0] as Long
    }
    def hit = { String text, long id ->
        assertTrue(sql("EXPLAIN " + text).toString().contains("SPM baseline hit: id=${id},"))
    }
    String aliasBind = "SELECT k + 1 FROM spm_alias_hint_identity_t ORDER BY `k + 1` LIMIT 1"
    String aliasCaller = "SELECT k + 2 FROM spm_alias_hint_identity_t ORDER BY `k + 1` LIMIT 1"
    // The expression trees agree. Only the spelling of the derived name changes.
    // Both statements are legal, but the unqualified name can select another column.
    def rejectChangedReference = { String bind, String plan ->
        test {
            sql('CREATE SESSION BASELINE PLAN "' + bind + '" WITH "' + plan + '"')
            exception "a referenced derived output name differs"
        }
    }
    rejectChangedReference(aliasBind, aliasBind.replace("SELECT k + 1", "SELECT /*+ ORDERED */ k+1"))
    String having = "SELECT k + 1 FROM spm_alias_hint_identity_t HAVING `k + 1` > 2"
    rejectChangedReference(having, having.replace("SELECT k + 1", "SELECT k+1"))
    // Name resolution ignores case. The two literals still have different values.
    String bindItems = "if(k=1,'a','A'), if(k=1, 'a','a')"
    String planItems = "if(k=1, 'a','A'), if(k=1,'a','a')"
    String key = "`if(k=1,'a','A')`"
    String qualify = "SELECT k, ${bindItems}, row_number() OVER(ORDER BY k) AS rn" +
            " FROM spm_alias_hint_identity_t QUALIFY ${key}='a' AND rn>0"
    rejectChangedReference(qualify, qualify.replace(bindItems, planItems))
    String grouped = "SELECT ${bindItems}, count(*) AS n FROM spm_alias_hint_identity_t"
    String sqlMode = sql("SELECT @@sql_mode")[0][0].toString()
    try {
        sql "SET sql_mode=''"
        String groupBy = grouped + " GROUP BY ${key}"
        rejectChangedReference(groupBy, groupBy.replace(bindItems, planItems))
    } finally {
        sql "SET sql_mode='${sqlMode}'"
    }
    String sets = grouped + " GROUP BY GROUPING SETS ((${key}), (k))"
    rejectChangedReference(sets, sets.replace(bindItems, planItems))

    sql "SET enable_spm_rewrite=false"
    qt_native_alias_variant aliasCaller
    long aliasId = create(aliasBind)
    try {
        sql "SET enable_spm_rewrite=true"
        hit(aliasBind, aliasId)
        qt_original_alias aliasBind
        assertFalse(sql("EXPLAIN " + aliasCaller).toString().contains("SPM baseline hit:"))
        qt_alias_variant aliasCaller
    } finally {
        sql "DROP BASELINE PLAN ${aliasId}"
    }

    // Changing a display-only alias must not unnecessarily lose a baseline.
    String displayBind = "SELECT k + 1 FROM spm_alias_hint_identity_t ORDER BY k LIMIT 1"
    String displayCaller = displayBind.replace("k + 1", "k + 2")
    long displayId = create(displayBind)
    try {
        hit(displayCaller, displayId)
        qt_display_variant displayCaller
    } finally {
        sql "DROP BASELINE PLAN ${displayId}"
    }

    // A qualified reference addresses the base column, not the SELECT's computed alias.
    String qualifiedBind = "SELECT k + 1 FROM spm_alias_hint_identity_t t ORDER BY t.`k + 1` LIMIT 1"
    String qualifiedCaller = qualifiedBind.replace("SELECT k + 1", "SELECT k + 2")
    sql "SET enable_spm_rewrite=false"
    def nativeQualified = sql(qualifiedBind)
    sql "SET enable_spm_rewrite=true"
    long qualifiedId = create(qualifiedBind)
    try {
        // Restoring the caller's header must not hide the sort input on an exact hit.
        hit(qualifiedBind, qualifiedId)
        assertEquals(nativeQualified, sql(qualifiedBind))
        hit(qualifiedCaller, qualifiedId)
        qt_qualified_variant qualifiedCaller
    } finally {
        sql "DROP BASELINE PLAN ${qualifiedId}"
    }

    String first = "SELECT /*+ SET_VAR(session_context='trace_id:x,sql_safe_updates=1') */ k" +
            " FROM spm_alias_hint_identity_t ORDER BY k"
    String second = "SELECT /*+ SET_VAR(session_context='trace_id:x',sql_safe_updates=1) */ k" +
            " FROM spm_alias_hint_identity_t ORDER BY k"
    long firstId = create(first)
    long secondId = create(second)
    try {
        assertEquals(firstId, secondId)
        hit(first, firstId)
        hit(second, secondId)
        qt_hint_value first
        qt_hint_assignments second
    } finally {
        [firstId, secondId].unique().each { id -> sql "DROP BASELINE PLAN ${id}" }
    }

    String repeated = "SELECT /*+ SET_VAR(query_timeout=100,QUERY_TIMEOUT=200) */ k" +
            " FROM spm_alias_hint_identity_t ORDER BY k"
    String last = repeated.replace("query_timeout=100,QUERY_TIMEOUT=200", "query_timeout=200")
    String reversed = repeated.replace("query_timeout=100,QUERY_TIMEOUT=200", "QUERY_TIMEOUT=200,query_timeout=100")
    for (String query : [repeated, reversed]) {
        test {
            sql 'CREATE SESSION BASELINE PLAN "' + query + '"'
            exception "SET_VAR assignments cannot be unified"
        }
        assertFalse(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit:"))
    }
    qt_repeated_hint repeated
    qt_last_assignment last
    qt_reversed_assignments reversed
}
