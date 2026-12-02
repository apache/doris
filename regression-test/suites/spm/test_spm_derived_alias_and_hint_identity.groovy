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
    long qualifiedId = create(qualifiedBind)
    try {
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
        assertNotEquals(firstId, secondId)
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
    long repeatedId = create(repeated)
    try {
        hit(repeated, repeatedId)
        hit(last, repeatedId)
        qt_repeated_hint repeated
        qt_last_assignment last
        assertFalse(sql("EXPLAIN " + reversed).toString().contains("SPM baseline hit: id=${repeatedId},"))
        long reversedId = create(reversed)
        try {
            assertNotEquals(repeatedId, reversedId)
            hit(reversed, reversedId)
            qt_reversed_assignments reversed
        } finally {
            sql "DROP BASELINE PLAN ${reversedId}"
        }
    } finally {
        sql "DROP BASELINE PLAN ${repeatedId}"
    }
}
