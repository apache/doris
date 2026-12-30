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

suite("test_spm_alias_blackbox", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_alias_blackbox_t"
    sql """CREATE TABLE spm_alias_blackbox_t(k INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_alias_blackbox_t VALUES (1),(2)"
    sql "DROP FUNCTION IF EXISTS spm_bb_abs(INT)"
    sql "DROP FUNCTION IF EXISTS spm_bb_overload(INT)"
    sql "DROP FUNCTION IF EXISTS spm_bb_overload(DECIMAL(10,2))"
    sql "DROP FUNCTION IF EXISTS spm_bb_overload(VARCHAR(20))"
    def oldDecimal = sql("SELECT @@enable_decimal256")[0][0]
    sql "SET enable_decimal256=false"
    sql "DROP FUNCTION IF EXISTS spm_bb_rand()"
    sql "DROP FUNCTION IF EXISTS spm_bb_checked(INT)"
    sql "CREATE ALIAS FUNCTION spm_bb_checked(INT) WITH PARAMETER(x) AS bitmap_to_string(to_bitmap_with_check(x))"
    sql "CREATE ALIAS FUNCTION spm_bb_rand() WITH PARAMETER() AS rand()"
    sql "CREATE ALIAS FUNCTION spm_bb_abs(INT) WITH PARAMETER(x) AS abs(x)"
    sql "CREATE ALIAS FUNCTION spm_bb_overload(INT) WITH PARAMETER(x) AS concat('int:',CAST(x AS STRING))"
    sql "CREATE ALIAS FUNCTION spm_bb_overload(DECIMAL(10,2)) WITH PARAMETER(x) AS concat('dec:',CAST(x AS STRING))"
    sql "CREATE ALIAS FUNCTION spm_bb_overload(VARCHAR(20)) WITH PARAMETER(x) AS concat('str:',x)"
    def capture = { String query, String manualPlan = null ->
        String withPlan = manualPlan == null ? "" : ' WITH "' + manualPlan + '"'
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"' + withPlan)[0][0] as Long
        String stored = sql("SELECT plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
        assertTrue(stored.startsWith("/* SPM_FREEZE_V1 */") && stored.contains("spm_bb_"), stored)
        return id
    }
    def verify = { String query, long id, boolean expectedHit ->
        assertEquals(expectedHit, sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
        def (actual, actualMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        try {
            def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
            assertEquals(nativeRows, actual, query)
            assertEquals(nativeMeta.getColumnCount(), actualMeta.getColumnCount(), query)
            for (int i = 1; i <= nativeMeta.getColumnCount(); i++) {
                assertEquals(nativeMeta.getColumnLabel(i), actualMeta.getColumnLabel(i), query)
                assertEquals(nativeMeta.getColumnTypeName(i), actualMeta.getColumnTypeName(i), query)
                assertEquals(nativeMeta.getPrecision(i), actualMeta.getPrecision(i), query)
                assertEquals(nativeMeta.getScale(i), actualMeta.getScale(i), query)
                assertEquals(nativeMeta.isNullable(i), actualMeta.isNullable(i), query)
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    }
    try {
        String direct = "SELECT spm_bb_overload(1) AS v"
        long directId = capture(direct)
        try {
            verify("SELECT spm_bb_overload(2) AS v", directId, true)
            verify("SELECT spm_bb_overload(1.00) AS v", directId, true)
            verify("SELECT spm_bb_overload('1') AS v", directId, false)
            qt_direct_numeric "SELECT spm_bb_overload(1.00) AS v"
        } finally {
            sql "DROP BASELINE PLAN ${directId}"
        }

        String relational = "SELECT spm_bb_overload(1) AS v,k FROM spm_alias_blackbox_t ORDER BY k"
        long relationalId = capture(relational)
        try {
            verify(relational, relationalId, true)
            verify(relational.replace("overload(1)", "overload(2)"), relationalId, true)
            verify(relational.replace("overload(1)", "overload(1.00)"), relationalId, true)
            // The original TINYINT argument was implicitly converted to INT.
            verify(relational.replace("overload(1)", "overload(1.25)"), relationalId, false)
            verify(relational.replace("overload(1)", "overload('1')"), relationalId, false)
            order_qt_relational_overload relational
            order_qt_relational_decimal relational.replace("overload(1)", "overload(1.00)")
        } finally {
            sql "DROP BASELINE PLAN ${relationalId}"
        }

        for (def item : [
                ["SELECT spm_bb_abs(k) AS v FROM spm_alias_blackbox_t WHERE k > 0 ORDER BY k", "project"],
                ["SELECT k FROM spm_alias_blackbox_t WHERE spm_bb_abs(k)>1 ORDER BY k", "predicate"],
                ["WITH a AS (SELECT spm_bb_abs(k) AS v FROM spm_alias_blackbox_t) SELECT v FROM a ORDER BY v", "cte"],
                ["SELECT spm_bb_abs(k) AS a,spm_bb_abs(k+1) AS b FROM spm_alias_blackbox_t ORDER BY k", "two_calls"],
                ["SELECT spm_bb_abs(spm_bb_abs(k)) AS a FROM spm_alias_blackbox_t ORDER BY k", "nested_argument"],
                ["SELECT (SELECT spm_bb_abs(k) FROM spm_alias_blackbox_t WHERE k=1) AS a", "scalar_subquery"],
                ["SELECT (SELECT spm_bb_abs(MAX(k)) FROM spm_alias_blackbox_t) AS a", "aggregate_argument"],
                ["SELECT l.k,r.k FROM spm_alias_blackbox_t l JOIN spm_alias_blackbox_t r" +
                        " ON spm_bb_abs(l.k)=r.k ORDER BY l.k", "join_key"]]) {
            long id = capture(item[0])
            try {
                verify(item[0], id, true)
                quickTest(item[1], item[0], true)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        }

        // A guarded argument may be hoisted to a slot by the capture planner. The
        // original Alias expansion would apply the definition's settings to it.
        String guarded = "SELECT spm_bb_abs(k+1) AS a FROM spm_alias_blackbox_t ORDER BY k"
        long guardedId = capture(guarded)
        try {
            verify(guarded, guardedId, true)
            sql "SET enable_decimal256=true"
            verify(guarded, guardedId, false)
            sql "SET enable_decimal256=false"
        } finally {
            sql "DROP BASELINE PLAN ${guardedId}"
            sql "SET enable_decimal256=false"
        }

        // Definition-time DECIMAL settings continue to apply to the hidden body.
        sql "DROP TABLE IF EXISTS spm_alias_blackbox_decimal_t"
        sql """CREATE TABLE spm_alias_blackbox_decimal_t(d DECIMAL(30,10))
            DUPLICATE KEY(d) DISTRIBUTED BY HASH(d) BUCKETS 1 PROPERTIES('replication_num'='1')"""
        sql "INSERT INTO spm_alias_blackbox_decimal_t VALUES (1.1234567890),(2.0000000000)"
        sql "DROP FUNCTION IF EXISTS spm_bb_guarded(DECIMAL(30,10))"
        sql "SET enable_decimal256=true"
        sql "CREATE ALIAS FUNCTION spm_bb_guarded(DECIMAL(30,10)) WITH PARAMETER(x) AS abs(x*x)"
        String definitionSettings = "SELECT spm_bb_guarded(d) AS v FROM spm_alias_blackbox_decimal_t ORDER BY d"
        long definitionId = capture(definitionSettings)
        try {
            for (String setting : ["true", "false"]) {
                sql "SET enable_decimal256=${setting}"
                verify(definitionSettings, definitionId, true)
                def (replayed, replayMeta) = JdbcUtils.executeToList(context.getConnection(), definitionSettings)
                sql "SET enable_spm_rewrite=false"
                def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), definitionSettings)
                sql "SET enable_spm_rewrite=true"
                assertEquals(nativeRows, replayed)
                assertEquals(60, nativeMeta.getPrecision(1))
                assertEquals(nativeMeta.getPrecision(1), replayMeta.getPrecision(1))
                assertEquals(20, nativeMeta.getScale(1))
                assertEquals(nativeMeta.getScale(1), replayMeta.getScale(1))
            }
            order_qt_definition_settings definitionSettings
        } finally {
            sql "DROP BASELINE PLAN ${definitionId}"
            sql "DROP FUNCTION spm_bb_guarded(DECIMAL(30,10))"
            sql "SET enable_decimal256=false"
        }

        String volatileCall = "SELECT spm_bb_rand() AS v,k FROM spm_alias_blackbox_t"
        test {
            sql 'CREATE GLOBAL BASELINE PLAN "' + volatileCall + '"'
            exception "SPM cannot freeze baseline"
        }
        assertFalse(sql("EXPLAIN ${volatileCall}").toString().contains("SPM baseline hit:"))

        // A hidden NoneMovableFunction must not let the outer predicate remove
        // its negative-input error. Without the guard, this froze as a filtered scan
        // followed by the Alias and incorrectly returned "1".
        sql "DROP TABLE IF EXISTS spm_alias_blackbox_checked_t"
        sql """CREATE TABLE spm_alias_blackbox_checked_t(k INT)
            DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
        sql "INSERT INTO spm_alias_blackbox_checked_t VALUES (-1),(1)"
        String checked = "SELECT v FROM (SELECT spm_bb_checked(k) AS v,k" +
                " FROM spm_alias_blackbox_checked_t) s WHERE k>0"
        test {
            sql 'CREATE GLOBAL BASELINE PLAN "' + checked + '"'
            exception "SPM cannot freeze baseline"
        }
        assertFalse(sql("EXPLAIN ${checked}").toString().contains("SPM baseline hit:"))
        try {
            for (String enabled : ["true", "false"]) {
                sql "SET enable_spm_rewrite=${enabled}"
                test {
                    sql checked
                    exception "The input: -1 is not valid"
                }
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }

        // A safe capture cannot authorize another overload's non-movable body.
        sql "DROP FUNCTION IF EXISTS spm_bb_checked(DECIMAL(10,2))"
        sql """CREATE ALIAS FUNCTION spm_bb_checked(DECIMAL(10,2))
               WITH PARAMETER(x) AS concat('dec:',CAST(x AS STRING))"""
        try {
            String safe = "SELECT spm_bb_checked(1.00) AS v FROM spm_alias_blackbox_t"
            long id = capture(safe)
            try {
                verify(safe, id, true)
                String invalid = safe.replace("1.00", "-1")
                assertFalse(sql("EXPLAIN ${invalid}").toString().contains("SPM baseline hit: id=${id},"))
                test {
                    sql invalid
                    exception "The input: -1 is not valid"
                }
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        } finally {
            sql "DROP FUNCTION spm_bb_checked(DECIMAL(10,2))"
        }

        // The actual selected scope is part of the binding contract. The same-name
        // local function must not use a baseline captured for the global definition.
        sql "DROP GLOBAL FUNCTION IF EXISTS spm_bb_scope(INT)"
        sql "DROP FUNCTION IF EXISTS spm_bb_scope(INT)"
        sql "CREATE GLOBAL ALIAS FUNCTION spm_bb_scope(INT) WITH PARAMETER(x) AS concat('global:',CAST(x AS STRING))"
        String scoped = "SELECT spm_bb_scope(k) AS v FROM spm_alias_blackbox_t ORDER BY k"
        long scopeId = capture(scoped)
        try {
            verify(scoped, scopeId, true)
            order_qt_global_scope scoped
            sql "CREATE ALIAS FUNCTION spm_bb_scope(INT) WITH PARAMETER(x) AS concat('local:',CAST(x AS STRING))"
            verify(scoped, scopeId, false)
            order_qt_local_scope scoped
            sql "DROP FUNCTION spm_bb_scope(INT)"
            verify(scoped, scopeId, true)
        } finally {
            sql "DROP BASELINE PLAN ${scopeId}"
            sql "DROP FUNCTION IF EXISTS spm_bb_scope(INT)"
            sql "DROP GLOBAL FUNCTION IF EXISTS spm_bb_scope(INT)"
        }

        // Each occurrence can select a different overload, even after a projection merge.
        String mixed = "SELECT spm_bb_overload(1) AS a,spm_bb_overload(1.00) AS b FROM spm_alias_blackbox_t ORDER BY k"
        long mixedId = capture(mixed)
        try {
            verify(mixed, mixedId, true)
            verify(mixed.replace("(1)", "(2.00)").replace("(1.00)", "(3)"), mixedId, true)
            verify(mixed.replace("(1.00)", "(2)"), mixedId, true)
            order_qt_mixed_overloads mixed
        } finally {
            sql "DROP BASELINE PLAN ${mixedId}"
        }

        // Switching from the INT to the DECIMAL overload changes the body, the return type
        // and whether a row can produce NULL. Compare both the result and its metadata.
        for (String signature : ["INT, INT", "DECIMAL(10,2), INT"]) {
            sql "DROP FUNCTION IF EXISTS spm_bb_value(${signature})"
        }
        sql "CREATE ALIAS FUNCTION spm_bb_value(INT,INT) WITH PARAMETER(x,y) AS ifnull(x+y,42)"
        sql """CREATE ALIAS FUNCTION spm_bb_value(DECIMAL(10,2),INT)
               WITH PARAMETER(x,y) AS nullif(CAST(x AS INT),y)"""
        try {
            for (String template : [
                    "SELECT k,spm_bb_value(%s,k) AS a,spm_bb_value(%s,k) AS b FROM spm_alias_blackbox_t ORDER BY k",
                    "SELECT k FROM spm_alias_blackbox_t WHERE spm_bb_value(%s,k) IS NULL ORDER BY k",
                    "SELECT count(spm_bb_value(%s,k)) AS n FROM spm_alias_blackbox_t",
                    "SELECT spm_bb_overload(%s) AS a,u.b FROM " +
                            "(SELECT spm_bb_overload(%s) AS b FROM spm_alias_blackbox_t) u"]) {
                String bind = String.format(template, "1", "2.00")
                String variant = String.format(template, "1.00", "2")
                for (String plan : [null, bind.replaceFirst("SELECT ", "SELECT /*+ ORDERED */ ")]) {
                    long id = capture(bind, plan)
                    try {
                        verify(bind, id, true)
                        verify(variant, id, true)
                    } finally {
                        sql "DROP BASELINE PLAN ${id}"
                    }
                }
            }
        } finally {
            sql "DROP FUNCTION spm_bb_value(INT,INT)"
            sql "DROP FUNCTION spm_bb_value(DECIMAL(10,2),INT)"
        }
    } finally {
        sql "SET enable_decimal256=${oldDecimal}"
        sql "DROP FUNCTION IF EXISTS spm_bb_rand()"
        sql "DROP FUNCTION IF EXISTS spm_bb_checked(INT)"
        sql "DROP FUNCTION IF EXISTS spm_bb_abs(INT)"
        sql "DROP FUNCTION IF EXISTS spm_bb_overload(INT)"
        sql "DROP FUNCTION IF EXISTS spm_bb_overload(DECIMAL(10,2))"
        sql "DROP FUNCTION IF EXISTS spm_bb_overload(VARCHAR(20))"
    }
}
