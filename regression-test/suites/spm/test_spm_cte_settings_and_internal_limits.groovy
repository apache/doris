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

suite("test_spm_cte_settings_and_internal_limits", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_cte_settings_t"
    sql """CREATE TABLE spm_cte_settings_t(d DECIMAL(30,10))
        DUPLICATE KEY(d) DISTRIBUTED BY HASH(d) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_cte_settings_t VALUES (1.1234567890),(2.0000000000)"
    def oldDecimal = sql("SELECT @@enable_decimal256")[0][0]
    try {
        sql "SET enable_decimal256=false"
        String query = "WITH a AS (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) AS s" +
                " FROM spm_cte_settings_t INDEX spm_cte_settings_t)," +
                " b AS (SELECT /*+ SET_VAR(enable_decimal256=false) */ 1 AS n)" +
                " SELECT a.s FROM a CROSS JOIN b"
        String twoProducers = "WITH a AS (SELECT /*+ SET_VAR(enable_decimal256=false) */ SUM(d) AS s" +
                " FROM spm_cte_settings_t), b AS (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) AS s" +
                " FROM spm_cte_settings_t) SELECT a.s,b.s FROM a CROSS JOIN b"
        for (def item : [[query, [76], "indexed"], [twoProducers, [38,76], "two_producers"]]) {
            String text = item[0]
            test {
                sql 'CREATE GLOBAL BASELINE PLAN "' + text + '"'
                exception "SET_VAR assignments cannot be unified"
            }
            sql "SET enable_spm_rewrite=false"
            def (nativeRows,nativeMeta) = JdbcUtils.executeToList(context.getConnection(),text)
            sql "SET enable_spm_rewrite=true"
            assertFalse(sql("EXPLAIN ${text}").toString().contains("SPM baseline hit:"))
            def (replayed,replayMeta) = JdbcUtils.executeToList(context.getConnection(),text)
            assertEquals(nativeRows,replayed)
            for (int i = 1; i <= nativeMeta.getColumnCount(); i++) {
                assertEquals(item[1][i-1], nativeMeta.getPrecision(i))
                assertEquals(nativeMeta.getPrecision(i), replayMeta.getPrecision(i))
                assertEquals(nativeMeta.getScale(i), replayMeta.getScale(i))
            }
            quickTest(item[2],text,true)
        }
        // Conflicting assignments in separate scalar analysis regions must miss.
        String scalarQuery = "SELECT (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d)" +
                " FROM spm_cte_settings_t INDEX spm_cte_settings_t) AS a," +
                " (SELECT /*+ SET_VAR(enable_decimal256=false) */ SUM(d)" +
                " FROM spm_cte_settings_t INDEX spm_cte_settings_t) AS b"
        test {
            sql 'CREATE SESSION BASELINE PLAN "' + scalarQuery + '"'
            exception "SET_VAR assignments cannot be unified"
        }
        sql "SET enable_spm_rewrite=false"
        def (scalarNativeRows,scalarNativeMeta) = JdbcUtils.executeToList(context.getConnection(),scalarQuery)
        assertEquals(76, scalarNativeMeta.getPrecision(1))
        assertEquals(38, scalarNativeMeta.getPrecision(2))
        sql "SET enable_spm_rewrite=true"
        assertFalse(sql("EXPLAIN ${scalarQuery}").toString().contains("SPM baseline hit:"))
        def (scalarReplayed,scalarReplayMeta) = JdbcUtils.executeToList(context.getConnection(),scalarQuery)
        assertEquals(scalarNativeRows,scalarReplayed)
        assertEquals(scalarNativeMeta.getPrecision(1), scalarReplayMeta.getPrecision(1))
        assertEquals(scalarNativeMeta.getPrecision(2), scalarReplayMeta.getPrecision(2))
        assertEquals(scalarNativeMeta.getScale(1), scalarReplayMeta.getScale(1))
        assertEquals(scalarNativeMeta.getScale(2), scalarReplayMeta.getScale(2))
        quickTest("scalar_independent_settings",scalarQuery,true)

        // Without different writes to the same variable, folding CTE or scalar analysis
        // boundaries into the frozen plan must retain the original DECIMAL width.
        String uniformCte = "WITH a AS (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) AS s" +
                " FROM spm_cte_settings_t), b AS (SELECT /*+ SET_VAR(ENABLE_DECIMAL256=true) */ SUM(d) AS s" +
                " FROM spm_cte_settings_t) SELECT a.s,b.s FROM a CROSS JOIN b"
        String uniformScalar = "SELECT (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d)" +
                " FROM spm_cte_settings_t) AS a," +
                " (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d)" +
                " FROM spm_cte_settings_t) AS b"
        String singleHint = "WITH a AS (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) AS s" +
                " FROM spm_cte_settings_t) SELECT s FROM a"
        String independentHints = uniformCte.replace("ENABLE_DECIMAL256=true", "time_zone='+00:00'")
        for (def item : [[uniformCte, "uniform_cte"], [uniformScalar, "uniform_scalar"],
                         [singleHint, "single_cte_hint"], [independentHints, "independent_hints"]]) {
            String text = item[0]
            long id = sql('CREATE GLOBAL BASELINE PLAN "' + text + '"')[0][0] as Long
            try {
                def frozen = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
                assertTrue(frozen.toString() in ["1","true"], text)
                for (def callerSetting : ["false", "true"]) {
                    sql "SET enable_decimal256=${callerSetting}"
                    def sessionSetting = sql("SELECT @@enable_decimal256")[0][0]
                    sql "SET enable_spm_rewrite=false"
                    def (nativeRows,nativeMeta) = JdbcUtils.executeToList(context.getConnection(),text)
                    sql "SET enable_spm_rewrite=true"
                    assertTrue(sql("EXPLAIN ${text}").toString().contains("SPM baseline hit: id=${id},"),
                            text + " with caller setting " + callerSetting)
                    def (replayed,replayMeta) = JdbcUtils.executeToList(context.getConnection(),text)
                    assertEquals(nativeRows,replayed)
                    for (int i = 1; i <= nativeMeta.getColumnCount(); i++) {
                        assertEquals(76, nativeMeta.getPrecision(i))
                        assertEquals(nativeMeta.getPrecision(i), replayMeta.getPrecision(i))
                        assertEquals(nativeMeta.getScale(i), replayMeta.getScale(i))
                    }
                    assertEquals(sessionSetting, sql("SELECT @@enable_decimal256")[0][0])
                }
                quickTest(item[1],text,true)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
                sql "SET enable_decimal256=false"
            }
        }
    } finally {
        sql "SET enable_decimal256=${oldDecimal}"
    }

    // Internal SELECTs inherit GLOBAL settings when creating a temporary context.
    // Both tombstones must be read, even with a user-facing default limit of ONE.
    def selectLimit = sql("SELECT @@global.sql_select_limit")[0][0]
    def orderLimit = sql("SELECT @@global.default_order_by_limit")[0][0]
    String query = "SELECT d FROM spm_cte_settings_t WHERE d > 0"
    long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
    try {
        sql "SET GLOBAL sql_select_limit=1"
        sql "SET GLOBAL default_order_by_limit=1"
        sql "DROP BASELINE PLAN ${id}"
        order_qt_dropped_under_global_limits """
            SELECT COUNT(*) FROM __internal_schema.spm_baselines WHERE id=${id}
        """
    } finally {
        sql "SET GLOBAL sql_select_limit=${selectLimit}"
        sql "SET GLOBAL default_order_by_limit=${orderLimit}"
        sql "DROP BASELINE PLAN IF EXISTS ${id}"
    }
}
