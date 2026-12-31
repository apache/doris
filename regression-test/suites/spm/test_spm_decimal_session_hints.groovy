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

suite("test_spm_decimal_session_hints", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "SET enable_strict_cast=false"
    sql "SET decimal_overflow_scale=6"
    sql "DROP TABLE IF EXISTS spm_decimal_session_t"
    sql """CREATE TABLE spm_decimal_session_t(k INT, d DECIMALV3(30,10))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_decimal_session_t VALUES (1,1.1234567890),(2,2.0000000000)"

    def verify = { long id, String query, boolean hit, int precision, int scale ->
        def settings = sql("SELECT @@enable_decimal256, @@decimal_overflow_scale")
        sql "SET enable_spm_rewrite=false"
        def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=true"
        def explain = sql("EXPLAIN ${query}").toString()
        assertEquals(hit, explain.contains("SPM baseline hit: id=${id},"), query + "\n" + explain)
        def (rows, meta) = JdbcUtils.executeToList(context.getConnection(), query)
        assertEquals(nativeRows, rows)
        for (int i = 1; i <= nativeMeta.getColumnCount(); i++) {
            assertEquals(precision, nativeMeta.getPrecision(i))
            assertEquals(scale, nativeMeta.getScale(i))
            assertEquals(nativeMeta.getPrecision(i), meta.getPrecision(i))
            assertEquals(nativeMeta.getScale(i), meta.getScale(i))
        }
        assertEquals(settings, sql("SELECT @@enable_decimal256, @@decimal_overflow_scale"))
    }

    String plain = "SELECT SUM(d) AS v FROM spm_decimal_session_t WHERE k>1"
    String narrow = plain.replace("SELECT", "SELECT /*+ SET_VAR(enable_decimal256=false) */")
    String wide = narrow.replace("false", "true")
    for (String bind : [plain, narrow]) {
        sql "SET enable_decimal256=false"
        long id = sql('CREATE SESSION BASELINE PLAN "' + bind.replace("k>1", "k>0") + '"')[0][0] as Long
        try {
            verify(id, wide, true, 76, 10)
            sql "SET enable_decimal256=true"
            verify(id, plain, true, 76, 10)
            verify(id, narrow, true, 38, 10)
            verify(id, wide.replace("true", "true,time_zone='+00:00'"), true, 76, 10)
            verify(id, wide.replace("true", "true,query_timeout=100"), true, 76, 10)
            verify(id, wide.replace("true", "true,enable_strict_cast=true"), false, 76, 10)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    sql "SET enable_decimal256=false"
    String product = "SELECT d*d AS v FROM spm_decimal_session_t WHERE k=1"
    String rounded = product.replace("SELECT", "SELECT /*+ SET_VAR(decimal_overflow_scale=2) */")
    long productId = sql('CREATE SESSION BASELINE PLAN "' + rounded + '"')[0][0] as Long
    try {
        verify(productId, product, true, 38, 6)
        verify(productId, rounded.replace("scale=2", "scale=4"), true, 38, 4)
        verify(productId, rounded.replace("scale=2", "scale=4,enable_decimal256=true"), true, 60, 20)
        qt_session_scale product
        qt_hint_scale rounded.replace("scale=2", "scale=4")
    } finally {
        sql "DROP BASELINE PLAN ${productId}"
    }

    // Wide targets describe exact representability at capture, even for a narrow caller.
    sql "SET enable_decimal256=true"
    String threshold = "SELECT SUM(d)>1 AS v FROM spm_decimal_session_t"
    String hinted = threshold.replace("SELECT", "SELECT /*+ SET_VAR(enable_decimal256=true) */")
    long thresholdId = sql('CREATE SESSION BASELINE PLAN "' + threshold + '"')[0][0] as Long
    try {
        String plan = sql("SHOW BASELINE PLANS WHERE ID=${thresholdId}")[0][4].toString()
        assertTrue(plan.contains("_spm_const_var(1, 'DECIMALV3(76, 10)')"), plan)
        String narrowCaller = hinted.replace("true", "false")
        verify(thresholdId, narrowCaller, true, 1, 0)
        qt_narrow_caller narrowCaller
        sql "SET enable_decimal256=false"
        verify(thresholdId, threshold, true, 1, 0)
        verify(thresholdId, hinted, true, 1, 0)
        // Clamping the captured precision to 38 would reject this 30-digit integer.
        verify(thresholdId, threshold.replace(">1", ">123456789012345678901234567890"), true, 1, 0)
        verify(thresholdId, threshold.replace(">1", ">3.12345678901"), false, 1, 0)
        verify(thresholdId, threshold.replace(">1", ">'2'"), false, 1, 0)
        qt_wide_caller hinted
        test {
            sql "SELECT CAST(1 AS DECIMALV3(76,10))"
            exception "greater than 38 is disabled"
        }
    } finally {
        sql "DROP BASELINE PLAN ${thresholdId}"
    }

    sql "SET enable_decimal256=true"
    String compareProduct = "SELECT d*d>1 AS v FROM spm_decimal_session_t WHERE k=1"
    long compareId = sql('CREATE SESSION BASELINE PLAN "' + compareProduct + '"')[0][0] as Long
    try {
        String boundary = compareProduct.replace(">1", ">1.26215505")
        verify(compareId, boundary, true, 1, 0)
        qt_wide_product boundary
        sql "SET enable_decimal256=false"
        verify(compareId, boundary, true, 1, 0)
        qt_narrow_product boundary
    } finally {
        sql "DROP BASELINE PLAN ${compareId}"
    }

    sql "SET enable_decimal256=true"
    String inList = "SELECT SUM(d) IN (1,2) AS v FROM spm_decimal_session_t"
    long listId = sql('CREATE GLOBAL BASELINE PLAN "' + inList + '"')[0][0] as Long
    try {
        String plan = sql("SHOW BASELINE PLANS WHERE ID=${listId}")[0][4].toString()
        assertTrue(plan.contains("_spm_const_list(1, 'DECIMALV3(76, 10)')"), plan)
        sql "SET enable_decimal256=false"
        verify(listId, inList.replace("1,2", "2,3.1234567890"), true, 1, 0)
        verify(listId, inList.replace("1,2", "2,3.12345678901"), false, 1, 0)
    } finally {
        sql "DROP BASELINE PLAN ${listId}"
    }

    // WITH inherits BIND settings. The same baseline rebinds with either caller precision.
    def checkManual = { String bind, String submitted, Closure checkCalls ->
        def settings = sql("SELECT @@enable_decimal256, @@decimal_overflow_scale")
        long id = sql('CREATE SESSION BASELINE PLAN "' + bind + '" WITH "' + submitted + '"')[0][0] as Long
        try {
            assertEquals(settings, sql("SELECT @@enable_decimal256, @@decimal_overflow_scale"))
            String plan = sql("SHOW BASELINE PLANS WHERE ID=${id}")[0][4].toString()
            assertTrue(plan.startsWith("/* SPM_FREEZE_V1 */"), plan)
            checkCalls(id)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }
    for (String bind : [plain, narrow]) {
        test {
            sql('CREATE SESSION BASELINE PLAN "' + bind + '" WITH "' + wide + '"')
            exception "WITH SET_VAR must repeat assignments"
        }
        checkManual(bind.replace("k>1", "k>0"), plain.replace("k>1", "k>0")) { id ->
            verify(id, plain, true, 38, 10)
            verify(id, wide, true, 76, 10)
        }
    }
    checkManual(rounded, product) { id ->
        verify(id, product.replace("k=1", "k=2"), true, 38, 6)
    }
    sql "SET enable_decimal256=true"
    checkManual(narrow.replace("k>1", "k>0"), plain.replace("k>1", "k>0")) { id ->
        verify(id, plain, true, 76, 10)
        verify(id, narrow, true, 38, 10)
    }

    // BIND may override a narrow connection and provide the wide marker target to WITH.
    for (boolean connectionWide : [false, true]) {
        sql "SET enable_decimal256=${connectionWide}"
        checkManual(hinted, threshold) { id ->
            assertTrue(sql("SHOW BASELINE PLANS WHERE ID=${id}")[0][4].toString().contains("DECIMALV3(76, 10)"))
            verify(id, threshold, true, 1, 0)
            verify(id, hinted.replace(">1", ">4"), true, 1, 0)
            verify(id, threshold.replace(">1", ">4"), true, 1, 0)
        }
    }
    sql "SET enable_decimal256=false"

    // A string that fits the wide comparison target must not require a wide literal
    // in the narrow session. Loss of a nonzero seventh digit still rejects admission.
    String text = threshold.replace(">1", ">'1'")
    String lossy = threshold.replace(">1", ">'1.1234567'")
    checkManual(hinted.replace(">1", ">'1'"), text) { id ->
        verify(id, text.replace("'1'", "'2.123456'"), true, 1, 0)
        verify(id, lossy, false, 1, 0)
    }
    String lossyBind = hinted.replace(">1", ">'1.1234567'")
    test {
        sql 'CREATE SESSION BASELINE PLAN "' + lossyBind + '" WITH "' + lossy + '"'
        exception "placeholder substitution failed"
    }
    assertFalse(sql("EXPLAIN ${lossy}").toString().contains("SPM baseline hit:"))

    String scalar = "SELECT (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) FROM spm_decimal_session_t) AS a," +
            " (SELECT /*+ SET_VAR(enable_decimal256=true) */ SUM(d) FROM spm_decimal_session_t) AS b"
    long scalarId = sql('CREATE GLOBAL BASELINE PLAN "' + scalar + '"')[0][0] as Long
    try {
        verify(scalarId, scalar.replace("true", "false"), true, 38, 10)
        verify(scalarId, scalar.replace("/*+ SET_VAR(enable_decimal256=true) */", ""), true, 38, 10)
        String conflict = scalar.replaceFirst("true", "false")
        assertFalse(sql("EXPLAIN ${conflict}").toString().contains("SPM baseline hit: id=${scalarId},"))
        qt_conflict conflict
    } finally {
        sql "DROP BASELINE PLAN ${scalarId}"
    }
}
