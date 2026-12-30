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

suite("test_spm_v1_contract", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_sql_cache=false"
    sql "SET enable_strict_cast=false"
    sql "SET short_circuit_evaluation=false"
    sql "DROP TABLE IF EXISTS spm_v1_contract"
    sql """CREATE TABLE spm_v1_contract(k INT, b BIGINT, d DECIMALV3(12,4))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_v1_contract VALUES (1,9007199254740992,1.2345),(2,9007199254740993,2.3456),(3,3,3.4567)"

    def capture = { String query ->
        def id = sql('CREATE SESSION BASELINE PLAN "' + query + '"')[0][0]
        def row = sql("SHOW BASELINE PLANS WHERE scope='SESSION'").find { it[0].toString() == id.toString() }
        assertNotNull(row)
        assertTrue(row[4].toString().startsWith("/* SPM_FREEZE_V1 */"), row[4].toString())
        return [id, row[4].toString()]
    }
    def hit = { String query, def id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    def miss = { String query, def id ->
        assertFalse(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }

    // A failed CREATE must neither publish an entry nor replace a valid baseline with the same digest.
    String good = "SELECT SUM(d)>1 AS ok FROM spm_v1_contract"
    String lossy = good.replace(">1", ">1.12345678901")
    String alternate = lossy.replace("SELECT ", "SELECT /*+ ORDERED */ ")
    for (String scope : ["SESSION", "GLOBAL"]) {
        long kept = sql('CREATE ' + scope + ' BASELINE PLAN "' + good + '"')[0][0] as Long
        try {
            def ids = {
                sql("SHOW BASELINE PLANS WHERE scope='${scope}'").findAll {
                    it[1].toString().contains("spm_v1_contract")
                }.collect { it[0].toString() }.sort()
            }
            def before = ids()
            assertTrue(before.contains(kept.toString()))
            for (String suffix : ["", ' WITH "' + lossy + '"', ' WITH "' + alternate + '"']) {
                test {
                    sql 'CREATE ' + scope + ' BASELINE PLAN "' + lossy + '"' + suffix
                    exception "TARGET_ADMISSION"
                }
                assertEquals(before, ids())
                hit(good.replace(">1", ">2"), kept)
                miss(lossy, kept)
            }
        } finally {
            sql "DROP BASELINE PLAN ${kept}"
        }
    }

    def sameMetadata = { String query ->
        def (replayRows, replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        try {
            def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
            assertEquals(nativeRows, replayRows)
            assertEquals(nativeMeta.getColumnCount(), replayMeta.getColumnCount())
            for (int column = 1; column <= nativeMeta.getColumnCount(); column++) {
                assertEquals(nativeMeta.getColumnTypeName(column), replayMeta.getColumnTypeName(column))
                assertEquals(nativeMeta.getPrecision(column), replayMeta.getPrecision(column))
                assertEquals(nativeMeta.getScale(column), replayMeta.getScale(column))
                assertEquals(nativeMeta.getColumnLabel(column), replayMeta.getColumnLabel(column))
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    }

    // Replanning the extra projections around ORDER BY can evaluate the unused IF branch early.
    for (String branch : ["CAST(assert_true(k<0,'unused') AS INT)", "bitmap_count(to_bitmap_with_check(-k))"]) {
        for (boolean enabled : [true, false]) {
            sql "SET short_circuit_evaluation=${enabled}"
            String query = "SELECT IF(k>0,k,${branch}) AS v FROM spm_v1_contract ORDER BY k"
            test {
                sql 'CREATE SESSION BASELINE PLAN "' + query + '"'
                exception "SPM cannot freeze baseline"
            }
            assertFalse(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit:"))
            sameMetadata(query)
        }
    }

    def (id, stored) = capture("SELECT k FROM spm_v1_contract WHERE k>1 ORDER BY k")
    try {
        assertTrue(stored.contains("_spm_const_var(1, 'INT')"), stored)
        hit("SELECT k FROM spm_v1_contract WHERE k>2 ORDER BY k", id)
        qt_integer_hit "SELECT k FROM spm_v1_contract WHERE k>2 ORDER BY k"
        miss("SELECT k FROM spm_v1_contract WHERE k>1.5 ORDER BY k", id)
        qt_fractional_miss "SELECT k FROM spm_v1_contract WHERE k>1.5 ORDER BY k"
        sql "SET enable_strict_cast=true"
        miss("SELECT k FROM spm_v1_contract WHERE k>2 ORDER BY k", id)
        sql "SET enable_strict_cast=false"
        sql "SET short_circuit_evaluation=true"
        miss("SELECT k FROM spm_v1_contract WHERE k>2 ORDER BY k", id)
        sql "SET short_circuit_evaluation=false"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    (id, stored) = capture("SELECT k FROM spm_v1_contract WHERE k IN (1,2) ORDER BY k")
    try {
        assertTrue(stored.contains("_spm_const_list(1, 'INT')"), stored)
        hit("SELECT k FROM spm_v1_contract WHERE k IN (NULL,2,3) ORDER BY k", id)
        qt_in_hit "SELECT k FROM spm_v1_contract WHERE k IN (NULL,2,3) ORDER BY k"
        miss("SELECT k FROM spm_v1_contract WHERE k IN (1.5,3) ORDER BY k", id)
        qt_in_miss "SELECT k FROM spm_v1_contract WHERE k IN (1.5,3) ORDER BY k"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    for (String arg : ["c_3", "__spm_c_3"]) {
        String base = "SELECT l.k,array_map(${arg} -> l.k+r.k+${arg}+1,array(l.k+10)) AS v" +
                " FROM spm_v1_contract l JOIN spm_v1_contract r ON l.k=r.k ORDER BY l.k"
        (id, stored) = capture(base)
        try {
            assertTrue(stored.contains("_spm_const_var("), stored)
            assertTrue(stored.contains("__spm_"), stored)
            String caller = base.replace("+1,array", "+2,array")
            hit(caller, id)
            quickTest("lambda_" + arg, caller, true)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }
    (id, stored) = capture("SELECT k FROM spm_v1_contract WHERE CAST(b AS DOUBLE)=1 ORDER BY k")
    try {
        assertTrue(stored.contains("'DOUBLE'"), stored)
        hit("SELECT k FROM spm_v1_contract WHERE CAST(b AS DOUBLE)=9007199254740992 ORDER BY k", id)
        qt_exact_double "SELECT k FROM spm_v1_contract WHERE CAST(b AS DOUBLE)=9007199254740992 ORDER BY k"
        miss("SELECT k FROM spm_v1_contract WHERE CAST(b AS DOUBLE)=9007199254740993 ORDER BY k", id)
        qt_inexact_double "SELECT k FROM spm_v1_contract WHERE CAST(b AS DOUBLE)=9007199254740993 ORDER BY k"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    (id, stored) = capture("SELECT b/1 AS v FROM spm_v1_contract ORDER BY k")
    try {
        hit("SELECT b/1.0000 AS v FROM spm_v1_contract ORDER BY k", id)
        qt_decimal_rebind "SELECT b/1.0000 AS v FROM spm_v1_contract ORDER BY k"
        miss("SELECT b/0.1 AS v FROM spm_v1_contract ORDER BY k", id)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    String dateExpr = "STR_TO_DATE('2024-01-02','%Y-%m-%d')"
    for (String query : [
            "SELECT CAST(COALESCE(${dateExpr}, NULL) AS STRING) AS v",
            "SELECT UNIX_TIMESTAMP(COALESCE(${dateExpr}, NULL)) AS v",
            "SELECT CAST(IF(k=1,${dateExpr},NULL) AS STRING) AS v FROM spm_v1_contract ORDER BY k",
            "SELECT CAST(x AS STRING) AS v FROM (SELECT NULL AS x UNION ALL SELECT ${dateExpr} AS x) u ORDER BY v"
    ]) {
        def (dateId, datePlan) = capture(query)
        try {
            assertTrue(datePlan.contains("'%Y-%m-%d'"), datePlan)
            String changedInput = query.replace("2024-01-02", "2024-02-03")
            String changedFormat = query.replace("2024-01-02", "2024-01-02 03:04:05")
                    .replace("%Y-%m-%d", "%Y-%m-%d %H:%i:%s")
            hit(query, dateId)
            hit(changedInput, dateId)
            miss(changedFormat, dateId)
            sameMetadata(query)
            sameMetadata(changedInput)
            sameMetadata(changedFormat)
        } finally {
            sql "DROP BASELINE PLAN ${dateId}"
        }
    }

    String computedFormat = "SELECT CAST(COALESCE(STR_TO_DATE('2024-01-02',concat('%Y-', '%m-%d'))," +
            "NULL) AS STRING) AS v"
    test {
        sql 'CREATE SESSION BASELINE PLAN "' + computedFormat + '"'
        exception "SPM cannot freeze baseline"
    }
    assertFalse(sql("EXPLAIN ${computedFormat}").toString().contains("SPM baseline hit:"))
    sameMetadata(computedFormat)

    (id, stored) = capture("SELECT CASE WHEN k>0 THEN ROUND(d,2) END AS v FROM spm_v1_contract ORDER BY k")
    try {
        assertTrue(stored.contains("if(") && stored.contains(", NULL)"), stored)
        assertTrue(stored.contains("round(d, CAST(2 AS INT))"), stored)
        hit("SELECT CASE WHEN k>1 THEN ROUND(d,2) END AS v FROM spm_v1_contract ORDER BY k", id)
        qt_case_rebind "SELECT CASE WHEN k>1 THEN ROUND(d,2) END AS v FROM spm_v1_contract ORDER BY k"
        miss("SELECT CASE WHEN k>1 THEN ROUND(d,3) END AS v FROM spm_v1_contract ORDER BY k", id)
        qt_fixed_scale "SELECT CASE WHEN k>1 THEN ROUND(d,3) END AS v FROM spm_v1_contract ORDER BY k"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    for (String value : ["1", "NULL"]) {
        String replacement = value == "1" ? "NULL" : "1"
        (id, stored) = capture("SELECT k FROM spm_v1_contract WHERE k NOT IN (SELECT CAST(${value} AS INT)) ORDER BY k")
        try {
            assertTrue(stored.contains("LEFT NULL_AWARE ANTI JOIN"), stored)
            String caller = "SELECT k FROM spm_v1_contract WHERE k NOT IN (SELECT CAST(${replacement} AS INT)) ORDER BY k"
            hit(caller, id)
            quickTest("null_aware_" + value, caller, true)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    (id, stored) = capture("SELECT width_bucket(k,0,10,4) AS b FROM spm_v1_contract ORDER BY k")
    try {
        assertTrue(stored.contains("width_bucket("), stored)
        hit("SELECT width_bucket(k,0,10,5) AS b FROM spm_v1_contract ORDER BY k", id)
        qt_width_bucket "SELECT width_bucket(k,0,10,5) AS b FROM spm_v1_contract ORDER BY k"
        String wider = "SELECT width_bucket(k,0,10,128) AS b FROM spm_v1_contract ORDER BY k"
        hit(wider, id)
        sameMetadata(wider)
        // Keep the caller's decimal literal. Ordinary binding of 128.0 produces NULLs,
        // unlike integer 128, which selects a wider signature.
        String decimalCount = wider.replace(",128)", ",128.0)")
        hit(decimalCount, id)
        sameMetadata(decimalCount)
        miss(wider.replace(",128)", ",CAST(128 AS INT))"), id)
        hit("SELECT width_bucket(k,0,10,0) AS b FROM spm_v1_contract ORDER BY k", id)
        test {
            sql "SELECT width_bucket(k,0,10,0) AS b FROM spm_v1_contract ORDER BY k"
            exception "must be a positive integer value"
        }
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    (id, stored) = capture("WITH c AS (SELECT k FROM spm_v1_contract WHERE k>0) SELECT l.k FROM c l JOIN c r ON l.k=r.k ORDER BY l.k")
    try {
        assertTrue(stored.contains("WITH __spm_cte_0 AS"), stored)
        String caller = "WITH c AS (SELECT k FROM spm_v1_contract WHERE k>1) SELECT l.k FROM c l JOIN c r ON l.k=r.k ORDER BY l.k"
        hit(caller, id)
        qt_cte caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    sql "DROP FUNCTION IF EXISTS spm_v1_overload(INT)"
    sql "DROP FUNCTION IF EXISTS spm_v1_overload(VARCHAR(20))"
    sql "CREATE ALIAS FUNCTION spm_v1_overload(INT) WITH PARAMETER(x) AS concat('int:',CAST(x AS STRING))"
    sql "CREATE ALIAS FUNCTION spm_v1_overload(VARCHAR(20)) WITH PARAMETER(x) AS concat('str:',x)"
    (id, stored) = capture("SELECT spm_v1_overload(1) AS v")
    try {
        assertTrue(stored.contains("spm_v1_overload("), stored)
        hit("SELECT spm_v1_overload(2) AS v", id)
        qt_alias_numeric "SELECT spm_v1_overload(2) AS v"
        miss("SELECT spm_v1_overload('1') AS v", id)
        qt_alias_cross_domain "SELECT spm_v1_overload('1') AS v"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
    (id, stored) = capture("SELECT spm_v1_overload('1') AS v")
    try {
        assertTrue(stored.contains("spm_v1_overload("), stored)
        hit("SELECT spm_v1_overload('2') AS v", id)
        qt_alias_string "SELECT spm_v1_overload('2') AS v"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    (id, stored) = capture("SELECT k FROM spm_v1_contract WHERE k IN (NULL) ORDER BY k")
    try {
        assertTrue(stored.contains("_spm_const_list(1, 'INT')"), stored)
        hit("SELECT k FROM spm_v1_contract WHERE k IN (2,3) ORDER BY k", id)
        qt_all_null_list "SELECT k FROM spm_v1_contract WHERE k IN (2,3) ORDER BY k"
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
    (id, stored) = capture("SELECT k FROM spm_v1_contract WHERE k IN (1,2.5) ORDER BY k")
    try {
        assertTrue(stored.contains("DECIMALV3(11, 1)"), stored)
        hit("SELECT k FROM spm_v1_contract WHERE k IN (1.5,2) ORDER BY k", id)
        qt_mixed_numeric_in "SELECT k FROM spm_v1_contract WHERE k IN (1.5,2) ORDER BY k"
        miss("SELECT k FROM spm_v1_contract WHERE k IN (1.25,3) ORDER BY k", id)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    (id, stored) = capture("SELECT NULL AS v,k FROM spm_v1_contract WHERE k>1 ORDER BY k")
    try {
        String caller = "SELECT 7 AS v,k FROM spm_v1_contract WHERE k>2 ORDER BY k"
        hit(caller, id)
        sameMetadata(caller)
        qt_direct_null caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    String empty = "SELECT ROUND(d,CAST(2 AS INT)) AS v FROM spm_v1_contract WHERE k<>k"
    (id, stored) = capture(empty)
    try {
        hit(empty, id)
        sameMetadata(empty)
        qt_empty empty
        String changed = empty.replace("CAST(2 AS INT)", "CAST(3 AS INT)")
        miss(changed, id)
        sameMetadata(changed)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    String outer = "SELECT b.v FROM spm_v1_contract a LEFT JOIN " +
            "(SELECT k,ROUND(d,CAST(2 AS INT)) v FROM spm_v1_contract) b ON a.k<>a.k ORDER BY a.k"
    (id, stored) = capture(outer)
    try {
        assertTrue(stored.contains("LEFT OUTER JOIN"), stored)
        hit(outer, id)
        sameMetadata(outer)
        qt_outer outer
        miss(outer.replace("CAST(2 AS INT)", "CAST(3 AS INT)"), id)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    String json = "SELECT get_json_int(CAST(json_object('v',CAST(k AS STRING)) AS STRING),'\$.v') AS v " +
            "FROM spm_v1_contract WHERE k>0 ORDER BY k"
    (id, stored) = capture(json)
    try {
        String caller = json.replace("k>0", "k>1")
        hit(caller, id)
        sameMetadata(caller)
        qt_typed_json caller
        String variant = caller.replace("\$.v", "\$.w")
        hit(variant, id)
        sameMetadata(variant)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    sql "DROP TABLE IF EXISTS spm_v1_decimal_lambda"
    sql """CREATE TABLE spm_v1_decimal_lambda(k INT,d DECIMALV3(38,37))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_v1_decimal_lambda VALUES
        (1,1.1234567890123456789012345678901234567),(2,2.1234567890123456789012345678901234567)"""
    sql "SET enable_decimal256=false"
    String wide = "1.1234567890123456789012345678901234567890123456789"
    String narrow = "1.1234567890123456789012345678901234568"
    String comparison = "SELECT array_match_any(x -> x < ${wide},array(d)) AS v FROM spm_v1_decimal_lambda ORDER BY k"
    (id, stored) = capture(comparison)
    try {
        String caller = comparison.replace(wide,narrow)
        hit(caller, id)
        sameMetadata(caller)
        qt_decimal_lambda_compare caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    String multiply = "SELECT element_at(array_map(x -> x * ${wide},array(CAST(k AS DECIMALV3(4,1)))),1) AS v " +
            "FROM spm_v1_decimal_lambda ORDER BY k"
    (id, stored) = capture(multiply)
    try {
        String caller = multiply.replace(wide,"1.2")
        hit(caller, id)
        sameMetadata(caller)
        qt_decimal_lambda_narrow caller
        sql "SET enable_decimal256=true"
        hit(multiply, id)
        sameMetadata(multiply)
        qt_decimal_lambda_wide multiply
    } finally {
        sql "SET enable_decimal256=false"
        sql "DROP BASELINE PLAN ${id}"
    }

}
