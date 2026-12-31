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

suite("test_spm_unified_payloads", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_unified_payload_t"
    sql """CREATE TABLE spm_unified_payload_t(k INT,s STRING)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_unified_payload_t VALUES (1,'ab'),(2,'abcd'),(3,'')"

    def capture = { String query ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def stored = sql("SELECT plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
        assertTrue(stored.toString().startsWith("/* SPM_FREEZE_V1 */"), query + ": " + stored)
        return id
    }
    def verify = { String query, long id, boolean expectedHit ->
        assertEquals(expectedHit, sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
        def (replayed, replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        try {
            def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
            assertEquals(nativeRows.collect { it.toString() }.sort(), replayed.collect { it.toString() }.sort(), query)
            assertEquals(nativeMeta.getColumnCount(), replayMeta.getColumnCount())
            for (int i = 1; i <= nativeMeta.getColumnCount(); i++) {
                assertEquals(nativeMeta.getColumnLabel(i), replayMeta.getColumnLabel(i), query)
                assertEquals(nativeMeta.getColumnTypeName(i), replayMeta.getColumnTypeName(i), query)
                assertEquals(nativeMeta.getPrecision(i), replayMeta.getPrecision(i), query)
                assertEquals(nativeMeta.getScale(i), replayMeta.getScale(i), query)
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    }

    // Keep the original marker in keys and aggregate arguments, even when it is constant per execution.
    for (def example : [
            ["SELECT DISTINCT @ AS v FROM spm_unified_payload_t", "1", "2"],
            ["SELECT k FROM spm_unified_payload_t ORDER BY ABS(@),k", "1", "2"],
            ["SELECT k,COUNT(*) AS n FROM spm_unified_payload_t GROUP BY k,ABS(@) ORDER BY k", "1", "2"],
            ["SELECT LAG(k,@,0) OVER (ORDER BY k) AS v FROM spm_unified_payload_t ORDER BY k", "1", "2"],
            ["SELECT COUNT(CAST(@ AS INT)) AS n,COUNT(*) AS m FROM spm_unified_payload_t", "1", "NULL"],
            ["SELECT GROUP_CONCAT(DISTINCT s,@ ORDER BY s) AS v FROM spm_unified_payload_t", "','", "'|'"],
            ["SELECT k,PERCENTILE(k,@) AS v FROM spm_unified_payload_t " +
                    "GROUP BY GROUPING SETS ((k),()) ORDER BY k", "0.5", "0.75"]]) {
        def (template, original, changed) = example
        String bind = template.replace("@", original)
        long id = capture(bind)
        try {
            verify(bind, id, true)
            verify(template.replace("@", changed), id, true)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    // Same expression, same numeric source-domain and target admission in ordinary
    // projection and REPLACE. A lossless DECIMAL is not rejected merely for being a
    // different numeric subcategory; a fractional value cannot fit the captured BIGINT.
    for (String bind : [
            "SELECT LENGTH(s)+1 AS k,s FROM spm_unified_payload_t ORDER BY s",
            "SELECT * REPLACE(LENGTH(s)+1 AS k) FROM spm_unified_payload_t ORDER BY s"]) {
        long id = capture(bind)
        try {
            verify(bind, id, true)
            verify(bind.replace("+1", "+2"), id, true)
            verify(bind.replace("+1", "+2.00"), id, true)
            verify(bind.replace("+1", "+2.5"), id, false)
            verify(bind.replace("+1", "+'2'"), id, false)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }
    order_qt_replace_decimal "SELECT * REPLACE(LENGTH(s)+2.00 AS k) FROM spm_unified_payload_t ORDER BY s"

    // The ordinary binding phase, not a payload-only parse-time function/cast
    // classifier, proves these expressions. Check all three carrier shapes.
    for (def exprs : [
            ["CAST(ABS(1) AS INT)", "CAST(ABS(2) AS INT)"],
            ["CAST(LENGTH('abc') AS INT)", "CAST(LENGTH('abcd') AS INT)"],
            ["FROM_UNIXTIME(LENGTH('abc'))", "FROM_UNIXTIME(LENGTH('abcd'))"]]) {
        for (String template : [
                "SELECT %s AS k,s FROM spm_unified_payload_t ORDER BY s",
                "SELECT * REPLACE(%s AS k) FROM spm_unified_payload_t ORDER BY s",
                "SELECT * FROM (VALUES (%s)) t"]) {
            String bind = String.format(template, exprs[0])
            long id = capture(bind)
            try {
                verify(bind, id, true)
                verify(String.format(template, exprs[1]), id, true)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        }
    }

    // Concrete context-sensitive calls are preserved and rebound in the caller's zone.
    def oldZone = sql("SELECT @@time_zone")[0][0]
    try {
        sql "SET time_zone='+00:00'"
        String zone = "SELECT * FROM (VALUES (FROM_UNIXTIME(LENGTH('abc')))) t"
        long zoneId = capture(zone)
        try {
            verify(zone, zoneId, true)
            sql "SET time_zone='+08:00'"
            verify(zone.replace("'abc'", "'abcd'"), zoneId, true)
            order_qt_context_zone "SELECT * FROM (VALUES (FROM_UNIXTIME(LENGTH('abcd')))) t"
        } finally {
            sql "DROP BASELINE PLAN ${zoneId}"
        }
    } finally {
        sql "SET time_zone='${oldZone}'"
    }

    // Rebind the substituted array with the caller's decimal accumulator.
    def oldDecimal = sql("SELECT @@enable_decimal256")[0][0]
    try {
        for (String bind : [
                "SELECT ARRAY_SUM([1.2]) AS k,s FROM spm_unified_payload_t ORDER BY s",
                "SELECT * REPLACE(ARRAY_SUM([1.2]) AS k) FROM spm_unified_payload_t ORDER BY s",
                "SELECT * FROM (VALUES (ARRAY_SUM([1.2]))) t"]) {
            sql "SET enable_decimal256=false"
            long id = capture(bind)
            try {
                String plan = sql("SELECT plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
                assertTrue(plan.contains("array_sum("), plan)
                verify(bind, id, true)
                sql "SET enable_decimal256=true"
                verify(bind, id, true)
                verify(bind.replace("1.2", "2.3"), id, true)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        }
    } finally {
        sql "SET enable_decimal256=${oldDecimal}"
    }

    def shapes = [
            ["SELECT * REPLACE(LENGTH(s) AS k) FROM spm_unified_payload_t ORDER BY s", null, "no_marker"],
            ["SELECT * REPLACE(SIN(k+1) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(SIN(k+2) AS k) FROM spm_unified_payload_t ORDER BY s", "sin"],
            ["SELECT * REPLACE(IF(k>1,LENGTH(s)+2,0) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(IF(k>2,LENGTH(s)+3,1) AS k) FROM spm_unified_payload_t ORDER BY s", "if_expr"],
            ["SELECT * REPLACE(CASE WHEN k>1 THEN LENGTH(s)+2 ELSE 0 END AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(CASE WHEN k>2 THEN LENGTH(s)+3 ELSE 1 END AS k) FROM spm_unified_payload_t ORDER BY s",
             "case_expr"],
            ["SELECT * FROM (VALUES (LENGTH('abc')+1),(LENGTH('de')+2)) t",
             "SELECT * FROM (VALUES (LENGTH('abcd')+2),(LENGTH('de')+3)) t", "values_length"],
            ["SELECT * FROM (VALUES (1),(2)) t",
             "SELECT * FROM (VALUES (1),(2.00)) t", "values_numeric_domain"],
            ["SELECT * FROM (VALUES (ABS(1)),(ABS(2))) t",
             "SELECT * FROM (VALUES (ABS(1.0)),(ABS(2.0))) t", "values_abs"],
            ["SELECT * FROM (VALUES (1,2.50),(2.00,3)) t",
             "SELECT * FROM (VALUES (3.0,4),(4,5.25)) t", "values_mixed_columns"],
            ["SELECT * FROM (VALUES (IF(1>0,2,3)),(IF(1>0,4,5))) t",
             "SELECT * FROM (VALUES (IF(0>1,2,3)),(IF(0>1,4,5))) t", "values_if"],
            ["SELECT * FROM (VALUES (CAST('abc' AS INT)),(CAST('2' AS INT))) t",
             "SELECT * FROM (VALUES (CAST('1' AS INT)),(CAST('3' AS INT))) t", "values_explicit_cast"],
            ["SELECT * REPLACE((SELECT MAX(k)+1 FROM spm_unified_payload_t) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE((SELECT MAX(k)+2 FROM spm_unified_payload_t) AS k) FROM spm_unified_payload_t ORDER BY s",
             "scalar_replace"],
            ["SELECT * FROM (VALUES ((SELECT MAX(k)+1 FROM spm_unified_payload_t))) t",
             "SELECT * FROM (VALUES ((SELECT MAX(k)+2 FROM spm_unified_payload_t))) t", "scalar_values"]
    ]
    for (def entry : shapes) {
        long id = capture(entry[0])
        try {
            verify(entry[0], id, true)
            if (entry[1] != null) {
                verify(entry[1], id, true)
            }
            quickTest(entry[2], entry[1] ?: entry[0], true)
            if (entry[2] == "values_numeric_domain") {
                verify("SELECT * FROM (VALUES (1,2)) t", id, false)
                verify("SELECT * FROM (VALUES ('1'),(2)) t", id, false)
            }
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    // Uncertified invalid conversion declines the same way in either projection,
    // because the ordinary capture probe cannot admit the literal to DOUBLE.
    for (String bind : [
            "SELECT k+'abc' AS k,s FROM spm_unified_payload_t ORDER BY s",
            "SELECT * REPLACE(k+'abc' AS k) FROM spm_unified_payload_t ORDER BY s",
            "SELECT * FROM (VALUES ('abc'+1)) t"]) {
        test {
            sql 'CREATE GLOBAL BASELINE PLAN "' + bind + '"'
            exception "placeholder substitution failed"
        }
        assertFalse(sql("EXPLAIN ${bind}").toString().contains("SPM baseline hit:"))
        assertFalse(sql("EXPLAIN " + bind.replace("'abc'", "'2'")).toString().contains("SPM baseline hit:"))
    }
    order_qt_invalid_string "SELECT * REPLACE(k+'abc' AS k) FROM spm_unified_payload_t ORDER BY s"

    // Newly reachable functions follow the existing common argument, scope and
    // marker contracts. WIDTH_BUCKET rebinds its input and integer count.
    for (def entry : [
            ["SELECT * REPLACE(WIDTH_BUCKET(k,0,10,4) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(WIDTH_BUCKET(k,0,10,5) AS k) FROM spm_unified_payload_t ORDER BY s", true],
            ["SELECT * REPLACE(WIDTH_BUCKET(k+1,0,10,4) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(WIDTH_BUCKET(k+2,0,10,128) AS k) FROM spm_unified_payload_t ORDER BY s", true],
            ["SELECT * FROM (VALUES (WIDTH_BUCKET(1,0,10,4))) v",
             "SELECT * FROM (VALUES (WIDTH_BUCKET(10,0,10,128))) v", true],
            ["SELECT * REPLACE(array_match_any(x -> x > 1,array(k)) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(array_match_any(x -> x > 2,array(k)) AS k) FROM spm_unified_payload_t ORDER BY s", true],
            ["SELECT * FROM (VALUES (array_map(x -> x+1,[1,2]))) v",
             "SELECT * FROM (VALUES (array_map(x -> x+2,[1,2]))) v", true],
            ["SELECT * REPLACE(get_json_int(CAST(json_object('v',k) AS STRING),'\$.v')+1 AS k) " +
                    "FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(get_json_int(CAST(json_object('v',k) AS STRING),'\$.w')+2 AS k) " +
                    "FROM spm_unified_payload_t ORDER BY s", true],
            ["SELECT * FROM (VALUES (get_json_int(CAST(json_object('v',1) AS STRING),'\$.v')+1)) v",
             "SELECT * FROM (VALUES (get_json_int(CAST(json_object('v',2) AS STRING),'\$.v')+2)) v", true],
            ["SELECT * REPLACE(k IN (1,2) AS k) FROM spm_unified_payload_t ORDER BY s",
             "SELECT * REPLACE(k IN (2,NULL) AS k) FROM spm_unified_payload_t ORDER BY s", true],
            ["SELECT * FROM (VALUES (1 IN (1,2)),(2 IN (1,3))) v",
             "SELECT * FROM (VALUES (3 IN (2,3)),(1 IN (1,NULL))) v", true]]) {
        long id = capture(entry[0])
        try {
            verify(entry[0], id, true)
            verify(entry[1], id, entry[2])
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    // Changing a derived first-row name that a parent SELECT consumes must not
    // let the frozen plan bypass ordinary resolution of the caller's column.
    String named = "SELECT `LENGTH('abc')+1` AS v FROM (VALUES (LENGTH('abc')+1),(LENGTH('de')+2)) t"
    long namedId = capture(named)
    try {
        verify(named, namedId, true)
        String missing = named.replace("(LENGTH('abc')+1)", "(LENGTH('abcd')+2)")
        test {
            sql missing
            exception "Unknown column"
        }
        sql "SET enable_spm_rewrite=false"
        try {
            test {
                sql missing
                exception "Unknown column"
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    } finally {
        sql "DROP BASELINE PLAN ${namedId}"
    }

    // Fixed binding parameters still apply.
    String round = "SELECT * REPLACE(ROUND(k+1.25,1) AS k) FROM spm_unified_payload_t ORDER BY s"
    long roundId = capture(round)
    try {
        verify(round.replace("1.25", "2.25"), roundId, true)
        verify(round.replace("1.25,1", "2.25,2"), roundId, false)
    } finally {
        sql "DROP BASELINE PLAN ${roundId}"
    }

    sql "DROP FUNCTION IF EXISTS spm_unified_payload_alias(INT)"
    sql "CREATE ALIAS FUNCTION spm_unified_payload_alias(INT) WITH PARAMETER(x) AS abs(x)"
    try {
        String alias = "SELECT * REPLACE(spm_unified_payload_alias(k+1) AS k) FROM spm_unified_payload_t ORDER BY s"
        long aliasId = capture(alias)
        try {
            verify(alias, aliasId, true)
            verify(alias.replace("+1", "+2"), aliasId, true)
            quickTest("alias_replace", alias, true)
        } finally {
            sql "DROP BASELINE PLAN ${aliasId}"
        }
    } finally {
        sql "DROP FUNCTION spm_unified_payload_alias(INT)"
    }
}
