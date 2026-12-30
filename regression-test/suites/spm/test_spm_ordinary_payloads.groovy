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

suite("test_spm_ordinary_payloads", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_ordinary_payload_t"
    sql """CREATE TABLE spm_ordinary_payload_t (k INT, s STRING, a ARRAY<INT>, flag BOOLEAN, ts DATETIME(6))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_ordinary_payload_t VALUES(1,'A_foo',[0],false,'2024-01-01')"

    def hit = { String query, long id ->
        sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},")
    }
    def capture = { String query, boolean expectedFrozen = true ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertEquals(expectedFrozen, stored[0].toString() in ["1", "true"], stored.toString())
        return [id, stored[1].toString()]
    }
    def verify = { String tag, String query, long id, boolean expectedHit = true ->
        assertEquals(expectedHit, hit(query, id), query)
        def (replay, replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        quickTest(tag, query, true)
        sql "SET enable_spm_rewrite=false"
        def (ordinary, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        assertEquals(ordinary.collect { it.toString() }.sort(), replay.collect { it.toString() }.sort(), query)
        assertEquals(nativeMeta.getColumnCount(), replayMeta.getColumnCount())
        (1..nativeMeta.getColumnCount()).each { column ->
            assertEquals(nativeMeta.getColumnTypeName(column), replayMeta.getColumnTypeName(column))
            assertEquals(nativeMeta.getPrecision(column), replayMeta.getPrecision(column))
            assertEquals(nativeMeta.getScale(column), replayMeta.getScale(column))
        }
        sql "SET enable_spm_rewrite=true"
    }
    def cases = [
        ["string_length", "SELECT s FROM (SELECT * REPLACE('A' AS s) FROM spm_ordinary_payload_t) x",
            "SELECT s FROM (SELECT * REPLACE('BBB' AS s) FROM spm_ordinary_payload_t) x"],
        ["arithmetic", "SELECT * REPLACE(k+1 AS k) FROM spm_ordinary_payload_t",
            "SELECT * REPLACE(k+2 AS k) FROM spm_ordinary_payload_t"],
        ["integer_width", "SELECT * FROM (VALUES (1),(2)) x",
            "SELECT * FROM (VALUES (1),(30000)) x"],
        ["date_values", "SELECT * FROM (VALUES (DATE '2024-01-01'),(DATE '2024-01-02')) x",
            "SELECT * FROM (VALUES (DATE '2024-02-01'),(DATE '2024-02-02')) x"],
        ["array", "SELECT a FROM (SELECT * REPLACE([1,2] AS a) FROM spm_ordinary_payload_t) x",
            "SELECT a FROM (SELECT * REPLACE([30000,4,5] AS a) FROM spm_ordinary_payload_t) x"],
        ["null_values", "SELECT * FROM (VALUES (1),(NULL)) x",
            "SELECT * FROM (VALUES (30000),(2)) x"],
        ["null_array", "SELECT a FROM (SELECT * REPLACE([NULL] AS a) FROM spm_ordinary_payload_t) x",
            "SELECT a FROM (SELECT * REPLACE([1,2] AS a) FROM spm_ordinary_payload_t) x"],
        ["null_replace", "SELECT s FROM (SELECT * REPLACE(NULL AS s) FROM spm_ordinary_payload_t) x",
            "SELECT s FROM (SELECT * REPLACE('BBB' AS s) FROM spm_ordinary_payload_t) x"],
        ["like_escape", "SELECT flag FROM (SELECT * REPLACE(s LIKE 'A!_%' ESCAPE '!' AS flag) " +
            "FROM spm_ordinary_payload_t) x",
            "SELECT flag FROM (SELECT * REPLACE(s LIKE 'B!_%' ESCAPE '!' AS flag) " +
            "FROM spm_ordinary_payload_t) x"]
    ]
    cases.each { entry ->
        boolean fixed = entry[0] in ["null_replace", "null_array"]
        // The array marker accepts a new value, but the variant changes its length.
        boolean variantMiss = fixed || entry[0] in ["array", "null_values"]
        def (id, frozen) = capture(entry[1])
        try {
            assertEquals(entry[0] != "null_array", frozen.contains("_spm_const_var("), frozen)
            verify(entry[0] + "_bind", entry[1], id)
            verify(entry[0] + "_variant", entry[2], id, !variantMiss)
            if (entry[0] == "array") {
                assertTrue(hit(entry[1].replace("[1,2]", "[30000,4]"), id))
            }
            if (entry[0] == "like_escape") {
                assertTrue(hit(entry[1].replace("ESCAPE '!'", "ESCAPE '#'"), id))
            }
            if (entry[0] == "integer_width") {
                assertFalse(hit("SELECT * FROM (VALUES (1,2)) x", id))
            }
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    String zoneBefore = sql("SELECT @@time_zone")[0][0].toString()
    String localeBefore = sql("SELECT @@lc_time_names")[0][0].toString()
    try {
        sql "SET lc_time_names='en_US'"
        String day = "SELECT s FROM (SELECT * REPLACE(DAYNAME(LAST_DAY(DATE '2024-01-01')) AS s) " +
                "FROM spm_ordinary_payload_t) x"
        def (dayId, dayFrozen) = capture(day)
        try {
            assertTrue(dayFrozen.toLowerCase().contains("dayname(last_day(_spm_const_var("), dayFrozen)
            verify("nested_day_en", day, dayId)
            sql "SET lc_time_names='fr_FR'"
            verify("nested_day_fr", day.replace("01-01", "02-01"), dayId)
            assertFalse(hit(day.replace("DATE ", ""), dayId))
        } finally {
            sql "DROP BASELINE PLAN ${dayId}"
        }

        sql "SET time_zone='+00:00'"
        String nestedValues = "SELECT * FROM (VALUES (FROM_UNIXTIME(ABS(-3)), NOW(3))) x"
        def (valuesId, valuesFrozen) = capture(nestedValues)
        try {
            assertTrue(valuesFrozen.toLowerCase().contains("now(3)"), valuesFrozen)
            [[nestedValues, "+00:00", "nested_values_utc"],
                [nestedValues.replace("-3", "-30000"), "+08:00", "nested_values_local"]].each { entry ->
                sql "SET time_zone='${entry[1]}'"
                assertTrue(hit(entry[0], valuesId), entry[0])
                def (replayed, replayMeta) = JdbcUtils.executeToList(context.getConnection(), entry[0])
                sql "SET enable_spm_rewrite=false"
                def (ordinary, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), entry[0])
                assertEquals(ordinary[0][0].toString(), replayed[0][0].toString())
                assertEquals(nativeMeta.getColumnTypeName(2), replayMeta.getColumnTypeName(2))
                assertEquals(nativeMeta.getScale(2), replayMeta.getScale(2))
                assertNotNull(replayed[0][1])
                quickTest(entry[2], "SELECT '${replayed[0][0]}', ${replayMeta.getScale(2)}", true)
                sql "SET enable_spm_rewrite=true"
            }
            assertFalse(hit(nestedValues.replace("NOW(3)", "NOW(6)"), valuesId))
            // A numeric subcategory change is no longer a payload-only rejection.
            // Preserve the normal context-function binding and compare the actual result.
            String decimalValues = nestedValues.replace("-3", "-3.0")
            assertTrue(hit(decimalValues, valuesId))
            def (replayed, replayMeta) = JdbcUtils.executeToList(context.getConnection(), decimalValues)
            sql "SET enable_spm_rewrite=false"
            try {
                def (ordinary, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), decimalValues)
                assertEquals(ordinary[0][0].toString(), replayed[0][0].toString())
                for (int i = 1; i <= nativeMeta.getColumnCount(); i++) {
                    assertEquals(nativeMeta.getColumnLabel(i), replayMeta.getColumnLabel(i))
                    assertEquals(nativeMeta.getColumnTypeName(i), replayMeta.getColumnTypeName(i))
                    assertEquals(nativeMeta.getPrecision(i), replayMeta.getPrecision(i))
                    assertEquals(nativeMeta.getScale(i), replayMeta.getScale(i))
                }
            } finally {
                sql "SET enable_spm_rewrite=true"
            }
        } finally {
            sql "DROP BASELINE PLAN ${valuesId}"
        }
    } finally {
        sql "SET time_zone='${zoneBefore}'"
        sql "SET lc_time_names='${localeBefore}'"
    }

    String precision = "SELECT * REPLACE(now(3) AS ts) FROM spm_ordinary_payload_t"
    def (id, frozen) = capture(precision)
    try {
        assertTrue(frozen.toLowerCase().contains("now(3)"), frozen)
        assertTrue(hit(precision, id))
        assertFalse(hit(precision.replace("3", "6"), id))
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
    // Ordinary projection of the same function still supports frozen replay.
    precision = "SELECT now(3) AS ts FROM spm_ordinary_payload_t"
    (id, frozen) = capture(precision)
    try {
        assertTrue(frozen.toLowerCase().contains("now(3)"), frozen)
        assertTrue(hit(precision, id))
        assertFalse(hit(precision.replace("3", "6"), id))
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
    String uuid = "SELECT uuid_v7_to_datetime(to_uuid_or_zero('00000000-0000-7000-8000-000000000000'), 'UTC') AS ts"
    (id, frozen) = capture(uuid)
    try {
        assertTrue(frozen.contains("UTC"), frozen)
        verify("uuid_explicit_zone", uuid, id)
        assertFalse(hit(uuid.replace("'UTC'", "'Asia/Shanghai'"), id))
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
}
