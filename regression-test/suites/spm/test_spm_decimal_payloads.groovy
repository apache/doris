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

suite("test_spm_decimal_payloads", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_decimal_payload_t"
    sql """CREATE TABLE spm_decimal_payload_t (k INT, d DECIMALV3(10,2), e DECIMALV3(10,2))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_decimal_payload_t VALUES(1,0,0)"

    def hit = { String query, long id ->
        sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},")
    }
    def capture = { String query, boolean expectedFrozen = true ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertEquals(expectedFrozen, stored[0].toString() in ["1", "true"], stored.toString())
        assertEquals(expectedFrozen, stored[1].toString().startsWith("/* SPM_FREEZE_V1 */"), stored.toString())
        if (expectedFrozen) {
            assertTrue(stored[1].toString().contains("_spm_const_var("), stored.toString())
        }
        return id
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
        return replayMeta
    }

    def oldDecimal = sql("SELECT @@enable_decimal256")[0][0]
    def oldStrict = sql("SELECT @@enable_strict_cast")[0][0]
    try {
        String independent = "SELECT * REPLACE(1.20 AS d, 1.20 AS e) FROM spm_decimal_payload_t"
        long id = capture(independent)
        try {
            verify("replace_independent_bind", independent, id)
            verify("replace_independent_variant", "SELECT * REPLACE(2.30 AS d, 3.456 AS e) FROM spm_decimal_payload_t", id)
            assertFalse(hit(independent.replace("1.20 AS d", "1.20 AS k"), id))
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }

        String arithmetic = "SELECT * REPLACE(1.2 * 3.4 AS d) FROM spm_decimal_payload_t"
        id = capture(arithmetic)
        try {
            verify("replace_arithmetic_bind", arithmetic, id)
            verify("replace_arithmetic_variant", arithmetic.replace("1.2", "2.2"), id)
            assertFalse(hit(arithmetic.replace("AS d", "AS e"), id))
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }

        String array = "SELECT * REPLACE(array_avg([1.2]) AS d) FROM spm_decimal_payload_t"
        sql "SET enable_decimal256=false"
        // Preserve ARRAY_AVG, letting the caller select the return type. Replace the array before binding.
        id = capture(array)
        assertTrue(sql("SELECT plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
                .toString().contains("array_avg("))
        try {
            sql "SET enable_decimal256=true"
            def meta = verify("array_avg_decimal256", array, id)
            assertEquals(76, meta.getPrecision(2))
            assertEquals(4, meta.getScale(2))
            verify("array_avg_variant", array.replace("1.2", "2.3"), id)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
        sql "SET enable_decimal256=${oldDecimal}"

        String single = "SELECT * FROM (VALUES (1.20)) d"
        id = capture(single)
        try {
            verify("single_values", single.replace("1.20", "3.456"), id)
            assertFalse(hit("SELECT * FROM (VALUES (now())) d", id))
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
        String multi = "SELECT * FROM (VALUES (1.20),(1.20)) d"
        id = capture(multi)
        try {
            verify("multi_values_bind", multi, id)
            verify("multi_values_variant", "SELECT * FROM (VALUES (2.30),(3.456)) d", id)
            assertFalse(hit("SELECT * FROM (VALUES (1.20, 3.40)) d", id))
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
        String grid = "SELECT * FROM (VALUES (1.20,1.20),(1.20,1.20)) d"
        id = capture(grid)
        try {
            verify("grid_values_variant", "SELECT * FROM (VALUES (2.30,3.456),(4.50,5.678)) d", id)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }

        sql "SET enable_strict_cast=false"
        String cast = "SELECT * REPLACE(CAST(1.235 AS DECIMALV3(6,2)) AS d) FROM spm_decimal_payload_t"
        id = capture(cast)
        try {
            verify("decimal_cast_bind", cast, id)
            verify("decimal_cast_variant", cast.replace("1.235", "2.345"), id)
            assertFalse(hit(cast.replace("6,2", "6,3"), id))
            sql "SET enable_strict_cast=true"
            verify("decimal_cast_strict", cast.replace("1.235", "3.456"), id, false)
            String overflow = cast.replace("1.235", "12345.67")
            test {
                sql overflow
                exception "can't cast to DECIMALV3(6, 2) in strict mode"
            }
            sql "SET enable_spm_rewrite=false"
            test {
                sql overflow
                exception "can't cast to DECIMALV3(6, 2) in strict mode"
            }
            sql "SET enable_spm_rewrite=true"
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    } finally {
        sql "SET enable_decimal256=${oldDecimal}"
        sql "SET enable_strict_cast=${oldStrict}"
    }
}
