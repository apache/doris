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

suite("test_spm_lambda_precision", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_lambda_precision_t"
    sql """CREATE TABLE spm_lambda_precision_t(k INT, d DECIMALV3(38,37), b INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_lambda_precision_t VALUES
        (1,1.1234567890123456789012345678901234567,10),
        (2,2.1234567890123456789012345678901234567,20)"""
    sql "DROP TABLE IF EXISTS spm_lambda_mark_r"
    sql """CREATE TABLE spm_lambda_mark_r(k INT, b INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_lambda_mark_r VALUES (1,10), (3,19)"
    def capture = { String query ->
        long id = sql("CREATE GLOBAL BASELINE PLAN '${query}'")[0][0] as Long
        def row = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertTrue(row[0].toString() in ["1", "true"], row.toString())
        return [id, row[1].toString()]
    }
    def hit = { String query, long id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    String mark = "SELECT l.k,m FROM spm_lambda_precision_t l LEFT SEMI MARK JOIN spm_lambda_mark_r r" +
        " MARK_CONDITION(l.k=r.k AND l.b=r.b) MARK_SLOT m ON l.k+l.b=r.k+r.b ORDER BY l.k"
    def (markId, markStored) = capture(mark)
    try {
        assertTrue(markStored.contains("MARK_CONDITION(") && markStored.contains("AND"), markStored)
        hit(mark, markId)
        order_qt_mark_two_keys mark
    } finally {
        sql "DROP BASELINE PLAN ${markId}"
    }

    String wide = "1.1234567890123456789012345678901234567890123456789"
    String mul = "SELECT element_at(array_map(x -> x * ${wide}, array(CAST(k AS DECIMALV3(4,1)))), 1)" +
        " AS v FROM spm_lambda_precision_t ORDER BY k"
    String cmp = "SELECT array_match_any(x -> x < ${wide}, array(d)) AS v FROM spm_lambda_precision_t ORDER BY k"
    def old = sql("SELECT @@enable_decimal256")[0][0]
    try {
        for (boolean from : [false, true]) {
            sql "SET enable_decimal256=${from}"
            def (mulId, mulStored) = capture(mul)
            try {
                assertFalse(mulStored.toLowerCase().contains("cast(x as double)"), mulStored)
                for (boolean to : [false, true]) {
                    sql "SET enable_decimal256=${to}"
                    for (String query : [mul, mul.replace(wide, "1.2")]) {
                        hit(query, mulId)
                        def (replayed, replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
                        sql "SET enable_spm_rewrite=false"
                        def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
                        assertEquals(nativeRows, replayed)
                        assertEquals(nativeMeta.getColumnTypeName(1), replayMeta.getColumnTypeName(1))
                        assertEquals(nativeMeta.getPrecision(1), replayMeta.getPrecision(1))
                        assertEquals(nativeMeta.getScale(1), replayMeta.getScale(1))
                        sql "SET enable_spm_rewrite=true"
                    }
                }
            } finally {
                sql "DROP BASELINE PLAN ${mulId}"
            }
            sql "SET enable_decimal256=${from}"
            def (cmpId, cmpStored) = capture(cmp)
            try {
                assertFalse(cmpStored.toLowerCase().contains("cast(x as double)"), cmpStored)
                for (boolean to : [false, true]) {
                    sql "SET enable_decimal256=${to}"
                    String variant = cmp.replace(wide, "1.1234567890123456789012345678901234568")
                    hit(cmp, cmpId)
                    hit(variant, cmpId)
                    def replay = sql(cmp)
                    def replayVariant = sql(variant)
                    sql "SET enable_spm_rewrite=false"
                    assertEquals(sql(cmp), replay)
                    assertEquals(sql(variant), replayVariant)
                    sql "SET enable_spm_rewrite=true"
                }
            } finally {
                sql "DROP BASELINE PLAN ${cmpId}"
            }
        }
    } finally {
        sql "SET enable_decimal256=${old}"
    }
}
