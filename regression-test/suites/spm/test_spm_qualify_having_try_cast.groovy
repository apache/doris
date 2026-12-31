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

suite("test_spm_qualify_having_try_cast", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_qualify_having_t"
    sql """CREATE TABLE spm_qualify_having_t(id INT,k INT,s VARCHAR(40))
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_qualify_having_t VALUES
        (1,10,'bad-json'), (2,20,'[12,13]'), (3,30,NULL)"""
    def capture = { String query ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def row = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertTrue(row[0].toString() in ["1","true"], row.toString())
        return [id,row[1].toString()]
    }
    def miss = { String query, long id ->
        assertFalse(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    String from = " FROM (SELECT id, k + 1 FROM spm_qualify_having_t INDEX spm_qualify_having_t) s"
    String qualify = "SELECT s.id AS `k + 1`, ROW_NUMBER() OVER (ORDER BY s.id) AS rn" +
        from + " QUALIFY `k + 1` > 3 AND rn > 0"
    def (qualifyId,qualifyStored) = capture(qualify)
    try {
        assertTrue(sql("EXPLAIN ${qualify}").toString().contains("SPM baseline hit: id=${qualifyId},"))
        order_qt_qualify_original qualify
        String variant = qualify.replace("id, k + 1","id, k + 2")
        assertFalse(sql("EXPLAIN ${variant}").toString().contains("SPM baseline hit:"))
        order_qt_qualify_variant variant
        sql "SET enable_spm_rewrite=false"
        order_qt_qualify_native variant
        sql "SET enable_spm_rewrite=true"
    } finally {
        sql "DROP BASELINE PLAN ${qualifyId}"
    }

    String having = "SELECT s.id" + from + " HAVING `k + 1` > 3"
    def (havingId,havingStored) = capture(having)
    try {
        assertTrue(sql("EXPLAIN ${having}").toString().contains("SPM baseline hit: id=${havingId},"))
        order_qt_having_original having
        test {
            sql having.replace("id, k + 1","id, k + 2")
            exception "Unknown column 'k + 1'"
        }
    } finally {
        sql "DROP BASELINE PLAN ${havingId}"
    }

    def old = sql("SELECT @@enable_strict_cast")[0][0]
    try {
        sql "SET enable_strict_cast=true"
        String query = "SELECT lv.x FROM spm_qualify_having_t t" +
            " LATERAL VIEW explode_json_array_int_outer(TRY_CAST(t.s AS JSON)) lv AS x WHERE t.id > 0"
        // A strict capture is raw in V1, even when TRY_CAST itself is safe.
        test {
            sql 'CREATE GLOBAL BASELINE PLAN "' + query + '"'
            exception "strict CAST mode or hint"
        }
        for (boolean strict : [true,false]) {
            sql "SET enable_strict_cast=${strict}"
            for (String caller : [query, query.replace("id > 0","id > 1")]) {
                assertFalse(sql("EXPLAIN ${caller}").toString().contains("SPM baseline hit:"))
                def (replayed,replayMeta) = JdbcUtils.executeToList(context.getConnection(),caller)
                sql "SET enable_spm_rewrite=false"
                def (nativeRows,nativeMeta) = JdbcUtils.executeToList(context.getConnection(),caller)
                assertEquals(nativeRows.sort { it.toString() },replayed.sort { it.toString() })
                assertEquals(nativeMeta.getColumnTypeName(1),replayMeta.getColumnTypeName(1))
                sql "SET enable_spm_rewrite=true"
            }
            quickTest("try_cast_" + strict,query,true)
        }
    } finally {
        sql "SET enable_strict_cast=${old}"
    }
}
