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

suite("test_spm_lowering_and_raw_labels", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "SET enable_strict_cast=false"
    sql "DROP TABLE IF EXISTS spm_lowering_t"
    sql """CREATE TABLE spm_lowering_t(id INT,k BIGINT,v VARIANT,s VARCHAR(20))
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_lowering_t VALUES
        (1,9007199254740993,'[12,"13",null]','abc'),
        (2,4,'[1,2]','axc'), (3,8,'[]','xyz')"""
    sql "DROP TABLE IF EXISTS spm_lowering_u"
    sql """CREATE TABLE spm_lowering_u(id INT,d DOUBLE)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_lowering_u VALUES (1,2.0)"
    def capture = { String query, boolean frozen ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def row = sql("SELECT plan_frozen,plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertEquals(frozen, row[0].toString() in ["1","true"], row.toString())
        return [id,row[1].toString()]
    }
    def hit = { String query, long id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    def compare = { String query, long id ->
        hit(query,id)
        def (replayed,replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        def (nativeRows,nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        assertEquals(nativeRows.sort { it.toString() }, replayed.sort { it.toString() })
        assertEquals(nativeMeta.getColumnTypeName(1), replayMeta.getColumnTypeName(1))
        sql "SET enable_spm_rewrite=true"
    }
    String unionQuery = """SELECT CAST(x AS BIGINT) AS c FROM
        (SELECT k AS x FROM spm_lowering_t UNION ALL SELECT d AS x FROM spm_lowering_u) q ORDER BY c"""
    def (unionId,unionStored) = capture(unionQuery,true)
    try {
        compare(unionQuery,unionId)
        order_qt_union_common_type unionQuery
    } finally {
        sql "DROP BASELINE PLAN ${unionId}"
    }
    for (String name : ["explode_json_array_int", "explode_json_array_int_outer",
                         "explode_json_array_double", "explode_json_array_double_outer",
                         "explode_json_array_string", "explode_json_array_string_outer",
                         "explode_json_array_json", "explode_json_array_json_outer"]) {
        String query = "SELECT lv.x FROM spm_lowering_t LATERAL VIEW ${name}(v) lv AS x WHERE id > 0"
        def (id,stored) = capture(query,true)
        try {
            assertTrue(stored.contains("CAST(CAST(v AS JSON) AS ARRAY<"), stored)
            compare(query,id)
            compare(query.replace("id > 0","id > 1"),id)
            quickTest(name,query,true)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }
    String sortQuery = "SELECT s.id FROM (SELECT id, k + 1 FROM spm_lowering_t INDEX spm_lowering_t) s" +
        " ORDER BY s.`k + 1`"
    def (sortId,sortStored) = capture(sortQuery,false)
    try {
        hit(sortQuery,sortId)
        test {
            sql sortQuery.replace("id, k + 1","id, k + 2")
            exception "Unknown column 'k + 1'"
        }
    } finally {
        sql "DROP BASELINE PLAN ${sortId}"
    }
    String starQuery = "SELECT s.* FROM (SELECT id, k + 1 FROM spm_lowering_t INDEX spm_lowering_t) s ORDER BY id"
    def (starId,starStored) = capture(starQuery,false)
    try {
        hit(starQuery,starId)
        String variant = starQuery.replace("k + 1","k + 2")
        assertFalse(sql("EXPLAIN ${variant}").toString().contains("SPM baseline hit: id=${starId},"))
        def (rows,meta) = JdbcUtils.executeToList(context.getConnection(),variant)
        assertEquals("k + 2",meta.getColumnLabel(2))
        order_qt_raw_star variant
    } finally {
        sql "DROP BASELINE PLAN ${starId}"
    }
    sql "DROP TABLE IF EXISTS spm_lambda_shadow_t"
    sql """CREATE TABLE spm_lambda_shadow_t(id INT,a INT,arr ARRAY<STRUCT<a:INT>>)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_lambda_shadow_t
        SELECT 1,1,array(named_struct('a',2)) UNION ALL SELECT 2,1,array(named_struct('a',3))"""
    String lambdaQuery = "SELECT l.id,array_match_any(t_0 -> l.a+r.a=t_0.a,l.arr) AS ok" +
        " FROM spm_lambda_shadow_t l JOIN spm_lambda_shadow_t r ON l.id=r.id ORDER BY l.id"
    def (lambdaId,lambdaStored) = capture(lambdaQuery,false)
    try {
        compare(lambdaQuery,lambdaId)
        order_qt_lambda_qualifier lambdaQuery
    } finally {
        sql "DROP BASELINE PLAN ${lambdaId}"
    }

    // LIKE_TO_EQUAL sees only a concrete VarcharLiteral, not the placeholder.
    String likeQuery = "SELECT id FROM spm_lowering_t WHERE s LIKE 'abc' ORDER BY id"
    def (likeId,likeStored) = capture(likeQuery,true)
    try {
        assertTrue(likeStored.contains("LIKE _spm_const_var("),likeStored)
        compare(likeQuery,likeId)
        String variant = likeQuery.replace("'abc'","'a%c'")
        compare(variant,likeId)
        order_qt_like_variant variant
    } finally {
        sql "DROP BASELINE PLAN ${likeId}"
    }
}
