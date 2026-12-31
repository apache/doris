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

suite("test_spm_asof_expressions", "spm") {
    sql "SET enable_spm_rewrite = true"
    sql "SET enable_spm_fallback = false"
    sql "SET enable_sql_cache = false"
    sql("SHOW BASELINE PLANS").findAll { it[1].toString().contains("spm_asof_expr_") }
            .each { row -> sql "DROP BASELINE PLAN ${row[0]}" }
    sql "DROP TABLE IF EXISTS spm_asof_expr_l"
    sql "DROP TABLE IF EXISTS spm_asof_expr_r"
    sql """CREATE TABLE spm_asof_expr_l (k INT, d DATETIME) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """CREATE TABLE spm_asof_expr_r (k INT, d DATETIME, v INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_asof_expr_l VALUES (1, '2020-01-01 00:00:05')"
    sql "INSERT INTO spm_asof_expr_r VALUES (1, '2020-01-01 00:00:01', 1), (1, '2020-01-01 00:00:05', 5)"
    order_qt_using "SELECT * FROM spm_asof_expr_l l JOIN spm_asof_expr_r r USING(k)"
    String inclusive = "SELECT l.k, r.v FROM spm_asof_expr_l l ASOF JOIN spm_asof_expr_r r " +
            "MATCH_CONDITION(l.d >= r.d) USING(k)"
    String strict = inclusive.replace(">=", ">")
    long id = sql("CREATE GLOBAL BASELINE PLAN '${inclusive}' WITH '${inclusive}'")[0][0] as Long
    assertTrue(sql("EXPLAIN ${inclusive}").toString().contains("SPM baseline hit: id=${id}"))
    order_qt_inclusive inclusive
    assertFalse(sql("EXPLAIN ${strict}").toString().contains("SPM baseline hit: id=${id}"))
    order_qt_strict strict
    sql "DROP BASELINE PLAN ${id}"

    String clock = inclusive.replace("l.d >=", "date_add(l.d, INTERVAL day(now()) SECOND) >=")
    long clockId = sql("CREATE GLOBAL BASELINE PLAN '${clock}' WITH '${clock}'")[0][0] as Long
    def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'), plan_sql FROM __internal_schema.spm_baselines WHERE id = ${clockId}")[0]
    assertTrue(stored[0].toString() in ["1", "true"])
    assertTrue(stored[1].toString().toLowerCase().contains("now()"))
    assertTrue(sql("EXPLAIN ${clock}").toString().contains("SPM baseline hit: id=${clockId}"))
    order_qt_clock clock
    sql "DROP BASELINE PLAN ${clockId}"

    sql "SET @v = 1"
    String variable = clock.replace("day(now())", "@v")
    test {
        sql "CREATE GLOBAL BASELINE PLAN '${variable}' WITH '${variable}'"
        exception "replay-time context"
    }
    sql "DROP FUNCTION IF EXISTS spm_asof_expr_clock()"
    try {
        sql "CREATE ALIAS FUNCTION spm_asof_expr_clock() WITH PARAMETER() AS day(now())"
        String alias = clock.replace("day(now())", "spm_asof_expr_clock()")
        long aliasId = sql("CREATE GLOBAL BASELINE PLAN '${alias}' WITH '${alias}'")[0][0] as Long
        def aliasStored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'), plan_sql FROM __internal_schema.spm_baselines WHERE id = ${aliasId}")[0]
        assertTrue(aliasStored[0].toString() in ["1", "true"])
        assertTrue(aliasStored[1].toString().contains("spm_asof_expr_clock()"))
        assertTrue(sql("EXPLAIN ${alias}").toString().contains("SPM baseline hit: id=${aliasId},"))
        assertEquals(sql(clock), sql(alias))
        sql "DROP BASELINE PLAN ${aliasId}"
    } finally {
        sql "DROP FUNCTION IF EXISTS spm_asof_expr_clock()"
    }
}
