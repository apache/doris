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

suite("test_spm_alias_context_and_concrete", "spm") {
    sql "SET enable_spm_rewrite = true"
    sql "SET enable_spm_fallback = false"
    sql "SET enable_sql_cache = false"
    def hit = { String query, long id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id}"), query)
    }
    def createFrozen = { String query ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '" WITH "' + query + '"')[0][0] as Long
        def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertTrue(stored[0].toString() in ["1", "true"], stored.toString())
        return [id, stored[1].toString()]
    }

    String randomQuery = 'SELECT x.`random()` AS a, x.`random()` AS b FROM (SELECT random()) x'
    def (randomId, randomSql) = createFrozen(randomQuery)
    assertEquals(1, (randomSql.toLowerCase() =~ /random\(\)/).count)
    hit(randomQuery, randomId)
    for (int i = 0; i < 3; ++i) {
        def row = sql(randomQuery)[0]
        assertEquals(row[0], row[1])
    }
    sql "DROP BASELINE PLAN ${randomId}"

    String concrete = "SELECT struct(CAST(2 AS INT)).col1 AS c"
    String boolVariant = "SELECT struct(CAST(2 AS BOOLEAN)).col1 AS c"
    long concreteId = sql("CREATE GLOBAL BASELINE PLAN '${concrete}' WITH '${concrete}'")[0][0] as Long
    // Fixed compound values now render correctly; changing the declared field type still misses.
    hit(concrete, concreteId)
    order_qt_concrete concrete
    assertFalse(sql("EXPLAIN ${boolVariant}").toString().contains("SPM baseline hit: id=${concreteId}"))
    order_qt_bool_variant boolVariant
    sql "SET enable_spm_rewrite = false"
    order_qt_bool_reference boolVariant
    sql "SET enable_spm_rewrite = true"
    sql "DROP BASELINE PLAN ${concreteId}"

    sql("SHOW BASELINE PLANS").findAll { it[1].toString().contains("spm_alias_ctx_t") }
            .each { row -> sql "DROP BASELINE PLAN ${row[0]}" }
    sql "DROP TABLE IF EXISTS spm_alias_ctx_t"
    sql """CREATE TABLE spm_alias_ctx_t (k INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_alias_ctx_t VALUES (1),(2)"
    sql "DROP FUNCTION IF EXISTS spm_who_nested()"
    sql "DROP FUNCTION IF EXISTS spm_who()"
    sql "CREATE ALIAS FUNCTION spm_who() WITH PARAMETER() AS current_user()"
    sql "CREATE ALIAS FUNCTION spm_who_nested() WITH PARAMETER() AS spm_who()"
    String sessionQuery = "SELECT spm_who(), k FROM spm_alias_ctx_t ORDER BY k"
    long sessionId = sql("CREATE SESSION BASELINE PLAN '${sessionQuery}'")[0][0] as Long
    def sessionRow = sql("SHOW BASELINE PLANS WHERE id = ${sessionId}")[0]
    assertTrue(sessionRow[4].toString().contains("SPM_FREEZE_V1"))
    assertTrue(sessionRow[4].toString().contains("spm_who()"))
    hit(sessionQuery, sessionId)
    def sessionRows = sql(sessionQuery)
    sql "SET enable_spm_rewrite=false"
    assertEquals(sql(sessionQuery), sessionRows)
    sql "SET enable_spm_rewrite=true"
    sql "DROP BASELINE PLAN ${sessionId}"

    String globalQuery = "SELECT spm_who() AS who, k FROM spm_alias_ctx_t WHERE k = 1"
    String nestedQuery = globalQuery.replace("spm_who()", "spm_who_nested()")
    long globalId = sql("CREATE GLOBAL BASELINE PLAN '${globalQuery}'")[0][0] as Long
    long nestedId = sql("CREATE GLOBAL BASELINE PLAN '${nestedQuery}'")[0][0] as Long
    for (def pair : [[globalQuery, globalId], [nestedQuery, nestedId]]) {
        def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${pair[1]}")[0]
        assertTrue(stored[0].toString() in ["1", "true"], stored.toString())
        assertTrue(stored[1].toString().contains(pair[0] == globalQuery ? "spm_who()" : "spm_who_nested()"))
        hit(pair[0], pair[1])
    }
    def creator = sql(globalQuery)[0][0]
    String db = sql("SELECT database()")[0][0].toString()
    String caller = "spm_alias_ctx_caller"
    String pwd = "SpmAliasCtxPwd123"
    sql "DROP USER IF EXISTS '${caller}'"
    sql "CREATE USER '${caller}' IDENTIFIED BY '${pwd}'"
    sql "GRANT SELECT_PRIV ON ${db}.* TO '${caller}'"
    String url = org.apache.doris.regression.Config.buildUrlWithDb(context.config.jdbcUrl, db)
    try {
        connect(caller, pwd, url) {
            sql "SET enable_spm_rewrite=true"
            sql "SET enable_spm_fallback=false"
            sql "SET enable_sql_cache=false"
            def expected = sql("SELECT current_user()")[0][0]
            for (def pair : [[globalQuery, globalId], [nestedQuery, nestedId]]) {
                hit(pair[0], pair[1])
                def actual = sql(pair[0])[0][0]
                assertEquals(expected, actual)
                assertNotEquals(creator, actual)
            }
        }
        sql "DROP FUNCTION spm_who()"
        sql "CREATE ALIAS FUNCTION spm_who() WITH PARAMETER() AS concat('new_', 'definition')"
        assertFalse(sql("EXPLAIN ${globalQuery}").toString().contains("SPM baseline hit: id=${globalId}"))
        order_qt_redefined globalQuery
        // CREATE ALIAS FUNCTION analyzes and stores the expanded body. Replacing the inner
        // function does not change the already stored definition of the outer alias.
        hit(nestedQuery, nestedId)
        def nestedRows = sql(nestedQuery)
        sql "SET enable_spm_rewrite=false"
        assertEquals(sql(nestedQuery), nestedRows)
        sql "SET enable_spm_rewrite=true"
        sql "DROP FUNCTION spm_who_nested()"
        sql "CREATE ALIAS FUNCTION spm_who_nested() WITH PARAMETER() AS spm_who()"
        assertFalse(sql("EXPLAIN ${nestedQuery}").toString().contains("SPM baseline hit: id=${nestedId}"))
        order_qt_redefined_nested nestedQuery
    } finally {
        sql "DROP BASELINE PLAN IF EXISTS ${globalId}"
        sql "DROP BASELINE PLAN IF EXISTS ${nestedId}"
        sql "DROP USER IF EXISTS '${caller}'"
        sql "DROP FUNCTION IF EXISTS spm_who_nested()"
        sql "DROP FUNCTION IF EXISTS spm_who()"
    }
}
