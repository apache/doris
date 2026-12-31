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

suite("test_spm_relational_payload_and_cache", "spm") {
    sql "SET enable_spm_fallback=false"
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_sql_cache=false"
    def quote = { String text -> "'" + text.replace("'", "''") + "'" }
    def create = { String bind, String plan ->
        String ddl = ("CREATE SESSION BASELINE PLAN " + quote(bind)
                + (plan == null ? "" : " WITH " + quote(plan)))
        sql(ddl)[0][0] as Long
    }
    def hit = { String text, long id ->
        sql("EXPLAIN PHYSICAL PLAN " + text).toString().contains("SPM baseline hit: id=${id},")
    }

    // A separator-bearing property value must not be mistaken for a separate property.
    String tvfBind = "SELECT number FROM numbers('a'='v, const_value=3', 'number'='1')"
    String tvfOther = "SELECT number FROM numbers('a'='v', 'const_value'='3', 'number'='1')"
    order_qt_tvf_bind tvfBind
    order_qt_tvf_other tvfOther
    test {
        sql "CREATE SESSION BASELINE PLAN " + quote(tvfBind) + " WITH " + quote(tvfOther)
        exception "the table function differs"
    }
    long tvfId = create(tvfOther, "SELECT number FROM numbers('number'='1', 'const_value'='3', 'a'='v')")
    try {
        assertTrue(hit(tvfOther, tvfId), tvfOther)
        order_qt_tvf_same_map tvfOther
    } finally {
        sql "DROP BASELINE PLAN ${tvfId}"
    }

    // The two alias lists have the same flattened text but x names a different array.
    String unnestBind = "SELECT u.x AS c FROM unnest([1],[2],[3],[4],[5]) AS u(p,a,b,x,`c, d`)"
    String unnestCaller = "SELECT u.x AS c FROM unnest([1],[2],[3],[4],[5]) AS u(p,`a, b`,x,c,d)"
    long unnestId = create(unnestBind, null)
    try {
        // The parser's seed row is not a user marker; exact generator arguments and aliases now freeze.
        assertTrue(hit(unnestBind, unnestId), unnestBind)
        order_qt_unnest_same_aliases unnestBind
        assertFalse(hit(unnestCaller, unnestId), unnestCaller)
        order_qt_unnest_distinct_aliases unnestCaller
    } finally {
        sql "DROP BASELINE PLAN ${unnestId}"
    }
    test {
        sql("CREATE SESSION BASELINE PLAN " + quote(unnestBind.replace("c, d", "c,d"))
                + " WITH " + quote(unnestCaller.replace("a, b", "a,b")))
        exception "the generated column aliases differ"
    }

    // The predicate and output must use the same RAND evaluation. Do not put random
    // values in the golden file; check the invariant and the actual saved plan.
    String randomQuery = "SELECT * FROM (SELECT random()) x WHERE x.`random()` < 0.5"
    long randomId = create(randomQuery, null)
    try {
        assertTrue(hit(randomQuery, randomId), randomQuery)
        String frozen = sql("SHOW BASELINE PLANS WHERE id=${randomId}")[0][4].toString()
        assertEquals(1, frozen.replaceAll(/`[^`]*`/, "").count("random()"), frozen)
        32.times {
            sql(randomQuery).each { row ->
                assertTrue((row[0] as Double) < 0.5D, "the output must satisfy its own predicate: ${row}")
            }
        }
    } finally {
        sql "DROP BASELINE PLAN ${randomId}"
    }

    // Cache creation must retain the caller OriginStatement on the SPM adapter.
    withGlobalLock("cache_last_version_interval_second") {
        def previous = sql("ADMIN SHOW FRONTEND CONFIG LIKE 'cache_last_version_interval_second'")[0][1]
        sql "ADMIN SET ALL FRONTENDS CONFIG ('cache_last_version_interval_second' = '0')"
        try {
            sql "DROP TABLE IF EXISTS spm_relational_payload_cache_t"
            sql """CREATE TABLE spm_relational_payload_cache_t(k INT)
                DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
                PROPERTIES('replication_num'='1')"""
            sql "INSERT INTO spm_relational_payload_cache_t VALUES (1), (3)"
            sql "SET enable_sql_cache=true"
            sql "SET enable_strong_consistency_read=true"
            sql "SET cloud_table_version_cache_ttl_ms=0"
            sql "SET cloud_partition_version_cache_ttl_ms=0"
            String cachedQuery = "SELECT SUM(k) AS n FROM spm_relational_payload_cache_t WHERE k > 0"
            long cacheId = create(cachedQuery, null)
            try {
                String before = sql("EXPLAIN PHYSICAL PLAN " + cachedQuery).toString()
                assertTrue(before.contains("SPM baseline hit: id=${cacheId},"), before)
                assertFalse(before.contains("PhysicalSqlCache"), before)
                order_qt_spm_cache_first cachedQuery
                explain {
                    sql "physical plan ${cachedQuery}"
                    contains "PhysicalSqlCache"
                }
                order_qt_spm_cache_second cachedQuery
                // Updating the source data must still invalidate the cache.
                sql "INSERT INTO spm_relational_payload_cache_t VALUES (5)"
                explain {
                    sql "physical plan ${cachedQuery}"
                    notContains "PhysicalSqlCache"
                }
                order_qt_spm_cache_after_write cachedQuery
            } finally {
                sql "DROP BASELINE PLAN ${cacheId}"
            }
        } finally {
            sql "ADMIN SET ALL FRONTENDS CONFIG ('cache_last_version_interval_second' = '${previous}')"
            sql "SET enable_sql_cache=false"
        }
    }
}
