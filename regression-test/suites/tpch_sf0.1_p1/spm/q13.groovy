/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

suite("spm_tpch_sf01_q13", "spm") {
    if (isCloudMode()) {
        return
    }
    sql "use regression_test_tpch_sf0_1_p1"
    sql "set enable_sql_cache=false"
    sql "set enable_spm_rewrite=true"
    sql "set enable_spm_fallback=false"
    sql "set spm_rewrite_timeout_ms=60000"

    // Complete the benchmark matrix with the original Q13 outer-join predicate
    // and a changed LIKE pattern. Both must hit a real frozen global baseline.
    String bindSql = """SELECT
  c_count,
  count(*) AS custdist
FROM (
       SELECT
         c_custkey,
         count(o_orderkey) AS c_count
       FROM
         customer
         LEFT OUTER JOIN orders ON
                                  c_custkey = o_custkey
                                  AND o_comment NOT LIKE '%special%requests%'
       GROUP BY
         c_custkey
     ) AS c_orders
GROUP BY
  c_count
ORDER BY
  custdist DESC,
  c_count DESC"""
    String similarSql = bindSql.replace("%special%requests%", "%pending%accounts%")
    long id = sql('CREATE GLOBAL BASELINE PLAN "' + bindSql + '"')[0][0] as Long
    try {
        def plan = sql("SELECT plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
        assertTrue(plan.toString().startsWith("/* SPM_FREEZE_V1 */"), plan.toString())
        for (String query : [bindSql, similarSql]) {
            assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
            def replay = sql(query)
            sql "SET enable_spm_rewrite=false"
            try {
                assertEquals(sql(query), replay)
            } finally {
                sql "SET enable_spm_rewrite=true"
            }
        }
        qt_q13_original bindSql
        qt_q13_similar similarSql
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
}
