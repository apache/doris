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

suite("test_spm_grouping_derived_labels", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_grouping_derived_t"
    sql """CREATE TABLE spm_grouping_derived_t(k INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_grouping_derived_t VALUES (1),(2),(1)"

    def capture = { String query ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def frozen = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
        assertTrue(frozen.toString() in ["1","true"])
        return id
    }
    // Explicit INDEX survives capture; invalid derived-alias variants still fail normally.
    def hit = { String query, long id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    String from = " FROM spm_grouping_derived_t INDEX spm_grouping_derived_t "
    for (def grouping : ["group_by":"GROUP BY `k + 1`",
                         "grouping_sets":"GROUP BY GROUPING SETS ((`k + 1`),())"]) {
        String query = "SELECT n FROM (SELECT k + 1, COUNT(*) AS n" + from + grouping.value + ") s"
        long id = capture(query)
        try {
            hit(query,id)
            quickTest(grouping.key + "_original",query,true)
            String variant = query.replace("SELECT k + 1,","SELECT k + 2,")
            test {
                sql variant
                exception "Unknown column 'k + 1'"
            }
            sql "SET enable_spm_rewrite=false"
            test {
                sql variant
                exception "Unknown column 'k + 1'"
            }
            sql "SET enable_spm_rewrite=true"
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }

        String explicit = query.replace("SELECT k + 1,","SELECT k + 1 AS x,").replace("`k + 1`","x")
        long explicitId = capture(explicit)
        try {
            String variant = explicit.replace("SELECT k + 1 AS x,","SELECT k + 2 AS x,")
            hit(variant,explicitId)
            quickTest(grouping.key + "_explicit_alias_variant",variant,true)
        } finally {
            sql "DROP BASELINE PLAN ${explicitId}"
        }
    }
}
