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

suite("test_spm_struct_derived_labels", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_struct_derived_t"
    sql """CREATE TABLE spm_struct_derived_t(id INT,k INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_struct_derived_t VALUES (1,10),(2,0)"
    def capture = { String query ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def frozen = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id=${id}")[0][0]
        assertTrue(frozen.toString() in ["1","true"])
        return id
    }
    def hit = { String query, long id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    for (def qualifier : ["qualified":"s.", "unqualified":""]) {
        String query = "SELECT s.id FROM (SELECT id, struct(k + 1) FROM" +
                " spm_struct_derived_t INDEX spm_struct_derived_t) s WHERE " +
                qualifier.value + "`struct(k + 1)`.col1 > 2"
        long id = capture(query)
        try {
            hit(query,id)
            quickTest(qualifier.key + "_original",query,true)
            String variant = query.replace("id, struct(k + 1)","id, struct(k + 2)")
            test {
                sql variant
                exception "Unknown column"
            }
            sql "SET enable_spm_rewrite=false"
            test {
                sql variant
                exception "Unknown column"
            }
            sql "SET enable_spm_rewrite=true"
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }

        String explicit = query.replace("id, struct(k + 1)", "id, struct(k + 1) AS x")
                .replace("`struct(k + 1)`","x")
        long explicitId = capture(explicit)
        try {
            String variant = explicit.replace("id, struct(k + 1)","id, struct(k + 2)")
            hit(variant,explicitId)
            quickTest(qualifier.key + "_explicit_alias_variant",variant,true)
        } finally {
            sql "DROP BASELINE PLAN ${explicitId}"
        }
    }
}
