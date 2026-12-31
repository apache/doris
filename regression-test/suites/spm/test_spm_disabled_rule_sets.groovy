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

suite("test_spm_disabled_rule_sets", "spm") {
    sql "DROP TABLE IF EXISTS spm_rule_input"
    sql """CREATE TABLE spm_rule_input (k INT, v INT) DUPLICATE KEY(k)
           DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO spm_rule_input VALUES (1,1),(2,1),(3,2)"
    sql "SET enable_spm_rewrite=true"

    def capture = { String query ->
        def id = sql('CREATE SESSION BASELINE PLAN "' + query + '"')[0][0]
        String plan = sql("SHOW BASELINE PLANS WHERE id = ${id}")[0][4]
        assertTrue(plan.startsWith("/* SPM_FREEZE_V1 */"), plan)
        return id
    }
    def check = { String query, id, boolean hit ->
        explain {
            sql query
            if (hit) {
                contains "SPM baseline hit: id=${id},"
            } else {
                notContains "SPM baseline hit:"
            }
        }
    }

    // The same disabled rules can be spelled differently or supplied by a statement hint.
    for (def entry : [disable_nereids_rules: ['EXISTS_APPLY_TO_JOIN', 'IN_APPLY_TO_JOIN'],
                      disable_nereids_expression_rules: ['LOG_TO_LN', 'SIMPLIFY_CAST']]) {
        String key = entry.key
        def (first, second) = entry.value
        String original = sql("SELECT @@${key}")[0][0]
        String query = "SELECT k FROM spm_rule_input WHERE k>0 ORDER BY k"
        try {
            sql "SET ${key}='${first},${second}'"
            def id = capture(query)
            try {
                check(query, id, true)
                sql "SET ${key}='${second}, ${first.toLowerCase(Locale.ROOT)},${second}'"
                check(query, id, true)
                sql "SET ${key}='${first}'"
                check(query, id, false)
                sql "SET ${key}=''"
                check(query, id, false)
                check(query.replace("SELECT ", "SELECT /*+ SET_VAR(${key}='${first},${second}') */ "), id, true)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        } finally {
            sql "SET ${key}='${original}'"
        }
    }

    // Splitting multiple DISTINCT aggregates introduces a WITH wrapper only on the replay side.
    def strategy = sql("SELECT @@multi_distinct_strategy")[0][0]
    try {
        sql "SET multi_distinct_strategy=2"
        String query = "SELECT COUNT(DISTINCT k),COUNT(DISTINCT v) FROM spm_rule_input"
        def id = capture(query)
        String plan = sql("SHOW BASELINE PLANS WHERE id = ${id}")[0][4]
        assertTrue(plan.contains("WITH __spm_cte_"), plan)
        sql "SET multi_distinct_strategy=1"
        check(query, id, true)
        def (rows, meta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        def (direct, directMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        assertEquals(direct, rows)
        for (int i = 1; i <= directMeta.getColumnCount(); ++i) {
            assertEquals(directMeta.getColumnLabel(i), meta.getColumnLabel(i))
        }
    } finally {
        sql "SET multi_distinct_strategy=${strategy}"
    }
}
