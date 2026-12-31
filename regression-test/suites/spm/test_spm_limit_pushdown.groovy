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

suite("test_spm_limit_pushdown", "spm") {
    sql "DROP TABLE IF EXISTS spm_limit_input"
    sql """CREATE TABLE spm_limit_input (k INT) DUPLICATE KEY(k)
           DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    // Use identical rows so an unordered page has a deterministic result.
    sql "INSERT INTO spm_limit_input VALUES (1),(1),(1)"
    sql "SET enable_spm_rewrite=true"

    def capture = { String query, int limits ->
        def id = sql('CREATE SESSION BASELINE PLAN "' + query + ' LIMIT 2"')[0][0]
        String plan = sql("SHOW BASELINE PLANS WHERE id = ${id}")[0][4]
        assertTrue(plan.startsWith("/* SPM_FREEZE_V1 */"), plan)
        assertEquals(limits, plan.count("LIMIT "), plan)
        return id
    }
    def checkPage = { String query, id ->
        explain {
            sql query
            contains "SPM baseline hit: id=${id},"
        }
    }

    String left = "SELECT k FROM spm_limit_input WHERE k>0"
    String right = " UNION ALL SELECT k FROM spm_limit_input WHERE k>3"
    String plain = left + right
    def id = capture(plain, 1)
    checkPage(plain + " LIMIT 3", id)
    order_qt_larger_page plain + " LIMIT 3"
    checkPage(plain + " LIMIT 1 OFFSET 2", id)
    order_qt_later_page plain + " LIMIT 1 OFFSET 2"
    sql "DROP BASELINE PLAN ${id}"

    // The branch cap and the original outer cap have the same value but different scopes.
    String nested = "(" + left + " LIMIT 2)" + right
    id = capture(nested, 2)
    checkPage(nested + " LIMIT 3", id)
    order_qt_branch_cap nested + " LIMIT 3"
    checkPage(nested + " LIMIT 1 OFFSET 2", id)
    order_qt_branch_end nested + " LIMIT 1 OFFSET 2"
    explain {
        sql "(" + left + " LIMIT 1)" + right + " LIMIT 2"
        notContains "SPM baseline hit:"
    }

    String distinctJoin = "SELECT DISTINCT a.k FROM spm_limit_input a CROSS JOIN spm_limit_input b"
    id = capture(distinctJoin, 1)
    checkPage(distinctJoin + " LIMIT 3", id)
    order_qt_distinct_join distinctJoin + " LIMIT 3"

    String ordered = "SELECT a.k FROM spm_limit_input a CROSS JOIN spm_limit_input b ORDER BY a.k"
    id = capture(ordered, 1)
    checkPage(ordered + " LIMIT 3 OFFSET 6", id)
    qt_join_page ordered + " LIMIT 3 OFFSET 6"
}
