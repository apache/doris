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

suite("test_spm_hint_semantics", "p0") {
    sql "DROP TABLE IF EXISTS spm_hint_semantics_t"
    sql """CREATE TABLE spm_hint_semantics_t (k INT, a INT, b INT, ts BIGINT)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES("replication_num" = "1")"""
    sql "INSERT INTO spm_hint_semantics_t VALUES (1, 0, 1, 0), (2, 1, 0, 3600), (3, 0, 0, 7200)"

    def modeBefore = sql("SELECT @@sql_mode")[0][0].toString()
    def zoneBefore = sql("SELECT @@time_zone")[0][0].toString()
    sql "SET enable_spm_rewrite = true"
    sql "SET enable_spm_fallback = false"
    def createBaseline = { String bind, String plan ->
        sql('CREATE SESSION BASELINE PLAN "' + bind + '" WITH "' + plan + '"')[0][0]
    }
    def expectHit = { String query, id ->
        explain {
            sql query
            contains "SPM baseline hit: id=${id},"
        }
    }

    try {
        // ORDERED and distribution guide capture. The caller supplies statement settings.
        String join = "SELECT l.k,r.k FROM spm_hint_semantics_t l JOIN spm_hint_semantics_t r" +
                " ON l.a=r.k WHERE l.k>0 ORDER BY l.k,r.k"
        String ordered = join.replace("SELECT ", "SELECT /*+ ORDERED */ ")
        String broadcast = ordered.replace("JOIN ", "JOIN[BROADCAST] ")
        String shuffle = join.replace("JOIN ", "JOIN[SHUFFLE] ")
        String leading = join.replace("SELECT ", "SELECT /*+ LEADING(l r) */ ")
        String reversedLeading = leading.replace("l r", "r l")
        for (String bindJoin : [ordered, join, leading]) {
            def joinId = createBaseline(bindJoin, broadcast)
            try {
                String frozen = sql("SHOW BASELINE PLANS WHERE id = ${joinId}")[0][4].toString()
                assertTrue(frozen.startsWith("/* SPM_FREEZE_V1 */") && frozen.contains("JOIN[BROADCAST]"), frozen)
                for (String caller : [join, ordered, shuffle, broadcast, leading, reversedLeading]) {
                    String query = caller.replace("l.k>0", "l.k>1")
                    explain {
                        sql query
                        contains "SPM baseline hit: id=${joinId},"
                        contains "INNER JOIN(BROADCAST)"
                    }
                    def actual = sql(query)
                    sql "SET enable_spm_rewrite=false"
                    try {
                        assertEquals(sql(query), actual)
                    } finally {
                        sql "SET enable_spm_rewrite=true"
                    }
                }
                expectHit(ordered.replace("ORDERED", "ORDERED SET_VAR(query_timeout=100)"), joinId)
            } finally {
                sql "DROP BASELINE PLAN ${joinId}"
            }
        }

        sql "SET sql_mode = ''"
        String nested = "SELECT s.k, s.a || s.b AS c FROM" +
                " (SELECT /*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */ k, a, b" +
                " FROM spm_hint_semantics_t) s ORDER BY s.k"
        def nestedId = createBaseline(nested, nested)
        expectHit(nested, nestedId)
        order_qt_nested_or nested

        sql "SET sql_mode = 'PIPES_AS_CONCAT'"
        String reversed = "WITH s AS (SELECT /*+ SET_VAR(sql_mode='') */ k, a, b" +
                " FROM spm_hint_semantics_t) SELECT k, a || b AS c FROM s ORDER BY k"
        def reversedId = createBaseline(reversed, reversed)
        // A single uniform hint can be carried across the CTE boundary.
        expectHit(reversed, reversedId)
        order_qt_cte_concat reversed

        sql "SET sql_mode = ''"
        sql "SET time_zone = '+09:30'"
        String bind = "SELECT /*+ SET_VAR(time_zone='+00:00') */ k, from_unixtime(ts) AS dt" +
                " FROM spm_hint_semantics_t ORDER BY k"
        String plan = "SELECT /*+ SET_VAR(time_zone='+08:00') ORDERED */ k, from_unixtime(ts) AS dt" +
                " FROM spm_hint_semantics_t ORDER BY k"
        def rejectSettings = { String bindSql, String planSql ->
            test {
                sql('CREATE SESSION BASELINE PLAN "' + bindSql + '" WITH "' + planSql + '"')
                exception "WITH SET_VAR must repeat assignments"
            }
        }
        rejectSettings(bind, plan)
        assertEquals("+09:30", sql("SELECT @@time_zone")[0][0])
        def zoneId = createBaseline(bind, plan.replace("+08:00", "+00:00"))
        def checkCaller = { String caller, id ->
            expectHit(caller, id)
            def actual = sql(caller)
            sql "SET enable_spm_rewrite=false"
            try {
                assertEquals(sql(caller), actual)
            } finally {
                sql "SET enable_spm_rewrite=true"
            }
        }
        checkCaller(bind, zoneId)
        checkCaller(bind.replace("+00:00", "+01:00"), zoneId)
        checkCaller(bind.replace("/*+ SET_VAR(time_zone='+00:00') */ ", ""), zoneId)
        order_qt_caller_zone bind
        qt_zone_after_hint "SELECT @@time_zone"

        String orderedHints = "SELECT /*+ SET_VAR(time_zone='+08:00') */" +
                "       /*+ SET_VAR(time_zone='+00:00') */ k, from_unixtime(ts) AS dt" +
                " FROM spm_hint_semantics_t ORDER BY k"
        test {
            sql 'CREATE SESSION BASELINE PLAN "' + orderedHints + '" WITH "' + orderedHints + '"'
            exception "SET_VAR assignments cannot be unified"
        }
        explain {
            sql orderedHints
            notContains "SPM baseline hit:"
        }
        order_qt_hint_text_order orderedHints

        String conflictBind = "SELECT k, from_unixtime(ts) AS dt FROM spm_hint_semantics_t" +
                " WHERE k > 0 ORDER BY k"
        String conflictPlan = conflictBind.replace("SELECT ", "SELECT /*+ SET_VAR(time_zone='+08:00') */" +
                " /*+ SET_VAR(time_zone='+00:00') ORDERED */ ")
        rejectSettings(conflictBind, conflictPlan)
        rejectSettings(conflictBind, conflictBind.replace("SELECT ", "SELECT /*+ SET_VAR(query_timeout=100) */ "))

        // WITH can omit assignments. Query identity ignores SET_VAR, but the replacement must receive every key.
        String limited = "SELECT k FROM spm_hint_semantics_t WHERE a=0 ORDER BY k"
        String limitedBind = limited.replace("SELECT ",
                "SELECT /*+ SET_VAR(sql_select_limit=2,query_timeout=100) */ ")
        String limitedPlan = limited.replace("SELECT ", "SELECT /*+ SET_VAR(QUERY_TIMEOUT=100) ORDERED */ ")
        def limitId = createBaseline(limitedBind, limitedPlan)
        def prior = sql("SELECT @@sql_select_limit,@@query_timeout")
        for (String caller : [limited, limitedBind, limitedBind.replace("limit=2", "limit=1")
                .replace("timeout=100", "timeout=101")]) {
            checkCaller(caller, limitId)
            assertEquals(prior, sql("SELECT @@sql_select_limit,@@query_timeout"))
        }
        rejectSettings(limitedBind, limitedPlan.replace("100", "101"))
        rejectSettings(limitedBind, limitedPlan.replace("100", "100,enable_decimal256=true"))
        String nestedLimit = limited.replace("a=0", "k IN (SELECT k FROM spm_hint_semantics_t)")
        rejectSettings(nestedLimit, nestedLimit.replace("(SELECT k",
                "(SELECT /*+ SET_VAR(sql_select_limit=1) */ k"))

        // A changed array rebinds under the caller's zone. Force a separate raw
        // candidate with a constant CAST sort key to cover original-value checks.
        String arrayBind = "SELECT /*+ SET_VAR(time_zone='+00:00') */ from_unixtime(array_sum([1,2])) AS dt" +
                " FROM spm_hint_semantics_t WHERE k=1"
        def arrayId = createBaseline(arrayBind, arrayBind.replace("SET_VAR(", "ORDERED SET_VAR("))
        String frozenSql = sql("SHOW BASELINE PLANS WHERE id = ${arrayId}")[0][4].toString()
        assertTrue(frozenSql.contains("array_sum(_spm_const_var("))
        assertFalse(frozenSql.toLowerCase(Locale.ROOT).contains("set_var"), frozenSql)
        checkCaller(arrayBind.replace("+00:00", "+01:00").replace("[1,2]", "[2,3]"), arrayId)
        String constantSort = arrayBind + " ORDER BY CAST(1 AS INT)"
        String manualSort = constantSort.replace("SET_VAR(", "ORDERED SET_VAR(")
        test {
            sql 'CREATE SESSION BASELINE PLAN "' + constantSort + '" WITH "' + manualSort + '"'
            exception "unsupported expression shape"
        }
        assertFalse(sql("EXPLAIN ${constantSort}").toString().contains("SPM baseline hit:"))

        // Reject the plan-only zone before checking the explicit index on an eligible plan.
        String indexBind = "SELECT k, from_unixtime(ts) AS dt FROM spm_hint_semantics_t" +
                " INDEX spm_hint_semantics_t ORDER BY k"
        String indexPlan = "SELECT /*+ SET_VAR(time_zone='+08:00') ORDERED */ k, from_unixtime(ts) AS dt" +
                " FROM spm_hint_semantics_t INDEX spm_hint_semantics_t ORDER BY k"
        rejectSettings(indexBind, indexPlan)
        def indexId = createBaseline(indexBind, indexPlan.replace("SET_VAR(time_zone='+08:00') ", ""))
        expectHit(indexBind, indexId)
        order_qt_plan_only_zone_removed indexBind
        qt_zone_after_fallback "SELECT @@time_zone"

        // ORDERED can differ between the two statements. The explicit output alias must match.
        String labelBind = "SELECT k AS x FROM spm_hint_semantics_t INDEX spm_hint_semantics_t"
        String labelPlan = "SELECT /*+ ORDERED */ k AS x FROM spm_hint_semantics_t INDEX spm_hint_semantics_t"
        test {
            sql('CREATE SESSION BASELINE PLAN "' + labelBind + '" WITH "' + labelPlan.replace("AS x", "AS y") + '"')
            exception "explicit aliases must match"
        }
        long labelId = sql('CREATE GLOBAL BASELINE PLAN "' + labelBind + '" WITH "' + labelPlan + '"')[0][0] as Long
        try {
            qt_plan_only_hint_raw "SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id = ${labelId}"
            expectHit(labelBind, labelId)
            order_qt_plan_only_hint_rows labelBind
            def (rows, metadata) = JdbcUtils.executeToList(context.getConnection(), labelBind)
            qt_plan_only_hint_label "SELECT '${metadata.getColumnLabel(1)}'"
        } finally {
            sql "DROP BASELINE PLAN ${labelId}"
        }

        // Each quoted name includes the exact delimiter used to render lambda arguments.
        // The first lambda reads the third array, the second one reads the second array.
        String third = 'array_map((a,b,x,`c, d`)->x,array(1),array(2),array(3),array(4))'
        String other = 'array_map((`a, b`,x,c,d)->x,array(1),array(2),array(3),array(4))'
        String projection = "SELECT ${third} AS x FROM spm_hint_semantics_t"
        test {
            sql('CREATE SESSION BASELINE PLAN "' + projection + '" WITH "' + projection.replace(third, other) + '"')
            exception "output column 1 reads"
        }
        String filter = "SELECT k FROM spm_hint_semantics_t WHERE element_at(${third},1)>2"
        test {
            sql('CREATE SESSION BASELINE PLAN "' + filter + '" WITH "' + filter.replace(third, other) + '"')
            exception "drops row filter"
        }
        def sameLambda = createBaseline(projection, projection.replace("SELECT ", "SELECT /*+ ORDERED */ "))
        expectHit(projection, sameLambda)

        String lambdaBind = "SELECT ${third} AS x, ${other} AS y FROM spm_hint_semantics_t" +
                " INDEX spm_hint_semantics_t HAVING element_at(x,1)>2"
        String lambdaPlan = "SELECT /*+ ORDERED */ ${third} AS y, ${other} AS x FROM spm_hint_semantics_t" +
                " INDEX spm_hint_semantics_t HAVING element_at(x,1)>2"
        test {
            sql('CREATE SESSION BASELINE PLAN "' + lambdaBind + '" WITH "' + lambdaPlan + '"')
            exception "explicit aliases must match"
        }
        order_qt_lambda_consumer_rows lambdaBind

        // Plan hints can inline both deterministic consumers. A caller can still
        // switch materialization or omit the hint without changing these results.
        String shared = "WITH x AS (SELECT k FROM spm_hint_semantics_t WHERE k>0)" +
                " SELECT a.k FROM x a JOIN x b ON a.k=b.k ORDER BY a.k"
        def cteBefore = sql("SELECT @@enable_cte_materialize")[0][0]
        String bindCte = shared.replace("SELECT a.k",
                "SELECT /*+ SET_VAR(enable_cte_materialize=false) */ a.k")
        def cteId = createBaseline(bindCte, bindCte.replace("k>0", "k > 0"))
        String frozen = sql("SHOW BASELINE PLANS WHERE id = ${cteId}")[0][4]
        assertTrue(frozen.startsWith("/* SPM_FREEZE_V1 */") && !frozen.contains("WITH __spm_cte_"))
        String inlineCte = bindCte.replace("k>0", "k>1")
        String materializedCte = inlineCte.replace("materialize=false", "materialize=true")
        String plainCte = shared.replace("k>0", "k>1")
        expectHit(inlineCte, cteId)
        expectHit(materializedCte, cteId)
        expectHit(plainCte, cteId)
        qt_shared_cte_false inlineCte
        qt_shared_cte_true materializedCte
        qt_shared_cte_plain plainCte
        assertEquals(cteBefore, sql("SELECT @@enable_cte_materialize")[0][0])

        // The same key is absent from the match digest but still checked for conflicting writes.
        String conflictingCte = inlineCte.replace("SELECT k",
                "SELECT /*+ SET_VAR(enable_cte_materialize=true) */ k")
        explain {
            sql conflictingCte
            notContains "SPM baseline hit:"
        }

        String plainTopN = "SELECT k, ts FROM spm_hint_semantics_t WHERE k>0 ORDER BY k LIMIT 2"
        def topNId = sql('CREATE SESSION BASELINE PLAN "' + plainTopN + '"')[0][0]
        String hintedTopN = plainTopN.replace("SELECT k",
                "SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=1) */ k").replace("k>0", "k>1")
        expectHit(hintedTopN, topNId)
        qt_added_topn_hint hintedTopN

        // Capture must still bind, optimize and freeze with an excluded rule or an incomplete list.
        String rules = "ELIMINATE_GROUP_BY_KEY_BY_UNIFORM"
        String minimal = "SELECT /*+ SET_VAR(enable_nereids_rules='${rules}') */ 1 AS v"
        def minimalId = sql('CREATE SESSION BASELINE PLAN "' + minimal + '"')[0][0]
        String frozenScalar = sql("SHOW BASELINE PLANS WHERE id = ${minimalId}")[0][4].toString()
        assertTrue(frozenScalar.startsWith("/* SPM_FREEZE_V1 */") && frozenScalar.contains("_spm_const_var(1)"))
        String minimalVariant = minimal.replace("1 AS v", "2 AS v")
        expectHit(minimalVariant, minimalId)
        expectHit(minimalVariant.replace(rules, "BINDING_RESULT_SINK"), minimalId)
        expectHit("SELECT 2 AS v", minimalId)
        qt_minimal_rules minimalVariant

        String rulesBefore = sql("SELECT @@enable_nereids_rules")[0][0].toString()
        try {
            sql "SET enable_nereids_rules = 'BINDING_RESULT_SINK'"
            String byKey = "SELECT k FROM spm_hint_semantics_t WHERE k>1 ORDER BY k"
            def byKeyId = sql('CREATE SESSION BASELINE PLAN "' + byKey + '"')[0][0]
            assertTrue(sql("SHOW BASELINE PLANS WHERE id = ${byKeyId}")[0][4].toString()
                    .startsWith("/* SPM_FREEZE_V1 */"))
            String variant = byKey.replace("k>1", "k>2")
            expectHit(variant, byKeyId)
            sql "SET enable_nereids_rules = ''"
            expectHit(variant, byKeyId)
            checkCaller(variant, byKeyId)
        } finally {
            sql "SET enable_nereids_rules = '${rulesBefore}'"
        }

        String nestedPlan = "WITH d AS (SELECT /*+ SET_VAR(enable_nereids_rules='', " +
                "topn_lazy_materialization_threshold=1, inline_cte_referenced_threshold=7, " +
                "cte_inline_mode=0, time_zone='+00:00') */ k, ts FROM spm_hint_semantics_t WHERE k>0)" +
                " SELECT k, from_unixtime(ts) AS dt FROM d ORDER BY k LIMIT 2"
        def nestedPlanId = sql('CREATE SESSION BASELINE PLAN "' + nestedPlan + '"')[0][0]
        assertTrue(sql("SHOW BASELINE PLANS WHERE id = ${nestedPlanId}")[0][4]
                .toString().startsWith("/* SPM_FREEZE_V1 */"))
        String nestedVariant = nestedPlan.replace("k>0", "k>1")
        expectHit(nestedVariant, nestedPlanId)
        String changedNested = nestedVariant.replace("threshold=7", "threshold=0")
                .replace("cte_inline_mode=0", "cte_inline_mode=1")
                .replace("topn_lazy_materialization_threshold=1, ", "")
        expectHit(changedNested, nestedPlanId)
        expectHit(changedNested.replace("+00:00", "+01:00"), nestedPlanId)
        checkCaller(changedNested.replace("time_zone=", "query_timeout=100, time_zone="), nestedPlanId)
        qt_nested_protected changedNested
        qt_after_protected "SELECT @@time_zone"
    } finally {
        sql "SET sql_mode = '${modeBefore}'"
        sql "SET time_zone = '${zoneBefore}'"
    }
}
