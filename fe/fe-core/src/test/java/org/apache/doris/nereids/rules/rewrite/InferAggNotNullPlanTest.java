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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * The whole rewrite of an aggregate with no GROUP BY over a CASE, with INFER_AGG_NOT_NULL enabled. The CASE becomes
 * a filter under the aggregate, and the not-nulls that InferFilterNotNull infers from that filter's condition are
 * what turn an outer join below into an inner join, or contradict an IS NULL of the WHERE clause. The not-null that
 * InferAggNotNull generates for the aggregate's argument must not keep InferFilterNotNull from inferring them.
 */
class InferAggNotNullPlanTest extends TestWithFeService {
    // The outer join's nullable side t3 is read by nothing but the condition of the CASE.
    private static final String OUTER_THEN_INNER_JOIN = " from t2 left join t3 on t2.k = t3.k join t1 on t1.k = t2.k";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        useDatabase("test");
        // The tables are empty, and PRUNE_EMPTY_PARTITION would turn every scan into an empty relation, leaving no
        // join to look at and folding every statement here whatever the other rules do.
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        createTable("create table t1 (k int, x int, y int, z int)"
                + " distributed by hash(k) buckets 1 properties('replication_num' = '1');");
        createTable("create table t2 (k int, a int)"
                + " distributed by hash(k) buckets 1 properties('replication_num' = '1');");
        createTable("create table t3 (k int, y int)"
                + " distributed by hash(k) buckets 1 properties('replication_num' = '1');");
    }

    @Test
    void testOuterJoinWithoutRejectingConditionStays() {
        // Nothing rejects the rows of t2 with no match in t3, so the outer join stays: the count can see one.
        Plan plan = rewrite("select sum(t1.z)" + OUTER_THEN_INNER_JOIN);
        Assertions.assertEquals(1, countOuterJoins(plan), plan.treeString());
    }

    @Test
    void testCaseConditionTurnsOuterJoinIntoInnerJoin() {
        // t1.x + t3.y > 0 rejects the rows of t2 with no match in t3.
        Plan plan = rewrite("select sum(case when t1.x + t3.y > 0 then t1.z end)" + OUTER_THEN_INNER_JOIN);
        Assertions.assertEquals(0, countOuterJoins(plan), plan.treeString());
    }

    @Test
    void testCaseConditionTurnsBothOuterJoinsOfAChainIntoInnerJoins() {
        // Both join keys read t1, so only the condition rejects the rows of t1 with no match in t2 or in t3.
        Plan plan = rewrite("select sum(case when t2.a + t3.y > 0 then t1.z end)"
                + " from t1 left join t2 on t1.k = t2.k left join t3 on t1.k = t3.k");
        Assertions.assertEquals(0, countOuterJoins(plan), plan.treeString());
    }

    @Test
    void testCaseConditionContradictingWhereClauseFoldsToEmptyRelation() {
        // x + y > 0 needs x to be not null, and the WHERE clause keeps only the rows where x is null.
        Plan plan = rewrite("select sum(case when x + y > 0 then z end) from t1 where x is null");
        Assertions.assertTrue(plan.anyMatch(node -> node instanceof LogicalEmptyRelation), plan.treeString());
        Assertions.assertFalse(plan.anyMatch(node -> node instanceof LogicalOlapScan), plan.treeString());
    }

    @Test
    void testOuterConditionOfNestedCaseTurnsOuterJoinIntoInnerJoin() {
        // Only the outer condition reads t3: t1.x + t3.y > 0 rejects the rows of t2 with no match in t3.
        Plan plan = rewrite("select sum(case when t1.x + t3.y > 0 then case when t1.x > 0 then t1.z end end)"
                + OUTER_THEN_INNER_JOIN);
        Assertions.assertEquals(0, countOuterJoins(plan), plan.treeString());
    }

    @Test
    void testOuterConditionOfNestedCaseContradictingWhereClauseFoldsToEmptyRelation() {
        // The outer condition x + y > 0 needs x to be not null; the inner one reads only z.
        Plan plan = rewrite("select sum(case when x + y > 0 then case when z > 0 then z end end)"
                + " from t1 where x is null");
        Assertions.assertTrue(plan.anyMatch(node -> node instanceof LogicalEmptyRelation), plan.treeString());
        Assertions.assertFalse(plan.anyMatch(node -> node instanceof LogicalOlapScan), plan.treeString());
    }

    private Plan rewrite(String sql) {
        return PlanChecker.from(connectContext).analyze(sql).rewrite().getCascadesContext().getRewritePlan();
    }

    private static int countOuterJoins(Plan plan) {
        int count = plan instanceof LogicalJoin && ((LogicalJoin<?, ?>) plan).getJoinType().isOuterJoin() ? 1 : 0;
        for (Plan child : plan.children()) {
            count += countOuterJoins(child);
        }
        return count;
    }
}
