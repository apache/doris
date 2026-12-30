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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Round-78 review fixes on the capture side.
 *
 * <ul>
 *   <li>#1 GREATEST and LEAST keep bare NULL arguments fixed.</li>
 *   <li>#2 The same rule applies to nested conditional results.</li>
 *   <li>#3 the qualifier discovery feeding the output-label alignment is block-scoped: an aliased
 *       relation of a NESTED block is not visible to the outer one, so an outer struct field path
 *       is no longer misclassified as relation-qualified.</li>
 * </ul>
 */
public class SPMRound78PlannerTest {

    // ==================== #1: GREATEST / LEAST producers =============================

    @Test
    public void testAllNullGreatestOperandIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR greatest(NULL, NULL)");
    }

    @Test
    public void testAllNullLeastOperandIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR least(NULL, NULL)");
    }

    // ==================== #2: nested conditional producers ===========================

    @Test
    public void testConditionalNestedInAnotherConditionalIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR (CASE WHEN k = 0 THEN ifnull(NULL, NULL) ELSE NULL END)");
    }

    @Test
    public void testGreatestNullArgumentIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k FROM t WHERE k > 0 OR greatest(k, NULL) = 1");
    }

    // ==================== #3: block-scoped qualifier discovery =======================

    /**
     * `SELECT s.a, k + 1 AS z FROM t WHERE k IN (SELECT k FROM u s)`: the INNER alias `s` is not
     * visible to the outer block, so the outer `s.a` is a STRUCT field path - the correctly frozen
     * header must survive an identical replay.
     */
    @Test
    public void testInnerBlockAliasDoesNotQualifyAnOuterFieldPath() {
        String sql = "SELECT s.a, k + 1 AS z FROM t WHERE k IN (SELECT k FROM u s)";
        LogicalPlan user = parse(sql);
        LogicalPlan frozenReplay = parse(sql);

        LogicalPlan aligned = SPMPlanTreeSupport.alignRootOutputLabels(frozenReplay, user);
        List<String> items = outputItemsOf(aligned);
        Assertions.assertTrue(items.get(0).startsWith("s.a"),
                "the outer s.a is a field path, not relation-qualified: " + items);
        Assertions.assertFalse(items.get(0).endsWith("AS a"),
                "the alignment must not rename s.a to a: " + items);
    }

    // ==================== helpers ====================

    private static LogicalPlan parse(String sql) {
        Plan parsed = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(parsed instanceof LogicalPlan, "not a plan: " + sql);
        return (LogicalPlan) parsed;
    }

    private static List<String> outputItemsOf(LogicalPlan plan) {
        final List<String> items = new ArrayList<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, node -> {
            if (items.isEmpty() && node instanceof LogicalProject) {
                for (NamedExpression item : ((LogicalProject<?>) node).getProjects()) {
                    items.add(item.toSql());
                }
            }
        });
        return items;
    }
}
