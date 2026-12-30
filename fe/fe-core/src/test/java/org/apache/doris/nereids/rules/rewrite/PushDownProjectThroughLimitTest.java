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

import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

class PushDownProjectThroughLimitTest implements MemoPatternMatchSupported {

    @Test
    void testPushdownProjectThroughLimit() {
        LogicalPlan project = new LogicalPlanBuilder(PlanConstructor.newLogicalOlapScan(0, "t1", 0))
                .limit(1, 1)
                .project(ImmutableList.of(0)) // id
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), project)
                .applyTopDown(new PushDownProjectThroughLimit())
                .matches(
                        logicalLimit(logicalProject())
                );
    }

    @Test
    void testRepairFilterThroughLimitProjectWithNonNullable() {
        LogicalOlapScan scan = PlanConstructor.newLogicalOlapScan(0, "t1", 0);
        Slot id = scan.getOutput().get(0);
        Alias nb = new Alias(new NonNullable(new Nullable(id)), "nb");
        LogicalProject<LogicalOlapScan> project = new LogicalProject<>(ImmutableList.of(nb), scan);
        LogicalLimit<LogicalProject<LogicalOlapScan>> limit =
                new LogicalLimit<>(1, 0, LimitPhase.ORIGIN, project);
        LogicalFilter<LogicalLimit<LogicalProject<LogicalOlapScan>>> filter =
                new LogicalFilter<>(ImmutableSet.of(new GreaterThan(nb.toSlot(), new IntegerLiteral(0))), limit);

        PlanChecker.from(MemoTestUtils.createConnectContext(), filter)
                .applyTopDown(new PushDownFilterThroughProject())
                .matches(
                        logicalProject(logicalFilter(logicalLimit(logicalOlapScan())))
                );
    }

    @Test
    void testNotPushFilterThroughProjectWithUnrelatedUserNonNullable() {
        LogicalOlapScan scan = PlanConstructor.newLogicalOlapScan(0, "t1", 0);
        Slot id = scan.getOutput().get(0);
        Alias k = new Alias(id, "k");
        Alias checked = new Alias(new NonNullable(new Nullable(id)), "checked");
        LogicalProject<LogicalOlapScan> project = new LogicalProject<>(ImmutableList.of(k, checked), scan);
        LogicalFilter<LogicalProject<LogicalOlapScan>> filter =
                new LogicalFilter<>(ImmutableSet.of(new GreaterThan(k.toSlot(), new IntegerLiteral(0))), project);

        PlanChecker.from(MemoTestUtils.createConnectContext(), filter)
                .applyTopDown(new PushDownFilterThroughProject())
                .matches(
                        logicalFilter(logicalProject(logicalOlapScan()))
                );
    }

    @Test
    void testPushFilterThroughProjectWithUnrelatedOptimizerNonNullable() {
        LogicalOlapScan scan = PlanConstructor.newLogicalOlapScan(0, "t1", 0);
        Slot id = scan.getOutput().get(0);
        Alias k = new Alias(id, "k");
        Alias checked = new Alias(NonNullable.fromOptimizer(new Nullable(id)), "checked");
        LogicalProject<LogicalOlapScan> project = new LogicalProject<>(ImmutableList.of(k, checked), scan);
        LogicalFilter<LogicalProject<LogicalOlapScan>> filter =
                new LogicalFilter<>(ImmutableSet.of(new GreaterThan(k.toSlot(), new IntegerLiteral(0))), project);

        PlanChecker.from(MemoTestUtils.createConnectContext(), filter)
                .applyTopDown(new PushDownFilterThroughProject())
                .matches(
                        logicalProject(logicalFilter(logicalOlapScan()))
                );
    }
}
