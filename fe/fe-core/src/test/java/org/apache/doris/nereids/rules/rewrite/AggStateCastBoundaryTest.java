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

import org.apache.doris.common.Config;
import org.apache.doris.nereids.rules.expression.ExpressionNormalizationAndOptimization;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.UnionCombinator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Nullable;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.MoreFieldsThread;
import org.apache.doris.nereids.util.PlanChecker;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class AggStateCastBoundaryTest {
    @Test
    void testCachedAggregateSignatureKeepsItsCodec() {
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            for (boolean useUnion : new boolean[] {false, true}) {
                // One value is enough. Read the return type before the rewrite to
                // cache version 21, as the normal Rewriter does after analysis.
                Expression value = new Nullable(new IntegerLiteral(2));
                Alias state = new Alias(new StateCombinator(ImmutableList.of(value), new Avg(value)), "s");
                LogicalOneRowRelation row = new LogicalOneRowRelation(
                        StatementScopeIdGenerator.newRelationId(), ImmutableList.of(state));
                Alias result = new Alias(useUnion
                        ? new UnionCombinator(ImmutableList.of(state.toSlot()), new Avg(value))
                        : new AnyValue(state.toSlot()).withAlwaysNullable(true), "a");
                AggStateType sourceType = (AggStateType) result.getDataType();
                AggStateType targetType = sourceType.withBeExecVersion(19);
                LogicalAggregate<?> aggregate = new LogicalAggregate<>(
                        ImmutableList.of(), ImmutableList.of(result), row);
                LogicalProject<?> project = new LogicalProject<>(ImmutableList.of(
                        result.toSlot(), new Alias(new Cast(result.toSlot(), targetType), "converted")), aggregate);
                LogicalProject<?> rewritten = MoreFieldsThread.keepFunctionSignature(true,
                        () -> (LogicalProject<?>) PlanChecker.from(MemoTestUtils.createConnectContext(), project)
                                .applyTopDown(ExpressionNormalizationAndOptimization.FULL_RULE_INSTANCE).getPlan());
                // Conversion belongs to the output expression. No aggregate is
                // rebuilt with new children and an old cached return signature.
                Assertions.assertEquals(aggregate, rewritten.child());
                Cast cast = (Cast) rewritten.getProjects().get(1).child(0);
                Assertions.assertEquals(sourceType, cast.child().getDataType());
                Assertions.assertEquals(targetType, cast.getDataType());
                Assertions.assertEquals(result.toSlot(), rewritten.getProjects().get(0));
                Assertions.assertEquals(result.nullable(), cast.nullable());
            }
        } finally {
            Config.be_exec_version = version;
        }
    }
}
