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

package org.apache.doris.nereids.trees.expressions.functions.combinator;

import org.apache.doris.nereids.rules.analysis.AdjustAggregateNullableForEmptySet;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.util.MemoTestUtils;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MergeCombinatorTest {
    @BeforeEach
    void setUp() {
        MemoTestUtils.createConnectContext();
    }

    @Test
    void testEmptySetNullability() {
        SlotReference value = new SlotReference("v", BigIntType.INSTANCE, false);
        Sum sum = new Sum(value);
        StateCombinator state = StateCombinator.create(sum);
        MergeCombinator merge = new MergeCombinator(ImmutableList.of(state), sum);
        Alias grouped = new Alias(merge, "s");
        Alias scalar = (Alias) AdjustAggregateNullableForEmptySet.replaceExpression(grouped, true);
        Assertions.assertTrue(scalar.nullable());
        Assertions.assertFalse(grouped.nullable());
        Assertions.assertNotEquals(grouped.child(), scalar.child());
        Assertions.assertEquals(state.getDataType(), scalar.child().child(0).getDataType());
        Alias restored = (Alias) AdjustAggregateNullableForEmptySet.replaceExpression(scalar, false);
        Assertions.assertFalse(restored.nullable());
        Assertions.assertEquals(grouped.child(), restored.child());
        Assertions.assertTrue(AdjustAggregateNullableForEmptySet.replaceExpression(
                mergeSlot(new Sum(value.withNullable(true))), false).nullable());
        Assertions.assertFalse(AdjustAggregateNullableForEmptySet.replaceExpression(
                mergeSlot(new Count(value)), true).nullable());
        Assertions.assertFalse(AdjustAggregateNullableForEmptySet.replaceExpression(
                mergeSlot(new Sum0(value)), true).nullable());
    }

    @Test
    void testPhysicalPhaseAdjustsMergeOfStoredState() {
        MergeCombinator merge = mergeSlot(new Sum(new SlotReference("v", BigIntType.INSTANCE, false)));
        SlotReference state = (SlotReference) merge.child(0);
        LogicalEmptyRelation input = new LogicalEmptyRelation(new RelationId(1), ImmutableList.of(state));
        PhysicalEmptyRelation child = new PhysicalEmptyRelation(input.getRelationId(), input.getProjects(),
                input.getLogicalProperties());
        AggregateParam param = AggregateParam.GLOBAL_RESULT;
        Alias output = new Alias(merge, "s");
        LogicalAggregate<?> logical = new LogicalAggregate<>(ImmutableList.of(), ImmutableList.of(output), input);
        Alias result = new Alias(output.getExprId(), new AggregateExpression(merge, param), "s");
        PhysicalHashAggregate<?> scalar = new PhysicalHashAggregate<>(ImmutableList.of(),
                ImmutableList.of(result), param, false, logical.getLogicalProperties(), false, child);
        AggregateExpression adjusted = (AggregateExpression) scalar.getOutputExpressions().get(0).child(0);
        Assertions.assertTrue(adjusted.nullable());
        Assertions.assertSame(adjusted.getFunction(), adjusted.child());
        Assertions.assertSame(state, adjusted.getFunction().child(0));
    }

    private static MergeCombinator mergeSlot(AggregateFunction nested) {
        SlotReference state = new SlotReference("state", StateCombinator.create(nested).getDataType(), false);
        return new MergeCombinator(ImmutableList.of(state), nested);
    }
}
