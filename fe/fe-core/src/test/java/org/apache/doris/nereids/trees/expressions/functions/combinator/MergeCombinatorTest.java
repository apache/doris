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

import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.rules.analysis.AdjustAggregateNullableForEmptySet;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.GroupConcat;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class MergeCombinatorTest {
    @Test
    void testEmptyGroupAndNullableStateWithoutPresenceFlag() {
        Sum sum = new Sum(new SlotReference("v", IntegerType.INSTANCE, false));
        AggStateType type = new AggStateType("sum", true, ImmutableList.of(Type.INT),
                ImmutableList.of(false), Type.BIGINT, false);
        SlotReference state = new SlotReference("s", DataType.fromCatalogType(type), false);
        MergeCombinator grouped = new MergeCombinator(ImmutableList.of(state), sum);
        MergeCombinator global = (MergeCombinator) AdjustAggregateNullableForEmptySet
                .replaceExpression(grouped, true);
        Assertions.assertFalse(grouped.nullable());
        Assertions.assertTrue(grouped.withChildren(ImmutableList.of(state.withNullable(true))).nullable());
        Assertions.assertTrue(global.nullable());
        Assertions.assertEquals(BigIntType.INSTANCE, global.getDataType());
        Assertions.assertTrue(global.withChildren(global.children()).nullable());
        Assertions.assertEquals(grouped, AdjustAggregateNullableForEmptySet.replaceExpression(global, false));
    }

    @Test
    void testGroupedCombinePreservesNullabilityOnBothRepeatBranches() {
        SlotReference value = new SlotReference("v", IntegerType.INSTANCE, false);
        SlotReference text = new SlotReference("t", StringType.INSTANCE, false);
        for (AggregateFunction nested : ImmutableList.of(new Sum(value), new Avg(value), new Min(value),
                new Max(value), new AnyValue(value), new GroupConcat(text))) {
            CombineCombinator combine = new CombineCombinator(nested.children(), nested);
            SlotReference state = new SlotReference("s", combine.getDataType(), combine.nullable());
            MergeCombinator merge = new MergeCombinator(ImmutableList.of(state), nested);
            FinalizeCombinator finalize = new FinalizeCombinator(ImmutableList.of(state), nested);
            Assertions.assertFalse(state.nullable(), nested.getName());
            Assertions.assertFalse(merge.nullable(), nested.getName());
            Assertions.assertFalse(finalize.nullable(), nested.getName());
            Assertions.assertTrue(merge.withAlwaysNullable(true).nullable(), nested.getName());
            Assertions.assertTrue(merge.withChildren(ImmutableList.of(state.withNullable(true))).nullable());
            Assertions.assertTrue(finalize.withChildren(ImmutableList.of(state.withNullable(true))).nullable());
        }
    }

    @Test
    void testNullablePayload() {
        Sum sum = new Sum(new SlotReference("v", IntegerType.INSTANCE, true));
        StateCombinator state = StateCombinator.create(sum);
        Assertions.assertFalse(state.nullable());
        Assertions.assertTrue(new MergeCombinator(ImmutableList.of(state), sum).nullable());
    }

    @Test
    void testEmptyMergeKeepsZeroForCountAndSum0() {
        SlotReference value = new SlotReference("v", IntegerType.INSTANCE, true);
        for (AggregateFunction nested : ImmutableList.of(new Count(value), new Sum0(value))) {
            SlotReference state = new SlotReference("s", StateCombinator.create(nested).getDataType(), true);
            MergeCombinator merge = new MergeCombinator(ImmutableList.of(state), nested);
            Assertions.assertFalse(merge.nullable());
            Assertions.assertFalse(AdjustAggregateNullableForEmptySet.replaceExpression(merge, true).nullable());
        }
    }
}
