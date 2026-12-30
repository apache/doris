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
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.types.IntegerType;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class UnionCombinatorTest {
    @Test
    void testEmptyGlobalUnionPreservesStateType() {
        Sum sum = new Sum(new SlotReference("v", IntegerType.INSTANCE, false));
        StateCombinator state = StateCombinator.create(sum);
        UnionCombinator grouped = new UnionCombinator(ImmutableList.of(state), sum);
        UnionCombinator global = (UnionCombinator) AdjustAggregateNullableForEmptySet
                .replaceExpression(grouped, true);
        Assertions.assertFalse(grouped.nullable());
        Assertions.assertTrue(global.nullable());
        Assertions.assertNotEquals(grouped, global);
        Assertions.assertEquals(state.getDataType(), global.getDataType());
        Assertions.assertTrue(global.withChildren(global.children()).nullable());
        Assertions.assertEquals(grouped, AdjustAggregateNullableForEmptySet.replaceExpression(global, false));
    }

    @Test
    void testNullableStateAndNullablePayload() {
        Sum sum = new Sum(new SlotReference("v", IntegerType.INSTANCE, false));
        SlotReference state = new SlotReference("s", StateCombinator.create(sum).getDataType(), true);
        UnionCombinator union = new UnionCombinator(ImmutableList.of(state), sum);
        Assertions.assertTrue(union.nullable());
        Assertions.assertFalse(union.withChildren(ImmutableList.of(state.withNullable(false))).nullable());

        Sum nullableSum = new Sum(new SlotReference("n", IntegerType.INSTANCE, true));
        StateCombinator nullablePayload = StateCombinator.create(nullableSum);
        Assertions.assertTrue(nullablePayload.nullable());
        Assertions.assertTrue(new UnionCombinator(ImmutableList.of(nullablePayload), nullableSum).nullable());
    }

    @Test
    void testCountUnionKeepsZeroState() {
        Count count = new Count(new SlotReference("n", IntegerType.INSTANCE, true));
        StateCombinator producer = StateCombinator.create(count);
        Assertions.assertFalse(producer.nullable());
        SlotReference state = new SlotReference("s", producer.getDataType(), true);
        UnionCombinator union = new UnionCombinator(ImmutableList.of(state), count);
        Assertions.assertFalse(union.nullable());
        Assertions.assertFalse(AdjustAggregateNullableForEmptySet.replaceExpression(union, true).nullable());
    }
}
