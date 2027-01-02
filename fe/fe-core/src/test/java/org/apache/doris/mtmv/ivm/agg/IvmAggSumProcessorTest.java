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

package org.apache.doris.mtmv.ivm.agg;

import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.Subtract;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.TinyIntType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class IvmAggSumProcessorTest extends IvmAggProcessorTestBase {
    @Test
    void testSumKeepsHiddenCountState() {
        IvmAggSumProcessor processor = new IvmAggSumProcessor();
        Assertions.assertTrue(processor.supportsOriginalFunction(new Sum(value)));
        Assertions.assertEquals(IvmAggFunctionKind.SUM, processor.handledFunctionKind());
        Assertions.assertEquals(ImmutableList.of(IvmAggStateKey.COUNT),
                processor.hiddenStateKeys(new Sum(value), IvmUtil.DEFAULT_MINMAX_TOP_K));

        IvmAggTarget target = target(0, IvmAggFunctionKind.SUM, "sum_v", BigIntType.INSTANCE,
                ImmutableMap.of(IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)), valueArg());
        List<NamedExpression> outputs = deltaOutputs(processor, target);
        assertTwoSumDeltaOutputs(outputs);

        Map<String, Expression> finalByName = apply(processor, target,
                ImmutableList.of(slot("sum_v", BigIntType.INSTANCE), slot("__ivm_count", BigIntType.INSTANCE)),
                mappedDeltaSlots(processor, target, outputs), slot("delta_group_count", BigIntType.INSTANCE));
        Assertions.assertTrue(finalByName.get("sum_v").anyMatch(node -> node instanceof If));
        Assertions.assertTrue(finalByName.get("__ivm_count").anyMatch(node -> node instanceof AssertTrue));
    }

    @Test
    void testNarrowIntegerDeleteDeltaNegatesInAccumulatorType() {
        // SUM(TINYINT/SMALLINT/INT) accumulates in BIGINT (see Sum#SIGNATURES). The delete-side
        // negation must therefore run in BIGINT, otherwise 0 - INT_MIN wraps back to INT_MIN.
        for (DataType narrow : ImmutableList.of(
                TinyIntType.INSTANCE, SmallIntType.INSTANCE, IntegerType.INSTANCE)) {
            Slot arg = new SlotReference("v_" + narrow.simpleString(), narrow, true);
            Expression signedDelta = IvmAggExpressionBuilder.INSTANCE.signedDeltaValue(arg, dmlFactor);
            Assertions.assertEquals(BigIntType.INSTANCE, signedDelta.getDataType(), narrow.toString());
            Assertions.assertTrue(signedDelta instanceof If, narrow.toString());
            If ifExpr = (If) signedDelta;
            // Insert side keeps the value; it must be widened too so both branches agree.
            Assertions.assertEquals(BigIntType.INSTANCE, ifExpr.getTrueValue().getDataType(), narrow.toString());
            Assertions.assertTrue(ifExpr.getFalseValue() instanceof Subtract, narrow.toString());
            Subtract negated = (Subtract) ifExpr.getFalseValue();
            Assertions.assertEquals(BigIntType.INSTANCE, negated.getDataType(), narrow.toString());
            Assertions.assertEquals(BigIntType.INSTANCE, negated.right().getDataType(), narrow.toString());
        }
    }

    @Test
    void testBigIntDeleteDeltaKeepsItsOwnWideType() {
        // BIGINT has no wider integer accumulator, so it stays BIGINT (INT_MIN-style overflow for
        // BIGINT_MIN is inherent to the accumulator width and matches SUM(BIGINT) itself).
        Slot bigValue = new SlotReference("big_v", BigIntType.INSTANCE, true);
        Expression signedDelta = IvmAggExpressionBuilder.INSTANCE.signedDeltaValue(bigValue, dmlFactor);
        Assertions.assertEquals(BigIntType.INSTANCE, signedDelta.getDataType());
        Assertions.assertTrue(signedDelta instanceof If);
        If ifExpr = (If) signedDelta;
        Assertions.assertTrue(ifExpr.getFalseValue() instanceof Subtract);
        Subtract negated = (Subtract) ifExpr.getFalseValue();
        Assertions.assertEquals(BigIntType.INSTANCE, negated.right().getDataType());
    }
}
