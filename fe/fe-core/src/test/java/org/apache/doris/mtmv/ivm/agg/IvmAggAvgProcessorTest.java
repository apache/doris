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
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Mod;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Truncate;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

class IvmAggAvgProcessorTest extends IvmAggProcessorTestBase {
    @Test
    void testAvgKeepsHiddenSumAndCountState() {
        IvmAggAvgProcessor processor = new IvmAggAvgProcessor();
        Assertions.assertTrue(processor.supportsOriginalFunction(new Avg(value)));
        Assertions.assertEquals(IvmAggFunctionKind.AVG, processor.handledFunctionKind());
        Assertions.assertEquals(ImmutableList.of(IvmAggStateKey.SUM, IvmAggStateKey.COUNT),
                processor.hiddenStateKeys(new Avg(value), IvmUtil.DEFAULT_MINMAX_TOP_K));

        IvmAggTarget target = target(1, IvmAggFunctionKind.AVG, "avg_v", DoubleType.INSTANCE,
                ImmutableMap.of(
                        IvmAggStateKey.SUM, slot("__ivm_sum", BigIntType.INSTANCE),
                        IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                valueArg());
        List<NamedExpression> outputs = deltaOutputs(processor, target);
        assertTwoSumDeltaOutputs(outputs);

        Map<String, Expression> finalByName = apply(processor, target,
                ImmutableList.of(
                        slot("avg_v", DoubleType.INSTANCE),
                        slot("__ivm_sum", BigIntType.INSTANCE),
                        slot("__ivm_count", BigIntType.INSTANCE)),
                mappedDeltaSlots(processor, target, outputs), slot("delta_group_count", BigIntType.INSTANCE));
        Assertions.assertTrue(finalByName.get("avg_v").anyMatch(node -> node instanceof If));
        Assertions.assertTrue(finalByName.get("__ivm_sum") instanceof Add);
        Assertions.assertTrue(finalByName.get("__ivm_count").anyMatch(node -> node instanceof AssertTrue));
    }

    @Test
    void testAvgGuardsCoercedDivisorInsideDivideForDecimal() {
        IvmAggAvgProcessor processor = new IvmAggAvgProcessor();
        DecimalV3Type visibleType = DecimalV3Type.createDecimalV3Type(18, 4);
        DecimalV3Type sumType = DecimalV3Type.createDecimalV3Type(28, 4);
        IvmAggTarget target = target(1, IvmAggFunctionKind.AVG, "avg_v", visibleType,
                ImmutableMap.of(
                        IvmAggStateKey.SUM, slot("__ivm_sum", sumType),
                        IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                ImmutableList.of(slot("v", visibleType)));

        Map<String, Expression> finalByName = apply(processor, target,
                ImmutableList.of(
                        slot("avg_v", visibleType),
                        slot("__ivm_sum", sumType),
                        slot("__ivm_count", BigIntType.INSTANCE)),
                mappedDeltaSlots(processor, target, deltaOutputs(processor, target)),
                slot("delta_group_count", BigIntType.INSTANCE));

        Expression avgValue = finalByName.get("avg_v");
        List<Divide> divides = avgValue.collectToList(node -> node instanceof Divide);
        List<Truncate> truncates = avgValue.collectToList(node -> node instanceof Truncate);
        Assertions.assertFalse(avgValue instanceof If);
        Assertions.assertEquals(1, divides.size());
        Assertions.assertTrue(divides.get(0).right() instanceof If);
        Assertions.assertTrue(truncates.isEmpty());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(28, 4), divides.get(0).left().getDataType());
        Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(28, 4), divides.get(0).getDataType());
        Assertions.assertEquals(visibleType, avgValue.getDataType());

        If guardedCount = (If) divides.get(0).right();
        Assertions.assertEquals(guardedCount.getTrueValue().getDataType(),
                guardedCount.getFalseValue().getDataType());
        Assertions.assertEquals(DecimalV3Type.forType(BigIntType.INSTANCE), guardedCount.getDataType());
    }

    @Test
    void testAvgDecimalV3DoesNotInflateScaleOrShrinkIntegralDigits() {
        IvmAggAvgProcessor processor = new IvmAggAvgProcessor();
        // AVG(DECIMAL(35, 6)): both visible AVG and hidden SUM are DECIMAL(38, 6).
        // Dividend must stay DECIMAL(38, 6) without pre-casting to DECIMAL(38, 10).
        DecimalV3Type dec38Scale6 = DecimalV3Type.createDecimalV3Type(38, 6);
        IvmAggTarget target = target(1, IvmAggFunctionKind.AVG, "avg_v", dec38Scale6,
                ImmutableMap.of(
                        IvmAggStateKey.SUM, slot("__ivm_sum", dec38Scale6),
                        IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                ImmutableList.of(slot("v", DecimalV3Type.createDecimalV3Type(35, 6))));

        Map<String, Expression> finalByName = apply(processor, target,
                ImmutableList.of(
                        slot("avg_v", dec38Scale6),
                        slot("__ivm_sum", dec38Scale6),
                        slot("__ivm_count", BigIntType.INSTANCE)),
                mappedDeltaSlots(processor, target, deltaOutputs(processor, target)),
                slot("delta_group_count", BigIntType.INSTANCE));

        Expression avgValue = finalByName.get("avg_v");
        Assertions.assertTrue(avgValue instanceof Divide, "expected direct Divide without extra cast/truncate");
        Divide divide = (Divide) avgValue;
        Assertions.assertEquals(dec38Scale6, divide.left().getDataType());
        Assertions.assertTrue(divide.left() instanceof Add,
                "newSum is already DECIMAL(38, 6) and must not be cast to DECIMAL(38, 10)");
        Assertions.assertEquals(DecimalV3Type.forType(BigIntType.INSTANCE), divide.right().getDataType());
        Assertions.assertEquals(dec38Scale6, divide.getDataType());
    }

    @Test
    void testAvgDecimalV3LowScaleDecomposesQuotientAndRemainder() {
        IvmAggAvgProcessor processor = new IvmAggAvgProcessor();
        // Low-scale DECIMALV3 (s < 4): e.g. AVG(DECIMAL(35, 2)) and AVG(DECIMAL(35, 0)).
        // Pre-PR processDivide cast newSum to DECIMAL(38, s+4) (e.g. DECIMAL(38, 6) for s=2),
        // and even pre-casting to DECIMAL(38, 4) would shrink integral digits by (4 - s).
        // Decomposing at sumType's scale avoids pre-scaling newSum before division.
        DecimalV3Type visibleType = DecimalV3Type.createDecimalV3Type(38, 4);
        DecimalV3Type divisorType = DecimalV3Type.forType(BigIntType.INSTANCE);
        for (int scale : new int[] {0, 2}) {
            DecimalV3Type sumType = DecimalV3Type.createDecimalV3Type(38, scale);
            IvmAggTarget target = target(1, IvmAggFunctionKind.AVG, "avg_v", visibleType,
                    ImmutableMap.of(
                            IvmAggStateKey.SUM, slot("__ivm_sum", sumType),
                            IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                    ImmutableList.of(slot("v", DecimalV3Type.createDecimalV3Type(35, scale))));

            Map<String, Expression> finalByName = apply(processor, target,
                    ImmutableList.of(
                            slot("avg_v", visibleType),
                            slot("__ivm_sum", sumType),
                            slot("__ivm_count", BigIntType.INSTANCE)),
                    mappedDeltaSlots(processor, target, deltaOutputs(processor, target)),
                    slot("delta_group_count", BigIntType.INSTANCE));

            Expression avgValue = finalByName.get("avg_v");
            Assertions.assertTrue(avgValue instanceof Add, "expected quotient + remainder/count Add");
            Assertions.assertEquals(visibleType, avgValue.getDataType());
            Assertions.assertTrue(avgValue.collectToList(node -> node instanceof Truncate).isEmpty());

            Add decomposed = (Add) avgValue;
            Assertions.assertTrue(decomposed.left() instanceof Cast);
            Cast intQuotientCast = (Cast) decomposed.left();
            Assertions.assertEquals(visibleType, intQuotientCast.getDataType());
            Assertions.assertTrue(intQuotientCast.child() instanceof Divide);
            Divide intDivide = (Divide) intQuotientCast.child();
            Assertions.assertTrue(intDivide.left() instanceof Add,
                    "newSum must remain at sumType scale without pre-casting to scale 4");
            Assertions.assertEquals(sumType, intDivide.left().getDataType());
            Assertions.assertTrue(intDivide.right() instanceof Cast);
            Assertions.assertEquals(sumType, intDivide.right().getDataType());
            Assertions.assertTrue(intDivide.right().child(0) instanceof If);
            Assertions.assertEquals(DecimalV3Type.createDecimalV3Type(38, 0), intDivide.getDataType());

            Assertions.assertTrue(decomposed.right() instanceof Divide);
            Divide fracDivide = (Divide) decomposed.right();
            Assertions.assertTrue(fracDivide.left() instanceof Cast);
            Assertions.assertEquals(visibleType, fracDivide.left().getDataType());
            Assertions.assertTrue(fracDivide.left().child(0) instanceof Mod);
            Mod remainderMod = (Mod) fracDivide.left().child(0);
            Assertions.assertEquals(sumType, remainderMod.left().getDataType());
            Assertions.assertEquals(sumType, remainderMod.right().getDataType());
            Assertions.assertTrue(fracDivide.right() instanceof If);
            Assertions.assertEquals(divisorType, fracDivide.right().getDataType());
            Assertions.assertEquals(visibleType, fracDivide.getDataType());
        }
    }

    @Test
    void testAvgDecimal256HighAndLowScale() {
        ConnectContext prevCtx = ConnectContext.get();
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().enableDecimal256 = true;
        ctx.setThreadLocalInfo();
        try {
            IvmAggAvgProcessor processor = new IvmAggAvgProcessor();
            DecimalV3Type divisorType = DecimalV3Type.forType(BigIntType.INSTANCE);

            // High-scale Decimal256: AVG(DECIMAL(73, 6)) -> direct Divide(DECIMAL(76, 6), DECIMAL(20, 0))
            DecimalV3Type dec76Scale6 = DecimalV3Type.createDecimalV3Type(76, 6);
            IvmAggTarget highTarget = target(1, IvmAggFunctionKind.AVG, "avg_v", dec76Scale6,
                    ImmutableMap.of(
                            IvmAggStateKey.SUM, slot("__ivm_sum", dec76Scale6),
                            IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                    ImmutableList.of(slot("v", DecimalV3Type.createDecimalV3Type(73, 6))));
            Map<String, Expression> highFinal = apply(processor, highTarget,
                    ImmutableList.of(
                            slot("avg_v", dec76Scale6),
                            slot("__ivm_sum", dec76Scale6),
                            slot("__ivm_count", BigIntType.INSTANCE)),
                    mappedDeltaSlots(processor, highTarget, deltaOutputs(processor, highTarget)),
                    slot("delta_group_count", BigIntType.INSTANCE));
            Expression highAvg = highFinal.get("avg_v");
            Assertions.assertTrue(highAvg instanceof Divide);
            Assertions.assertEquals(dec76Scale6, ((Divide) highAvg).left().getDataType());
            Assertions.assertEquals(divisorType, ((Divide) highAvg).right().getDataType());
            Assertions.assertEquals(dec76Scale6, highAvg.getDataType());

            // Low-scale Decimal256: AVG(DECIMAL(73, 2)) -> decomposed at DECIMAL(76, 2)
            DecimalV3Type dec76Scale2 = DecimalV3Type.createDecimalV3Type(76, 2);
            DecimalV3Type dec76Scale4 = DecimalV3Type.createDecimalV3Type(76, 4);
            IvmAggTarget lowTarget = target(1, IvmAggFunctionKind.AVG, "avg_v", dec76Scale4,
                    ImmutableMap.of(
                            IvmAggStateKey.SUM, slot("__ivm_sum", dec76Scale2),
                            IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                    ImmutableList.of(slot("v", DecimalV3Type.createDecimalV3Type(73, 2))));
            Map<String, Expression> lowFinal = apply(processor, lowTarget,
                    ImmutableList.of(
                            slot("avg_v", dec76Scale4),
                            slot("__ivm_sum", dec76Scale2),
                            slot("__ivm_count", BigIntType.INSTANCE)),
                    mappedDeltaSlots(processor, lowTarget, deltaOutputs(processor, lowTarget)),
                    slot("delta_group_count", BigIntType.INSTANCE));
            Expression lowAvg = lowFinal.get("avg_v");
            Assertions.assertTrue(lowAvg instanceof Add);
            Assertions.assertEquals(dec76Scale4, lowAvg.getDataType());
            Add lowAdd = (Add) lowAvg;
            Divide intDiv = (Divide) ((Cast) lowAdd.left()).child();
            Assertions.assertEquals(dec76Scale2, intDiv.left().getDataType());
            Assertions.assertEquals(dec76Scale2, intDiv.right().getDataType());
            Divide fracDiv = (Divide) lowAdd.right();
            Assertions.assertEquals(dec76Scale4, fracDiv.left().getDataType());
            Assertions.assertEquals(divisorType, fracDiv.right().getDataType());
        } finally {
            if (prevCtx != null) {
                prevCtx.setThreadLocalInfo();
            } else {
                ConnectContext.remove();
            }
        }
    }
}
