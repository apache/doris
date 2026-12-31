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
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Truncate;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;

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
    void testAvgDecimalV3LowScaleWidensOnlyToVisibleAvgScale() {
        IvmAggAvgProcessor processor = new IvmAggAvgProcessor();
        // AVG(DECIMAL(35, 2)): hidden SUM is DECIMAL(38, 2), visible AVG is DECIMAL(38, 4).
        // Dividend should cast to DECIMAL(38, 4) (matching AggregateFunctionAvg), not DECIMAL(38, 8).
        DecimalV3Type sumType = DecimalV3Type.createDecimalV3Type(38, 2);
        DecimalV3Type visibleType = DecimalV3Type.createDecimalV3Type(38, 4);
        IvmAggTarget target = target(1, IvmAggFunctionKind.AVG, "avg_v", visibleType,
                ImmutableMap.of(
                        IvmAggStateKey.SUM, slot("__ivm_sum", sumType),
                        IvmAggStateKey.COUNT, slot("__ivm_count", BigIntType.INSTANCE)),
                ImmutableList.of(slot("v", DecimalV3Type.createDecimalV3Type(35, 2))));

        Map<String, Expression> finalByName = apply(processor, target,
                ImmutableList.of(
                        slot("avg_v", visibleType),
                        slot("__ivm_sum", sumType),
                        slot("__ivm_count", BigIntType.INSTANCE)),
                mappedDeltaSlots(processor, target, deltaOutputs(processor, target)),
                slot("delta_group_count", BigIntType.INSTANCE));

        Expression avgValue = finalByName.get("avg_v");
        Assertions.assertTrue(avgValue instanceof Divide);
        Divide divide = (Divide) avgValue;
        Assertions.assertEquals(visibleType, divide.left().getDataType());
        Assertions.assertEquals(visibleType, divide.getDataType());
    }
}
