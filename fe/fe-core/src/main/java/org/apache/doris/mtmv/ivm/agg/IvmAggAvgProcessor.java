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

import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Divide;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** Processor for AVG(expr), using hidden SUM and hidden COUNT as persistent state. */
class IvmAggAvgProcessor extends IvmAggSumLikeProcessor {
    @Override
    public boolean supportsOriginalFunction(AggregateFunction function) {
        return function instanceof Avg;
    }

    @Override
    public IvmAggFunctionKind handledFunctionKind() {
        return IvmAggFunctionKind.AVG;
    }

    @Override
    protected List<IvmAggStateKey> hiddenStateKeys(AggregateFunction function, long minMaxTopK) {
        return ImmutableList.of(IvmAggStateKey.SUM, IvmAggStateKey.COUNT);
    }

    @Override
    boolean visibleColumnHoldsValueState(IvmAggTarget target) {
        // AVG is derived from the hidden SUM/COUNT states; the visible AVG value is not merged.
        return false;
    }

    @Override
    public void appendApplyExpressions(IvmAggTarget target, IvmAggApplyContext applyContext) {
        IvmAggExpressionBuilder ctx = applyContext.expressions();
        Expression newSum = new Add(
                applyContext.oldMvSlotZeroIfNull(target.getHiddenStateSlot(IvmAggStateKey.SUM).getName()),
                applyContext.deltaSlotValue(target, IvmAggFunctionKind.SUM));
        Expression newCount = applyContext.buildNewHiddenCount(target);
        applyContext.putFinalExpression(target, target.getHiddenStateSlot(IvmAggStateKey.SUM).getName(), newSum);
        applyContext.putFinalExpression(target, target.getHiddenStateSlot(IvmAggStateKey.COUNT).getName(), newCount);
        Expression average;
        if (target.getVisibleSlot().getDataType() instanceof DecimalV3Type) {
            // Match AggregateFunctionAvg directly: scale the hidden SUM to the visible AVG scale
            // (max(4, input_scale)) and divide by COUNT as DECIMAL(20, 0) (scale 0). Using
            // TypeCoercionUtils.processDivide() would add div_precision_increment (+4) to the
            // scale, pre-casting newSum to DECIMAL(38, s+4) and shrinking its integral digits by 4,
            // which silently overflows valid large sums to NULL before Truncate discards those 4
            // extra fractional digits.
            DecimalV3Type visibleType = (DecimalV3Type) target.getVisibleSlot().getDataType();
            DecimalV3Type sumType = DecimalV3Type.forType(newSum.getDataType());
            DecimalV3Type dividendType = DecimalV3Type.createDecimalV3TypeNotCheck256(
                    Math.max(sumType.getPrecision(), visibleType.getPrecision()),
                    visibleType.getScale());
            DecimalV3Type divisorType = DecimalV3Type.forType(newCount.getDataType());
            Expression dividend = TypeCoercionUtils.castIfNotSameType(newSum, dividendType);
            Expression coercedCount = TypeCoercionUtils.castIfNotSameType(newCount, divisorType);
            Expression guardedCount = new If(ctx.isPositive(newCount), coercedCount,
                    new NullLiteral(divisorType));
            average = new Divide(dividend, guardedCount);
        } else {
            Divide coercedDivide = (Divide) TypeCoercionUtils.processDivide(new Divide(newSum, newCount));
            Expression guardedCount = new If(ctx.isPositive(newCount), coercedDivide.right(),
                    new NullLiteral(coercedDivide.right().getDataType()));
            average = coercedDivide.withChildren(coercedDivide.left(), guardedCount);
        }
        Expression visibleValue = TypeCoercionUtils.castIfNotMatchType(average,
                target.getVisibleSlot().getDataType());
        applyContext.putFinalExpression(target, target.getVisibleSlot().getName(),
                visibleValue);
    }
}
