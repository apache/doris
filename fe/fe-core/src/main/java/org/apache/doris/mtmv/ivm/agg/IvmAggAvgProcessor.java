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
import org.apache.doris.nereids.trees.expressions.Mod;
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
            // Match AggregateFunctionAvg directly: avoid TypeCoercionUtils.processDivide(), which
            // adds div_precision_increment (+4) to the dividend scale (shrinking integral digits
            // by up to 4 and overflowing valid large sums to NULL before Truncate strips those
            // extra digits).
            DecimalV3Type visibleType = (DecimalV3Type) target.getVisibleSlot().getDataType();
            DecimalV3Type sumType = DecimalV3Type.forType(newSum.getDataType());
            int targetPrecision = Math.max(sumType.getPrecision(), visibleType.getPrecision());
            DecimalV3Type divisorType = DecimalV3Type.forType(newCount.getDataType());
            Expression coercedCount = TypeCoercionUtils.castIfNotSameType(newCount, divisorType);
            Expression guardedCount = new If(ctx.isPositive(newCount), coercedCount,
                    new NullLiteral(divisorType));
            if (sumType.getScale() < visibleType.getScale()) {
                // For low-scale DECIMALV3 (s < 4), pre-casting newSum from DECIMAL(P, s) to
                // DECIMAL(P, 4) would still shrink integral digits by (4 - s) and overflow valid
                // sums >= 10^(P - 4) even when |sum / count| fits in DECIMAL(P, 4). Decompose at
                // sumType's scale first:
                //   avg = trunc(sum / count) + trunc((sum % count) * 10^(visScale - s) / count)
                // Because |sum % count| < count <= Long.MAX_VALUE (19 digits), casting the
                // remainder to dividendType (scale 4, precision >= 24) cannot overflow.
                int maxPrecision = targetPrecision > DecimalV3Type.MAX_DECIMAL128_PRECISION
                        ? DecimalV3Type.MAX_DECIMAL256_PRECISION
                        : DecimalV3Type.MAX_DECIMAL128_PRECISION;
                int workSumPrecision = Math.min(maxPrecision,
                        Math.max(targetPrecision, divisorType.getPrecision() + sumType.getScale()));
                DecimalV3Type workSumType = DecimalV3Type.createDecimalV3TypeNotCheck256(
                        workSumPrecision, sumType.getScale());
                int dividendPrecision = Math.min(maxPrecision,
                        Math.max(targetPrecision, divisorType.getPrecision() + visibleType.getScale()));
                DecimalV3Type dividendType = DecimalV3Type.createDecimalV3TypeNotCheck256(
                        dividendPrecision, visibleType.getScale());
                Expression workSum = TypeCoercionUtils.castIfNotSameType(newSum, workSumType);
                Expression scaledCount = TypeCoercionUtils.castIfNotSameType(guardedCount, workSumType);
                Expression integerQuotient = TypeCoercionUtils.castIfNotSameType(
                        new Divide(workSum, scaledCount), dividendType);
                Expression remainder = TypeCoercionUtils.castIfNotSameType(
                        new Mod(workSum, scaledCount), dividendType);
                average = new Add(integerQuotient, new Divide(remainder, guardedCount));
            } else {
                DecimalV3Type dividendType = DecimalV3Type.createDecimalV3TypeNotCheck256(
                        targetPrecision, visibleType.getScale());
                Expression dividend = TypeCoercionUtils.castIfNotSameType(newSum, dividendType);
                average = new Divide(dividend, guardedCount);
            }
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
