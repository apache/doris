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
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.BoolAnd;
import org.apache.doris.nereids.trees.expressions.functions.agg.BoolOr;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Map;

abstract class IvmAggSignedCountProcessor extends IvmAggFunctionProcessor {
    @Override
    protected List<IvmAggFunctionKind> zeroDefaultSlotKinds(IvmAggTarget target, boolean scalarAgg) {
        return scalarAgg && !target.isCountStar()
                ? applyDeltaSlotKinds(target)
                : ImmutableList.of();
    }

    static final class CountProcessor extends IvmAggSignedCountProcessor {
        @Override
        public boolean supportsOriginalFunction(AggregateFunction function) {
            return function instanceof Count;
        }

        @Override
        public IvmAggFunctionKind handledFunctionKind() {
            return IvmAggFunctionKind.COUNT;
        }

        @Override
        protected List<Expression> targetArguments(AggregateFunction function) {
            return ((Count) function).isCountStar()
                    ? ImmutableList.of()
                    : super.targetArguments(function);
        }

        @Override
        boolean visibleColumnHoldsValueState(IvmAggTarget target) {
            // COUNT(*) rewrites the visible column from the group count instead of merging it.
            return !target.isCountStar();
        }

        @Override
        public void appendDeltaAggregateOutputs(IvmAggTarget target, Slot dmlFactorSlot,
                List<NamedExpression> outputs, IvmAggExpressionBuilder ctx) {
            if (!target.isCountStar()) {
                outputs.add(ctx.nonNullDeltaCount(target, dmlFactorSlot));
            }
        }

        @Override
        protected List<IvmAggFunctionKind> applyDeltaSlotKinds(IvmAggTarget target) {
            return ImmutableList.of(IvmAggFunctionKind.COUNT);
        }

        @Override
        protected Slot resolveDeltaOutputSlot(IvmAggTarget target, IvmAggFunctionKind slotKind,
                Map<String, Slot> outputByName, Slot deltaGroupCountSlot, IvmAggExpressionBuilder ctx) {
            return target.isCountStar() ? deltaGroupCountSlot : super.resolveDeltaOutputSlot(
                    target, slotKind, outputByName, deltaGroupCountSlot, ctx);
        }

        @Override
        public void appendApplyExpressions(IvmAggTarget target, IvmAggApplyContext applyContext) {
            IvmAggExpressionBuilder ctx = applyContext.expressions();
            if (target.isCountStar()) {
                applyContext.putFinalExpression(target, target.getVisibleSlot().getName(),
                        TypeCoercionUtils.castIfNotMatchType(
                                applyContext.newGroupCount(), target.getVisibleSlot().getDataType()));
                return;
            }

            Expression newCount = ctx.assertNonNegative(new Add(
                    applyContext.oldMvSlotZeroIfNull(target.getValueStateColumnName()),
                    applyContext.deltaSlotValue(target, IvmAggFunctionKind.COUNT)),
                    "negative count for " + target.getVisibleSlot().getName());
            applyContext.putFinalExpression(target, target.getVisibleSlot().getName(),
                    new If(ctx.isPositive(newCount),
                            TypeCoercionUtils.castIfNotMatchType(newCount, target.getVisibleSlot().getDataType()),
                            ctx.zeroOf(target.getVisibleSlot().getDataType())));
        }
    }

    private abstract static class BoolProcessor extends IvmAggSignedCountProcessor {
        @Override
        protected List<IvmAggStateKey> hiddenStateKeys(AggregateFunction function, long minMaxTopK) {
            return ImmutableList.of(IvmAggStateKey.COUNT, IvmAggStateKey.TRUE_COUNT);
        }

        @Override
        boolean visibleColumnHoldsValueState(IvmAggTarget target) {
            return false;
        }

        @Override
        public void appendDeltaAggregateOutputs(IvmAggTarget target, Slot dmlFactorSlot,
                List<NamedExpression> outputs, IvmAggExpressionBuilder ctx) {
            outputs.add(ctx.nonNullDeltaCount(target, dmlFactorSlot));
            outputs.add(ctx.trueDeltaCount(target, dmlFactorSlot));
        }

        @Override
        protected List<IvmAggFunctionKind> applyDeltaSlotKinds(IvmAggTarget target) {
            return ImmutableList.of(IvmAggFunctionKind.COUNT, IvmAggFunctionKind.TRUE_COUNT);
        }

        @Override
        public void appendApplyExpressions(IvmAggTarget target, IvmAggApplyContext applyContext) {
            IvmAggExpressionBuilder ctx = applyContext.expressions();
            Expression count = applyContext.buildNewHiddenCount(target);
            Expression trueCount = applyContext.buildNewHiddenCount(target, IvmAggStateKey.TRUE_COUNT);
            applyContext.putFinalExpression(target, target.stateColumnName(IvmAggStateKey.COUNT), count);
            applyContext.putFinalExpression(target, target.stateColumnName(IvmAggStateKey.TRUE_COUNT), trueCount);
            // A group retraction still has to satisfy the visible column's NOT NULL constraint.
            Expression emptyValue = target.getVisibleSlot().nullable()
                    ? new NullLiteral(BooleanType.INSTANCE) : BooleanLiteral.FALSE;
            applyContext.putFinalExpression(target, target.getVisibleSlot().getName(),
                    new If(ctx.isPositive(count), buildBooleanResult(count, trueCount, ctx), emptyValue));
        }

        abstract Expression buildBooleanResult(Expression count, Expression trueCount, IvmAggExpressionBuilder ctx);
    }

    static final class BoolAndProcessor extends BoolProcessor {
        @Override
        public boolean supportsOriginalFunction(AggregateFunction function) {
            return function instanceof BoolAnd;
        }

        @Override
        public IvmAggFunctionKind handledFunctionKind() {
            return IvmAggFunctionKind.BOOL_AND;
        }

        @Override
        Expression buildBooleanResult(Expression count, Expression trueCount, IvmAggExpressionBuilder ctx) {
            return new EqualTo(trueCount, count);
        }
    }

    static final class BoolOrProcessor extends BoolProcessor {
        @Override
        public boolean supportsOriginalFunction(AggregateFunction function) {
            return function instanceof BoolOr;
        }

        @Override
        public IvmAggFunctionKind handledFunctionKind() {
            return IvmAggFunctionKind.BOOL_OR;
        }

        @Override
        Expression buildBooleanResult(Expression count, Expression trueCount, IvmAggExpressionBuilder ctx) {
            return ctx.isPositive(trueCount);
        }
    }
}
