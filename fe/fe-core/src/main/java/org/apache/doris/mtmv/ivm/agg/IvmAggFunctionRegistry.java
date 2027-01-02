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

import org.apache.doris.mtmv.ivm.IvmException;
import org.apache.doris.mtmv.ivm.IvmFailureReason;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Explicit registry for aggregate functions supported by IVM.
 *
 * <p>Each processor owns the function-specific work across the IVM aggregate lifecycle:
 * normalize hidden state, build delta aggregate outputs, map delta outputs for apply, and build apply expressions.
 *
 * <p>Data flow:
 * <ol>
 *   <li>{@code IvmNormalizeUniqKeysMTMV}: {@link #buildTargetSpec} records visible output, hidden state outputs, and
 *       original aggregate arguments into {@link IvmAggTargetSpec}. After normalize resolves final aggregate output
 *       slots, the spec becomes the stable {@link IvmAggTarget} stored in {@link IvmAggMeta}.</li>
 *   <li>{@code IvmAggDeltaHandler#buildDeltaSubPlan}: {@link #appendDeltaAggregateOutputs} creates the signed delta
 *       aggregate columns, and {@link #collectZeroDefaultDeltaOutputNames} tells the top delta project which
 *       arithmetic operands need {@code COALESCE(x, 0)}.</li>
 *   <li>{@code IvmAggDeltaHandler#buildApplyPlan}: {@link #mapApplyDeltaSlots} converts delta output slots into
 *       {@link IvmAggDeltaSlotRef} keys, then {@link #appendApplyExpressions} derives the final MV columns.</li>
 * </ol>
 */
public class IvmAggFunctionRegistry {
    public static final IvmAggFunctionRegistry INSTANCE = new IvmAggFunctionRegistry();

    private final List<IvmAggFunctionProcessor> processors;
    private final Map<IvmAggFunctionKind, IvmAggFunctionProcessor> processorByKind;

    private IvmAggFunctionRegistry() {
        processors = ImmutableList.of(
                new IvmAggSignedCountProcessor.CountProcessor(),
                new IvmAggSignedCountProcessor.BoolAndProcessor(),
                new IvmAggSignedCountProcessor.BoolOrProcessor(),
                new IvmAggSumProcessor(),
                new IvmAggAvgProcessor(),
                new IvmAggMinProcessor(),
                new IvmAggMaxProcessor(),
                new IvmAggBitmapUnionProcessor(),
                new IvmAggBitmapUnionCountProcessor(),
                new IvmAggArrayAggProcessor(),
                new IvmAggCollectListProcessor());
        processorByKind = new EnumMap<>(IvmAggFunctionKind.class);
        for (IvmAggFunctionProcessor processor : processors) {
            processorByKind.put(processor.handledFunctionKind(), processor);
        }
    }

    /**
     * Builds target metadata for one original aggregate function and its optional hidden state columns.
     */
    public IvmAggTargetSpec buildTargetSpec(int ordinal, AggregateFunction function, Alias visibleAlias,
            Map<IvmAggColumnKey, Slot> aggColumnPool, List<NamedExpression> hiddenAggOutputs,
            List<NamedExpression> internalAggOutputs, long minMaxTopK, boolean allowLegacyTypes) {
        return findProcessor(function, allowLegacyTypes).buildTargetSpec(ordinal, function, visibleAlias,
                aggColumnPool, hiddenAggOutputs, internalAggOutputs, minMaxTopK);
    }

    /**
     * Appends delta aggregate outputs, skipping any output whose column name was already emitted
     * (in {@code emittedNames}). Shared hidden state columns (for example the visible {@code COUNT(x)}
     * column reused by both {@code SUM(x)} and {@code AVG(x)}) must produce only one delta aggregate
     * output.
     */
    public void appendDeltaAggregateOutputs(IvmAggTarget target, Slot dmlFactorSlot, List<NamedExpression> outputs,
            IvmAggExpressionBuilder ctx, Set<String> emittedNames) {
        List<NamedExpression> pending = new ArrayList<>();
        processorFor(target).appendDeltaAggregateOutputs(target, dmlFactorSlot, pending, ctx);
        for (NamedExpression output : pending) {
            if (emittedNames.add(output.getName())) {
                outputs.add(output);
            }
        }
    }

    /**
     * Appends processor-owned derived (non-aggregate) columns to the delta top project, computed
     * over the delta aggregate's own output slots.
     */
    public void appendDeltaTopProjectOutputs(IvmAggTarget target, Map<String, Slot> deltaAggOutputByName,
            List<NamedExpression> topOutputs, IvmAggExpressionBuilder ctx) {
        processorFor(target).appendDeltaTopProjectOutputs(target, deltaAggOutputByName, topOutputs, ctx);
    }

    /**
     * Maps the delta plan output slots to stable logical keys consumed by the apply expressions.
     */
    public void mapApplyDeltaSlots(IvmAggTarget target, Map<String, Slot> outputByName,
            Map<IvmAggDeltaSlotRef, Slot> applyDeltaSlots, Slot deltaGroupCountSlot, IvmAggExpressionBuilder ctx) {
        processorFor(target).mapApplyDeltaSlots(target, outputByName, applyDeltaSlots, deltaGroupCountSlot, ctx);
    }

    /**
     * Adds delta output names where NULL should be normalized to zero before apply consumes them.
     */
    public void collectZeroDefaultDeltaOutputNames(IvmAggTarget target, boolean scalarAgg,
            Set<String> outputNames, IvmAggExpressionBuilder ctx) {
        processorFor(target).collectZeroDefaultDeltaOutputNames(target, scalarAgg, outputNames, ctx);
    }

    /**
     * Appends this aggregate target's final visible and hidden-state expressions to the apply projection.
     */
    public void appendApplyExpressions(IvmAggTarget target, IvmAggApplyContext ctx) {
        processorFor(target).appendApplyExpressions(target, ctx);
    }

    /**
     * Returns true when this target's own value state is carried by the visible MV column, so normalize
     * must keep that column alive (materializing a hidden carrier column when an upper expression drops it).
     */
    public boolean visibleColumnHoldsValueState(IvmAggTarget target) {
        return processorFor(target).visibleColumnHoldsValueState(target);
    }

    private IvmAggFunctionProcessor processorFor(IvmAggTarget target) {
        IvmAggFunctionProcessor processor = processorByKind.get(target.getFunctionKind());
        if (processor == null) {
            throw new IvmException(IvmFailureReason.AGG_UNSUPPORTED,
                    "Unsupported aggregate function for IVM: " + target.getFunctionKind());
        }
        return processor;
    }

    private IvmAggFunctionProcessor findProcessor(AggregateFunction function, boolean allowLegacyTypes) {
        if (function.isDistinct()) {
            throw new IvmException(IvmFailureReason.AGG_UNSUPPORTED,
                    "Aggregate DISTINCT is not supported for IVM: " + function.toSql());
        }
        for (IvmAggFunctionProcessor processor : processors) {
            if (processor.supportsOriginalFunction(function, allowLegacyTypes)) {
                return processor;
            }
        }
        throw new IvmException(IvmFailureReason.AGG_UNSUPPORTED,
                "Unsupported aggregate function for IVM: " + function.getName());
    }

    /** Returns the supported function kind for an original aggregate function. */
    public IvmAggFunctionKind kindOf(AggregateFunction function) {
        return kindOf(function, false);
    }

    /** Returns the supported function kind for an original aggregate function. */
    public IvmAggFunctionKind kindOf(AggregateFunction function, boolean allowLegacyTypes) {
        return findProcessor(function, allowLegacyTypes).handledFunctionKind();
    }
}
