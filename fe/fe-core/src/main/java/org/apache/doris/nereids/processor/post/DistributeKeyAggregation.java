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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.properties.DistributionSpecHash;
import org.apache.doris.nereids.properties.DistributionSpecHash.ShuffleType;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.MultiDistinctCount;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.plans.AggMode;
import org.apache.doris.nereids.trees.plans.AggPhase;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.util.AggregateUtils;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Optional;

/**
 * Collapse a colocated (group, distinct key) aggregate and its local rollup when the
 * scan gives every distinct value a single owner. Only the set size crosses the exchange.
 */
public class DistributeKeyAggregation extends PlanPostProcessor {
    @Override
    public Plan visitPhysicalHashAggregate(PhysicalHashAggregate<? extends Plan> aggregate, CascadesContext ctx) {
        PhysicalHashAggregate<?> result = (PhysicalHashAggregate<?>) super.visit(aggregate, ctx);
        SessionVariable session = ctx.getConnectContext().getSessionVariable();
        if (result.getAggPhase() != AggPhase.DISTINCT_GLOBAL || !(result.child() instanceof PhysicalDistribute)
                || session.aggPhase != 0 || session.enableSpill || session.enableForceSpill
                || session.getEnableQueryCache() || session.isDisableColocatePlan()
                || session.isForceToLocalShuffle()) {
            return result;
        }
        PhysicalDistribute<?> exchange = (PhysicalDistribute<?>) result.child();
        if (!(exchange.child() instanceof PhysicalHashAggregate)) {
            return result;
        }
        PhysicalHashAggregate<?> local = (PhysicalHashAggregate<?>) exchange.child();
        if (local.getAggPhase() != AggPhase.DISTINCT_LOCAL || !(local.child() instanceof PhysicalHashAggregate)
                || local.hasSourceRepeat() || local.getGroupByExpressions().isEmpty()) {
            return result;
        }
        PhysicalHashAggregate<?> dedup = (PhysicalHashAggregate<?>) local.child();
        if (dedup.getAggPhase() != AggPhase.GLOBAL || dedup.getAggMode() != AggMode.INPUT_TO_RESULT
                || dedup.getGroupByExpressions().size() != local.getGroupByExpressions().size() + 1
                || !dedup.getGroupByExpressions().containsAll(local.getGroupByExpressions())
                || local.getStats() == null || dedup.getStats() == null
                || local.getStats().getRowCount() >= dedup.getStats().getRowCount()
                        * AggregateUtils.LOW_CARDINALITY_THRESHOLD) {
            return result;
        }
        Slot key = distributionKey(dedup.child());
        if (key == null || !dedup.getGroupByExpressions().contains(key)
                || local.getGroupByExpressions().contains(key)) {
            return result;
        }

        // Only the original COUNT(DISTINCT key) consumes raw input in DISTINCT_LOCAL.
        // All ordinary aggregates consume buffers produced by the dedup stage.
        Alias count = null;
        for (NamedExpression output : local.getOutputExpressions()) {
            if (output instanceof Slot) {
                continue;
            }
            if (!(output instanceof Alias) || !(output.child(0) instanceof AggregateExpression)) {
                return result;
            }
            AggregateExpression expr = (AggregateExpression) output.child(0);
            AggregateFunction fn = expr.getFunction();
            if (expr.getAggregateParam().aggMode == AggMode.INPUT_TO_BUFFER) {
                if (count != null || !(fn instanceof Count) || fn.arity() != 1 || !fn.child(0).equals(key)) {
                    return result;
                }
                count = (Alias) output;
            } else if (expr.getAggregateParam().aggMode != AggMode.BUFFER_TO_BUFFER
                    || !(fn instanceof Count || fn instanceof Sum || fn instanceof Avg)) {
                return result;
            }
        }
        if (count == null || dedup.getOutputExpressions().size() == dedup.getGroupByExpressions().size()) {
            return result;
        }
        Slot partialCount = count.toSlot();
        MultiDistinctCount distinct = MultiDistinctCount.forDistributeKey(key);
        AggregateParam partial = new AggregateParam(AggPhase.GLOBAL, AggMode.INPUT_TO_BUFFER);
        List<NamedExpression> outputs = ExpressionUtils.rewriteDownShortCircuit(local.getOutputExpressions(), expr -> {
            if (!(expr instanceof AggregateExpression)) {
                return expr;
            }
            AggregateExpression agg = (AggregateExpression) expr;
            return new AggregateExpression(agg.getAggregateParam().aggMode == AggMode.INPUT_TO_BUFFER
                    ? distinct : agg.getFunction(), partial);
        });
        // Retain the original non-streaming GLOBAL node's bucket assignment. A streaming
        // preaggregation can flush a set twice, which would make adding counts incorrect.
        PhysicalHashAggregate<Plan> fused = new PhysicalHashAggregate<>(local.getGroupByExpressions(), outputs,
                Optional.of(ImmutableList.of(key)), dedup.getAggregateParam(), false, Optional.empty(),
                null, PhysicalProperties.ANY, local.getStats(), false, dedup.child());
        List<NamedExpression> finalOutputs = ExpressionUtils.rewriteDownShortCircuit(result.getOutputExpressions(),
                expr -> {
                    if (expr instanceof AggregateExpression && expr.child(0).equals(partialCount)) {
                        return new AggregateExpression(distinct, ((AggregateExpression) expr).getAggregateParam(),
                                partialCount);
                    }
                    return expr;
                });
        return result.withAggOutput(finalOutputs).withChildren(ImmutableList.of(exchange.withChildren(
                ImmutableList.of(fused))));
    }

    private Slot distributionKey(Plan child) {
        if (child instanceof PhysicalProject) {
            child = child.child(0);
        }
        if (!(child instanceof PhysicalOlapScan)) {
            return null;
        }
        PhysicalOlapScan scan = (PhysicalOlapScan) child;
        if (scan.getSelectedPartitionIds().size() != 1
                || !(scan.getDistributionSpec() instanceof DistributionSpecHash)) {
            return null;
        }
        DistributionSpecHash spec = (DistributionSpecHash) scan.getDistributionSpec();
        if (spec.getShuffleType() != ShuffleType.NATURAL || spec.getOrderedShuffledColumns().size() != 1) {
            return null;
        }
        for (Slot slot : scan.getOutput()) {
            if (slot.getExprId().equals(spec.getOrderedShuffledColumns().get(0))
                    && !slot.nullable() && slot.getDataType().isIntegralType()) {
                return slot;
            }
        }
        return null;
    }
}
