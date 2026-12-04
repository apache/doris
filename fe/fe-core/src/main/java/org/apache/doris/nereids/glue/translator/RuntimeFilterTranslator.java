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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.datasource.scan.FileQueryScanNode;
import org.apache.doris.nereids.processor.post.RuntimeFilterContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.planner.CTEScanNode;
import org.apache.doris.planner.DataStreamSink;
import org.apache.doris.planner.DistributionMode;
import org.apache.doris.planner.ExchangeNode;
import org.apache.doris.planner.HashJoinNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.RuntimeFilter.RuntimeFilterTarget;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.planner.SetOperationNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.Statistics;
import org.apache.doris.thrift.TMinMaxRuntimeFilterType;
import org.apache.doris.thrift.TRuntimeFilterType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * translate runtime filter
 */
public class RuntimeFilterTranslator {
    private static final Logger LOG = LogManager.getLogger(RuntimeFilterTranslator.class);

    private final RuntimeFilterContext context;
    private final Map<Integer, ExchangeNode> exchangeNodes = new HashMap<>();
    private final Map<Integer, Plan> exchangeInputs = new HashMap<>();

    private static final class RuntimeFilterGroupKey {
        private final Expression srcExpr;
        private final TRuntimeFilterType type;
        private final int exprOrder;
        private final TMinMaxRuntimeFilterType minMaxType;
        private final boolean bloomFilterSizeCalculatedByNdv;
        private final long buildSideNdv;

        private RuntimeFilterGroupKey(RuntimeFilter filter) {
            this.srcExpr = filter.getSrcExpr();
            this.type = filter.getType();
            this.exprOrder = filter.getExprOrder();
            this.minMaxType = filter.gettMinMaxType();
            this.bloomFilterSizeCalculatedByNdv = filter.isBloomFilterSizeCalculatedByNdv();
            this.buildSideNdv = filter.getBuildSideNdv();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof RuntimeFilterGroupKey)) {
                return false;
            }
            RuntimeFilterGroupKey that = (RuntimeFilterGroupKey) o;
            return exprOrder == that.exprOrder
                    && bloomFilterSizeCalculatedByNdv == that.bloomFilterSizeCalculatedByNdv
                    && buildSideNdv == that.buildSideNdv
                    && Objects.equals(srcExpr, that.srcExpr)
                    && type == that.type
                    && minMaxType == that.minMaxType;
        }

        @Override
        public int hashCode() {
            return Objects.hash(srcExpr, type, exprOrder, minMaxType,
                    bloomFilterSizeCalculatedByNdv, buildSideNdv);
        }
    }

    public RuntimeFilterTranslator(RuntimeFilterContext context) {
        this.context = context;
    }

    public RuntimeFilterContext getContext() {
        return context;
    }

    /**
     * translate runtime filter target.
     * @param node olap scan node
     * @param ctx plan translator context
     */
    public void translateRuntimeFilterTarget(Slot slot, ScanNode node, PlanTranslatorContext ctx) {
        context.getExprIdToOlapScanNodeSlotRef().put(slot.getExprId(), ctx.findSlotRef(slot.getExprId()));
        context.getScanNodeOfLegacyRuntimeFilterTarget().put(slot, node);
    }

    /** Registers the translated receiver and its physical input for runtime filter placement. */
    public void registerExchangeNode(PhysicalDistribute<?> distribute, ExchangeNode node) {
        if (context.getSessionVariable().enableRuntimeFilterOnExchange) {
            exchangeNodes.put(distribute.getId(), node);
            if (context.getSessionVariable().enableRuntimeFilterDedupOnExchange) {
                exchangeInputs.put(distribute.getId(), distribute.child());
            }
        }
    }

    private class RuntimeFilterExpressionTranslator extends ExpressionTranslator {
        SlotRef targetSlotRef;

        RuntimeFilterExpressionTranslator(SlotRef targetSlotRef) {
            this.targetSlotRef = targetSlotRef;
        }

        @Override
        public Expr visitSlotReference(SlotReference slotReference, PlanTranslatorContext context) {
            return targetSlotRef;
        }
    }

    /**
     * Translate a batch of nereids runtime filters, grouping those with identical
     * translation semantics into a single legacy runtime filter with multiple targets.
     * This supports V2-style RF generation where each target produces a separate
     * nereids RF object.
     */
    public void createLegacyRuntimeFilters(List<RuntimeFilter> filters, PlanNode node, PlanTranslatorContext ctx) {
        Map<RuntimeFilterGroupKey, List<RuntimeFilter>> groupedFilters = new LinkedHashMap<>();
        for (RuntimeFilter filter : filters) {
            if (ConnectContext.get() != null
                    && ConnectContext.get().getSessionVariable()
                    .getIgnoredRuntimeFilterIds().contains(filter.getId().asInt())) {
                continue;
            }
            groupedFilters.computeIfAbsent(new RuntimeFilterGroupKey(filter), k -> new ArrayList<>()).add(filter);
        }
        for (List<RuntimeFilter> group : groupedFilters.values()) {
            if (group.size() == 1) {
                createLegacyRuntimeFilter(group.get(0), node, ctx);
            } else {
                createLegacyRuntimeFilterFromGroup(group, node, ctx);
            }
        }
    }

    private void createLegacyRuntimeFilterFromGroup(List<RuntimeFilter> group,
            PlanNode node, PlanTranslatorContext ctx) {
        try {
            RuntimeFilter head = group.get(0);
            Expr src = ExpressionTranslator.translate(head.getSrcExpr(), ctx);
            List<Expr> targetExprList = new ArrayList<>();
            List<Map<TupleId, List<SlotId>>> targetTupleIdMapList = new ArrayList<>();
            List<ScanNode> scanNodeList = new ArrayList<>();
            Map<Integer, String> scanNodeTargetExprSql = new LinkedHashMap<>();
            Map<Integer, Boolean> scanNodeHasDifferentTargets = new LinkedHashMap<>();
            boolean hasInvalidTarget = false;
            for (RuntimeFilter filter : group) {
                Slot curTargetSlot = filter.getTargetSlot();
                Expression curTargetExpression = filter.getTargetExpression();
                SlotRef targetSlotRef = context.getExprIdToOlapScanNodeSlotRef().get(curTargetSlot.getExprId());
                if (targetSlotRef == null) {
                    context.setTargetNullCount();
                    hasInvalidTarget = true;
                    break;
                }
                ScanNode scanNode = context.getScanNodeOfLegacyRuntimeFilterTarget().get(curTargetSlot);
                Expr targetExpr;
                boolean isIdentityTarget = curTargetSlot.equals(curTargetExpression);
                if (isIdentityTarget) {
                    targetExpr = targetSlotRef;
                } else {
                    Preconditions.checkArgument(curTargetExpression.getInputSlots().size() == 1,
                            "target expression is invalid, input slot num > 1; filter :" + filter);
                    Slot slotInTargetExpression = curTargetExpression.getInputSlots().iterator().next();
                    Preconditions.checkArgument(slotInTargetExpression.equals(curTargetSlot),
                            "target expression input slot should equal target slot after rewrite; filter:"
                                    + filter);
                    RuntimeFilterExpressionTranslator translator =
                            new RuntimeFilterExpressionTranslator(targetSlotRef);
                    targetExpr = curTargetExpression.accept(translator, ctx);
                }
                targetExpr = castTargetToSourceTypeIfNeeded(src, targetExpr);
                TupleId targetTupleId = targetSlotRef.getDesc().getParentId();
                SlotId targetSlotId = targetSlotRef.getSlotId();
                scanNodeList.add(scanNode);
                targetExprList.add(targetExpr);
                targetTupleIdMapList.add(ImmutableMap.of(targetTupleId, ImmutableList.of(targetSlotId)));
                int scanNodeId = scanNode.getId().asInt();
                String targetExprSql = targetExpr.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE);
                String existingTargetExprSql = scanNodeTargetExprSql.putIfAbsent(scanNodeId, targetExprSql);
                if (existingTargetExprSql != null && !existingTargetExprSql.equals(targetExprSql)) {
                    scanNodeHasDifferentTargets.put(scanNodeId, true);
                }
            }
            if (!hasInvalidTarget) {
                org.apache.doris.planner.RuntimeFilter origFilter
                        = org.apache.doris.planner.RuntimeFilter.fromNereidsRuntimeFilter(
                        head, node, src, targetExprList,
                        targetTupleIdMapList, context.getLimits());
                if (node instanceof HashJoinNode) {
                    origFilter.setIsBroadcast(
                            ((HashJoinNode) node).getDistributionMode() == DistributionMode.BROADCAST);
                    origFilter.setSingleEq(((HashJoinNode) node).getEqJoinConjuncts().size());
                } else if (node instanceof SetOperationNode) {
                    origFilter.setIsBroadcast(false);
                } else {
                    origFilter.setIsBroadcast(true);
                }
                boolean isLocalTarget = addTargets(origFilter, group, scanNodeList, targetExprList, src, ctx);
                for (int i = 0; i < targetExprList.size(); i++) {
                    ScanNode scanNode = scanNodeList.get(i);
                    updateConditionCacheEligibility(scanNode, group.get(i));
                    // TRuntimeFilterDesc keys target expressions and pruning metadata by scan node ID.
                    // If one grouped RF has different targets on the same scan, BE cannot match
                    // metadata back to a specific target expression, so skip pruning metadata.
                    if (scanNodeHasDifferentTargets.getOrDefault(scanNode.getId().asInt(), false)) {
                        continue;
                    }
                    setPruningMetadata(origFilter, scanNode, group.get(i));
                }
                origFilter.setBloomFilterSizeCalculatedByNdv(head.isBloomFilterSizeCalculatedByNdv());
                // The merged legacy filter applies on every target of the group, so it may not wait when any
                // of the filters it merges must not: the wait would put back the edge that the non-blocking
                // filter of the group removes, and a target of that filter can then wait for a builder which
                // itself waits for the target.
                setWaitTimeMs(origFilter, group.stream().anyMatch(RuntimeFilter::isNonBlocking), isLocalTarget);
                org.apache.doris.planner.RuntimeFilter finalizedFilter = finalize(origFilter);
                scanNodeList.stream().filter(CTEScanNode.class::isInstance)
                        .forEach(f -> {
                            DataStreamSink sink = context.getPlanNodeIdToCTEDataSinkMap().get(f.getId());
                            if (sink != null) {
                                sink.addRuntimeFilter(finalizedFilter);
                            }
                        });
                context.getLegacyFilters().add(finalizedFilter);
            }
        } catch (Exception e) {
            LOG.info("failed to translate runtime filter group: " + e.getMessage());
            if (SessionVariable.isFeDebug()) {
                throw e;
            }
        }
    }

    /**
     * generate legacy runtime filter
     * @param filter nereids runtime filter
     * @param node hash join node
     * @param ctx plan translator context
     */
    public void createLegacyRuntimeFilter(RuntimeFilter filter, PlanNode node, PlanTranslatorContext ctx) {
        if (ConnectContext.get() != null
                && ConnectContext.get().getSessionVariable()
                .getIgnoredRuntimeFilterIds().contains(filter.getId().asInt())) {
            return;
        }
        try {
            Expr src = ExpressionTranslator.translate(filter.getSrcExpr(), ctx);
            List<Expr> targetExprList = new ArrayList<>();
            List<Map<TupleId, List<SlotId>>> targetTupleIdMapList = new ArrayList<>();
            List<ScanNode> scanNodeList = new ArrayList<>();
            boolean hasInvalidTarget = false;
            Slot curTargetSlot = filter.getTargetSlot();
            Expression curTargetExpression = filter.getTargetExpression();
            SlotRef targetSlotRef = context.getExprIdToOlapScanNodeSlotRef().get(curTargetSlot.getExprId());
            if (targetSlotRef == null) {
                context.setTargetNullCount();
                hasInvalidTarget = true;
            } else {
                ScanNode scanNode = context.getScanNodeOfLegacyRuntimeFilterTarget().get(curTargetSlot);
                Expr targetExpr;
                boolean isIdentityTarget = curTargetSlot.equals(curTargetExpression);
                if (isIdentityTarget) {
                    targetExpr = targetSlotRef;
                } else {
                    // map nereids target slot to original planner slot
                    Preconditions.checkArgument(curTargetExpression.getInputSlots().size() == 1,
                            "target expression is invalid, input slot num > 1; filter :" + filter);
                    Slot slotInTargetExpression = curTargetExpression.getInputSlots().iterator().next();
                    Preconditions.checkArgument(slotInTargetExpression.equals(curTargetSlot),
                            "target expression input slot should equal target slot after rewrite; filter:" + filter);
                    RuntimeFilterExpressionTranslator translator = new RuntimeFilterExpressionTranslator(targetSlotRef);
                    targetExpr = curTargetExpression.accept(translator, ctx);
                }

                // adjust data type
                targetExpr = castTargetToSourceTypeIfNeeded(src, targetExpr);
                TupleId targetTupleId = targetSlotRef.getDesc().getParentId();
                SlotId targetSlotId = targetSlotRef.getSlotId();
                scanNodeList.add(scanNode);
                targetExprList.add(targetExpr);
                targetTupleIdMapList.add(ImmutableMap.of(targetTupleId, ImmutableList.of(targetSlotId)));
            }
            if (!hasInvalidTarget) {
                org.apache.doris.planner.RuntimeFilter origFilter
                        = org.apache.doris.planner.RuntimeFilter.fromNereidsRuntimeFilter(
                        filter, node, src, targetExprList,
                        targetTupleIdMapList, context.getLimits());
                if (node instanceof HashJoinNode) {
                    origFilter.setIsBroadcast(
                            ((HashJoinNode) node).getDistributionMode() == DistributionMode.BROADCAST);
                    origFilter.setSingleEq(((HashJoinNode) node).getEqJoinConjuncts().size());
                } else if (node instanceof SetOperationNode) {
                    origFilter.setIsBroadcast(false);
                } else {
                    // nest loop join
                    origFilter.setIsBroadcast(true);
                }
                boolean isLocalTarget = addTargets(origFilter, ImmutableList.of(filter),
                        scanNodeList, targetExprList, src, ctx);
                for (int i = 0; i < targetExprList.size(); i++) {
                    ScanNode scanNode = scanNodeList.get(i);
                    updateConditionCacheEligibility(scanNode, filter);
                    setPruningMetadata(origFilter, scanNode, filter);
                }
                origFilter.setBloomFilterSizeCalculatedByNdv(filter.isBloomFilterSizeCalculatedByNdv());
                setWaitTimeMs(origFilter, filter.isNonBlocking(), isLocalTarget);
                org.apache.doris.planner.RuntimeFilter finalizedFilter = finalize(origFilter);
                scanNodeList.stream().filter(CTEScanNode.class::isInstance)
                        .forEach(f -> {
                            DataStreamSink sink = context.getPlanNodeIdToCTEDataSinkMap().get(f.getId());
                            if (sink != null) {
                                sink.addRuntimeFilter(finalizedFilter);
                            }
                        });
                context.getLegacyFilters().add(finalizedFilter);
            }
        } catch (Exception e) {
            LOG.info("failed to translate runtime filter: " + e.getMessage());
            // throw exception in debug mode
            if (SessionVariable.isFeDebug()) {
                throw e;
            }
        }
    }

    private boolean addTargets(org.apache.doris.planner.RuntimeFilter legacyFilter,
            List<RuntimeFilter> filters, List<ScanNode> scans, List<Expr> scanExpressions,
            Expr source, PlanTranslatorContext ctx) {
        Map<Integer, Expression> exchangeExpressions = new LinkedHashMap<>();
        for (int i = 0; i < filters.size(); i++) {
            if (scans.get(i) instanceof CTEScanNode) {
                // A CTE sink target shares its plan ID with the consumer exchange but uses the
                // producer tuple. A receiver target would overwrite that expression in Thrift.
                continue;
            }
            // Each candidate is a valid necessary predicate. The protocol carries one expression
            // per node, so keep the first when join expansion supplies equivalent alternatives.
            filters.get(i).getExchangeTargets().forEach(exchangeExpressions::putIfAbsent);
        }
        Map<ExchangeNode, Expr> exchangeTargets = new LinkedHashMap<>();
        Map<ExchangeNode, ScanNode> dedupSources = new HashMap<>();
        exchangeExpressions.forEach((planId, expression) -> {
            ExchangeNode exchange = exchangeNodes.get(planId);
            if (exchange == null) {
                // Bucketed aggregation fusion can remove a PhysicalDistribute during translation.
                return;
            }
            Map<ExprId, SlotRef> slots = new HashMap<>();
            // Exchange evaluates RFs before its optional projection. getOutputTupleIds() would
            // bind a slot from that projection, which does not exist in the received block yet.
            for (TupleId tupleId : exchange.getTupleIds()) {
                for (SlotDescriptor slot : ctx.getTupleDesc(tupleId).getSlots()) {
                    slots.put(ctx.findExprId(slot.getId()), new SlotRef(slot));
                }
            }
            ExpressionTranslator translator = new ExpressionTranslator() {
                @Override
                public Expr visitSlotReference(SlotReference slot, PlanTranslatorContext context) {
                    return Preconditions.checkNotNull(slots.get(slot.getExprId()),
                            "runtime filter slot %s is absent from exchange %s", slot, exchange.getId());
                }
            };
            Expr target = expression.accept(translator, ctx);
            exchangeTargets.put(exchange, castTargetToSourceTypeIfNeeded(source, target));
            Plan input = exchangeInputs.get(planId);
            if (input != null && legacyFilter.getFilterId().asInt() < 128) {
                for (int i = 0; i < filters.size(); i++) {
                    ScanNode scan = scans.get(i);
                    // Thrift carries one probe per node. A repeated scan target can overwrite
                    // the probe this path was matched against.
                    if (hasEquivalentScanProbe(input, expression, filters.get(i))
                            && scans.stream().filter(other -> other.getId().equals(scan.getId())).count() == 1) {
                        dedupSources.put(exchange, scan);
                        break;
                    }
                }
            }
        });
        PlanNode builder = legacyFilter.getBuilderNode();
        // BE merges/routes an entire filter as local or remote. Keep every target remote when
        // any scan or exchange crosses a fragment boundary, including same-fragment receivers.
        boolean isLocal = scans.stream().allMatch(scan -> !(scan instanceof CTEScanNode)
                && scan.getFragmentId().equals(builder.getFragmentId()))
                && exchangeTargets.keySet().stream().allMatch(exchange ->
                        exchange.getFragmentId().equals(builder.getFragmentId()));
        SessionVariable sessionVariable = context.getSessionVariable();
        boolean adaptiveWaitEnabled = sessionVariable.enableAdaptiveRuntimeFilterWaitTime
                && !sessionVariable.runtimeFilterWaitInfinitely && !isLocal && builder instanceof HashJoinNode;
        for (int i = 0; i < scans.size(); i++) {
            ScanNode scan = scans.get(i);
            legacyFilter.addTarget(new RuntimeFilterTarget(scan, scanExpressions.get(i), true, isLocal));
            if (adaptiveWaitEnabled && (scan instanceof OlapScanNode || scan instanceof FileQueryScanNode)) {
                double estimatedBytes = estimateProbeBytes(filters.get(i).getTargetScan());
                if (estimatedBytes > 0) {
                    legacyFilter.setAdaptiveWaitProbeBytes(scan.getId(), estimatedBytes);
                }
            }
        }
        exchangeTargets.forEach((exchange, expression) -> legacyFilter.addTarget(
                new RuntimeFilterTarget(exchange, expression, false, isLocal)));
        if (!isLocal) {
            dedupSources.forEach((exchange, scan) -> {
                legacyFilter.markBlockDedupTarget(scan.getId());
                legacyFilter.markBlockDedupTarget(exchange.getId());
            });
        }
        return isLocal;
    }

    private static double estimateProbeBytes(PhysicalRelation scan) {
        Statistics stats = scan.getStats();
        // Scan estimates can be floored to one row when no row count is available.
        if (stats == null || !Double.isFinite(stats.getRowCount()) || stats.getRowCount() <= 1) {
            return 0;
        }
        double rowWidth = 0;
        for (Slot slot : scan.getOutput()) {
            ColumnStatistic columnStats = stats.findColumnStatistics(slot);
            double columnWidth = slot.getDataType().width();
            if (columnStats != null && !columnStats.isUnKnown && Double.isFinite(columnStats.avgSizeByte)
                    && columnStats.avgSizeByte > 0) {
                columnWidth = columnStats.avgSizeByte;
            }
            rowWidth += Math.max(1, columnWidth);
        }
        return stats.getRowCount() * rowWidth;
    }

    // Trace a probe through a single input with unchanged values. The final scan and
    // slot identify its probe, even when one legacy RF ID serves several scan targets.
    private static boolean hasEquivalentScanProbe(Plan plan, Expression probe, RuntimeFilter filter) {
        if (!(probe instanceof Slot) || !(filter.getTargetExpression() instanceof Slot)) {
            return false;
        }
        Slot slot = (Slot) probe;
        while (true) {
            if (plan instanceof PhysicalDistribute || plan instanceof PhysicalFilter) {
                plan = plan.child(0);
            } else if (plan instanceof PhysicalProject) {
                Slot childSlot = null;
                for (NamedExpression project : ((PhysicalProject<?>) plan).getProjects()) {
                    if (project.getExprId().equals(slot.getExprId())) {
                        Expression value = project instanceof Alias ? ((Alias) project).child() : project;
                        if (value instanceof Slot && value.getDataType().equals(slot.getDataType())
                                && value.nullable() == slot.nullable()) {
                            childSlot = (Slot) value;
                        }
                        break;
                    }
                }
                if (childSlot == null) {
                    return false;
                }
                slot = childSlot;
                plan = plan.child(0);
            } else {
                Slot scanProbe = (Slot) filter.getTargetExpression();
                return (plan instanceof PhysicalOlapScan || plan instanceof PhysicalFileScan)
                        && ((PhysicalRelation) plan).getId() == filter.getTargetScan().getId()
                        && slot.getExprId().equals(filter.getTargetSlot().getExprId())
                        && slot.getExprId().equals(scanProbe.getExprId())
                        && probe.getDataType().equals(scanProbe.getDataType())
                        && probe.nullable() == scanProbe.nullable();
            }
        }
    }

    private org.apache.doris.planner.RuntimeFilter finalize(org.apache.doris.planner.RuntimeFilter origFilter) {
        origFilter.markFinalized();
        origFilter.assignToPlanNodes();
        origFilter.extractTargetsPosition();
        return origFilter;
    }

    private void updateConditionCacheEligibility(ScanNode scanNode, RuntimeFilter filter) {
        Expression target = filter.getTargetExpression();
        DataType sourceType = filter.getSrcExpr().getDataType();
        // Include the implicit cast inserted by castTargetToSourceTypeIfNeeded.
        if (!target.getDataType().equals(sourceType)) {
            target = new Cast(target, sourceType);
        }
        // RF probes become scan predicates even when no PhysicalFilter is attached to the scan.
        if (ExpressionUtils.containsNonCacheableExpression(ImmutableList.of(target))) {
            scanNode.setEnableConditionCache(false);
        }
    }

    private void setPruningMetadata(org.apache.doris.planner.RuntimeFilter runtimeFilter,
            ScanNode scanNode, RuntimeFilter nereidsFilter) {
        if (nereidsFilter.canPrunePartitions()) {
            Preconditions.checkState(scanNode instanceof OlapScanNode,
                    "partition-pruning runtime filter target must be an OlapScanNode");
            runtimeFilter.markTargetCanPrunePartitions(scanNode.getId());
            ((OlapScanNode) scanNode).snapshotPartitionBoundariesForRuntimeFilter();
        }
        runtimeFilter.setTargetPartitionMonotonicity(
                scanNode.getId(), nereidsFilter.getPartitionMonotonicity());
        if (nereidsFilter.canPruneBuckets()) {
            runtimeFilter.markTargetCanPruneBuckets(scanNode.getId());
        }
    }

    private void setWaitTimeMs(org.apache.doris.planner.RuntimeFilter filter,
            boolean isNonBlocking, boolean isLocalTarget) {
        if (isNonBlocking) {
            filter.setWaitTimeMs(0);
        } else {
            if (ConnectContext.get() != null) {
                SessionVariable sessionVar = ConnectContext.get().getSessionVariable();
                if (sessionVar.runtimeFilterWaitInfinitely || isLocalTarget) {
                    // wait infinitely
                    filter.setWaitTimeMs(sessionVar.getQueryTimeoutS() * 1000);
                } else {
                    filter.setWaitTimeMs(sessionVar.getRuntimeFilterWaitTimeMs());
                }
            } else {
                filter.setWaitTimeMs(1000);
            }
        }
    }

    private Expr castTargetToSourceTypeIfNeeded(Expr src, Expr targetExpr) {
        // The cast is: CAST(targetExpr AS src.getType()), so the child of the cast
        // is targetExpr and the destination type is src.getType().
        // castNullable(srcNullable, srcType, targetType) expects: child nullable, child type, dest type.
        if (!src.getType().equals(targetExpr.getType())) {
            return new CastExpr(src.getType(), targetExpr, Cast.castNullable(targetExpr.isNullable(),
                    DataType.fromCatalogType(targetExpr.getType()), DataType.fromCatalogType(src.getType())));
        }
        return targetExpr;
    }
}
