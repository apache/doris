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
// This file is copied from
// https://github.com/apache/impala/blob/branch-2.9.0/fe/src/main/java/org/apache/impala/AggregationNode.java
// and modified by Doris

package org.apache.doris.planner;

import org.apache.doris.analysis.AggregateInfo;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.JoinOperator;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.SortInfo;
import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.scan.FileQueryScanNode;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.planner.LocalExchangeNode.LocalExchangeType;
import org.apache.doris.planner.LocalExchangeNode.LocalExchangeTypeRequire;
import org.apache.doris.planner.normalize.Normalizer;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TAggregationNode;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TNormalizedAggregateNode;
import org.apache.doris.thrift.TNormalizedPlanNode;
import org.apache.doris.thrift.TPartitionType;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPlanNodeType;
import org.apache.doris.thrift.TSortInfo;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Aggregation computation.
 */
public class AggregationNode extends PlanNode {
    static final int BLOCK_AGGREGATION_TASKS = 4;
    private static final long MIN_PARTIAL_AGG_INPUT_ROWS = 2_097_152L;

    private final AggregateInfo aggInfo;

    // Set to true if this aggregation node needs to run the Finalize step. This
    // node is the root node of a distributed aggregation.
    private boolean needsFinalize;
    private boolean isColocate = false;

    // If true, use streaming preaggregation algorithm. Not valid if this is a merge agg.
    private boolean useStreamingPreagg;

    private SortInfo sortByGroupKey;
    // The translator sets this only when the grouping keys have known column statistics.
    private double estimatedGroupsForLocalExchange = -1;
    private double estimatedInputRowsForLocalExchange = -1;
    private boolean adaptiveDecimalStates;

    private boolean queryCacheCandidate;

    /**
     * Create an agg node that is not an intermediate node.
     * isIntermediate is true if it is a slave node in a 2-part agg plan.
     */
    public AggregationNode(PlanNodeId id, PlanNode input, AggregateInfo aggInfo) {
        super(id, aggInfo.getOutputTupleId().asList(), "AGGREGATE");
        this.aggInfo = aggInfo;
        this.children.add(input);
        this.needsFinalize = true;
        updateplanNodeName();
    }

    // Unsets this node as requiring finalize. Only valid to call this if it is
    // currently marked as needing finalize.
    public void unsetNeedsFinalize() {
        Preconditions.checkState(needsFinalize);
        needsFinalize = false;
        updateplanNodeName();
    }

    public boolean isNeedsFinalize() {
        return needsFinalize;
    }

    // Used by new optimizer
    public void setUseStreamingPreagg(boolean useStreamingPreagg) {
        this.useStreamingPreagg = useStreamingPreagg;
    }

    private void updateplanNodeName() {
        StringBuilder sb = new StringBuilder();
        sb.append("VAGGREGATE");
        sb.append(" (");
        if (aggInfo.isMerge()) {
            sb.append("merge");
        } else {
            sb.append("update");
        }
        if (needsFinalize) {
            sb.append(" finalize");
        } else {
            sb.append(" serialize");
        }
        sb.append(")");
        setPlanNodeName(sb.toString());
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        aggInfo.updateMaterializedSlots();
        msg.node_type = TPlanNodeType.AGGREGATION_NODE;
        List<TExpr> aggregateFunctions = Lists.newArrayList();
        List<TSortInfo> aggSortInfos = Lists.newArrayList();
        // only serialize agg exprs that are being materialized
        for (FunctionCallExpr e : aggInfo.getMaterializedAggregateExprs()) {
            TExpr wireExpr = ExprToThriftVisitor.treeToThrift(e);
            if (adaptiveDecimalStates && usesDecimal128Accumulator(e)) {
                String name = adaptiveWireName(e);
                wireExpr.nodes.get(0).fn.name.function_name = name;
                // Legacy BEs report the signature (not the lookup name) for an unknown aggregate.
                wireExpr.nodes.get(0).fn.setSignature(name);
            }
            aggregateFunctions.add(wireExpr);
            List<TExpr> orderingExpr = Lists.newArrayList();
            List<Boolean> isAscs = Lists.newArrayList();
            List<Boolean> nullFirsts = Lists.newArrayList();

            e.getOrderByElements().forEach(o -> {
                orderingExpr.add(ExprToThriftVisitor.treeToThrift(o.getExpr()));
                isAscs.add(o.getIsAsc());
                nullFirsts.add(o.getNullsFirstParam());
            });
            aggSortInfos.add(new TSortInfo(orderingExpr, isAscs, nullFirsts));
        }

        msg.agg_node = new TAggregationNode(
                aggregateFunctions,
                aggInfo.getOutputTupleId().asInt(),
                aggInfo.getOutputTupleId().asInt(), needsFinalize);
        msg.agg_node.setAggSortInfos(aggSortInfos);
        msg.agg_node.setUseStreamingPreaggregation(useStreamingPreagg);
        msg.agg_node.setIsFirstPhase(aggInfo.isFirstPhase());
        msg.agg_node.setIsColocate(isColocate);
        if (sortByGroupKey != null) {
            msg.agg_node.setAggSortInfoByGroupKey(sortByGroupKey.toThrift());
        }
        List<Expr> groupingExprs = aggInfo.getGroupingExprs();
        if (groupingExprs != null) {
            msg.agg_node.setGroupingExprs(ExprToThriftVisitor.treesToThrift(groupingExprs));
        }
    }

    @Override
    public void normalize(TNormalizedPlanNode normalizedPlan, Normalizer normalizer) {
        TNormalizedAggregateNode normalizedAggregateNode = new TNormalizedAggregateNode();

        // if (aggInfo.getGroupingExprs().size() > 3) {
        //     throw new IllegalStateException("Too many grouping expressions, not use query cache");
        // }

        normalizedAggregateNode.setOutputTupleId(
                normalizer.normalizeTupleId(aggInfo.getOutputTupleId().asInt()));
        normalizedAggregateNode.setGroupingExprs(normalizeExprs(aggInfo.getGroupingExprs(), normalizer));
        normalizedAggregateNode.setAggregateFunctions(normalizeExprs(aggInfo.getAggregateExprs(), normalizer));
        normalizedAggregateNode.setIsFinalize(needsFinalize);
        normalizedAggregateNode.setUseStreamingPreaggregation(useStreamingPreagg);

        normalizeAggOutputProjects(normalizedAggregateNode, normalizer);

        normalizedPlan.setNodeType(TPlanNodeType.AGGREGATION_NODE);
        normalizedPlan.setAggregationNode(normalizedAggregateNode);
        if (sortByGroupKey != null) {
            normalizedAggregateNode.setSortInfo(sortByGroupKey.toThrift());
        }
    }

    @Override
    protected void normalizeProjects(TNormalizedPlanNode normalizedPlanNode, Normalizer normalizer) {
        List<SlotDescriptor> outputSlots =
                getOutputTupleIds()
                        .stream()
                        .flatMap(tupleId -> normalizer.getDescriptorTable().getTupleDesc(tupleId).getSlots().stream())
                        .collect(Collectors.toList());

        List<Expr> projectList = this.projectList;
        if (projectList == null) {
            projectList = this.aggInfo.getOutputTupleDesc()
                    .getSlots()
                    .stream()
                    .map(SlotRef::new)
                    .collect(Collectors.toList());
        }

        List<TExpr> projectThrift = normalizeProjects(outputSlots, projectList, normalizer);
        normalizedPlanNode.setProjects(projectThrift);
    }

    private void normalizeAggOutputProjects(TNormalizedAggregateNode aggregateNode, Normalizer normalizer) {
        List<Expr> projectToIntermediateTuple = ImmutableList.<Expr>builder()
                .addAll(aggInfo.getGroupingExprs())
                .addAll(aggInfo.getAggregateExprs())
                .build();

        List<SlotDescriptor> intermediateSlots = aggInfo.getOutputTupleDesc().getSlots();
        List<TExpr> projects = normalizeProjects(intermediateSlots, projectToIntermediateTuple, normalizer);
        aggregateNode.setProjectToAggOutputTuple(projects);
    }

    @Override
    public String getNodeExplainString(String detailPrefix, TExplainLevel detailLevel) {
        aggInfo.updateMaterializedSlots();
        StringBuilder output = new StringBuilder();
        if (useStreamingPreagg) {
            output.append(detailPrefix).append("STREAMING").append("\n");
        }

        if (detailLevel == TExplainLevel.BRIEF) {
            output.append(detailPrefix).append(String.format(
                    "cardinality=%,d",  cardinality)).append("\n");
            return output.toString();
        }

        if (aggInfo.getAggregateExprs() != null && aggInfo.getMaterializedAggregateExprs().size() > 0) {
            List<String> labels = aggInfo.getMaterializedAggregateExprLabels();
            if (labels.isEmpty()) {
                output.append(detailPrefix).append("output: ")
                        .append(getExplainString(aggInfo.getMaterializedAggregateExprs())).append("\n");
            } else {
                output.append(detailPrefix).append("output: ")
                        .append(StringUtils.join(labels, ", ")).append("\n");
            }
        }
        if (adaptiveDecimalStates) {
            Map<String, Long> counts = aggInfo.getMaterializedAggregateExprs().stream()
                    .filter(AggregationNode::usesDecimal128Accumulator)
                    .collect(Collectors.groupingBy(AggregationNode::adaptiveWireName,
                            TreeMap::new, Collectors.counting()));
            output.append(detailPrefix).append("adaptive decimal state: ").append(counts).append("\n");
        }
        // TODO: group by can be very long. Break it into multiple lines
        output.append(detailPrefix).append("group by: ")
                .append(getExplainString(aggInfo.getGroupingExprs()))
                .append("\n");
        if (!conjuncts.isEmpty()) {
            output.append(detailPrefix).append("having: ").append(getExplainString(conjuncts)).append("\n");
        }
        output.append(detailPrefix).append("sortByGroupKey:").append(sortByGroupKey != null).append("\n");
        output.append(detailPrefix).append(String.format(
                "cardinality=%,d", cardinality)).append("\n");
        return output.toString();
    }

    // If `GroupingExprs` is empty and agg need to finalize, the result must be output by single instance
    @Override
    public boolean isSerialNode() {
        return aggInfo.getGroupingExprs().isEmpty() && needsFinalize;
    }

    public void setColocate(boolean colocate) {
        isColocate = colocate;
    }

    public boolean isColocate() {
        return isColocate;
    }

    boolean usesAdaptiveDecimalStates() {
        return adaptiveDecimalStates && aggInfo.getMaterializedAggregateExprs().stream()
                .anyMatch(AggregationNode::usesDecimal128Accumulator);
    }

    public void setPartialAggEstimates(double groups, double inputRows) {
        estimatedGroupsForLocalExchange = groups;
        estimatedInputRowsForLocalExchange = inputRows;
    }

    public void setSortByGroupKey(SortInfo sortByGroupKey) {
        this.sortByGroupKey = sortByGroupKey;
    }

    public boolean isQueryCacheCandidate() {
        return queryCacheCandidate;
    }

    public void setQueryCacheCandidate(boolean queryCacheCandidate) {
        this.queryCacheCandidate = queryCacheCandidate;
    }

    @Override
    public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
            PlanTranslatorContext translatorContext, PlanNode parent, LocalExchangeTypeRequire parentRequire) {

        ConnectContext connectContext = translatorContext.getConnectContext();
        SessionVariable sessionVariable = connectContext.getSessionVariable();
        // PR #62438: when false, a LOCAL-phase agg falls back to BE base class while its child
        // keeps the local key distribution (PR #63766).
        boolean enableLeBeforeAgg = sessionVariable.enableLocalExchangeBeforeAgg;
        boolean hasKeys = !aggInfo.getGroupingExprs().isEmpty();
        boolean selfOrInheritedShuffled = translatorContext.hasShuffleForCorrectnessAncestor(this)
                || requiresShuffleForCorrectness();

        // Each branch mirrors the corresponding BE operator's required_data_distribution()
        // check order 1:1. The helper baseClassRequire() expands BE's base class behavior.
        LocalExchangeTypeRequire requireChild;
        AggregationNode pairedMerge = null;
        if (canUseDistinctStreamingAgg(sessionVariable)) {
            // DistinctStreamingAggOperatorX.  Two flavors share this operator class:
            //   - streaming preagg (useStreamingPreagg=true): performance-only,
            //     flag controls while the child keeps the key distribution; after a
            //     child that breaks it, the force-passthrough rule below applies
            //   - non-streaming dedup (useStreamingPreagg=false): correctness-required,
            //     always HASH regardless of flag
            // Diverges from BE: BE's `!_needs_finalize && !enable_local_exchange_before_agg`
            // early return catches non-streaming dedup too, causing the same family of
            // wrong-result bug as AggSink (DORIS-25413).
            if (needsFinalize && !hasKeys) {
                requireChild = LocalExchangeTypeRequire.noRequire();
            } else if (!needsFinalize && useStreamingPreagg && !enableLeBeforeAgg
                    && !childBreaksLocalKeyDistribution(connectContext)) {
                requireChild = baseClassRequire(connectContext);
            } else if (needsFinalize || (hasKeys && !useStreamingPreagg)) {
                requireChild = AddLocalExchange.isColocated(this)
                        ? LocalExchangeTypeRequire.requireHash()
                        : parentRequire.autoRequireHash();
            } else if (sessionVariable.enableDistinctStreamingAggForcePassthrough) {
                requireChild = LocalExchangeTypeRequire.requirePassthrough();
            } else {
                requireChild = baseClassRequire(connectContext);
            }
        } else if (useStreamingPreagg) {
            // StreamingAggOperatorX
            if (children.get(0) instanceof HashJoinNode
                    && sessionVariable.enableStreamingAggHashJoinForcePassthrough) {
                requireChild = LocalExchangeTypeRequire.requirePassthrough();
            } else if (!sessionVariable.enableLocalExchangeBeforeStreamingAgg
                    && parent == null && canDistributePartialGroups(translatorContext)
                    && (aggInfo.getAggregateExprs().stream().noneMatch(AggregationNode::usesDecimal128Accumulator)
                            || (pairedMerge = matchingDecimalMerge()) != null)) {
                requireChild = LocalExchangeTypeRequire.requirePassthrough();
            } else if (!sessionVariable.enableLocalExchangeBeforeStreamingAgg
                    && !childBreaksLocalKeyDistribution(connectContext)) {
                // PR #66222: keep the inherited distribution by default, but still reshuffle
                // after a child that breaks the grouping-key distribution.
                requireChild = baseClassRequire(connectContext);
            } else if (!hasKeys) {
                requireChild = needsFinalize
                        ? LocalExchangeTypeRequire.noRequire()
                        : baseClassRequire(connectContext);
            } else {
                requireChild = LocalExchangeTypeRequire.requireHash();
            }
        } else {
            // AggSinkOperatorX — covers finalize phase AND non-finalize phases (LOCAL
            // preagg / FIRST_MERGE dedup). Streaming preagg goes through the StreamingAgg
            // branch above, not here.
            //
            // Phase semantics for !needsFinalize:
            //   - FIRST / SECOND (LOCAL phase, !isMerge): performance-only, flag controls
            //     while the child keeps the key distribution
            //   - FIRST_MERGE (correctness-required): always HASH regardless of flag
            //
            // Diverges from BE here: BE's `!_needs_finalize && !enable_local_exchange_before_agg`
            // early return also catches FIRST_MERGE, dropping the HASH requirement and
            // causing wrong-result (e.g. PASSTHROUGH over serial child breaks the
            // group-by-key invariant — DORIS-25413).
            if (!hasPartitionRequirement(selfOrInheritedShuffled)) {
                // No effective partition key (no group keys, and no child distribute
                // exprs set for a DISTINCT / followed-by-shuffle agg): the input
                // distribution is irrelevant. A finalize agg with an effective key
                // emits per-instance scalar values (sum0(multi_distinct_count(...))
                // above) that the parent sums, so same-key rows must stay in a single
                // instance — this mirrors BE's `_partition_exprs` exactly, and keeps
                // a directly called multi_distinct_count(col) (no distribute exprs)
                // on the no-requirement path instead of collapsing it onto a zero-key
                // HASH exchange.
                requireChild = needsFinalize
                        ? LocalExchangeTypeRequire.noRequire()
                        : baseClassRequire(connectContext);
            } else if (!needsFinalize && !aggInfo.isMerge() && !enableLeBeforeAgg
                    && !childBreaksLocalKeyDistribution(connectContext)) {
                // LOCAL phase (FIRST preagg / SECOND distinct local) + user opted out
                // of pre-agg LE → base class decides. A serial child breaks the key
                // distribution, so only a non-serial child gets here → NOOP (no LE);
                // otherwise the next branch still requires HASH, as BE does.
                requireChild = baseClassRequire(connectContext);
            } else if (!needsFinalize || AddLocalExchange.isColocated(this)) {
                // FIRST_MERGE (correctness) or finalize+colocate → HASH.
                requireChild = parentRequire.autoRequireHash();
            } else if (hasPartitionExprs(parentRequire)) {
                // finalize non-colocate with a parent hash requirement → inherit the
                // parent's specific hash type.
                requireChild = parentRequire.autoRequireHash();
            } else {
                // finalize non-colocate without a parent hash requirement: the input
                // must still be key-aligned (group/distinct key), so require HASH
                // explicitly instead of trusting the child's distribution. When the
                // child already provides hash distribution, satisfy() passes and no
                // LE is inserted, so this is safe and free in the common case.
                requireChild = LocalExchangeTypeRequire.requireHash();
            }
        }

        Pair<PlanNode, LocalExchangeType> enforceResult
                = enforceRequire(translatorContext, children.get(0), 0, requireChild);
        if (pairedMerge != null) {
            if (enforceResult.first instanceof LocalExchangeNode
                    && ((LocalExchangeNode) enforceResult.first).getExchangeType() == LocalExchangeType.PASSTHROUGH) {
                adaptiveDecimalStates = true;
                pairedMerge.adaptiveDecimalStates = true;
            } else {
                enforceResult = enforceRequire(translatorContext, children.get(0), 0,
                        LocalExchangeTypeRequire.requireHash());
            }
        }
        children = Lists.newArrayList(enforceResult.first);
        return Pair.of(this, enforceResult.second);
    }

    // Let each scan task contribute partial states when hashing a few groups would idle tasks.
    // The outgoing stream routes all partial states for the same group to the same final reducer.
    private boolean canDistributePartialGroups(PlanTranslatorContext context) {
        if (!context.isBlockAggregationEligible() || queryCacheCandidate
                || !Double.isFinite(estimatedInputRowsForLocalExchange)
                || estimatedInputRowsForLocalExchange < MIN_PARTIAL_AGG_INPUT_ROWS
                || !Double.isFinite(estimatedGroupsForLocalExchange) || estimatedGroupsForLocalExchange <= 0
                || estimatedGroupsForLocalExchange > BLOCK_AGGREGATION_TASKS
                || needsFinalize || !aggInfo.isFirstPhase() || sortByGroupKey != null || hasLimit()
                || (projectList != null && !projectList.isEmpty())
                || !(getChild(0) instanceof FileQueryScanNode) || getChild(0).hasLimit()
                || !getChild(0).isSerialOperatorOnBe(context.getConnectContext())
                || getFragment() == null || getFragment().getPlanRoot() != this
                || !(getFragment().getSink() instanceof DataStreamSink)) {
            return false;
        }

        FileQueryScanNode scan = (FileQueryScanNode) getChild(0);
        // Grouping NDVs are cached by table and column, without a snapshot or scan selector.
        if (scan.getQueryTableSnapshot() != null || scan.getScanParams() != null
                || !getFragment().getTargetRuntimeFilterIds().isEmpty()) {
            return false;
        }
        DataPartition partition = getFragment().getSink().getOutputPartition();
        List<Expr> keys = aggInfo.getGroupingExprs();
        if (partition == null || partition.getType() != TPartitionType.HASH_PARTITIONED
                || keys.size() != 2 || partition.getPartitionExprs().size() != keys.size()
                || aggInfo.getOutputTupleDesc().getSlots().size() < keys.size()) {
            return false;
        }
        for (int i = 0; i < keys.size(); i++) {
            Expr output = partition.getPartitionExprs().get(i);
            SlotDescriptor group = aggInfo.getOutputTupleDesc().getSlots().get(i);
            if (!(keys.get(i) instanceof SlotRef) || !keys.get(i).getType().isStringType()
                    || !(output instanceof SlotRef) || ((SlotRef) output).getDesc() == null
                    || !group.getId().equals(((SlotRef) output).getSlotId())
                    || !aggInfo.getOutputTupleId().equals(((SlotRef) output).getDesc().getParentId())) {
                return false;
            }
        }

        List<FunctionCallExpr> aggregates = aggInfo.getAggregateExprs();
        return !aggregates.isEmpty() && aggregates.stream().allMatch(AggregationNode::canRepartitionAggregate)
                && scan.getTableIf() instanceof PluginDrivenExternalTable
                && ((PluginDrivenExternalTable) scan.getTableIf()).hasPinnedIcebergDataSchema();
    }

    /**
     * Only a one-to-one state channel between a local producer and its direct final reducer can
     * select the private ABI. Merge functions may consume a different ordering of slots.
     */
    AggregationNode matchingDecimalMerge() {
        PlanFragment fragment = getFragment();
        ExchangeNode exchange = fragment.getDestNode();
        PlanFragment dest = fragment.getDestFragment();
        if (exchange == null || dest == null || fragment.getOutputExprs() != null
                || exchange.getChildren().size() != 1 || exchange.getChild(0) != this
                || (exchange.getProjectList() != null && !exchange.getProjectList().isEmpty())
                || queryCacheCandidate) {
            return null;
        }
        PlanNode n = dest.getPlanRoot();
        while (n != null && n.getFragment() == dest && n.getChildren().size() == 1
                && !(n instanceof ExchangeNode)) {
            if (n instanceof AggregationNode) {
                AggregationNode merge = (AggregationNode) n;
                PlanNode child = merge.getChild(0);
                while (child instanceof LocalExchangeNode && child.getChildren().size() == 1
                        && (child.getProjectList() == null || child.getProjectList().isEmpty())) {
                    child = child.getChild(0);
                }
                return child == exchange && merge.needsFinalize && merge.aggInfo.isMerge()
                        && !merge.queryCacheCandidate && hasMatchingStateSlots(merge) ? merge : null;
            }
            n = n.getChild(0);
        }
        return null;
    }

    private boolean hasMatchingStateSlots(AggregationNode merge) {
        List<SlotDescriptor> slots = aggInfo.getOutputTupleDesc().getSlots();
        List<FunctionCallExpr> producers = aggInfo.getAggregateExprs();
        int offset = aggInfo.getGroupingExprs().size();
        if (slots.size() != offset + producers.size() || producers.size() != merge.aggInfo.getAggregateExprs().size()) {
            return false;
        }
        Map<Integer, FunctionCallExpr> bySlot = new HashMap<>();
        for (int i = 0; i < producers.size(); i++) {
            bySlot.put(slots.get(offset + i).getId().asInt(), producers.get(i));
        }
        for (FunctionCallExpr finalFn : merge.aggInfo.getAggregateExprs()) {
            if (!finalFn.isMergeAggFn() || finalFn.getFn() == null || finalFn.getChildren().size() != 1
                    || !(finalFn.getChild(0) instanceof SlotRef)) {
                return false;
            }
            SlotRef slot = (SlotRef) finalFn.getChild(0);
            if (slot.getDesc() == null || !aggInfo.getOutputTupleId().equals(slot.getDesc().getParentId())) {
                return false;
            }
            FunctionCallExpr producer = bySlot.remove(slot.getSlotId().asInt());
            if (producer == null || !producer.getFnName().getFunction().equals(finalFn.getFnName().getFunction())
                    || !Arrays.equals(producer.getFn().getArgs(), finalFn.getFn().getArgs())
                    || !producer.getFn().getReturnType().equals(finalFn.getFn().getReturnType())) {
                return false;
            }
        }
        return bySlot.isEmpty();
    }

    public boolean sendsAdaptiveDecimalFunction(String wireName) {
        return adaptiveDecimalStates && aggInfo.getMaterializedAggregateExprs().stream()
                .filter(AggregationNode::usesDecimal128Accumulator)
                .anyMatch(call -> adaptiveWireName(call).equals(wireName));
    }

    private static String adaptiveWireName(FunctionCallExpr call) {
        return "__doris_adaptive_decimal_" + call.getFnName().getFunction();
    }

    private static boolean usesDecimal128Accumulator(FunctionCallExpr call) {
        Function fn = call.getFn();
        String name = call.getFnName().getFunction();
        if (fn == null || !("sum".equals(name) || "avg".equals(name)) || fn.getArgs().length != 1
                || !fn.getArgs()[0].isDecimalV3() || fn.getArgs()[0].isScalarType(PrimitiveType.DECIMAL256)
                || !fn.getReturnType().isScalarType(PrimitiveType.DECIMAL128)) {
            return false;
        }
        int inputScale = ((ScalarType) fn.getArgs()[0]).getScalarScale();
        ScalarType result = (ScalarType) fn.getReturnType();
        return inputScale >= 0 && result.getScalarPrecision() == 38
                && result.getScalarScale() == ("sum".equals(name) ? inputScale : Math.max(4, inputScale));
    }

    private static boolean canRepartitionAggregate(FunctionCallExpr call) {
        Function fn = call.getFn();
        if (fn == null || fn.getBinaryType() != Function.BinaryType.BUILTIN
                || call.getParams().isDistinct() || !call.getOrderByElements().isEmpty()) {
            return false;
        }
        String name = call.getFnName().getFunction();
        switch (name) {
            case "count":
                return true;
            case "sum":
            case "avg":
                Type[] args = fn.getArgs();
                if (args.length != 1) {
                    return false;
                }
                Type input = args[0];
                // Reordering partials can overflow an ordinary integer SUM even if the final sum fits.
                // AVG(BIGINT) sums Int64 values in Int128, enough for its UInt64 non-null count.
                if (!input.isDecimalV3()) {
                    return "avg".equals(name) && input.isBigIntType();
                }
                // Int256 can hold all Decimal128-or-narrower inputs summed over a UInt64 row count.
                return !input.isScalarType(PrimitiveType.DECIMAL256)
                        && (fn.getReturnType().isScalarType(PrimitiveType.DECIMAL256)
                            || usesDecimal128Accumulator(call));
            default:
                return false;
        }
    }

    /** BE base class required_data_distribution: serial child → PASSTHROUGH, else → NOOP. */
    private LocalExchangeTypeRequire baseClassRequire(ConnectContext connectContext) {
        return children.get(0).isSerialOperatorOnBe(connectContext)
                ? LocalExchangeTypeRequire.requirePassthrough()
                : LocalExchangeTypeRequire.noRequire();
    }

    /**
     * Mirrors BE OperatorBase::child_breaks_local_key_distribution(): rows reach this node
     * without any key distribution when the child is serial on BE, or when the child's own
     * BE required_data_distribution() is a non-hash local exchange.
     */
    private boolean childBreaksLocalKeyDistribution(ConnectContext connectContext) {
        PlanNode child = children.get(0);
        if (child.isSerialOperatorOnBe(connectContext)) {
            return true;
        }
        if (child instanceof NestedLoopJoinNode) {
            // NestedLoopJoinProbeOperatorX: ADAPTIVE_PASSTHROUGH, except null-aware left anti
            // join and the right outer / semi / anti and full outer joins (the serial ones).
            return ((NestedLoopJoinNode) child).getJoinOp() != JoinOperator.NULL_AWARE_LEFT_ANTI_JOIN
                    && !child.isSerialNode();
        }
        if (child instanceof HashJoinNode) {
            // HashJoinProbeOperatorX: PASSTHROUGH for a broadcast join when it is forced or the
            // probe child is serial.
            HashJoinNode join = (HashJoinNode) child;
            return join.getJoinOp() != JoinOperator.NULL_AWARE_LEFT_ANTI_JOIN
                    && join.getDistributionMode() == DistributionMode.BROADCAST
                    && (connectContext.getSessionVariable().enableBroadcastJoinForcePassthrough
                            || join.getChild(0).isSerialOperatorOnBe(connectContext));
        }
        // TableFunctionOperatorX and AssertNumRowsOperatorX always require PASSTHROUGH. The base
        // class asks for PASSTHROUGH over a serial child, but SelectNode and RepeatNode take
        // their child's serial flag, so the serial check above already covers them.
        return child instanceof TableFunctionNode || child instanceof AssertNumRowsNode;
    }

    /**
     * Whether this agg needs key-aligned (hash-partitioned) input from its child.
     * Mirrors BE AggSinkOperatorX::update_operator's `_partition_exprs` exactly:
     * non-empty grouping exprs, or the child distribute exprs when the plan set
     * them for a DISTINCT (or followed-by-shuffle) agg. The test is on the
     * *effective* key, not the function name: a directly called
     * multi_distinct_count(col) has neither distribute exprs nor grouping exprs,
     * so it stays on the no-requirement path — a zero-key HASH exchange would
     * collapse the whole input onto one task per BE. A finalize agg with an
     * effective key emits per-instance scalar values (the
     * sum0(multi_distinct_count(...)) above) that the parent sums, so same-key
     * rows must stay in a single instance.
     */
    private boolean hasPartitionRequirement(boolean followedByShuffled) {
        return !getLocalExchangeDistributeExprs(0, followedByShuffled).isEmpty();
    }

    private boolean hasDistinctAggregate() {
        // Multi-distinct aggregates are detected by function name. Nereids rewrites
        // count/sum/group_concat(distinct ...) into dedicated MultiDistinct* functions
        // constructed with distinct=false, so by this legacy FunctionCallExpr layer
        // isDistinct() is already false and the function name is the only signal.
        return aggInfo.getAggregateExprs().stream()
                .map(FunctionCallExpr::getFnName)
                .map(name -> name.getFunction())
                .anyMatch(name -> name.startsWith("multi_distinct_"));
    }

    @Override
    protected List<Expr> getSemanticPartitionExprs() {
        return aggInfo.getGroupingExprs();
    }

    @Override
    protected List<Expr> getLocalExchangeDistributeExprs(int childIndex, boolean followedByShuffled) {
        // Mirror BE AggSinkOperatorX::update_operator / StreamingAggOperatorX::update_operator:
        //   _partition_exprs = (distribute_expr_lists set && (followed_by_shuffled || has_distinct))
        //                      ? distribute_expr_lists[0] : grouping_exprs
        // The HASH LocalExchange must partition by _partition_exprs so a streaming partial preagg
        // locally collapses same-key rows.  Using child distribution (default) for a non-shuffled
        // chain scatters same-group rows across N instances, leaving partial_preagg essentially a
        // no-op and breaking row-arrival order at downstream merge-finalize (e.g. group_concat).
        List<Expr> childDist = getChildDistributeExprList(childIndex);
        if (childDist != null && !childDist.isEmpty() && (followedByShuffled || hasDistinctAggregate())) {
            return childDist;
        }
        return Lists.newArrayList(aggInfo.getGroupingExprs());
    }

    @Override
    public boolean requiresShuffleForCorrectness() {
        // Mirrors BE's AggSinkOperatorX::is_shuffled_operator() exactly:
        //   finalize agg with partition exprs (group keys, or child distribute
        //   exprs set for a DISTINCT aggregate) needs hash-distributed input for
        //   correctness. The effective-key test is the node's own requirement
        //   (followedByShuffled=false); inherited shuffle state is added by the
        //   caller via selfOrInheritedShuffled.
        // GLOBAL dedup (!needsFinalize) is intentionally NOT included here — if a
        // GLOBAL dedup exists, a finalize agg always sits above it (e.g. DISTINCT_GLOBAL
        // above DISTINCT_LOCAL/GLOBAL_DEDUP), and the finalize agg propagates the flag
        // down via inheritedShuffled. A solo finalize agg satisfies hash distribution
        // through its own child requirement.
        return needsFinalize && !getLocalExchangeDistributeExprs(0, false).isEmpty();
    }

    private boolean canUseDistinctStreamingAgg(SessionVariable sessionVariable) {
        return aggInfo.getAggregateExprs().isEmpty() && sortByGroupKey == null
                && sessionVariable.enableDistinctStreamingAggregation;
    }

    @Override
    protected boolean shouldResetSerialFlagForChild(int childIndex) {
        // Non-streaming AGG is a pipeline breaker: child is in AGG_Sink pipeline,
        // parent is in AGG_Source pipeline. Reset inherited serial flag from parent
        // (different pipeline), but enforceRequire still adds this node's own
        // isSerialNode() so the child sees AGG_Sink's serial status correctly.
        return !useStreamingPreagg;
    }
}
