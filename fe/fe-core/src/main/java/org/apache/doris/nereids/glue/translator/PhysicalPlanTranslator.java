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

import org.apache.doris.analysis.AggregateInfo;
import org.apache.doris.analysis.AnalyticWindow;
import org.apache.doris.analysis.AssertNumRowsElement;
import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.GroupingInfo;
import org.apache.doris.analysis.JoinOperator;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.OrderByElement;
import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.SortInfo;
import org.apache.doris.analysis.TableSample;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.connector.spi.write.ConnectorWriteSortColumn;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.doris.RemoteDorisExternalTable;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.datasource.doris.source.RemoteDorisScanNode;
import org.apache.doris.datasource.plugin.ConnectorWritePlanContext;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.datasource.scan.FileQueryScanNode;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.DistributionSpec;
import org.apache.doris.nereids.properties.DistributionSpecAllSingleton;
import org.apache.doris.nereids.properties.DistributionSpecAny;
import org.apache.doris.nereids.properties.DistributionSpecExecutionAny;
import org.apache.doris.nereids.properties.DistributionSpecExternalTableSinkHashPartitioned;
import org.apache.doris.nereids.properties.DistributionSpecExternalTableSinkUnPartitioned;
import org.apache.doris.nereids.properties.DistributionSpecGather;
import org.apache.doris.nereids.properties.DistributionSpecHash;
import org.apache.doris.nereids.properties.DistributionSpecHiveTableSinkHashPartitioned;
import org.apache.doris.nereids.properties.DistributionSpecHiveTableSinkUnPartitioned;
import org.apache.doris.nereids.properties.DistributionSpecMerge;
import org.apache.doris.nereids.properties.DistributionSpecOlapTableSinkHashPartitioned;
import org.apache.doris.nereids.properties.DistributionSpecReplicated;
import org.apache.doris.nereids.properties.DistributionSpecStorageAny;
import org.apache.doris.nereids.properties.DistributionSpecStorageGather;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.implementation.LogicalWindowToPhysicalWindow.WindowFrameGroup;
import org.apache.doris.nereids.rules.rewrite.MergeLimits;
import org.apache.doris.nereids.stats.StatsErrorEstimator;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.EqualPredicate;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WindowFrame;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.scalar.GroupingScalarFunction;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.AggMode;
import org.apache.doris.nereids.trees.plans.AggPhase;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.PartitionTopnPhase;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.algebra.Aggregate;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeOperation;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalJoin;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.AbstractPhysicalSort;
import org.apache.doris.nereids.trees.plans.physical.PhysicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.physical.PhysicalBaseExternalTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalBlackholeSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalConnectorTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDictionarySink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalDistribute;
import org.apache.doris.nereids.trees.plans.physical.PhysicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalExcept;
import org.apache.doris.nereids.trees.plans.physical.PhysicalExternalRowLevelDeleteSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFilter;
import org.apache.doris.nereids.trees.plans.physical.PhysicalGenerate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalIntersect;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterialize;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterializeFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterializeOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLazyMaterializeTVFScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalLimit;
import org.apache.doris.nereids.trees.plans.physical.PhysicalNestedLoopJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.trees.plans.physical.PhysicalQuickSort;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRecursiveUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRecursiveUnionAnchor;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRecursiveUnionProducer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalRepeat;
import org.apache.doris.nereids.trees.plans.physical.PhysicalResultSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSchemaScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSetOperation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalStorageLayerAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTopN;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWindow;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWorkTableReference;
import org.apache.doris.nereids.trees.plans.physical.RuntimeFilter;
import org.apache.doris.nereids.trees.plans.physical.TopnFilter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.util.AggregateUtils;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.GroupJoinFusionUtils;
import org.apache.doris.nereids.util.JoinUtils;
import org.apache.doris.nereids.util.RowStoreFetchChecker;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.AnalyticEvalNode;
import org.apache.doris.planner.AssertNumRowsNode;
import org.apache.doris.planner.BackendPartitionedSchemaScanNode;
import org.apache.doris.planner.BlackholeSink;
import org.apache.doris.planner.BucketedAggregationNode;
import org.apache.doris.planner.CTEScanNode;
import org.apache.doris.planner.DataPartition;
import org.apache.doris.planner.DataStreamSink;
import org.apache.doris.planner.DictionarySink;
import org.apache.doris.planner.DistributionMode;
import org.apache.doris.planner.EmptySetNode;
import org.apache.doris.planner.ExceptNode;
import org.apache.doris.planner.ExchangeNode;
import org.apache.doris.planner.GroupCommitBlockSink;
import org.apache.doris.planner.GroupJoinNode;
import org.apache.doris.planner.HashJoinNode;
import org.apache.doris.planner.IntersectNode;
import org.apache.doris.planner.JoinNodeBase;
import org.apache.doris.planner.MaterializationNode;
import org.apache.doris.planner.MultiCastDataSink;
import org.apache.doris.planner.MultiCastPlanFragment;
import org.apache.doris.planner.NestedLoopJoinNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.OlapTableSink;
import org.apache.doris.planner.PartitionSortNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.PluginDrivenTableSink;
import org.apache.doris.planner.RecursiveCteNode;
import org.apache.doris.planner.RecursiveCteScanNode;
import org.apache.doris.planner.RemoteOlapTableSink;
import org.apache.doris.planner.RepeatNode;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.planner.ResultSink;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.planner.SchemaScanNode;
import org.apache.doris.planner.SelectNode;
import org.apache.doris.planner.SetOperationNode;
import org.apache.doris.planner.SortNode;
import org.apache.doris.planner.TVFTableSink;
import org.apache.doris.planner.TableFunctionNode;
import org.apache.doris.planner.UnionNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.tablefunction.FileTableValuedFunction;
import org.apache.doris.tablefunction.HdfsTableValuedFunction;
import org.apache.doris.tablefunction.HttpTableValuedFunction;
import org.apache.doris.tablefunction.LocalTableValuedFunction;
import org.apache.doris.tablefunction.S3TableValuedFunction;
import org.apache.doris.tablefunction.TableValuedFunctionIf;
import org.apache.doris.thrift.TChangelogScanType;
import org.apache.doris.thrift.TExternalTableSinkWriterAssignment;
import org.apache.doris.thrift.TGroupJoinAggOutputMode;
import org.apache.doris.thrift.TGroupJoinAggSide;
import org.apache.doris.thrift.TPartitionType;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TResultSinkType;
import org.apache.doris.thrift.TSortInfo;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jspecify.annotations.NonNull;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Used to translate to physical plan generated by new optimizer to the plan fragments.
 * <STRONG>
 * ATTENTION:
 * Must always visit plan's children first when you implement a method to translate from PhysicalPlan to PlanNode.
 * </STRONG>
 */
public class PhysicalPlanTranslator extends DefaultPlanVisitor<PlanFragment, PlanTranslatorContext> {

    private static final Logger LOG = LogManager.getLogger(PhysicalPlanTranslator.class);
    private final StatsErrorEstimator statsErrorEstimator;
    private final PlanTranslatorContext context;

    public PhysicalPlanTranslator() {
        this(null, null);
    }

    public PhysicalPlanTranslator(PlanTranslatorContext context) {
        this(context, null);
    }

    public PhysicalPlanTranslator(PlanTranslatorContext context, StatsErrorEstimator statsErrorEstimator) {
        this.context = context;
        this.statsErrorEstimator = statsErrorEstimator;
    }

    /**
     * Translate Nereids Physical Plan tree to Stale Planner PlanFragment tree.
     *
     * @param physicalPlan Nereids Physical Plan tree
     * @return Stale Planner PlanFragment tree
     */
    public PlanFragment translatePlan(PhysicalPlan physicalPlan) {
        PlanFragment rootFragment = physicalPlan.accept(this, context);
        boolean canTranslateRootOutput = physicalPlan.getOutput().stream()
                .allMatch(slot -> context.findSlotRef(slot.getExprId()) != null);
        // Prefer the final physical output slots when they are fully bound.
        // If they are not bound, preserve the explicit root fragment output exprs installed by
        // child translation, e.g. for defer materialize topn followed by a projection.
        if (canTranslateRootOutput || CollectionUtils.isEmpty(rootFragment.getOutputExprs())) {
            rootFragment.setOutputExprs(translateOutputExprs(physicalPlan.getOutput()));
        }
        Collections.reverse(context.getPlanFragments());
        if (context.getSessionVariable() != null && context.getSessionVariable().forbidUnknownColStats) {
            Set<ScanNode> scans = context.getScanNodeWithUnknownColumnStats();
            if (!scans.isEmpty()) {
                StringBuilder builder = new StringBuilder();
                scans.forEach(builder::append);
                throw new AnalysisException("tables with unknown column stats: " + builder);
            }
        }
        for (ScanNode scanNode : context.getScanNodes()) {
            try {
                scanNode.finalizeForNereids();
            } catch (Exception e) {
                throw new RuntimeException(e.getMessage(), e);
            }
        }

        if (isSimpleQuery(physicalPlan)) {
            // the simple query maybe has two fragments or one fragment
            rootFragment.setForceSingleInstance();
            for (PlanFragment child : rootFragment.getChildren()) {
                child.setForceSingleInstance();
            }
        }
        return rootFragment;
    }

    /* ********************************************************************************************
     * distribute node
     * ******************************************************************************************** */

    @Override
    public PlanFragment visitPhysicalDistribute(PhysicalDistribute<? extends Plan> distribute,
            PlanTranslatorContext context) {
        Plan upstream = distribute.child(); // now they're in one fragment but will be split by ExchangeNode.
        // The exchange keeps the upstream fragment apart from any fragment-merging ancestor,
        // so an aggregate fused into BucketedAggregationNode below it is safe.
        int fragmentMergeChildDepth = context.enterExchangeBoundary();
        PlanFragment upstreamFragment;
        try {
            upstreamFragment = upstream.accept(this, context);
        } finally {
            context.exitExchangeBoundary(fragmentMergeChildDepth);
        }
        List<List<Expr>> upstreamDistributeExprs = getDistributeExprs(upstream);

        DistributionSpec targetDistribution = distribute.getDistributionSpec();

        // TODO: why need set streaming here? should remove this.
        if (upstreamFragment.getPlanRoot() instanceof AggregationNode && upstream instanceof PhysicalHashAggregate) {
            PhysicalHashAggregate<?> hashAggregate = (PhysicalHashAggregate<?>) upstream;
            if (hashAggregate.getAggPhase() == AggPhase.LOCAL
                    && hashAggregate.getAggMode() == AggMode.INPUT_TO_BUFFER) {
                AggregationNode aggregationNode = (AggregationNode) upstreamFragment.getPlanRoot();
                aggregationNode.setUseStreamingPreagg(hashAggregate.isMaybeUsingStream());
            }
        }
        // all PhysicalDistribute translate to ExchangeNode. upstream as input.
        ExchangeNode exchangeNode = new ExchangeNode(context.nextPlanNodeId(), upstreamFragment.getPlanRoot());
        updateLegacyPlanIdToPhysicalPlan(exchangeNode, distribute);
        List<ExprId> validOutputIds = distribute.getOutputExprIds();
        if (upstream instanceof PhysicalHashAggregate) {
            // we must add group by keys to output list,
            // otherwise we could not process aggregate's output without group by keys
            List<ExprId> keys = ((PhysicalHashAggregate<?>) upstream).getGroupByExpressions().stream()
                    .filter(SlotReference.class::isInstance)
                    .map(SlotReference.class::cast)
                    .map(SlotReference::getExprId)
                    .collect(Collectors.toList());
            keys.addAll(validOutputIds);
            validOutputIds = keys;
        }
        if (upstreamFragment instanceof MultiCastPlanFragment) {
            // TODO: remove this logic when we split to multi-window in logical window to physical window conversion
            MultiCastDataSink multiCastDataSink = (MultiCastDataSink) upstreamFragment.getSink();
            DataStreamSink dataStreamSink = multiCastDataSink.getDataStreamSinks().get(
                    multiCastDataSink.getDataStreamSinks().size() - 1);
            if (!(upstream instanceof PhysicalProject)) {
                List<Expr> projectionExprs = new ArrayList<>();
                PhysicalCTEConsumer consumer = getCTEConsumerChild(distribute);
                Preconditions.checkState(consumer != null, "consumer not found");
                for (Slot slot : distribute.getOutput()) {
                    projectionExprs.add(ExpressionTranslator.translate(consumer.getProducerSlot(slot), context));
                }
                TupleDescriptor projectionTuple = generateTupleDesc(distribute.getOutput(), null, context);
                dataStreamSink.setProjections(projectionExprs);
                dataStreamSink.setOutputTupleDesc(projectionTuple);
            }
        }
        // target data partition
        DataPartition targetDataPartition = toDataPartition(targetDistribution, validOutputIds, context);
        exchangeNode.setPartitionType(targetDataPartition.getType());
        exchangeNode.setDistributeExprLists(getDistributeExpr(distribute));
        exchangeNode.setChildrenDistributeExprLists(upstreamDistributeExprs);
        // its source partition is targetDataPartition. and outputPartition is UNPARTITIONED now, will be set when
        // visit its SinkNode
        PlanFragment downstreamFragment = new PlanFragment(context.nextFragmentId(), exchangeNode, targetDataPartition);
        downstreamFragment.setOutputExprs(translateOutputExprs(distribute.getOutput()));
        if (targetDistribution instanceof DistributionSpecGather
                || targetDistribution instanceof DistributionSpecStorageGather) {
            // gather to one instance
            exchangeNode.setNumInstances(1);
        } else if (targetDistribution instanceof DistributionSpecAllSingleton) {
            // instances number = BE number now. assign one by one later.
            //ATTN: this number MAY BE CHANGED when we do distributing because when we finished physical planning,
            // we got the source table version. and in distribute planning, basing on the src version we may find
            // there's some BE whose dictionary already have newest data we dont have to reload.
            int aliveBENumber = Env.getCurrentSystemInfo().getAllClusterBackends(true).size();
            exchangeNode.setNumInstances(aliveBENumber);
        } else { // not change instances
            exchangeNode.setNumInstances(upstreamFragment.getPlanRoot().getNumInstances());
        }

        // process multicast sink
        if (upstreamFragment instanceof MultiCastPlanFragment) {
            MultiCastDataSink multiCastDataSink = (MultiCastDataSink) upstreamFragment.getSink();
            DataStreamSink dataStreamSink = multiCastDataSink.getDataStreamSinks().get(
                    multiCastDataSink.getDataStreamSinks().size() - 1);
            exchangeNode.updateTupleIds(dataStreamSink.getOutputTupleDesc());
            dataStreamSink.setExchNodeId(exchangeNode.getId());
            dataStreamSink.setOutputPartition(targetDataPartition);
            downstreamFragment.addChild(upstreamFragment);
            ((MultiCastPlanFragment) upstreamFragment).addToDest(exchangeNode);

            CTEScanNode cteScanNode = context.getCteScanNodeMap().get(upstreamFragment.getFragmentId());
            Preconditions.checkState(cteScanNode != null, "cte scan node is null");
            cteScanNode.setFragment(upstreamFragment);
            cteScanNode.setPlanNodeId(exchangeNode.getId());
            context.getRuntimeTranslator().ifPresent(runtimeFilterTranslator ->
                    runtimeFilterTranslator.getContext().getPlanNodeIdToCTEDataSinkMap()
                            .put(cteScanNode.getId(), dataStreamSink));
        } else {
            /*
             * FragmentA (NodeA) ---> FragmentB (NodeB)
             * ↓
             * FragmentA (NodeA -> DataStreamSink) ---> FragmentB (ExchangeNode -> NodeB)
             *                                ↓-----------------------↑
             */
            upstreamFragment.setDestination(exchangeNode);
            // by exchange, upstreamFragment transform itselves partition to exchange's partition
            upstreamFragment.setOutputPartition(targetDataPartition);
            DataStreamSink streamSink = new DataStreamSink(exchangeNode.getId());
            streamSink.setOutputPartition(targetDataPartition);
            upstreamFragment.setSink(streamSink);
        }

        context.addPlanFragment(downstreamFragment);
        return downstreamFragment;
    }

    /* ********************************************************************************************
     * sink Node, in lexicographical order
     * ******************************************************************************************** */

    @Override
    public PlanFragment visitPhysicalBlackholeSink(PhysicalBlackholeSink<? extends Plan> physicalBlackholeSink,
            PlanTranslatorContext context) {
        PlanFragment planFragment = physicalBlackholeSink.child().accept(this, context);
        BlackholeSink blackholeSink = new BlackholeSink(planFragment.getPlanRoot().getId());
        planFragment.setSink(blackholeSink);
        return planFragment;
    }

    @Override
    public PlanFragment visitPhysicalTVFTableSink(PhysicalTVFTableSink<? extends Plan> tvfSink,
            PlanTranslatorContext context) {
        PlanFragment rootFragment = tvfSink.child().accept(this, context);
        rootFragment.setOutputPartition(DataPartition.UNPARTITIONED);
        TVFTableSink sink = new TVFTableSink(
                rootFragment.getPlanRoot().getId(),
                tvfSink.getTvfName(), tvfSink.getProperties(), tvfSink.getCols());
        try {
            sink.bindDataSink();
        } catch (Exception e) {
            throw new RuntimeException("Failed to bind TVF table sink: " + Util.getRootCauseMessage(e), e);
        }
        rootFragment.setSink(sink);
        return rootFragment;
    }

    @Override
    public PlanFragment visitPhysicalResultSink(PhysicalResultSink<? extends Plan> physicalResultSink,
            PlanTranslatorContext context) {
        PlanFragment planFragment = physicalResultSink.child().accept(this, context);
        TResultSinkType resultSinkType = context.getConnectContext() != null
                ? context.getConnectContext().getResultSinkType() : null;
        planFragment.setSink(new ResultSink(planFragment.getPlanRoot().getId(), resultSinkType,
                context.getConnectContext() != null && context.getSessionVariable().isArrowFlightSqlMapAsList()));
        return planFragment;
    }

    @Override
    public PlanFragment visitPhysicalDictionarySink(PhysicalDictionarySink<? extends Plan> dictionarySink,
            PlanTranslatorContext context) {
        // Scan(ABCD) DataStreamSink(ABCD) -> Exchange(ABCD) Sink(CB)
        // source partition is UNPARTITIONED set by exchange node.
        // TODO: after changed ABCD to DCB. check what exchange do here.
        PlanFragment rootFragment = dictionarySink.child().accept(this, context);
        rootFragment.setOutputPartition(DataPartition.UNPARTITIONED); // only used for explain string
        // set rootFragment output expr

        DictionarySink sink = new DictionarySink(dictionarySink.getDictionary(), dictionarySink.allowAdaptiveLoad(),
                dictionarySink.getCols().stream().map(Column::getName).collect(Collectors.toList()));
        rootFragment.setSink(sink);
        return rootFragment;
    }

    @Override
    public PlanFragment visitPhysicalOlapTableSink(PhysicalOlapTableSink<? extends Plan> olapTableSink,
            PlanTranslatorContext context) {
        PlanFragment rootFragment = olapTableSink.child().accept(this, context);
        rootFragment.setOutputPartition(DataPartition.UNPARTITIONED);

        HashSet<String> partialUpdateCols = new HashSet<>();
        boolean isPartialUpdate = olapTableSink.isPartialUpdate();
        if (isPartialUpdate) {
            for (Column col : olapTableSink.getCols()) {
                partialUpdateCols.add(col.getName());
            }
        }
        TupleDescriptor olapTuple = generateTupleDesc(olapTableSink.getTargetTableSlots(),
                olapTableSink.getTargetTable(), context);
        List<Expr> partitionExprs = olapTableSink.getPartitionExprList().stream()
                .map(e -> ExpressionTranslator.translate(e, context)).collect(Collectors.toList());
        Map<Long, Expr> syncMvWhereClauses = new HashMap<>();
        for (Entry<Long, Expression> entry : olapTableSink.getSyncMvWhereClauses().entrySet()) {
            syncMvWhereClauses.put(entry.getKey(), ExpressionTranslator.translate(entry.getValue(), context));
        }
        OlapTableSink sink;
        OlapTable targetTable = olapTableSink.getTargetTable();
        if (targetTable instanceof RemoteOlapTable) {
            if (context.getConnectContext().isGroupCommit()) {
                throw new RuntimeException("remote olap table do not support group commit");
            }
            sink = new RemoteOlapTableSink(
                    (RemoteOlapTable) targetTable,
                    olapTuple,
                    olapTableSink.getPartitionIds().isEmpty() ? null : olapTableSink.getPartitionIds(),
                    partitionExprs, syncMvWhereClauses);
        } else if (context.getConnectContext().isGroupCommit()) {
            sink = new GroupCommitBlockSink(targetTable, olapTuple,
                    targetTable.getPartitionIds(),
                    partitionExprs, syncMvWhereClauses,
                    context.getSessionVariable().getGroupCommit(),
                    ConnectContext.get().getSessionVariable().getEnableInsertStrict() ? 0
                            : ConnectContext.get().getSessionVariable().getInsertMaxFilterRatio());
        } else {
            sink = new OlapTableSink(
                    targetTable,
                    olapTuple,
                    olapTableSink.getPartitionIds().isEmpty() ? null : olapTableSink.getPartitionIds(),
                    partitionExprs, syncMvWhereClauses
            );
        }
        sink.setPartialUpdateInputColumns(isPartialUpdate, partialUpdateCols);
        if (isPartialUpdate) {
            sink.setPartialUpdateNewRowPolicy(olapTableSink.getPartialUpdateNewRowPolicy());
        }
        rootFragment.setSink(sink);

        return rootFragment;
    }

    @Override
    public PlanFragment visitPhysicalExternalRowLevelDeleteSink(
            PhysicalExternalRowLevelDeleteSink<? extends Plan> deleteSink, PlanTranslatorContext context) {
        PlanFragment rootFragment = deleteSink.child().accept(this, context);
        rootFragment.setOutputPartition(DataPartition.UNPARTITIONED);
        // The DELETE target is a PluginDrivenExternalTable: route through the connector's
        // PluginDrivenTableSink with WriteOperation.DELETE so the connector's planWrite emits its
        // TIcebergDeleteSink dialect. No output-expr / materialized-name loop is needed: the row id reaches
        // BE as the __DORIS_ICEBERG_ROWID_COL__ block column (a real hidden column), and viceberg_delete_sink
        // resolves it by block-name, not by output-expr name.
        rootFragment.setSink(buildPluginRowLevelDmlSink(deleteSink, WriteOperation.DELETE,
                false, false, deleteSink.getBoundWriteMetadataIdentity(), context));
        return rootFragment;
    }

    @Override
    public PlanFragment visitPhysicalExternalRowLevelMergeSink(
            PhysicalExternalRowLevelMergeSink<? extends Plan> mergeSink, PlanTranslatorContext context) {
        PlanFragment rootFragment = mergeSink.child().accept(this, context);
        rootFragment.setOutputPartition(DataPartition.UNPARTITIONED);
        // BE's viceberg_merge_sink resolves the operation / row-id columns by the output-expr names
        // (TPlanFragment.output_exprs), which are the sink-input slots' col_names — independent of the sink
        // dialect. The synthesized operation column has no backing Column, so its slot col_name is empty
        // unless we materialize the label here; this must happen before the sink is built (the connector
        // receives only ConnectorColumns + table metadata and cannot recover the slot hint).
        List<Expr> outputExprs = Lists.newArrayList();
        for (Slot slot : mergeSink.getOutput()) {
            SlotRef slotRef = Objects.requireNonNull(context.findSlotRef(slot.getExprId()),
                    "Missing slot ref for iceberg merge sink output");
            SlotDescriptor slotDesc = slotRef.getDesc();
            if (slotDesc != null && slotDesc.getColumn() == null) {
                String label = slotDesc.getLabel();
                if (label != null && !label.isEmpty()) {
                    if (MergeOperation.OPERATION_COLUMN.equalsIgnoreCase(label)
                            || Column.ICEBERG_ROWID_COL.equalsIgnoreCase(label)) {
                        slotDesc.setMaterializedColumnName(label);
                    }
                }
            }
            outputExprs.add(slotRef);
        }
        rootFragment.setOutputExprs(outputExprs);
        // UPDATE and SQL MERGE share the plugin BE sink dialect, but their per-operation connector
        // behavior differs. The existing SQL-MERGE cardinality requirement is set only by the MERGE
        // builder, so preserve the statement identity when selecting the connector write operation.
        WriteOperation rowLevelOperation = mergeSink.isRequireMergeCardinalityCheck()
                ? WriteOperation.MERGE : WriteOperation.UPDATE;
        rootFragment.setSink(buildPluginRowLevelDmlSink(mergeSink, rowLevelOperation,
                mergeSink.isWritesDataFiles(), mergeSink.isRequireMergeCardinalityCheck(),
                mergeSink.getBoundWriteMetadataIdentity(), context));
        return rootFragment;
    }

    /**
     * Builds the plugin-driven sink for an iceberg row-level DML (DELETE / UPDATE / MERGE) whose target has
     * been flipped to a {@link PluginDrivenExternalTable}. Mirrors {@link #visitPhysicalConnectorTableSink}'s
     * connector resolution (catalog -&gt; connector -&gt; metadata -&gt; pinned table handle) but threads the
     * given {@link WriteOperation} so the connector's {@code planWrite} dispatches to its DELETE / MERGE BE sink
     * dialect ({@code TIcebergDeleteSink} / {@code TIcebergMergeSink}) instead of the INSERT dialect. A
     * row-level DML has no engine write-sort ({@code writeSortInfo == null}): DELETE is unsorted and MERGE
     * carries its sort inside the connector's {@code TIcebergMergeSink.sort_fields}. The statement's MVCC read
     * snapshot is pinned onto the write handle (reusing the scan-side pin, Fix B) so the connector's RowDelta
     * re-derives its deletes from the same snapshot the scan read.
     */
    private PluginDrivenTableSink buildPluginRowLevelDmlSink(
            PhysicalBaseExternalTableSink<? extends Plan> sink, WriteOperation writeOperation,
            boolean writesDataFiles, boolean requireMergeCardinalityCheck,
            String boundWriteMetadataIdentity, PlanTranslatorContext context) {
        PluginDrivenExternalTable targetTable = (PluginDrivenExternalTable) sink.getTargetTable();
        PluginDrivenExternalCatalog catalog = (PluginDrivenExternalCatalog) targetTable.getCatalog();

        Connector connector = catalog.getConnector();
        ConnectorSession connSession = catalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(connSession, connector);

        // Convert the WHOLE type, not just its primitive tag: a row-level DML always carries the hidden
        // __DORIS_ICEBERG_ROWID_COL__ STRUCT, and the target may hold ARRAY/MAP/STRUCT data columns.
        // Naming only the tag would drop the children and yield a childless (invalid) complex type.
        List<ConnectorColumn> connectorColumns = sink.getCols().stream()
                .map(PhysicalPlanTranslator::toWriteConnectorColumn)
                .collect(java.util.stream.Collectors.toList());

        // Resolve the table handle first so BOTH the write-admission gate and the write provider are chosen
        // per-table (a heterogeneous gateway routes iceberg-on-HMS to its sibling by the handle type);
        // byte-identical for every single-format connector (the per-handle overloads default to connector-level).
        ConnectorTableHandle providerTableHandle = metadata.getTableHandle(connSession,
                targetTable.getRemoteDbName(), targetTable.getRemoteName())
                .orElseThrow(() -> new AnalysisException(
                        "Table not found: " + targetTable.getRemoteDbName()
                                + "." + targetTable.getRemoteName()
                                + " in catalog " + catalog.getName()));
        // The provider both admits the operation and plans the sink, so resolve it once: several connectors
        // build a fresh provider per call and iceberg's construction reaches the live remote catalog.
        ConnectorWritePlanProvider writePlanProvider = connector.getWritePlanProvider(providerTableHandle);
        Set<WriteOperation> writeOps = writePlanProvider == null
                ? EnumSet.noneOf(WriteOperation.class)
                : writePlanProvider.supportedOperations();
        if (!writeOps.contains(writeOperation)) {
            throw new AnalysisException(
                    "Connector '" + catalog.getName() + "' (type: " + catalog.getType()
                            + ") does not support " + writeOperation + " row-level DML");
        }
        // writeSortInfo == null: a row-level DML has no engine-resolved write sort (MERGE's sort lives in the
        // connector's TIcebergMergeSink.sort_fields, DELETE is unsorted).
        return new PluginDrivenTableSink(targetTable, writePlanProvider, connSession,
                providerTableHandle, connectorColumns, connectorColumns, null, writeOperation,
                writesDataFiles, requireMergeCardinalityCheck, boundWriteMetadataIdentity, metadata,
                context.getBeExecVersion());
    }

    @Override
    public PlanFragment visitPhysicalConnectorTableSink(
            PhysicalConnectorTableSink<? extends Plan> connectorTableSink,
            PlanTranslatorContext context) {
        PlanFragment rootFragment = connectorTableSink.child().accept(this, context);
        rootFragment.setOutputPartition(DataPartition.UNPARTITIONED);

        PluginDrivenExternalTable targetTable =
                (PluginDrivenExternalTable) connectorTableSink.getTargetTable();
        PluginDrivenExternalCatalog catalog =
                (PluginDrivenExternalCatalog) targetTable.getCatalog();
        ConnectorWritePlanContext writePlanContext = connectorTableSink.getWritePlanContext();
        ConnectorSession connSession = writePlanContext.getSession();
        ConnectorMetadata metadata = writePlanContext.getMetadata();

        // Convert sink columns to connector columns for INSERT SQL generation. The whole type is
        // converted (see the row-level DML arm): a bare primitive tag drops an ARRAY/MAP/STRUCT
        // column's children and yields a childless, invalid complex type.
        List<ConnectorColumn> connectorColumns = connectorTableSink.getCols().stream()
                .map(PhysicalPlanTranslator::toWriteConnectorColumn)
                .collect(java.util.stream.Collectors.toList());
        List<ConnectorColumn> boundTargetColumns = connectorTableSink.getBoundTargetSchema().stream()
                .map(PhysicalPlanTranslator::toWriteConnectorColumn)
                .collect(java.util.stream.Collectors.toList());
        // Sort ordinals are consumed against the sink output. BindSink puts positional writes in physical
        // bound-schema order, while name-mapped writes keep user order. Preserve that coordinate space so
        // partial/static INSERTs cannot sort another slot.
        List<ConnectorColumn> boundOutputColumns = writePlanContext.requiresFullSchemaWriteOrder()
                ? connectorTableSink.getBoundTargetSchema().stream()
                        .map(PhysicalPlanTranslator::toWriteConnectorColumn)
                        .collect(java.util.stream.Collectors.toList())
                : connectorColumns;

        // Every write-capable connector builds its own opaque TDataSink via its write-plan
        // provider (jdbc / maxcompute / iceberg). A connector whose declared write operations do
        // not include INSERT does not support writes.
        // Resolve the table handle first so BOTH the INSERT-admission gate and the write provider are chosen
        // per-table (a heterogeneous gateway routes iceberg-on-HMS to its sibling by the handle type);
        // byte-identical for every single-format connector (the per-handle overloads default to connector-level).
        ConnectorTableHandle providerTableHandle = writePlanContext.getTableHandle();
        ConnectorWritePlanProvider writePlanProvider = writePlanContext.getProvider();
        WriteOperation writeOperation = connectorWriteOperation(connectorTableSink);
        if (writePlanProvider == null
                || !writePlanProvider.supportedOperations().contains(writeOperation)) {
            throw new AnalysisException(
                    "Connector '" + catalog.getName() + "' (type: " + catalog.getType()
                            + ") does not support " + writeOperation + " operations");
        }

        // Preserve the generation captured from the exact remote table load that supplied the bound schema.
        // A live lookup here would silently move the fence after a concurrent drop/recreate.
        String boundWriteMetadataIdentity = connectorTableSink.getBoundWriteMetadataIdentity();
        // The connector declares its write-sort columns (e.g. an iceberg WRITE ORDERED BY) as positions
        // into the sink's full-schema output; the engine resolves them to bound slots and builds the
        // TSortInfo here (the connector's planWrite has no bound exprs). Empty for connectors with no
        // write sort (jdbc/maxcompute) -> null, byte-identical unsorted sink.
        TSortInfo writeSortInfo = buildConnectorWriteSortInfo(
                writePlanProvider.getWriteSortColumns(connSession, providerTableHandle, boundOutputColumns),
                connectorTableSink, context);

        // The write list can omit explicit/static-partition columns, but schema-drift validation must
        // retain the complete generation captured by BindSink instead of comparing that subset.
        PluginDrivenTableSink providerSink = new PluginDrivenTableSink(targetTable,
                writePlanProvider, connSession, providerTableHandle, connectorColumns,
                boundTargetColumns, writeSortInfo, writeOperation, true, false,
                boundWriteMetadataIdentity, metadata, context.getBeExecVersion());
        rootFragment.setSink(providerSink);
        return rootFragment;
    }

    private WriteOperation connectorWriteOperation(PhysicalConnectorTableSink<?> sink) {
        if (sink.getDmlCommandType() == null) {
            // Legacy connector sinks do not carry a DML command type. Preserve their existing
            // INSERT/REWRITE admission behavior while row-level sinks pass an explicit type.
            return sink.isRewrite() ? WriteOperation.REWRITE : WriteOperation.INSERT;
        }
        switch (sink.getDmlCommandType()) {
            case DELETE:
                return WriteOperation.DELETE;
            case UPDATE:
                return WriteOperation.UPDATE;
            case MERGE:
                return WriteOperation.MERGE;
            default:
                return sink.isRewrite() ? WriteOperation.REWRITE : WriteOperation.INSERT;
        }
    }

    private static ConnectorColumn toWriteConnectorColumn(Column column) {
        // Use the shared recursive conversion so write validation receives nested field identities as well
        // as the root id; rebuilding only the root silently accepted drop-and-recreate nested fields.
        return ConnectorColumnConverter.toConnectorColumn(column);
    }

    private TSortInfo buildConnectorWriteSortInfo(List<ConnectorWriteSortColumn> sortColumns,
            PhysicalConnectorTableSink<? extends Plan> connectorTableSink, PlanTranslatorContext context) {
        // null == no write sort order -> no TSortInfo (jdbc/maxcompute, unsorted iceberg). A non-null
        // list (even empty) means the target has a sort order, so emit a TSortInfo (empty ordering for a
        // sort order with no engine-resolvable column), matching legacy's unconditional setSortInfo.
        if (sortColumns == null) {
            return null;
        }
        List<Expr> orderingExprs = Lists.newArrayList();
        List<Boolean> isAscOrder = Lists.newArrayList();
        List<Boolean> nullsFirst = Lists.newArrayList();
        int outputOffset = connectorTableSink.hasRowOperationColumn() ? 1 : 0;
        for (ConnectorWriteSortColumn sortColumn : sortColumns) {
            orderingExprs.add(context.findSlotRef(
                    connectorTableSink.getOutput().get(
                            sortColumn.getColumnIndex() + outputOffset).getExprId()));
            isAscOrder.add(sortColumn.isAsc());
            nullsFirst.add(sortColumn.isNullsFirst());
        }
        return new SortInfo(orderingExprs, isAscOrder, nullsFirst, null).toThrift();
    }

    @Override
    public PlanFragment visitPhysicalFileSink(PhysicalFileSink<? extends Plan> fileSink,
            PlanTranslatorContext context) {
        PlanFragment sinkFragment = fileSink.child().accept(this, context);
        OutFileClause outFile = new OutFileClause(
                fileSink.getFilePath(),
                fileSink.getFormat(),
                fileSink.getProperties()
        );

        List<Expr> outputExprs = translateOutputExprs(fileSink.getOutput());
        sinkFragment.setOutputExprs(outputExprs);

        // generate colLabels
        List<String> labels = fileSink.getOutput().stream().map(NamedExpression::getName).collect(Collectors.toList());

        // TODO: should not call legacy planner analyze in Nereids
        try {
            outFile.analyze(outputExprs, labels);
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e.getCause());
        }
        ResultFileSink resultFileSink = new ResultFileSink(sinkFragment.getPlanRoot().getId(), outFile,
                (ArrayList<String>) labels);

        sinkFragment.setSink(resultFileSink);
        return sinkFragment;
    }

    /* ********************************************************************************************
     * scan Node, in lexicographical order
     * ******************************************************************************************** */

    @Override
    public PlanFragment visitPhysicalFileScan(PhysicalFileScan fileScan, PlanTranslatorContext context) {
        List<Slot> slots = fileScan.getOutput();
        ExternalTable table = fileScan.getTable();
        TupleDescriptor tupleDescriptor = generateTupleDesc(slots, table, context);

        SessionVariable sv = ConnectContext.get().getSessionVariable();
        // TODO(cmy): determine the needCheckColumnPriv param
        ScanNode scanNode;
        // Plugin-driven (SPI) tables are matched first; the connector-specific
        // instanceof branches below are migration-period fallbacks that get removed
        // as each connector lands on the SPI in P3-P7.
        if (table instanceof PluginDrivenExternalTable) {
            PluginDrivenExternalCatalog pluginCatalog =
                    (PluginDrivenExternalCatalog) table.getCatalog();
            PluginDrivenScanNode pluginScanNode = PluginDrivenScanNode.create(context.nextPlanNodeId(),
                    tupleDescriptor, false, sv, context.getScanContext(), pluginCatalog,
                    ((PluginDrivenExternalTable) table));
            // Forward the pruned partitions so the connector reads only the surviving partitions
            // (mirrors the legacy MaxCompute / Hive branches below).
            pluginScanNode.setSelectedPartitions(fileScan.getSelectedPartitions());
            if (fileScan instanceof PhysicalLazyMaterializeFileScan) {
                pluginScanNode.setTopnLazyMaterializedColumns(
                        lazyColumnNames(((PhysicalLazyMaterializeFileScan) fileScan).getLazySlots()));
            }
            fileScan.getVectorSearch().ifPresent(pluginScanNode::setVectorSearch);
            // Forward TABLESAMPLE (mirrors the legacy Hive branch below). Whether it is actually applied
            // is decided in PluginDrivenScanNode by the connector's supportsTableSample() capability: a
            // connector whose split ranges carry byte lengths (Hive) samples; the others no-op with a
            // warning. Without this forward the sample is silently dropped and the query scans the full table.
            if (fileScan.getTableSample().isPresent()) {
                pluginScanNode.setTableSample(new TableSample(fileScan.getTableSample().get().isPercent,
                        fileScan.getTableSample().get().sampleValue, fileScan.getTableSample().get().seek));
            }
            scanNode = pluginScanNode;
        } else if (table instanceof RemoteDorisExternalTable) {
            scanNode = new RemoteDorisScanNode(context.nextPlanNodeId(), tupleDescriptor, false, sv,
                    context.getScanContext());
        } else {
            throw new RuntimeException("do not support table type " + table.getType());
        }
        if (scanNode instanceof FileQueryScanNode) {
            FileQueryScanNode fileQueryScanNode = (FileQueryScanNode) scanNode;
            fileScan.getTableSnapshot().ifPresent(fileQueryScanNode::setQueryTableSnapshot);
            fileScan.getScanParams().ifPresent(fileQueryScanNode::setScanParams);
        }
        scanNode.setDistributeExprLists(getDistributeExpr(fileScan));
        return getPlanFragmentForPhysicalFileScan(fileScan, context, scanNode);
    }

    @Override
    public PlanFragment visitPhysicalEmptyRelation(PhysicalEmptyRelation emptyRelation, PlanTranslatorContext context) {
        List<Slot> output = emptyRelation.getOutput();
        TupleDescriptor tupleDescriptor = generateTupleDesc(output, null, context);
        for (Slot slot : output) {
            SlotRef slotRef = context.findSlotRef(slot.getExprId());
            slotRef.setLabel(slot.getName());
        }

        ArrayList<TupleId> tupleIds = new ArrayList<>();
        tupleIds.add(tupleDescriptor.getId());
        EmptySetNode emptySetNode = new EmptySetNode(context.nextPlanNodeId(), tupleIds);
        emptySetNode.setNereidsId(emptyRelation.getId());
        context.getNereidsIdToPlanNodeIdMap().put(emptyRelation.getId(), emptySetNode.getId());
        PlanFragment planFragment = createPlanFragment(emptySetNode,
                DataPartition.UNPARTITIONED, emptyRelation);
        context.addPlanFragment(planFragment);
        emptySetNode.setDistributeExprLists(getDistributeExpr(emptyRelation));
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), emptyRelation);
        return planFragment;
    }

    @NotNull
    private PlanFragment getPlanFragmentForPhysicalFileScan(PhysicalFileScan fileScan, PlanTranslatorContext context,
            ScanNode scanNode) {
        scanNode.setEnableConditionCache(true);
        scanNode.setNereidsId(fileScan.getId());
        context.getNereidsIdToPlanNodeIdMap().put(fileScan.getId(), scanNode.getId());
        scanNode.setPushDownAggNoGrouping(context.getRelationPushAggOp(fileScan.getRelationId()));
        scanNode.setPushDownCountSlotIds(context.getRelationPushCountArgumentExprIds(fileScan.getRelationId())
                .stream()
                .map(exprId -> Objects.requireNonNull(context.findSlotRef(exprId),
                        "missing slot for pushed-down COUNT argument " + exprId).getSlotId())
                .collect(Collectors.toList()));
        scanNode.setHasPartitionPredicate(fileScan.hasPartitionPredicate());

        if (fileScan.getStats() != null) {
            scanNode.setCardinality((long) fileScan.getStats().getRowCount());
        }
        Utils.execWithUncheckedException(scanNode::init);
        context.addScanNode(scanNode, fileScan);
        translateRuntimeFilter(fileScan, scanNode, context);
        // Create PlanFragment
        DataPartition dataPartition = DataPartition.RANDOM;
        PlanFragment planFragment = createPlanFragment(scanNode, dataPartition, fileScan);
        context.addPlanFragment(planFragment);
        scanNode.setDistributeExprLists(getDistributeExpr(fileScan));
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), fileScan);
        return planFragment;
    }

    // ODBC scan removed: ENGINE=ODBC is no longer supported

    @Override
    public PlanFragment visitPhysicalOlapScan(PhysicalOlapScan olapScan, PlanTranslatorContext context) {
        return computePhysicalOlapScan(olapScan, context);
    }

    private PlanFragment computePhysicalOlapScan(PhysicalOlapScan olapScan, PlanTranslatorContext context) {
        List<Slot> slots = olapScan.getOutput();
        OlapTable olapTable = olapScan.getTable();
        // generate real output tuple
        TupleDescriptor tupleDescriptor = generateTupleDesc(slots, olapTable, context);
        List<SlotDescriptor> slotDescriptors = tupleDescriptor.getSlots();

        // put virtual column expr into slot desc
        Map<ExprId, Expression> slotToVirtualColumnMap = olapScan.getSlotToVirtualColumnMap();
        for (SlotDescriptor slotDescriptor : slotDescriptors) {
            ExprId exprId = context.findExprId(slotDescriptor.getId());
            if (slotToVirtualColumnMap.containsKey(exprId)) {
                slotDescriptor.setVirtualColumn(ExpressionTranslator.translate(
                        slotToVirtualColumnMap.get(exprId), context));
                context.getVirtualColumnIds().add(slotDescriptor.getId());
            }
        }

        // generate base index tuple because this fragment partitioned expr relay on slots of based index
        if (olapScan.getSelectedIndexId() != olapScan.getTable().getBaseIndexId()) {
            generateTupleDesc(olapScan.getBaseOutputs(), olapTable, context);
        }

        OlapScanNode olapScanNode = new OlapScanNode(context.nextPlanNodeId(), tupleDescriptor, "OlapScanNode",
                context.getScanContext());
        olapScanNode.setEnableConditionCache(
                !ExpressionUtils.containsNonCacheableExpression(olapScan.getVirtualColumns()));
        olapScanNode.setNereidsId(olapScan.getId());
        context.getNereidsIdToPlanNodeIdMap().put(olapScan.getId(), olapScanNode.getId());
        olapScanNode.setDistributeExprLists(getDistributeExpr(olapScan));

        // translate score topn info
        if (!olapScan.getScoreOrderKeys().isEmpty()) {
            TupleDescriptor scoreSortTuple = olapScanNode.getTupleDesc();
            final SortInfo scoreSortInfo = getSortInfo(olapScan.getScoreOrderKeys(), context,
                    scoreSortTuple);
            olapScanNode.setScoreSortInfo(scoreSortInfo);
        }
        if (olapScan.getScoreLimit().isPresent()) {
            olapScanNode.setScoreSortLimit(olapScan.getScoreLimit().get());
        }
        if (olapScan.getScoreRangeInfo().isPresent()) {
            olapScanNode.setScoreRangeInfo(olapScan.getScoreRangeInfo().get());
        }

        // translate ann topn info
        if (!olapScan.getAnnOrderKeys().isEmpty()) {
            TupleDescriptor annSortTuple = olapScanNode.getTupleDesc();
            final SortInfo annSortInfo = getSortInfo(olapScan.getAnnOrderKeys(), context, annSortTuple);
            olapScanNode.setAnnSortInfo(annSortInfo);
        }
        if (olapScan.getAnnLimit().isPresent()) {
            olapScanNode.setAnnSortLimit(olapScan.getAnnLimit().get());
        }

        // TODO: move all node set cardinality into one place
        if (olapScan.getStats() != null) {
            // NOTICE: we should not set stats row count
            //   because it is whole table cardinality and will break block rules.
            // olapScanNode.setCardinality((long) olapScan.getStats().getRowCount());
            if (context.getSessionVariable() != null && context.getSessionVariable().forbidUnknownColStats) {
                for (int i = 0; i < slots.size(); i++) {
                    SlotReference slot = (SlotReference) slots.get(i);
                    boolean inVisibleCol = slot.getOriginalColumn().isPresent()
                            && StatisticConstants.shouldIgnoreCol(olapTable, slot.getOriginalColumn().get());
                    if (olapScan.getStats().findColumnStatistics(slot).isUnKnown()
                            && !isComplexDataType(slot.getDataType())
                            && !StatisticConstants.isSystemTable(olapTable)
                            && !inVisibleCol) {
                        context.addUnknownStatsColumn(olapScanNode, slotDescriptors.get(i).getId());
                    }
                }
            }
        }
        // TODO: Do we really need tableName here?
        olapScanNode.setSelectedPartitionIds(olapScan.getSelectedPartitionIds());
        olapScanNode.setHasPartitionPredicate(olapScan.hasPartitionPredicate());
        olapScanNode.setNereidsPrunedTabletIds(new LinkedHashSet<>(olapScan.getSelectedTabletIds()));
        if (olapScan.getTableSample().isPresent()) {
            olapScanNode.setTableSample(new TableSample(olapScan.getTableSample().get().isPercent,
                    olapScan.getTableSample().get().sampleValue, olapScan.getTableSample().get().seek));
        }

        // TODO:  remove this switch?
        switch (olapScan.getTable().getKeysType()) {
            case AGG_KEYS:
            case UNIQUE_KEYS:
            case DUP_KEYS:
                PreAggStatus preAgg = olapScan.getPreAggStatus();
                olapScanNode.setSelectedIndexInfo(olapScan.getSelectedIndexId(), preAgg.isOn(),
                        preAgg.getOffReason());
                break;
            default:
                throw new RuntimeException("Not supported key type: " + olapScan.getTable().getKeysType());
        }

        // apply change scan info if present
        if (olapScan.getScanParams().isPresent()) {
            olapScanNode.setScanParams(olapScan.getScanParams().get());
        }

        // create scan range
        Utils.execWithUncheckedException(olapScanNode::init);
        context.addScanNode(olapScanNode, olapScan);

        translateRuntimeFilter(olapScan, olapScanNode, context);

        olapScanNode.setPushDownAggNoGrouping(context.getRelationPushAggOp(olapScan.getRelationId()));
        // Create PlanFragment
        // TODO: use a util function to convert distribution to DataPartition
        DataPartition dataPartition = DataPartition.RANDOM;
        if (olapScan.getDistributionSpec() instanceof DistributionSpecHash) {
            DistributionSpecHash distributionSpecHash = (DistributionSpecHash) olapScan.getDistributionSpec();
            List<Expr> partitionExprs = distributionSpecHash.getOrderedShuffledColumns().stream()
                    .map(context::findSlotRef).collect(Collectors.toList());
            dataPartition = new DataPartition(TPartitionType.HASH_PARTITIONED, partitionExprs);
        }
        if (olapScan.getStats() != null) {
            olapScanNode.setCardinality((long) olapScan.getStats().getRowCount());
        }
        // TODO: maybe we could have a better way to create fragment
        PlanFragment planFragment = createPlanFragment(olapScanNode, dataPartition, olapScan);
        context.addPlanFragment(planFragment);
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), olapScan);
        return planFragment;
    }

    private void translateRuntimeFilter(PhysicalRelation physicalRelation, ScanNode scanNode,
            PlanTranslatorContext context) {
        if (context.getRuntimeTranslator().isPresent()) {
            RuntimeFilterTranslator runtimeFilterTranslator = context.getRuntimeTranslator().get();
            for (Slot slot : runtimeFilterTranslator.getContext().getTargetListByScan(physicalRelation)) {
                runtimeFilterTranslator.translateRuntimeFilterTarget(slot, scanNode, context);
            }
        }

        context.getTopnFilterContext().translateTarget(physicalRelation, scanNode, context);
    }

    @Override
    public PlanFragment visitPhysicalOneRowRelation(PhysicalOneRowRelation oneRowRelation,
            PlanTranslatorContext context) {
        List<Slot> slots = oneRowRelation.getOutput();
        TupleDescriptor oneRowTuple = generateTupleDesc(slots, null, context);

        List<Expr> legacyExprs = Lists.newArrayList();
        for (NamedExpression namedExpression : oneRowRelation.getProjects()) {
            legacyExprs.add(ExpressionTranslator.translate(namedExpression, context));
        }
        List<List<Expr>> materializedConstExprLists = Lists.newArrayList();
        materializedConstExprLists.add(legacyExprs);

        UnionNode unionNode = new UnionNode(context.nextPlanNodeId(), oneRowTuple.getId());
        unionNode.setNereidsId(oneRowRelation.getId());
        context.getNereidsIdToPlanNodeIdMap().put(oneRowRelation.getId(), unionNode.getId());
        unionNode.setCardinality(1L);
        unionNode.setMaterializedConstExprLists(materializedConstExprLists);

        PlanFragment planFragment = createPlanFragment(unionNode, DataPartition.UNPARTITIONED, oneRowRelation);
        context.addPlanFragment(planFragment);
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), oneRowRelation);

        unionNode.setDistributeExprLists(getDistributeExpr(oneRowRelation));
        return planFragment;
    }

    @Override
    public PlanFragment visitPhysicalSchemaScan(PhysicalSchemaScan schemaScan, PlanTranslatorContext context) {
        TableIf table = schemaScan.getTable();
        List<Slot> slots = ImmutableList.copyOf(schemaScan.getOutput());
        TupleDescriptor tupleDescriptor = generateTupleDesc(slots, table, context);

        // For the information_schema.rowsets table, the scan fragment needs to be sent to all BEs.
        // For other information_schema tables, the scan fragment only needs to be sent to one of the BEs.
        SchemaScanNode scanNode = null;
        if (BackendPartitionedSchemaScanNode.isBackendPartitionedSchemaTable(
                table.getName())) {
            scanNode = new BackendPartitionedSchemaScanNode(context.nextPlanNodeId(), table, tupleDescriptor,
                    schemaScan.getSchemaCatalog().orElse(null), schemaScan.getSchemaDatabase().orElse(null),
                    schemaScan.getSchemaTable().orElse(null),
                    translateToExprs(schemaScan.getFrontendConjuncts(), context), context.getScanContext());
        } else {
            scanNode = new SchemaScanNode(context.nextPlanNodeId(), tupleDescriptor,
                    schemaScan.getSchemaCatalog().orElse(null), schemaScan.getSchemaDatabase().orElse(null),
                    schemaScan.getSchemaTable().orElse(null), translateToExprs(schemaScan.getFrontendConjuncts(),
                    context), context.getScanContext());
        }
        scanNode.setNereidsId(schemaScan.getId());
        context.getNereidsIdToPlanNodeIdMap().put(schemaScan.getId(), scanNode.getId());

        translateRuntimeFilter(schemaScan, scanNode, context);

        context.addScanNode(scanNode, schemaScan);
        PlanFragment planFragment = createPlanFragment(scanNode, DataPartition.RANDOM, schemaScan);
        context.addPlanFragment(planFragment);
        scanNode.setDistributeExprLists(getDistributeExpr(schemaScan));
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), schemaScan);
        return planFragment;
    }

    @Override
    public PlanFragment visitPhysicalWorkTableReference(PhysicalWorkTableReference workTableReference,
            PlanTranslatorContext context) {
        List<Slot> slots = ImmutableList.copyOf(workTableReference.getOutput());
        TupleDescriptor tupleDescriptor = generateTupleDesc(slots, null, context);
        RecursiveCteScanNode scanNode = new RecursiveCteScanNode(workTableReference.getTableName(),
                context.nextPlanNodeId(), tupleDescriptor);
        scanNode.setNereidsId(workTableReference.getId());
        context.getNereidsIdToPlanNodeIdMap().put(workTableReference.getId(), scanNode.getId());

        PlanFragment planFragment = createPlanFragment(scanNode, DataPartition.RANDOM, workTableReference);
        context.addPlanFragment(planFragment);
        scanNode.setDistributeExprLists(getDistributeExpr(workTableReference));
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), workTableReference);
        return planFragment;
    }

    private List<Expr> translateToExprs(List<Expression> expressions, PlanTranslatorContext context) {
        List<Expr> exprs = Lists.newArrayListWithCapacity(expressions.size());
        for (Expression expression : expressions) {
            exprs.add(ExpressionTranslator.translate(expression, context));
        }
        return exprs;
    }

    static void populateSearchPrefilter(PhysicalTVFRelation relation, ScanNode node,
            PlanTranslatorContext context) {
        if (!relation.getSearchPrefilter().isEmpty()) {
            ((PluginDrivenScanNode) node).setVectorPrefilter(relation.getSearchPrefilter().stream()
                    .map(expression -> ExpressionTranslator.translate(expression, context))
                    .collect(Collectors.toList()));
        }
    }

    @Override
    public PlanFragment visitPhysicalTVFRelation(PhysicalTVFRelation tvfRelation, PlanTranslatorContext context) {
        TableValuedFunctionIf catalogFunction = tvfRelation.getFunction().getCatalogFunction();
        List<Slot> slots = tvfRelation.getOutput();
        TupleDescriptor tupleDescriptor = generateTupleDesc(slots, tvfRelation.getFunction().getTable(), context);
        SessionVariable sv = ConnectContext.get().getSessionVariable();
        ScanNode scanNode = catalogFunction.getScanNode(context.nextPlanNodeId(), tupleDescriptor, sv);
        populateSearchPrefilter(tvfRelation, scanNode, context);
        if (context.getRelationPushAggOp(tvfRelation.getRelationId()) == TPushAggOp.COUNT) {
            scanNode.setPushDownAggNoGrouping(TPushAggOp.COUNT);
            scanNode.setPushDownCountSlotIds(ImmutableList.of());
        }
        scanNode.setEnableConditionCache(true);
        scanNode.setDistributeExprLists(getDistributeExpr(tvfRelation));
        scanNode.setNereidsId(tvfRelation.getId());
        context.getNereidsIdToPlanNodeIdMap().put(tvfRelation.getId(), scanNode.getId());
        Utils.execWithUncheckedException(scanNode::init);
        context.getRuntimeTranslator().ifPresent(
                runtimeFilterGenerator -> runtimeFilterGenerator.getContext().getTargetListByScan(tvfRelation)
                        .forEach(expr -> runtimeFilterGenerator.translateRuntimeFilterTarget(expr, scanNode, context)
                )
        );
        context.addScanNode(scanNode, tvfRelation);

        // TODO: it is weird update label in this way
        // set label for explain
        for (Slot slot : slots) {
            String tableColumnName = TableValuedFunctionIf.TVF_TABLE_PREFIX + tvfRelation.getFunction().getName()
                    + "." + slot.getName();
            context.findSlotRef(slot.getExprId()).setLabel(tableColumnName);
        }

        PlanFragment planFragment = createPlanFragment(scanNode, DataPartition.RANDOM, tvfRelation);
        context.addPlanFragment(planFragment);
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), tvfRelation);
        return planFragment;
    }


    /* ********************************************************************************************
     * other Node, in lexicographical order, ignore algorithm name. for example, HashAggregate -> Aggregate
     * ******************************************************************************************** */

    /**
     * Translate Agg.
     */
    @Override
    public PlanFragment visitPhysicalHashAggregate(
            PhysicalHashAggregate<? extends Plan> aggregate,
            PlanTranslatorContext context) {

        // Bucketed fusion path: fuse one-phase GLOBAL aggregate + distribute
        // into BucketedAggregationNode when applicable (single-BE, no exchange needed).
        if (shouldUseBucketedFusion(aggregate, context)) {
            return visitBucketedFusion(aggregate, context);
        }

        countPushDownFileTvf(aggregate, ConnectContext.get().getSessionVariable()).ifPresent(tvf -> {
            context.setRelationPushAggOp(tvf.getRelationId(), TPushAggOp.COUNT);
            context.setRelationPushCountArgumentExprIds(tvf.getRelationId(), ImmutableList.of());
        });

        // V2: try GroupJoin fusion directly in translator
        PlanFragment groupJoinFragment = maybeTranslateToGroupJoin(aggregate, context);
        if (groupJoinFragment != null) {
            return groupJoinFragment;
        }

        PlanFragment inputPlanFragment = aggregate.child(0).accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(aggregate.child(0));

        List<Expression> groupByExpressions = aggregate.getGroupByExpressions();
        List<NamedExpression> outputExpressions = aggregate.getOutputExpressions();

        // 1. generate slot reference for each group expression
        List<SlotReference> groupSlots = collectGroupBySlots(groupByExpressions, outputExpressions);
        ArrayList<Expr> execGroupingExpressions = translateGroupByExprs(groupByExpressions, context);
        // 2. collect agg expressions and generate agg function to slot reference map
        boolean[] hasPartialInAggFunc = new boolean[1];
        Pair<List<Slot>, ArrayList<FunctionCallExpr>> aggResult =
                collectAggFunctions(outputExpressions, hasPartialInAggFunc, context);
        List<Slot> aggFunctionOutput = aggResult.first;
        ArrayList<FunctionCallExpr> execAggregateFunctions = aggResult.second;
        // An agg may have different functions, some product buffer, some product result.
        // The criterion for passing it to the be stage is: as long as there is a product buffer function in agg,
        // it must be isPartial
        boolean isPartial = hasPartialInAggFunc[0];

        // 3. generate output tuple
        Pair<TupleDescriptor, List<Integer>> tupleAndIds =
                buildAggOutputTuple(groupSlots, aggFunctionOutput, context);
        TupleDescriptor outputTupleDesc = tupleAndIds.first;
        List<Integer> aggFunOutputIds = tupleAndIds.second;
        AggregateInfo aggInfo = AggregateInfo.create(execGroupingExpressions, execAggregateFunctions,
                aggFunOutputIds, isPartial, outputTupleDesc, aggregate.getAggPhase().toExec());
        AggregationNode aggregationNode = new AggregationNode(context.nextPlanNodeId(),
                inputPlanFragment.getPlanRoot(), aggInfo);

        aggregationNode.setDistributeExprLists(getDistributeExpr(aggregate));
        aggregationNode.setChildrenDistributeExprLists(distributeExprLists);

        aggregationNode.setNereidsId(aggregate.getId());
        context.getNereidsIdToPlanNodeIdMap().put(aggregate.getId(), aggregationNode.getId());
        if (isPartial || aggregate.getAggregateParam().aggPhase.isLocal()) {
            aggregationNode.unsetNeedsFinalize();
        }

        // in pipeline engine, we use parallel scan by default, but it broke the rule of data distribution
        // so, if we do final phase or merge without exchange.
        // we need turn of parallel scan to ensure to get correct result.
        PlanNode leftMostNode = inputPlanFragment.getPlanRoot();
        while (!leftMostNode.getChildren().isEmpty() && !(leftMostNode instanceof ExchangeNode)) {
            leftMostNode = leftMostNode.getChild(0);
        }
        // TODO: nereids forbid all parallel scan under aggregate temporary, because nereids could generate
        //  so complex aggregate plan than legacy planner, and should add forbid parallel scan hint when
        //  generate physical aggregate plan.
        //  There is one exception, we use some precondition in optimizer, input to buffer always require any for input,
        //  so when agg mode is INPUT_TO_BUFFER, we do not forbid parallel scan
        if (aggregate.getAggregateParam().aggMode != AggMode.INPUT_TO_BUFFER) {
            inputPlanFragment.setHasColocatePlanNode(true);
            // Set colocate info in agg node. This is a hint for local shuffling to decide which type of
            // local exchanger will be used.
            aggregationNode.setColocate(true);

            Plan child = aggregate.child();
            // we should set colocate = true, when the same LogicalAggregate generate two PhysicalHashAggregates
            // in one fragment:
            //
            // agg(merge finalize)   <- current, set colocate = true
            //          |
            // agg(update serialize) <- child, also set colocate = true
            if (aggregate.getAggregateParam().aggMode.consumeAggregateBuffer
                    && child instanceof PhysicalHashAggregate
                    && !((PhysicalHashAggregate<Plan>) child).getAggregateParam().aggMode
                            .consumeAggregateBuffer
                    && inputPlanFragment.getPlanRoot() instanceof AggregationNode) {
                AggregationNode childAgg = (AggregationNode) inputPlanFragment.getPlanRoot();
                childAgg.setColocate(true);
            }
        }
        if (aggregate.getTopnPushInfo() != null) {
            List<Expr> orderingExprs = Lists.newArrayList();
            List<Boolean> ascOrders = Lists.newArrayList();
            List<Boolean> nullsFirstParams = Lists.newArrayList();
            aggregate.getTopnPushInfo().orderkeys.forEach(k -> {
                orderingExprs.add(ExpressionTranslator.translate(k.getExpr(), context));
                ascOrders.add(k.isAsc());
                nullsFirstParams.add(k.isNullFirst());
            });
            SortInfo sortInfo = new SortInfo(orderingExprs, ascOrders, nullsFirstParams, outputTupleDesc);
            aggregationNode.setSortByGroupKey(sortInfo);
            if (aggregationNode.getLimit() == -1) {
                aggregationNode.setLimit(aggregate.getTopnPushInfo().limit);
            }
        } else {
            aggregationNode.setSortByGroupKey(null);
        }
        setPlanRoot(inputPlanFragment, aggregationNode, aggregate);
        if (aggregate.getStats() != null) {
            aggregationNode.setCardinality((long) aggregate.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(inputPlanFragment.getPlanRoot(), aggregate);

        if (ConnectContext.get().getSessionVariable().getEnableQueryCache()) {
            setQueryCacheCandidate(aggregate, aggregationNode);
        }

        return inputPlanFragment;
    }

    /** Match only row-count aggregates over an unfiltered external file TVF. */
    static Optional<PhysicalTVFRelation> countPushDownFileTvf(
            PhysicalHashAggregate<? extends Plan> aggregate, SessionVariable sessionVariable) {
        Plan child = aggregate.child(0);
        if (child instanceof PhysicalProject) {
            PhysicalProject<?> project = (PhysicalProject<?>) child;
            // COUNT readers synthesize column values, but retained expressions still execute on those columns.
            if (project.getProjects().stream()
                    .anyMatch(expression -> expression.containsType(NoneMovableFunction.class))
                    || project.getMultiLayerProjects().stream().flatMap(List::stream)
                            .anyMatch(expression -> expression.containsType(NoneMovableFunction.class))) {
                return Optional.empty();
            }
        }
        Plan tvfChild = child instanceof PhysicalProject && child.child(0) instanceof PhysicalTVFRelation
                ? child.child(0) : child;
        Set<AggregateFunction> aggregateFunctions = aggregate.getAggregateFunctions();
        AggregateFunction aggregateFunction = aggregateFunctions.size() == 1
                ? aggregateFunctions.iterator().next() : null;
        if (tvfChild instanceof PhysicalTVFRelation
                && isCountPushDownFileTvf(((PhysicalTVFRelation) tvfChild).getFunction().getCatalogFunction())
                && aggregate.getGroupByExpressions().isEmpty()
                && aggregateFunction instanceof Count
                && ((Count) aggregateFunction).isCountStar()
                && !aggregateFunction.isDistinct()
                && !aggregate.getAggregateParam().aggMode.consumeAggregateBuffer
                && sessionVariable.enablePushDownNoGroupAgg()
                && sessionVariable.isEnableCountPushDownForExternalTable()) {
            return Optional.of((PhysicalTVFRelation) tvfChild);
        }
        return Optional.empty();
    }

    private static boolean isCountPushDownFileTvf(TableValuedFunctionIf catalogFunction) {
        return catalogFunction instanceof FileTableValuedFunction
                || catalogFunction instanceof HdfsTableValuedFunction
                || catalogFunction instanceof HttpTableValuedFunction
                || catalogFunction instanceof LocalTableValuedFunction
                || catalogFunction instanceof S3TableValuedFunction;
    }

    @Override
    public PlanFragment visitPhysicalStorageLayerAggregate(
            PhysicalStorageLayerAggregate storageLayerAggregate, PlanTranslatorContext context) {
        Preconditions.checkState((storageLayerAggregate.getRelation() instanceof PhysicalOlapScan
                        || storageLayerAggregate.getRelation() instanceof PhysicalFileScan),
                "PhysicalStorageLayerAggregate only support PhysicalOlapScan and PhysicalFileScan: "
                        + storageLayerAggregate.getRelation().getClass().getName());

        TPushAggOp pushAggOp;
        switch (storageLayerAggregate.getAggOp()) {
            case COUNT:
                pushAggOp = TPushAggOp.COUNT;
                break;
            case COUNT_ON_MATCH:
                pushAggOp = TPushAggOp.COUNT_ON_INDEX;
                break;
            case MIN_MAX:
                pushAggOp = TPushAggOp.MINMAX;
                break;
            case MIX:
                pushAggOp = TPushAggOp.MIX;
                break;
            default:
                throw new AnalysisException("Unsupported storage layer aggregate: "
                        + storageLayerAggregate.getAggOp());
        }

        if (storageLayerAggregate.getRelation() instanceof PhysicalFileScan
                && pushAggOp.equals(TPushAggOp.COUNT)
                && !ConnectContext.get().getSessionVariable().isEnableCountPushDownForExternalTable()) {
            pushAggOp = TPushAggOp.NONE;
        }

        context.setRelationPushAggOp(
                storageLayerAggregate.getRelation().getRelationId(), pushAggOp);
        context.setRelationPushCountArgumentExprIds(
                storageLayerAggregate.getRelation().getRelationId(),
                pushAggOp == TPushAggOp.COUNT
                        ? storageLayerAggregate.getCountArgumentExprIds() : ImmutableList.of());

        PlanFragment planFragment = storageLayerAggregate.getRelation().accept(this, context);

        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), storageLayerAggregate);
        return planFragment;
    }

    @Override
    public PlanFragment visitPhysicalAssertNumRows(PhysicalAssertNumRows<? extends Plan> assertNumRows,
            PlanTranslatorContext context) {
        PlanFragment currentFragment = assertNumRows.child().accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(assertNumRows.child());

        // we need convert all columns to nullable in AssertNumRows node
        // create a tuple for AssertNumRowsNode

        // create assertNode
        AssertNumRowsElement assertion = ExpressionTranslator.translateAssert(assertNumRows.getAssertNumRowsElement());
        TupleDescriptor tupleDescriptor = generateTupleDesc(assertNumRows.getOutput(), null, context);
        AssertNumRowsNode assertNumRowsNode = new AssertNumRowsNode(context.nextPlanNodeId(),
                currentFragment.getPlanRoot(), assertion, tupleDescriptor);
        assertNumRowsNode.setDistributeExprLists(getDistributeExpr(assertNumRows));
        assertNumRowsNode.setChildrenDistributeExprLists(distributeExprLists);
        assertNumRowsNode.setNereidsId(assertNumRows.getId());
        context.getNereidsIdToPlanNodeIdMap().put(assertNumRows.getId(), assertNumRowsNode.getId());

        addPlanRoot(currentFragment, assertNumRowsNode, assertNumRows);
        return currentFragment;
    }

    /**
     * NOTICE: Must translate left, which it's the producer of consumer.
     */
    @Override
    public PlanFragment visitPhysicalCTEAnchor(PhysicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor,
            PlanTranslatorContext context) {
        cteAnchor.child(0).accept(this, context);
        return cteAnchor.child(1).accept(this, context);
    }

    @Override
        public PlanFragment visitPhysicalCTEConsumer(PhysicalCTEConsumer cteConsumer,
            PlanTranslatorContext context) {
        CTEId cteId = cteConsumer.getCteId();

        MultiCastPlanFragment multiCastFragment = (MultiCastPlanFragment) context.getCteProduceFragments().get(cteId);
        Preconditions.checkState(multiCastFragment.getSink() instanceof MultiCastDataSink,
                "invalid multiCastFragment");

        MultiCastDataSink multiCastDataSink = (MultiCastDataSink) multiCastFragment.getSink();
        Preconditions.checkState(multiCastDataSink != null, "invalid multiCastDataSink");

        PhysicalCTEProducer<?> cteProducer = context.getCteProduceMap().get(cteId);
        Preconditions.checkState(cteProducer != null, "invalid cteProducer");

        context.getCteConsumerMap().put(cteId, cteConsumer);
        // set datasink to multicast data sink but do not set target now
        // target will be set when translate distribute
        DataStreamSink streamSink = new DataStreamSink();
        streamSink.setFragment(multiCastFragment);
        multiCastDataSink.getDataStreamSinks().add(streamSink);
        multiCastDataSink.getDestinations().add(Lists.newArrayList());

        // update expr to slot mapping
        for (Slot producerSlot : cteProducer.getOutput()) {
            SlotRef slotRef = context.findSlotRef(producerSlot.getExprId());
            for (Slot consumerSlot : cteConsumer.getProducerToConsumerSlotMap().get(producerSlot)) {
                context.addExprIdSlotRefPair(consumerSlot.getExprId(), slotRef);
            }
        }
        CTEScanNode cteScanNode = new CTEScanNode(context.getScanContext());
        cteScanNode.setDistributeExprLists(getDistributeExpr(cteConsumer));
        translateRuntimeFilter(cteConsumer, cteScanNode, context);
        context.getCteScanNodeMap().put(multiCastFragment.getFragmentId(), cteScanNode);

        return multiCastFragment;
    }

    @Override
    public PlanFragment visitPhysicalCTEProducer(PhysicalCTEProducer<? extends Plan> cteProducer,
            PlanTranslatorContext context) {
        PlanFragment child = cteProducer.child().accept(this, context);
        CTEId cteId = cteProducer.getCteId();
        context.getPlanFragments().remove(child);

        MultiCastPlanFragment multiCastPlanFragment = new MultiCastPlanFragment(child);
        MultiCastDataSink multiCastDataSink = new MultiCastDataSink();
        multiCastPlanFragment.setSink(multiCastDataSink);

        List<Expr> outputs = cteProducer.getOutput().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toList());

        multiCastPlanFragment.setOutputExprs(outputs);
        context.getCteProduceFragments().put(cteId, multiCastPlanFragment);
        context.getCteProduceMap().put(cteId, cteProducer);
        context.getPlanFragments().add(multiCastPlanFragment);
        return child;
    }

    @Override
    public PlanFragment visitPhysicalFilter(PhysicalFilter<? extends Plan> filter, PlanTranslatorContext context) {
        if (filter.child(0) instanceof AbstractPhysicalJoin) {
            AbstractPhysicalJoin<?, ?> join = (AbstractPhysicalJoin<?, ?>) filter.child();
            join.addFilterConjuncts(filter.getConjuncts());
        }
        PlanFragment inputFragment = filter.child(0).accept(this, context);

        // process multicast sink
        if (inputFragment instanceof MultiCastPlanFragment) {
            MultiCastDataSink multiCastDataSink = (MultiCastDataSink) inputFragment.getSink();
            DataStreamSink dataStreamSink = multiCastDataSink.getDataStreamSinks().get(
                    multiCastDataSink.getDataStreamSinks().size() - 1);
            if (CollectionUtils.isNotEmpty(dataStreamSink.getConjuncts())
                    || CollectionUtils.isNotEmpty(dataStreamSink.getProjections())) {
                String errMsg = "generate invalid plan \n" + filter.treeString();
                LOG.warn(errMsg);
                throw new AnalysisException(errMsg);
            }
            filter.getConjuncts().stream()
                    .map(e -> ExpressionTranslator.translate(e, context))
                    .forEach(dataStreamSink::addConjunct);
            return inputFragment;
        }

        PlanNode planNode = inputFragment.getPlanRoot();
        // These nodes don't support conjuncts, so a SelectNode must filter the data:
        // - Exchange/Sort/Union cannot carry conjuncts at all;
        // - a fused GroupJoin (GROUP JOIN) node also cannot: it materializes the final
        //   aggregate result per group, but unlike AggregationNode its BE operator never
        //   evaluates conjuncts as a HAVING predicate. Folding a post-aggregation filter
        //   (HAVING) into the node used to drop the predicate silently and returned groups
        //   that should have been filtered out.
        if (planNode instanceof ExchangeNode || planNode instanceof SortNode || planNode instanceof UnionNode
                || planNode instanceof GroupJoinNode) {
            SelectNode selectNode = createSelectNode(filter, planNode, context);
            addConjunctsToPlanNode(filter, selectNode, context);
            addPlanRoot(inputFragment, selectNode, filter);
        } else {
            if (!(filter.child(0) instanceof AbstractPhysicalJoin)) {
                // already have filter on this node, we should not override it, so need a new node
                if (!planNode.getConjuncts().isEmpty()
                        // already have project on this node, filter need execute after project, so need a new node
                        || CollectionUtils.isNotEmpty(planNode.getProjectList())
                        // already have limit on this node, filter need execute after limit, so need a new node
                        || planNode.hasLimit()) {
                    planNode = createSelectNode(filter, planNode, context);
                    // NOTE: can't collect planNode.getId() on filter's child, such as scan node
                    // since if the filter is embedded into scan, the id mapping relation is not correct
                    // i.e, the physical filter's nereids's id will be mapped to final plan's scan node
                    addPlanRoot(inputFragment, planNode, filter);
                }
                addConjunctsToPlanNode(filter, planNode, context);
            }
        }
        updateLegacyPlanIdToPhysicalPlan(inputFragment.getPlanRoot(), filter);
        // in ut, filter.stats may be null
        if (filter.getStats() != null) {
            inputFragment.getPlanRoot().setCardinalityAfterFilter((long) filter.getStats().getRowCount());
        }
        return inputFragment;
    }

    private SelectNode createSelectNode(AbstractPhysicalPlan physicalPlan, PlanNode child,
            PlanTranslatorContext context) {
        SelectNode selectNode = new SelectNode(context.nextPlanNodeId(), child);
        selectNode.setNereidsId(physicalPlan.getId());
        context.getNereidsIdToPlanNodeIdMap().put(physicalPlan.getId(), selectNode.getId());
        selectNode.setDistributeExprLists(getDistributeExpr(physicalPlan));
        selectNode.setChildrenDistributeExprLists(getDistributeExprs(physicalPlan.child(0)));
        return selectNode;
    }

    @Override
    public PlanFragment visitPhysicalGenerate(PhysicalGenerate<? extends Plan> generate,
            PlanTranslatorContext context) {
        PlanFragment currentFragment = generate.child().accept(this, context);
        ArrayList<Expr> functionCalls = generate.getGenerators().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toCollection(ArrayList::new));
        TupleDescriptor tupleDescriptor = generateTupleDesc(generate.getGeneratorOutput(), null, context);
        // Start with the full row. Only a project attached to this node can tell us which
        // child values it will read after expansion. The function calls above keep their input slots.
        List<TupleId> childOutputTupleIds = currentFragment.getPlanRoot().getOutputTupleIds();
        List<SlotId> outputSlotIds = Stream.concat(childOutputTupleIds.stream(),
                        Stream.of(tupleDescriptor.getId()))
                .map(id -> context.getTupleDesc(id).getSlots())
                .flatMap(List::stream)
                .map(SlotDescriptor::getId)
                .collect(Collectors.toList());
        ArrayList<Expr> conjuncts = generate.getConjuncts().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toCollection(ArrayList::new));
        TableFunctionNode tableFunctionNode = new TableFunctionNode(context.nextPlanNodeId(),
                currentFragment.getPlanRoot(), tupleDescriptor.getId(), functionCalls, outputSlotIds, conjuncts);
        tableFunctionNode.setDistributeExprLists(getDistributeExpr(generate));
        tableFunctionNode.setNereidsId(generate.getId());
        context.getNereidsIdToPlanNodeIdMap().put(generate.getId(), tableFunctionNode.getId());
        addPlanRoot(currentFragment, tableFunctionNode, generate);
        return currentFragment;
    }

    /**
     * the contract of hash join node with BE
     * 1. hash join contains 3 types of predicates:
     *   a. equal join conjuncts
     *   b. other join conjuncts
     *   c. other predicates (denoted by filter conjuncts in the rest of comments)
     * <p>
     * 2. hash join contains 3 tuple descriptors
     *   a. input tuple descriptors, corresponding to the left child output and right child output.
     *      If its column is selected, it will be displayed in explain by `tuple ids`.
     *      for example, select L.* from L join R on ..., because no column from R are selected, tuple ids only
     *      contains output tuple of L.
     *      equal join conjuncts is bound on input tuple descriptors.
     * <p>
     *   b.intermediate tuple.
     *      This tuple describes schema of the output block after evaluating equal join conjuncts
     *      and other join conjuncts.
     * <p>
     *      Other join conjuncts currently is bound on intermediate tuple. There are some historical reason, and it
     *      should be bound on input tuple in the future.
     * <p>
     *      filter conjuncts will be evaluated on the intermediate tuple. That means the input block of filter is
     *      described by intermediate tuple, and hence filter conjuncts should be bound on intermediate tuple.
     * <p>
     *      In order to be compatible with old version, intermediate tuple is not pruned. For example, intermediate
     *      tuple contains all slots from both sides of children. After probing hash-table, BE does not need to
     *      materialize all slots in intermediate tuple. The slots in HashJoinNode.hashOutputSlotIds will be
     *      materialized by BE. If `hashOutputSlotIds` is empty, all slots will be materialized.
     * <p>
     *      In case of outer join, the slots in intermediate should be set nullable.
     *      For example,
     *      select L.*, R.* from L left outer join R on ...
     *      All slots from R in intermediate tuple should be nullable.
     * <p>
     *   c. output tuple
     *      This describes the schema of hash join output block.
     * 3. Intermediate tuple
     *      for BE performance reason, the slots in intermediate tuple
     *      depends on the join type and other join conjuncts.
     *      In general, intermediate tuple contains all slots of both children, except one case.
     *      For left-semi/left-ant (right-semi/right-semi) join without other join conjuncts, intermediate tuple
     *      only contains left (right) children output slots.
     *
     */
    @Override
    public PlanFragment visitPhysicalHashJoin(
            PhysicalHashJoin<? extends Plan, ? extends Plan> hashJoin,
            PlanTranslatorContext context) {
        Preconditions.checkArgument(hashJoin.left() instanceof PhysicalPlan,
                "HashJoin's left child should be PhysicalPlan");
        Preconditions.checkArgument(hashJoin.right() instanceof PhysicalPlan,
                "HashJoin's left child should be PhysicalPlan");
        PhysicalHashJoin<PhysicalPlan, PhysicalPlan> physicalHashJoin
                = (PhysicalHashJoin<PhysicalPlan, PhysicalPlan>) hashJoin;
        // NOTICE: We must visit from right to left, to ensure the last fragment is root fragment
        context.enterFragmentMergeChild();
        PlanFragment rightFragment;
        PlanFragment leftFragment;
        try {
            rightFragment = hashJoin.child(1).accept(this, context);
            leftFragment = hashJoin.child(0).accept(this, context);
        } finally {
            context.exitFragmentMergeChild();
        }
        List<List<Expr>> distributeExprLists
                = getDistributeExprs(physicalHashJoin.left(), physicalHashJoin.right());

        if (JoinUtils.shouldNestedLoopJoin(hashJoin)) {
            throw new RuntimeException("Physical hash join could not execute without equal join condition.");
        }

        PlanNode leftPlanRoot = leftFragment.getPlanRoot();
        PlanNode rightPlanRoot = rightFragment.getPlanRoot();
        JoinType joinType = hashJoin.getJoinType();

        List<Expr> execEqConjuncts = hashJoin.getHashJoinConjuncts().stream()
                .map(EqualPredicate.class::cast)
                .map(e -> JoinUtils.swapEqualToForChildrenOrder(e, hashJoin.left().getOutputSet()))
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toList());
        List<Expr> markConjuncts = ImmutableList.of();
        boolean isHashJoinConjunctsEmpty = hashJoin.getHashJoinConjuncts().isEmpty();
        boolean isMarkJoinConjunctsEmpty = hashJoin.getMarkJoinConjuncts().isEmpty();
        JoinOperator joinOperator = JoinType.toJoinOperator(joinType);
        if (isHashJoinConjunctsEmpty) {
            // if hash join conjuncts is empty, means mark join conjuncts must be EqualPredicate
            // BE should use mark join conjuncts to build hash table
            Preconditions.checkState(!isMarkJoinConjunctsEmpty, "mark join conjuncts should not be empty.");
            markConjuncts = hashJoin.getMarkJoinConjuncts().stream()
                    .map(EqualPredicate.class::cast)
                    .map(e -> JoinUtils.swapEqualToForChildrenOrder(e, hashJoin.left().getOutputSet()))
                    .map(e -> ExpressionTranslator.translate(e, context))
                    .collect(Collectors.toList());
            // in order to process semi/anti join with no hash conjunct and having mark conjunct effeciently
            // we can use mark conjunct as hash conjunct with slight different behavior if meets null values
            // so we use null aware semi/anti join to indicate it's a null aware hash conjunct
            // it's unnecessary to introduce new join type like NULL_AWARE_LEFT_SEMI_JOIN in nereids
            // so we translate the join type here to let be known if the hash conjunct is null aware
            if (joinOperator == JoinOperator.LEFT_ANTI_JOIN) {
                joinOperator = JoinOperator.NULL_AWARE_LEFT_ANTI_JOIN;
            } else if (joinOperator == JoinOperator.LEFT_SEMI_JOIN) {
                joinOperator = JoinOperator.NULL_AWARE_LEFT_SEMI_JOIN;
            }
        }
        Expr matchCondition = null;
        if (joinType.isAsofJoin()) {
            Preconditions.checkState(hashJoin.getOtherJoinConjuncts().size() == 1,
                    String.format("asof join's match condition is invalid %s", hashJoin.getOtherJoinConjuncts()));
            matchCondition = ExpressionTranslator.translate(hashJoin.getOtherJoinConjuncts().get(0), context);
        }

        HashJoinNode hashJoinNode = new HashJoinNode(context.nextPlanNodeId(), leftPlanRoot,
                rightPlanRoot, joinOperator, execEqConjuncts, Lists.newArrayList(), matchCondition,
                markConjuncts, hashJoin.isMarkJoin());
        hashJoinNode.setNereidsId(hashJoin.getId());
        context.getNereidsIdToPlanNodeIdMap().put(hashJoin.getId(), hashJoinNode.getId());
        hashJoinNode.setDistributeExprLists(getDistributeExpr(hashJoin));
        hashJoinNode.setChildrenDistributeExprLists(distributeExprLists);
        PlanFragment currentFragment = connectJoinNode(hashJoinNode, leftFragment, rightFragment, context, hashJoin);

        if (JoinUtils.shouldColocateJoin(physicalHashJoin)) {
            // TODO: add reason
            hashJoinNode.setColocate(true, "");
            leftFragment.setHasColocatePlanNode(true);
        } else if (JoinUtils.shouldBroadcastJoin(physicalHashJoin)) {
            Preconditions.checkState(rightPlanRoot instanceof ExchangeNode,
                    "right child of broadcast join must be ExchangeNode but it is " + rightFragment.getPlanRoot());
            Preconditions.checkState(rightFragment.getChildren().size() == 1,
                    "right child of broadcast join must have 1 child, but meet " + rightFragment.getChildren().size());
            ((ExchangeNode) rightPlanRoot).setRightChildOfBroadcastHashJoin(true);
            hashJoinNode.setDistributionMode(DistributionMode.BROADCAST);
        } else if (JoinUtils.shouldBucketShuffleJoin(physicalHashJoin)) {
            hashJoinNode.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        } else {
            hashJoinNode.setDistributionMode(DistributionMode.PARTITIONED);
        }

        // Nereids does not care about output order of join,
        // but BE need left child's output must be before right child's output.
        // So we need to swap the output order of left and right child if necessary.
        // TODO: revert this after Nereids could ensure the output order is correct.
        List<TupleDescriptor> leftTuples = context.getTupleDesc(leftPlanRoot);
        List<SlotDescriptor> leftSlotDescriptors = leftTuples.stream()
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        List<TupleDescriptor> rightTuples = context.getTupleDesc(rightPlanRoot);
        List<SlotDescriptor> rightSlotDescriptors = rightTuples.stream()
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        Map<ExprId, SlotReference> outputSlotReferenceMap = hashJoin.getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s, (existing, replacement) -> existing));
        List<SlotReference> outputSlotReferences = Stream.concat(leftTuples.stream(), rightTuples.stream())
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .map(sd -> context.findExprId(sd.getId()))
                .map(outputSlotReferenceMap::get)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());

        Map<ExprId, SlotReference> hashOutputSlotReferenceMap = Maps.newHashMap(outputSlotReferenceMap);

        hashJoin.getOtherJoinConjuncts()
                .stream()
                .flatMap(e -> e.getInputSlots().stream())
                .map(SlotReference.class::cast)
                .forEach(s -> hashOutputSlotReferenceMap.put(s.getExprId(), s));
        if (!isHashJoinConjunctsEmpty && !isMarkJoinConjunctsEmpty) {
            // if hash join conjuncts is NOT empty, mark join conjuncts would be processed like other conjuncts
            // BE should deal with mark join conjuncts differently, its result is 3 value bool(true, false, null)
            hashJoin.getMarkJoinConjuncts()
                    .stream()
                    .flatMap(e -> e.getInputSlots().stream())
                    .map(SlotReference.class::cast)
                    .forEach(s -> hashOutputSlotReferenceMap.put(s.getExprId(), s));
        }
        hashJoin.getFilterConjuncts().stream()
                .flatMap(e -> e.getInputSlots().stream())
                .map(SlotReference.class::cast)
                .forEach(s -> hashOutputSlotReferenceMap.put(s.getExprId(), s));

        Map<ExprId, SlotReference> leftChildOutputMap = hashJoin.left().getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s, (existing, replacement) -> existing));
        Map<ExprId, SlotReference> rightChildOutputMap = hashJoin.right().getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s, (existing, replacement) -> existing));

        // translate runtime filter
        context.getRuntimeTranslator().ifPresent(runtimeFilterTranslator ->
                runtimeFilterTranslator.createLegacyRuntimeFilters(
                        physicalHashJoin.getRuntimeFilters(), hashJoinNode, context));

        // make intermediate tuple
        List<SlotDescriptor> leftIntermediateSlotDescriptor = Lists.newArrayList();
        List<SlotDescriptor> rightIntermediateSlotDescriptor = Lists.newArrayList();
        TupleDescriptor intermediateDescriptor = context.generateTupleDesc();

        if (hashJoin.getOtherJoinConjuncts().isEmpty() && (isHashJoinConjunctsEmpty != isMarkJoinConjunctsEmpty)
                && (joinType == JoinType.LEFT_ANTI_JOIN
                || joinType == JoinType.LEFT_SEMI_JOIN
                || joinType == JoinType.NULL_AWARE_LEFT_ANTI_JOIN)) {
            for (SlotDescriptor leftSlotDescriptor : leftSlotDescriptors) {
                SlotReference sf = leftChildOutputMap.get(context.findExprId(leftSlotDescriptor.getId()));
                SlotDescriptor sd;
                sd = context.createSlotDesc(intermediateDescriptor, sf);
                if (hashOutputSlotReferenceMap.get(sf.getExprId()) != null) {
                    hashJoinNode.addSlotIdToHashOutputSlotIds(leftSlotDescriptor.getId());
                    hashJoinNode.getHashOutputExprSlotIdMap().put(sf.getExprId(), leftSlotDescriptor.getId());
                }
                leftIntermediateSlotDescriptor.add(sd);
            }
        } else if (hashJoin.getOtherJoinConjuncts().isEmpty() && (isHashJoinConjunctsEmpty != isMarkJoinConjunctsEmpty)
                && (joinType == JoinType.RIGHT_ANTI_JOIN || joinType == JoinType.RIGHT_SEMI_JOIN)) {
            for (SlotDescriptor rightSlotDescriptor : rightSlotDescriptors) {
                SlotReference sf = rightChildOutputMap.get(context.findExprId(rightSlotDescriptor.getId()));
                SlotDescriptor sd;
                sd = context.createSlotDesc(intermediateDescriptor, sf);
                if (hashOutputSlotReferenceMap.get(sf.getExprId()) != null) {
                    hashJoinNode.addSlotIdToHashOutputSlotIds(rightSlotDescriptor.getId());
                    hashJoinNode.getHashOutputExprSlotIdMap().put(sf.getExprId(), rightSlotDescriptor.getId());
                }
                rightIntermediateSlotDescriptor.add(sd);
            }
        } else {
            for (SlotDescriptor leftSlotDescriptor : leftSlotDescriptors) {
                SlotReference sf = leftChildOutputMap.get(context.findExprId(leftSlotDescriptor.getId()));
                SlotDescriptor sd;
                sd = context.createSlotDesc(intermediateDescriptor, sf);
                if (hashOutputSlotReferenceMap.get(sf.getExprId()) != null) {
                    hashJoinNode.addSlotIdToHashOutputSlotIds(leftSlotDescriptor.getId());
                    hashJoinNode.getHashOutputExprSlotIdMap().put(sf.getExprId(), leftSlotDescriptor.getId());
                }
                leftIntermediateSlotDescriptor.add(sd);
            }
            for (SlotDescriptor rightSlotDescriptor : rightSlotDescriptors) {
                SlotReference sf = rightChildOutputMap.get(context.findExprId(rightSlotDescriptor.getId()));
                SlotDescriptor sd;
                sd = context.createSlotDesc(intermediateDescriptor, sf);
                if (hashOutputSlotReferenceMap.get(sf.getExprId()) != null) {
                    hashJoinNode.addSlotIdToHashOutputSlotIds(rightSlotDescriptor.getId());
                    hashJoinNode.getHashOutputExprSlotIdMap().put(sf.getExprId(), rightSlotDescriptor.getId());
                }
                rightIntermediateSlotDescriptor.add(sd);
            }
        }

        if (hashJoin.getMarkJoinSlotReference().isPresent()) {
            SlotReference sf = hashJoin.getMarkJoinSlotReference().get();
            outputSlotReferences.add(sf);
            context.createSlotDesc(intermediateDescriptor, sf);
            if (hashOutputSlotReferenceMap.get(sf.getExprId()) != null) {
                SlotRef markJoinSlotId = context.findSlotRef(sf.getExprId());
                Preconditions.checkState(markJoinSlotId != null);
                hashJoinNode.addSlotIdToHashOutputSlotIds(markJoinSlotId.getSlotId());
                hashJoinNode.getHashOutputExprSlotIdMap().put(sf.getExprId(), markJoinSlotId.getSlotId());
            }
        }

        // set slots as nullable for outer join
        if (joinType == JoinType.LEFT_OUTER_JOIN || joinType == JoinType.ASOF_LEFT_OUTER_JOIN
                || joinType == JoinType.FULL_OUTER_JOIN) {
            for (SlotDescriptor sd : rightIntermediateSlotDescriptor) {
                sd.setIsNullable(true);
                SlotRef slotRef = new SlotRef(sd);
                ExprId exprId = context.findExprId(sd.getId());
                context.addExprIdSlotRefPair(exprId, slotRef);
            }
        }
        if (joinType == JoinType.RIGHT_OUTER_JOIN || joinType == JoinType.ASOF_RIGHT_OUTER_JOIN
                || joinType == JoinType.FULL_OUTER_JOIN) {
            for (SlotDescriptor sd : leftIntermediateSlotDescriptor) {
                sd.setIsNullable(true);
                SlotRef slotRef = new SlotRef(sd);
                ExprId exprId = context.findExprId(sd.getId());
                context.addExprIdSlotRefPair(exprId, slotRef);
            }
        }

        // Constant expr will cause be crash.
        // But EliminateJoinCondition and Expression Rewrite already eliminate true literal.
        // asof's other conjunct is actually match_condition, and be translated as hash conjuncts already
        List<Expr> otherJoinConjuncts = joinType.isAsofJoin() ? ImmutableList.of() :
                hashJoin.getOtherJoinConjuncts()
                .stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toList());

        hashJoin.getFilterConjuncts().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .forEach(hashJoinNode::addConjunct);

        hashJoinNode.setOtherJoinConjuncts(otherJoinConjuncts);

        if (!isHashJoinConjunctsEmpty && !isMarkJoinConjunctsEmpty) {
            // add mark join conjuncts to hash join node
            List<Expr> markJoinConjuncts = hashJoin.getMarkJoinConjuncts()
                    .stream()
                    .map(e -> ExpressionTranslator.translate(e, context))
                    .collect(Collectors.toList());
            hashJoinNode.setMarkJoinConjuncts(markJoinConjuncts);
        }

        hashJoinNode.setvIntermediateTupleDescList(Lists.newArrayList(intermediateDescriptor));

        if (hashJoin.isShouldTranslateOutput()) {
            // translate output expr on intermediate tuple
            List<Expr> srcToOutput = outputSlotReferences.stream()
                    .map(e -> ExpressionTranslator.translate(e, context))
                    .collect(Collectors.toList());

            TupleDescriptor outputDescriptor = context.generateTupleDesc();
            outputSlotReferences.forEach(s -> context.createSlotDesc(outputDescriptor, s));

            hashJoinNode.setOutputTupleDesc(outputDescriptor);
            hashJoinNode.setProjectList(srcToOutput);
        }
        if (hashJoin.getStats() != null) {
            hashJoinNode.setCardinality((long) hashJoin.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(currentFragment.getPlanRoot(), hashJoin);
        return currentFragment;
    }

    @Override
    public PlanFragment visitPhysicalNestedLoopJoin(
            PhysicalNestedLoopJoin<? extends Plan, ? extends Plan> nestedLoopJoin,
            PlanTranslatorContext context) {
        // NOTICE: We must visit from right to left, to ensure the last fragment is root fragment
        // TODO: we should add a helper method to wrap this logic.
        //   Maybe something like private List<PlanFragment> postOrderVisitChildren(
        //       PhysicalPlan plan, PlanVisitor visitor, Context context).
        context.enterFragmentMergeChild();
        PlanFragment rightFragment;
        PlanFragment leftFragment;
        try {
            rightFragment = nestedLoopJoin.child(1).accept(this, context);
            leftFragment = nestedLoopJoin.child(0).accept(this, context);
        } finally {
            context.exitFragmentMergeChild();
        }
        List<List<Expr>> distributeExprLists
                = getDistributeExprs(nestedLoopJoin.child(0), nestedLoopJoin.child(1));
        PlanNode leftFragmentPlanRoot = leftFragment.getPlanRoot();
        PlanNode rightFragmentPlanRoot = rightFragment.getPlanRoot();

        if (!JoinUtils.shouldNestedLoopJoin(nestedLoopJoin)) {
            throw new RuntimeException("Physical nested loop join could not execute with equal join condition.");
        }

        List<TupleDescriptor> leftTuples = context.getTupleDesc(leftFragmentPlanRoot);
        List<TupleDescriptor> rightTuples = context.getTupleDesc(rightFragmentPlanRoot);
        List<TupleId> tupleIds = Stream.concat(leftTuples.stream(), rightTuples.stream())
                .map(TupleDescriptor::getId)
                .collect(Collectors.toList());

        JoinType joinType = nestedLoopJoin.getJoinType();

        NestedLoopJoinNode nestedLoopJoinNode = new NestedLoopJoinNode(context.nextPlanNodeId(),
                leftFragmentPlanRoot, rightFragmentPlanRoot, tupleIds, JoinType.toJoinOperator(joinType),
                nestedLoopJoin.isMarkJoin());
        nestedLoopJoinNode.setNereidsId(nestedLoopJoin.getId());
        context.getNereidsIdToPlanNodeIdMap().put(nestedLoopJoin.getId(), nestedLoopJoinNode.getId());
        nestedLoopJoinNode.setDistributeExprLists(getDistributeExpr(nestedLoopJoin));
        nestedLoopJoinNode.setChildrenDistributeExprLists(distributeExprLists);
        if (nestedLoopJoin.getStats() != null) {
            nestedLoopJoinNode.setCardinality((long) nestedLoopJoin.getStats().getRowCount());
        }
        nestedLoopJoinNode.setChild(0, leftFragment.getPlanRoot());
        nestedLoopJoinNode.setChild(1, rightFragment.getPlanRoot());
        setPlanRoot(leftFragment, nestedLoopJoinNode, nestedLoopJoin);
        context.mergePlanFragment(rightFragment, leftFragment);
        for (PlanFragment rightChild : rightFragment.getChildren()) {
            leftFragment.addChild(rightChild);
        }
        // translate runtime filter
        context.getRuntimeTranslator().ifPresent(runtimeFilterTranslator -> {
            List<RuntimeFilter> filters = nestedLoopJoin.getRuntimeFilters();
            runtimeFilterTranslator.createLegacyRuntimeFilters(filters, nestedLoopJoinNode, context);
        });

        Map<ExprId, SlotReference> leftChildOutputMap = nestedLoopJoin.child(0).getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s, (existing, replacement) -> existing));
        Map<ExprId, SlotReference> rightChildOutputMap = nestedLoopJoin.child(1).getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s, (existing, replacement) -> existing));
        // make intermediate tuple
        List<SlotDescriptor> leftIntermediateSlotDescriptor = Lists.newArrayList();
        List<SlotDescriptor> rightIntermediateSlotDescriptor = Lists.newArrayList();
        TupleDescriptor intermediateDescriptor = context.generateTupleDesc();

        // Nereids does not care about output order of join,
        // but BE need left child's output must be before right child's output.
        // So we need to swap the output order of left and right child if necessary.
        // TODO: revert this after Nereids could ensure the output order is correct.
        List<SlotDescriptor> leftSlotDescriptors = leftTuples.stream()
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        List<SlotDescriptor> rightSlotDescriptors = rightTuples.stream()
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        Map<ExprId, SlotReference> outputSlotReferenceMap = Maps.newHashMap();

        nestedLoopJoin.getOutput().stream()
                .map(SlotReference.class::cast)
                .forEach(s -> outputSlotReferenceMap.put(s.getExprId(), s));
        nestedLoopJoin.getFilterConjuncts().stream()
                .flatMap(e -> e.getInputSlots().stream())
                .map(SlotReference.class::cast)
                .forEach(s -> outputSlotReferenceMap.put(s.getExprId(), s));
        Map<ExprId, SlotReference> materializedSlotReferenceMap = Maps.newHashMap(outputSlotReferenceMap);
        nestedLoopJoinNode.enableMaterializedSlotIds();
        List<SlotReference> outputSlotReferences = Stream.concat(leftTuples.stream(), rightTuples.stream())
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .map(sd -> context.findExprId(sd.getId()))
                .map(outputSlotReferenceMap::get)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());

        // TODO: because of the limitation of be, the VNestedLoopJoinNode will output column from both children
        // in the intermediate tuple, so fe have to do the same, if be fix the problem, we can change it back.
        for (SlotDescriptor leftSlotDescriptor : leftSlotDescriptors) {
            SlotReference sf = leftChildOutputMap.get(context.findExprId(leftSlotDescriptor.getId()));
            SlotDescriptor sd = context.createSlotDesc(intermediateDescriptor, sf);
            if (materializedSlotReferenceMap.get(sf.getExprId()) != null) {
                nestedLoopJoinNode.addSlotIdToMaterializedSlotIds(sd.getId());
            }
            nestedLoopJoinNode.getMaterializedSlotIdMap().put(sf.getExprId(), sd.getId());
            leftIntermediateSlotDescriptor.add(sd);
        }
        for (SlotDescriptor rightSlotDescriptor : rightSlotDescriptors) {
            SlotReference sf = rightChildOutputMap.get(context.findExprId(rightSlotDescriptor.getId()));
            SlotDescriptor sd = context.createSlotDesc(intermediateDescriptor, sf);
            if (materializedSlotReferenceMap.get(sf.getExprId()) != null) {
                nestedLoopJoinNode.addSlotIdToMaterializedSlotIds(sd.getId());
            }
            nestedLoopJoinNode.getMaterializedSlotIdMap().put(sf.getExprId(), sd.getId());
            rightIntermediateSlotDescriptor.add(sd);
        }

        if (nestedLoopJoin.getMarkJoinSlotReference().isPresent()) {
            SlotReference markJoinSlotReference = nestedLoopJoin.getMarkJoinSlotReference().get();
            outputSlotReferences.add(markJoinSlotReference);
            SlotDescriptor markJoinSlotDescriptor = context.createSlotDesc(intermediateDescriptor,
                    markJoinSlotReference);
            if (materializedSlotReferenceMap.get(markJoinSlotReference.getExprId()) != null) {
                nestedLoopJoinNode.addSlotIdToMaterializedSlotIds(markJoinSlotDescriptor.getId());
            }
            nestedLoopJoinNode.getMaterializedSlotIdMap().put(markJoinSlotReference.getExprId(),
                    markJoinSlotDescriptor.getId());
        }

        // set slots as nullable for outer join
        if (joinType == JoinType.LEFT_OUTER_JOIN || joinType == JoinType.ASOF_LEFT_OUTER_JOIN
                || joinType == JoinType.FULL_OUTER_JOIN) {
            for (SlotDescriptor sd : rightIntermediateSlotDescriptor) {
                sd.setIsNullable(true);
                SlotRef slotRef = new SlotRef(sd);
                ExprId exprId = context.findExprId(sd.getId());
                context.addExprIdSlotRefPair(exprId, slotRef);
            }
        }
        if (joinType == JoinType.RIGHT_OUTER_JOIN || joinType == JoinType.ASOF_RIGHT_OUTER_JOIN
                || joinType == JoinType.FULL_OUTER_JOIN) {
            for (SlotDescriptor sd : leftIntermediateSlotDescriptor) {
                sd.setIsNullable(true);
                SlotRef slotRef = new SlotRef(sd);
                ExprId exprId = context.findExprId(sd.getId());
                context.addExprIdSlotRefPair(exprId, slotRef);
            }
        }

        nestedLoopJoinNode.setvIntermediateTupleDescList(Lists.newArrayList(intermediateDescriptor));

        List<Expr> joinConjuncts = nestedLoopJoin.getOtherJoinConjuncts().stream()
                .map(e -> ExpressionTranslator.translate(e, context)).collect(Collectors.toList());

        nestedLoopJoinNode.setJoinConjuncts(joinConjuncts);

        if (!nestedLoopJoin.getMarkJoinConjuncts().isEmpty()) {
            List<Expr> markJoinConjuncts = nestedLoopJoin.getMarkJoinConjuncts().stream()
                    .map(e -> ExpressionTranslator.translate(e, context)).collect(Collectors.toList());
            nestedLoopJoinNode.setMarkJoinConjuncts(markJoinConjuncts);
        }

        nestedLoopJoin.getFilterConjuncts().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .forEach(nestedLoopJoinNode::addConjunct);

        if (nestedLoopJoin.isShouldTranslateOutput()) {
            // translate output expr on intermediate tuple
            List<Expr> srcToOutput = outputSlotReferences.stream()
                    .map(e -> ExpressionTranslator.translate(e, context))
                    .collect(Collectors.toList());

            TupleDescriptor outputDescriptor = context.generateTupleDesc();
            outputSlotReferences.forEach(s -> context.createSlotDesc(outputDescriptor, s));

            nestedLoopJoinNode.setOutputTupleDesc(outputDescriptor);
            nestedLoopJoinNode.setProjectList(srcToOutput);
        }
        if (nestedLoopJoin.getStats() != null) {
            nestedLoopJoinNode.setCardinality((long) nestedLoopJoin.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(leftFragment.getPlanRoot(), nestedLoopJoin);
        return leftFragment;
    }

    @Override
    public PlanFragment visitPhysicalLimit(PhysicalLimit<? extends Plan> physicalLimit, PlanTranslatorContext context) {
        PlanFragment inputFragment = physicalLimit.child(0).accept(this, context);
        PlanNode child = inputFragment.getPlanRoot();

        if (physicalLimit.getPhase().isLocal()) {
            long newLimit = MergeLimits.mergeLimit(physicalLimit.getLimit(), physicalLimit.getOffset(),
                    child.getLimit());
            child.setLimit(newLimit);
            if (newLimit != -1
                    && child instanceof AggregationNode && physicalLimit.child() instanceof PhysicalHashAggregate) {
                PhysicalHashAggregate<? extends Plan> agg
                        = (PhysicalHashAggregate<? extends Plan>) physicalLimit.child();
                if (agg.isDistinct()) {
                    if (agg.child(0) instanceof PhysicalDistribute
                            && agg.child(0).child(0) instanceof PhysicalHashAggregate
                            && ((Aggregate) agg.child(0).child(0)).isDistinct()
                            && child.getChild(0) instanceof ExchangeNode
                            && child.getChild(0).getChild(0) instanceof AggregationNode) {
                        child.getChild(0).getChild(0).setLimit(newLimit);
                    }
                }
            }
        } else if (physicalLimit.getPhase().isGlobal()) {
            if (!(child instanceof ExchangeNode)) {
                ExchangeNode exchangeNode = new ExchangeNode(context.nextPlanNodeId(), child);
                exchangeNode.setLimit(physicalLimit.getLimit());
                exchangeNode.setOffset(physicalLimit.getOffset());
                exchangeNode.setPartitionType(TPartitionType.UNPARTITIONED);
                exchangeNode.setNumInstances(1);

                PlanFragment fragment = new PlanFragment(context.nextFragmentId(), exchangeNode,
                        DataPartition.UNPARTITIONED);
                inputFragment.setDestination(exchangeNode);
                inputFragment.setOutputPartition(DataPartition.UNPARTITIONED);

                DataStreamSink sink = new DataStreamSink(exchangeNode.getId());
                sink.setOutputPartition(DataPartition.UNPARTITIONED);
                inputFragment.setSink(sink);

                context.addPlanFragment(fragment);
                inputFragment = fragment;
            } else {
                ExchangeNode exchangeNode = (ExchangeNode) child;
                exchangeNode.setLimit(MergeLimits.mergeLimit(physicalLimit.getLimit(), physicalLimit.getOffset(),
                        exchangeNode.getLimit()));
                exchangeNode.setOffset(MergeLimits.mergeOffset(physicalLimit.getOffset(), exchangeNode.getOffset()));
            }
        }

        updateLegacyPlanIdToPhysicalPlan(inputFragment.getPlanRoot(), physicalLimit);
        return inputFragment;
    }

    @Override
    public PlanFragment visitPhysicalPartitionTopN(PhysicalPartitionTopN<? extends Plan> partitionTopN,
            PlanTranslatorContext context) {
        PlanFragment inputFragment = partitionTopN.child(0).accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(partitionTopN.child(0));
        PartitionSortNode partitionSortNode = translatePartitionSortNode(
                partitionTopN, inputFragment.getPlanRoot(), context);
        partitionSortNode.setDistributeExprLists(getDistributeExpr(partitionTopN));
        partitionSortNode.setChildrenDistributeExprLists(distributeExprLists);
        addPlanRoot(inputFragment, partitionSortNode, partitionTopN);
        // in pipeline engine, we use parallel scan by default, but it broke the rule of data distribution
        // we need turn of parallel scan to ensure to get correct result.
        if (partitionTopN.getPhase() == PartitionTopnPhase.ONE_PHASE_GLOBAL_PTOPN
                && findOlapScanNodesByPassExchangeNode(inputFragment.getPlanRoot())) {
            inputFragment.setHasColocatePlanNode(true);
        }
        return inputFragment;
    }

    /**
     * Choose which child values to repeat for each row produced by a table function.
     * For example, consider a child with slots [id#0, arr#1] and UNNEST(arr) producing x#2.
     * The numbers below are example slot IDs.
     * <ul>
     *   <li>COUNT(x) needs only [x#2] after expansion. The function still reads arr#1.</li>
     *   <li>COUNT(*) can project a constant, but the generator still produces [x#2] to carry
     *       the expanded row count. An empty array contributes no rows to an inner UNNEST.</li>
     *   <li>SUM(id), SUM(x) need [id#3, x#2]. The BE copies id#0 into the new slot id#3
     *       for each element. Both slots represent the same Nereids ExprId.</li>
     * </ul>
     */
    private void pruneTableFunctionChildSlots(TableFunctionNode node, PhysicalProject<?> project,
            PlanTranslatorContext context) {
        Set<ExprId> required = project.getInputSlots().stream().map(Slot::getExprId).collect(Collectors.toSet());
        // Predicates already have physical SlotIds. Compare them with project inputs by ExprId.
        // Even for COUNT(*), LEFT JOIN LATERAL ... ON x > k needs k to decide which rows match.
        Set<SlotId> predicateSlots = Sets.newHashSet();
        node.getConjuncts().forEach(expr -> Expr.extractSlots(expr, predicateSlots));
        node.getExpandConjuncts().forEach(expr -> Expr.extractSlots(expr, predicateSlots));
        predicateSlots.forEach(id -> required.add(context.findExprId(id)));

        List<SlotDescriptor> childSlots = context.getTupleDesc(node.getChild(0)).stream()
                .flatMap(tuple -> tuple.getSlots().stream()).collect(Collectors.toList());
        List<SlotDescriptor> retained = childSlots.stream()
                .filter(slot -> required.contains(context.findExprId(slot.getId())))
                .collect(Collectors.toList());
        if (retained.size() == childSlots.size()) {
            // The original tuples already describe the desired row. Keep their slot IDs.
            return;
        }

        // Build a separate tuple so the child and the function arguments keep their descriptors.
        // sourceIds[i] identifies the child value that fills slot i of the new tuple.
        List<Integer> sourceIds = new ArrayList<>(retained.size());
        TupleDescriptor output = retained.isEmpty() ? null : context.generateTupleDesc();
        Map<SlotId, SlotRef> replacements = new HashMap<>();
        Map<ExprId, Slot> slots = project.child().getOutput().stream()
                .collect(Collectors.toMap(Slot::getExprId, s -> s, (existing, replacement) -> existing));
        for (SlotDescriptor source : retained) {
            sourceIds.add(source.getId().asInt());
            ExprId exprId = context.findExprId(source.getId());
            context.createSlotDesc(output, (SlotReference) slots.get(exprId));
            if (predicateSlots.contains(source.getId())) {
                replacements.put(source.getId(), context.findSlotRef(exprId));
            }
        }
        node.setChildProjection(sourceIds, output, replacements);
    }

    @Override
    public PlanFragment visitPhysicalProject(PhysicalProject<? extends Plan> project, PlanTranslatorContext context) {
        if (project.child(0) instanceof AbstractPhysicalJoin) {
            ((AbstractPhysicalJoin<?, ?>) project.child(0)).setShouldTranslateOutput(false);
        }
        if (project.child(0) instanceof PhysicalFilter) {
            if (project.child(0).child(0) instanceof AbstractPhysicalJoin) {
                ((AbstractPhysicalJoin<?, ?>) project.child(0).child(0)).setShouldTranslateOutput(false);
            }
        }

        PlanFragment inputFragment = project.child(0).accept(this, context);
        PlanNode inputPlanNode = inputFragment.getPlanRoot();
        // this means already have project on this node, filter need execute after project, so need a new node
        if (CollectionUtils.isNotEmpty(inputPlanNode.getProjectList())) {
            SelectNode selectNode = createSelectNode(project, inputPlanNode, context);
            addPlanRoot(inputFragment, selectNode, project);
            inputPlanNode = selectNode;
        }

        // Each CTE consumer projects into its own multicast sink. Pruning the shared producer
        // for a consumer of x would remove id and n needed by another consumer of id + n.
        if (!(inputFragment instanceof MultiCastPlanFragment) && inputPlanNode instanceof TableFunctionNode) {
            // createSlotDesc updates the ExprId mapping. Translate every projection layer,
            // including common expressions, only after the retained slots have their new IDs.
            pruneTableFunctionChildSlots((TableFunctionNode) inputPlanNode, project, context);
        }

        List<Expr> projectionExprs = null;
        List<Expr> allProjectionExprs = Lists.newArrayList();
        List<Slot> slots = null;
        // TODO FE/BE do not support multi-layer-project on MultiDataSink now.
        if (project.hasMultiLayerProjection()
                && !(inputFragment instanceof MultiCastPlanFragment)) {
            int layerCount = project.getMultiLayerProjects().size();
            for (int i = 0; i < layerCount; i++) {
                List<NamedExpression> layer = project.getMultiLayerProjects().get(i);

                projectionExprs = new ArrayList<>(layer.size());
                slots = new ArrayList<>(layer.size());
                for (NamedExpression layerExpr : layer) {
                    projectionExprs.add(ExpressionTranslator.translate(layerExpr, context));
                    slots.add(layerExpr.toSlot());
                }

                if (i < layerCount - 1) {
                    inputPlanNode.addIntermediateProjectList(projectionExprs);
                    TupleDescriptor projectionTuple = generateTupleDesc(slots, null, context);
                    inputPlanNode.addIntermediateOutputTupleDescList(projectionTuple);
                }
                allProjectionExprs.addAll(projectionExprs);
            }
        } else {
            List<NamedExpression> projects = project.getProjects();
            int projectNum = projects.size();
            projectionExprs = new ArrayList<>(projectNum);
            slots = new ArrayList<>(projectNum);
            for (NamedExpression layerExpr : projects) {
                projectionExprs.add(ExpressionTranslator.translate(layerExpr, context));
                slots.add(layerExpr.toSlot());
            }
            allProjectionExprs.addAll(projectionExprs);
        }
        // process multicast sink
        if (inputFragment instanceof MultiCastPlanFragment) {
            MultiCastDataSink multiCastDataSink = (MultiCastDataSink) inputFragment.getSink();
            DataStreamSink dataStreamSink = multiCastDataSink.getDataStreamSinks().get(
                    multiCastDataSink.getDataStreamSinks().size() - 1);
            if (CollectionUtils.isNotEmpty(dataStreamSink.getProjections())) {
                String errMsg = "generate invalid plan \n" + project.treeString();
                LOG.warn(errMsg);
                throw new AnalysisException(errMsg);
            }
            TupleDescriptor projectionTuple = generateTupleDesc(slots, null, context);
            dataStreamSink.setProjections(projectionExprs);
            dataStreamSink.setOutputTupleDesc(projectionTuple);
            return inputFragment;
        }

        List<Expr> conjuncts = inputPlanNode.getConjuncts();
        Set<SlotId> requiredSlotIdSet = Sets.newHashSet();
        for (Expr expr : allProjectionExprs) {
            Expr.extractSlots(expr, requiredSlotIdSet);
        }
        Set<SlotId> requiredByProjectSlotIdSet = Sets.newHashSet(requiredSlotIdSet);
        for (Expr expr : conjuncts) {
            Expr.extractSlots(expr, requiredSlotIdSet);
        }
        // For hash join node, use vSrcToOutputSMap to describe the expression calculation, use
        // vIntermediateTupleDescList as input, and set vOutputTupleDesc as the final output.
        // TODO: HashJoinNode's be implementation is not support projection yet, remove this after when supported.
        if (inputPlanNode instanceof JoinNodeBase) {
            TupleDescriptor tupleDescriptor = generateTupleDesc(slots, null, context);
            JoinNodeBase joinNode = (JoinNodeBase) inputPlanNode;
            joinNode.setOutputTupleDesc(tupleDescriptor);
            joinNode.setProjectList(projectionExprs);
            // prune the hashOutputSlotIds
            if (joinNode instanceof HashJoinNode) {
                Set<SlotId> oldHashOutputSlotIds = Sets.newHashSet(((HashJoinNode) joinNode).getHashOutputSlotIds());
                ((HashJoinNode) joinNode).getHashOutputSlotIds().clear();
                Set<ExprId> requiredExprIds = Sets.newHashSet();
                Set<SlotId> requiredOtherConjunctsSlotIdSet = Sets.newHashSet();
                List<Expr> otherConjuncts = ((HashJoinNode) joinNode).getOtherJoinConjuncts();
                for (Expr expr : otherConjuncts) {
                    Expr.extractSlots(expr, requiredOtherConjunctsSlotIdSet);
                }
                if (!((HashJoinNode) joinNode).getEqJoinConjuncts().isEmpty()
                        && !((HashJoinNode) joinNode).getMarkJoinConjuncts().isEmpty()) {
                    List<Expr> markConjuncts = ((HashJoinNode) joinNode).getMarkJoinConjuncts();
                    for (Expr expr : markConjuncts) {
                        Expr.extractSlots(expr, requiredOtherConjunctsSlotIdSet);
                    }
                }
                requiredOtherConjunctsSlotIdSet.forEach(e -> requiredExprIds.add(context.findExprId(e)));
                requiredSlotIdSet.forEach(e -> requiredExprIds.add(context.findExprId(e)));
                for (ExprId exprId : requiredExprIds) {
                    SlotId slotId = ((HashJoinNode) joinNode).getHashOutputExprSlotIdMap().get(exprId);
                    if (slotId != null) {
                        ((HashJoinNode) joinNode).addSlotIdToHashOutputSlotIds(slotId);
                    }
                }
                if (((HashJoinNode) joinNode).getHashOutputSlotIds().isEmpty()) {
                    // In FE, if all columns are pruned, hash output slots are empty.
                    // On the contrary, BE will keep all columns if hash output slots are empty.
                    // Currently BE will keep this behavior in order to be compatible with older planner.
                    // So we have to workaround this in FE by keeping at least one slot in oldHashOutputSlotIds.
                    // TODO: Remove this code when old planner is deleted and BE changes to be consistent with FE.
                    for (SlotId slotId : oldHashOutputSlotIds) {
                        ((HashJoinNode) joinNode).addSlotIdToHashOutputSlotIds(slotId);
                        break;
                    }
                }
            } else if (joinNode instanceof NestedLoopJoinNode) {
                NestedLoopJoinNode nestedLoopJoinNode = (NestedLoopJoinNode) joinNode;
                nestedLoopJoinNode.getMaterializedSlotIds().clear();
                nestedLoopJoinNode.enableMaterializedSlotIds();
                Set<ExprId> requiredExprIds = Sets.newHashSet();
                requiredSlotIdSet.forEach(e -> requiredExprIds.add(context.findExprId(e)));
                for (ExprId exprId : requiredExprIds) {
                    SlotId slotId = nestedLoopJoinNode.getMaterializedSlotIdMap().get(exprId);
                    if (slotId != null) {
                        nestedLoopJoinNode.addSlotIdToMaterializedSlotIds(slotId);
                    }
                }
            }
            return inputFragment;
        }

        if (inputPlanNode instanceof TableFunctionNode) {
            TableFunctionNode tableFunctionNode = (TableFunctionNode) inputPlanNode;
            // slots used by expandConjuncts must be added to TableFunctionNode's output slot ids
            List<Expr> expandConjuncts = tableFunctionNode.getExpandConjuncts();
            for (Expr expr : expandConjuncts) {
                Expr.extractSlots(expr, requiredSlotIdSet);
            }
            // A later layer may read a temporary slot for x + k. That slot is created by
            // the first projection, so only x and k belong to the table function's row here.
            tableFunctionNode.setOutputSlotIds(tableFunctionNode.getTupleIds().stream()
                    .flatMap(id -> context.getTupleDesc(id).getSlots().stream())
                    .map(SlotDescriptor::getId).filter(requiredSlotIdSet::contains)
                    .collect(Collectors.toList()));
        }

        if (inputPlanNode instanceof ScanNode) {
            TupleDescriptor projectionTuple = generateTupleDesc(slots,
                    ((ScanNode) inputPlanNode).getTupleDesc().getTable(), context);
            inputPlanNode.setProjectList(projectionExprs);
            inputPlanNode.setOutputTupleDesc(projectionTuple);

            if (inputPlanNode instanceof OlapScanNode) {
                ((OlapScanNode) inputPlanNode).updateRequiredSlots(context, requiredByProjectSlotIdSet);
            }
            updateScanSlotsMaterialization((ScanNode) inputPlanNode, requiredSlotIdSet,
                    requiredByProjectSlotIdSet, context);
        } else {
            TupleDescriptor tupleDescriptor = generateTupleDesc(slots, null, context);
            inputPlanNode.setProjectList(projectionExprs);
            inputPlanNode.setOutputTupleDesc(tupleDescriptor);
        }
        return inputFragment;
    }

    @Override
    public PlanFragment visitPhysicalRecursiveUnion(PhysicalRecursiveUnion<? extends Plan, ? extends Plan> recursiveCte,
            PlanTranslatorContext context) {
        List<PlanFragment> childrenFragments = new ArrayList<>();
        // Like a join or a set operation, a recursive union consumes its children's fragments
        // without an exchange boundary, so bucketed fusion must not delete the exchange that
        // keeps an olap scan in a fragment of its own.
        context.enterFragmentMergeChild();
        try {
            for (Plan plan : recursiveCte.children()) {
                childrenFragments.add(plan.accept(this, context));
            }
        } finally {
            context.exitFragmentMergeChild();
        }
        List<List<Expr>> distributeExprLists = getDistributeExprs(recursiveCte.children().toArray(new Plan[0]));
        TupleDescriptor setTuple = generateTupleDesc(recursiveCte.getOutput(), null, context);

        RecursiveCteNode recursiveCteNode = new RecursiveCteNode(context.nextPlanNodeId(), setTuple.getId(),
                recursiveCte.getCteName(), recursiveCte.isUnionAll());

        recursiveCteNode.setDistributeExprLists(getDistributeExpr(recursiveCte));
        recursiveCteNode.setChildrenDistributeExprLists(distributeExprLists);
        recursiveCteNode.setNereidsId(recursiveCte.getId());
        context.getNereidsIdToPlanNodeIdMap().put(recursiveCte.getId(), recursiveCteNode.getId());
        for (PlanFragment childFragment : childrenFragments) {
            recursiveCteNode.addChild(childFragment.getPlanRoot());
        }

        List<List<Expr>> materializedResultExprLists = Lists.newArrayList();
        for (int i = 0; i < recursiveCte.getRegularChildrenOutputs().size(); ++i) {
            List<SlotReference> resultExpressionList = recursiveCte.getRegularChildrenOutputs().get(i);
            List<Expr> exprList = Lists.newArrayList();
            for (SlotReference slotReference : resultExpressionList) {
                exprList.add(ExpressionTranslator.translate(slotReference, context));
            }
            materializedResultExprLists.add(exprList);
        }
        recursiveCteNode.setMaterializedResultExprLists(materializedResultExprLists);

        int childrenSize = childrenFragments.size();
        PlanFragment recursiveCteFragment = childrenFragments.get(childrenSize - 1);
        for (int i = childrenSize - 2; i >= 0; i--) {
            context.mergePlanFragment(childrenFragments.get(i), recursiveCteFragment);
            for (PlanFragment child : childrenFragments.get(i).getChildren()) {
                recursiveCteFragment.addChild(child);
            }
        }
        setPlanRoot(recursiveCteFragment, recursiveCteNode, recursiveCte);

        recursiveCteFragment.updateDataPartition(DataPartition.UNPARTITIONED);
        recursiveCteFragment.setOutputPartition(DataPartition.UNPARTITIONED);

        return recursiveCteFragment;
    }

    @Override
    public PlanFragment visitPhysicalRecursiveUnionAnchor(
            PhysicalRecursiveUnionAnchor<? extends Plan> recursiveUnionAnchor,
            PlanTranslatorContext context) {
        return recursiveUnionAnchor.child().accept(this, context);
    }

    @Override
    public PlanFragment visitPhysicalRecursiveUnionProducer(
            PhysicalRecursiveUnionProducer<? extends Plan> recursiveUnionProducer,
            PlanTranslatorContext context) {
        return recursiveUnionProducer.child().accept(this, context);
    }

    /**
     * Returns a new fragment with a UnionNode as its root. The data partition of the
     * returned fragment and how the data of the child fragments is consumed depends on the
     * data partitions of the child fragments:
     * - All child fragments are unpartitioned or partitioned: The returned fragment has an
     *   UNPARTITIONED or RANDOM data partition, respectively. The UnionNode absorbs the
     *   plan trees of all child fragments.
     * - Mixed partitioned/unpartitioned child fragments: The returned fragment is
     *   RANDOM partitioned. The plan trees of all partitioned child fragments are absorbed
     *   into the UnionNode. All unpartitioned child fragments are connected to the
     *   UnionNode via a RANDOM exchange, and remain unchanged otherwise.
     */
    @Override
    public PlanFragment visitPhysicalSetOperation(
            PhysicalSetOperation setOperation, PlanTranslatorContext context) {
        List<PlanFragment> childrenFragments = new ArrayList<>();
        context.enterFragmentMergeChild();
        try {
            for (Plan plan : setOperation.children()) {
                childrenFragments.add(plan.accept(this, context));
            }
        } finally {
            context.exitFragmentMergeChild();
        }
        List<List<Expr>> distributeExprLists = getDistributeExprs(setOperation.children().toArray(new Plan[0]));
        TupleDescriptor setTuple = generateTupleDesc(setOperation.getOutput(), null, context);

        SetOperationNode setOperationNode;
        // create setOperationNode
        if (setOperation instanceof PhysicalUnion) {
            setOperationNode = new UnionNode(context.nextPlanNodeId(), setTuple.getId());
        } else if (setOperation instanceof PhysicalExcept) {
            setOperationNode = new ExceptNode(context.nextPlanNodeId(), setTuple.getId());
        } else if (setOperation instanceof PhysicalIntersect) {
            setOperationNode = new IntersectNode(context.nextPlanNodeId(), setTuple.getId());
        } else {
            throw new RuntimeException("not support set operation type " + setOperation);
        }
        setOperationNode.setDistributeExprLists(getDistributeExpr(setOperation));
        setOperationNode.setChildrenDistributeExprLists(distributeExprLists);
        setOperationNode.setNereidsId(setOperation.getId());
        context.getNereidsIdToPlanNodeIdMap().put(setOperation.getId(), setOperationNode.getId());
        for (PlanFragment childFragment : childrenFragments) {
            setOperationNode.addChild(childFragment.getPlanRoot());
        }

        if (setOperation instanceof PhysicalUnion) {
            List<List<Expr>> materializedConstExprLists = Lists.newArrayList();
            for (List<NamedExpression> constExpressionList : ((PhysicalUnion) setOperation).getConstantExprsList()) {
                List<Expr> exprList = Lists.newArrayList();
                for (NamedExpression expression : constExpressionList) {
                    exprList.add(ExpressionTranslator.translate(expression, context));
                }
                materializedConstExprLists.add(exprList);
            }
            setOperationNode.setMaterializedConstExprLists(materializedConstExprLists);
        }

        List<List<Expr>> materializedResultExprLists = Lists.newArrayList();
        for (int i = 0; i < setOperation.getRegularChildrenOutputs().size(); ++i) {
            List<SlotReference> resultExpressionList = setOperation.getRegularChildrenOutputs().get(i);
            List<Expr> exprList = Lists.newArrayList();
            for (SlotReference slotReference : resultExpressionList) {
                exprList.add(ExpressionTranslator.translate(slotReference, context));
            }
            materializedResultExprLists.add(exprList);
        }
        setOperationNode.setMaterializedResultExprLists(materializedResultExprLists);

        PlanFragment setOperationFragment;
        if (childrenFragments.isEmpty()) {
            setOperationFragment = createPlanFragment(setOperationNode,
                    DataPartition.UNPARTITIONED, setOperation);
            context.addPlanFragment(setOperationFragment);
        } else {
            int childrenSize = childrenFragments.size();
            setOperationFragment = childrenFragments.get(childrenSize - 1);
            for (int i = childrenSize - 2; i >= 0; i--) {
                context.mergePlanFragment(childrenFragments.get(i), setOperationFragment);
                for (PlanFragment child : childrenFragments.get(i).getChildren()) {
                    setOperationFragment.addChild(child);
                }
            }
            setPlanRoot(setOperationFragment, setOperationNode, setOperation);
        }

        // in pipeline engine, we use parallel scan by default, but it broke the rule of data distribution
        // we need turn of parallel scan to ensure to get correct result.
        // TODO: nereids forbid all parallel scan under PhysicalSetOperation temporary
        if (findOlapScanNodesByPassExchangeNode(setOperationFragment.getPlanRoot())) {
            setOperationFragment.setHasColocatePlanNode(true);
            setOperationNode.setColocate(true);
        }

        // The regulator has already chosen whether bucket shuffle is legal and aligned the
        // other children to the basic child's buckets. Preserve that decision even when local
        // shuffle is disabled: scheduling still needs the marker to fill missing bucket receivers.
        // Colocate describes the basic scan's scheduling; BUCKET_SHUFFLE describes incoming data.
        for (Plan child : setOperation.children()) {
            PhysicalPlan childPhysicalPlan = (PhysicalPlan) child;
            if (JoinUtils.isStorageBucketed(childPhysicalPlan.getPhysicalProperties())) {
                setOperationNode.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
                break;
            }
        }

        return setOperationFragment;
    }

    @Override
    public PlanFragment visitPhysicalIntersect(PhysicalIntersect intersect, PlanTranslatorContext context) {
        PlanFragment fragment = visitPhysicalSetOperation(intersect, context);
        context.getRuntimeTranslator().ifPresent(runtimeFilterTranslator ->
                runtimeFilterTranslator.createLegacyRuntimeFilters(
                        intersect.getRuntimeFilters(), fragment.getPlanRoot(), context));
        return fragment;
    }

    @Override
    public PlanFragment visitPhysicalExcept(PhysicalExcept except, PlanTranslatorContext context) {
        PlanFragment fragment = visitPhysicalSetOperation(except, context);
        context.getRuntimeTranslator().ifPresent(runtimeFilterTranslator ->
                runtimeFilterTranslator.createLegacyRuntimeFilters(
                        except.getRuntimeFilters(), fragment.getPlanRoot(), context));
        return fragment;
    }

    /*-
     * Physical sort:
     * 1. Build sortInfo
     *    There are two types of slotRef:
     *    one is generated by the previous node, collectively called old.
     *    the other is newly generated by the sort node, collectively called new.
     *    Filling of sortInfo related data structures,
     *    a. ordering use newSlotRef.
     *    b. sortTupleSlotExprs use oldSlotRef.
     * 2. Create sortNode
     * 3. Create mergeFragment
     * TODO: When the slotRef of sort is currently generated,
     *       it will be based on the expression in select and orderBy expression in to ensure the uniqueness of slotRef.
     *       But eg:
     *       select a+1 from table order by a+1;
     *       the expressions of the two are inconsistent.
     *       The former will perform an additional Alias.
     *       Currently we cannot test whether this will have any effect.
     *       After a+1 can be parsed , reprocessing.
     */
    @Override
    public PlanFragment visitPhysicalQuickSort(PhysicalQuickSort<? extends Plan> sort,
            PlanTranslatorContext context) {
        PlanFragment inputFragment = sort.child(0).accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(sort.child(0));

        // 2. According to the type of sort, generate physical plan
        if (!sort.getSortPhase().isMerge()) {
            // For localSort or Gather->Sort, we just need to add sortNode
            SortNode sortNode = translateSortNode(sort, inputFragment.getPlanRoot(), context);
            sortNode.setDistributeExprLists(getDistributeExpr(sort));
            sortNode.setChildrenDistributeExprLists(distributeExprLists);
            addPlanRoot(inputFragment, sortNode, sort);
        } else {
            // For mergeSort, we need to push sortInfo to exchangeNode
            if (!(inputFragment.getPlanRoot() instanceof ExchangeNode)) {
                // if there is no exchange node for mergeSort
                //   e.g., localSort -> mergeSort
                // It means the local has satisfied the Gather property. We can just ignore mergeSort
                return inputFragment;
            }
            SortNode sortNode = (SortNode) inputFragment.getPlanRoot().getChild(0);
            ((ExchangeNode) inputFragment.getPlanRoot()).setMergeInfo(sortNode.getSortInfo());
            if (inputFragment.hasChild(0) && inputFragment.getChild(0).getSink() != null) {
                inputFragment.getChild(0).getSink().setMerge(true);
            }
            sortNode.setMergeByExchange();
            sortNode.setDistributeExprLists(getDistributeExpr(sort));
            sortNode.setChildrenDistributeExprLists(distributeExprLists);
        }
        return inputFragment;
    }

    @Override
    public PlanFragment visitPhysicalTopN(PhysicalTopN<? extends Plan> topN, PlanTranslatorContext context) {
        PlanFragment inputFragment = topN.child(0).accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(topN.child(0));
        // 2. According to the type of sort, generate physical plan
        if (!topN.getSortPhase().isMerge()) {
            // For localSort or Gather->Sort, we just need to add TopNNode
            SortNode sortNode = translateSortNode(topN, inputFragment.getPlanRoot(), context);
            sortNode.setOffset(topN.getOffset());
            sortNode.setLimit(topN.getLimit());
            if (context.getTopnFilterContext().isTopnFilterSource(topN)) {
                context.getTopnFilterContext().translateSource(topN, sortNode);
                TopnFilter filter = context.getTopnFilterContext().getTopnFilter(topN);
                List<Pair<Integer, Integer>> targets = new ArrayList<>();
                for (Entry<ScanNode, Expr> entry : filter.legacyTargets.entrySet()) {
                    Set<SlotRef> inputSlots = entry.getValue().getInputSlotRef();
                    if (inputSlots.size() != 1) {
                        LOG.warn("topn filter targets error: " + inputSlots);
                    } else {
                        SlotRef slot = inputSlots.iterator().next();
                        targets.add(Pair.of(entry.getKey().getId().asInt(),
                                (slot.getDesc().getId().asInt())));
                    }
                }
                sortNode.setTopnFilterTargets(targets);
            }
            // push sort to scan opt
            if (sortNode.getChild(0) instanceof OlapScanNode) {
                OlapScanNode scanNode = ((OlapScanNode) sortNode.getChild(0));
                // When the offset is set, the pushed scan limit is limit + offset. If that overflows the
                // long range it would wrap to a negative limit, so skip the whole push-sort-to-scan
                // optimization (do not push the sort info either); the sort node still applies the real
                // limit/offset. Sort info and sort limit are always pushed together.
                boolean limitOverflows = sortNode.getOffset() > 0
                        && Utils.addOverflows(sortNode.getLimit(), sortNode.getOffset());
                if (checkPushSort(sortNode, scanNode.getOlapTable()) && !limitOverflows) {
                    SortInfo sortInfo = sortNode.getSortInfo();
                    scanNode.setSortInfo(sortInfo);
                    if (sortNode.getOffset() > 0) {
                        scanNode.setSortLimit(sortNode.getLimit() + sortNode.getOffset());
                    } else {
                        scanNode.setSortLimit(sortNode.getLimit());
                    }
                }
            }
            sortNode.setDistributeExprLists(
                    CollectionUtils.isEmpty(distributeExprLists) ? null : distributeExprLists.get(0)
            );
            sortNode.setChildrenDistributeExprLists(distributeExprLists);
            addPlanRoot(inputFragment, sortNode, topN);
        } else {
            // For mergeSort, we need to push sortInfo to exchangeNode
            if (!(inputFragment.getPlanRoot() instanceof ExchangeNode)) {
                // if there is no exchange node for mergeSort
                //   e.g., mergeTopN -> localTopN
                // It means the local has satisfied the Gather property. We can just ignore mergeSort
                inputFragment.getPlanRoot().setOffset(topN.getOffset());
                inputFragment.getPlanRoot().setLimit(topN.getLimit());
                return inputFragment;
            }
            ExchangeNode exchangeNode = (ExchangeNode) inputFragment.getPlanRoot();
            exchangeNode.setDistributeExprLists(
                    CollectionUtils.isEmpty(distributeExprLists) ? null : distributeExprLists.get(0)
            );
            exchangeNode.setChildrenDistributeExprLists(distributeExprLists);
            exchangeNode.setMergeInfo(((SortNode) exchangeNode.getChild(0)).getSortInfo());
            if (inputFragment.hasChild(0) && inputFragment.getChild(0).getSink() != null) {
                inputFragment.getChild(0).getSink().setMerge(true);
            }
            exchangeNode.setLimit(topN.getLimit());
            exchangeNode.setOffset(topN.getOffset());
            ((SortNode) exchangeNode.getChild(0)).setMergeByExchange();
        }
        updateLegacyPlanIdToPhysicalPlan(inputFragment.getPlanRoot(), topN);
        return inputFragment;
    }

    @Override
    public PlanFragment visitPhysicalRepeat(PhysicalRepeat<? extends Plan> repeat, PlanTranslatorContext context) {
        PlanFragment inputPlanFragment = repeat.child(0).accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(repeat.child(0));

        List<Expression> flattenGroupingExpressions = repeat.getGroupByExpressions();
        Set<Slot> preRepeatExpressions = Sets.newLinkedHashSet();
        // keep group by expression coming first
        for (Expression groupByExpr : flattenGroupingExpressions) {
            // NormalizeRepeat had converted group by expression to slot
            preRepeatExpressions.add((Slot) groupByExpr);
        }

        // add aggregate function used expressions
        for (NamedExpression outputExpr : repeat.getOutputExpressions()) {
            if (!outputExpr.containsType(GroupingScalarFunction.class)) {
                preRepeatExpressions.add(outputExpr.toSlot());
            }
        }

        List<Expr> preRepeatExprs = preRepeatExpressions.stream()
                .map(expr -> ExpressionTranslator.translate(expr, context))
                .collect(ImmutableList.toImmutableList());

        // outputSlots's order must match preRepeatExprs, then grouping id, then grouping function slots
        Builder<Slot> outputSlotsBuilder
                = ImmutableList.builderWithExpectedSize(repeat.getOutputExpressions().size() + 1);
        outputSlotsBuilder.addAll(preRepeatExpressions);
        outputSlotsBuilder.add(repeat.getGroupingId().toSlot());
        for (NamedExpression outputExpr : repeat.getOutputExpressions()) {
            if (outputExpr.containsType(GroupingScalarFunction.class)) {
                outputSlotsBuilder.add(outputExpr.toSlot());
            }
        }

        List<Slot> outputSlots = outputSlotsBuilder.build();
        // NOTE: we should first translate preRepeatExprs, then generate output tuple,
        //       or else the preRepeatExprs can not find the bottom slotRef and throw
        //       exception: invalid slot id
        TupleDescriptor outputTuple = generateTupleDesc(outputSlots, null, context);

        // cube and rollup already convert to grouping sets in LogicalPlanBuilder.withAggregate()
        GroupingInfo groupingInfo = new GroupingInfo(outputTuple, preRepeatExprs);

        List<Integer> slotIdList = getSlotIds(outputTuple);
        List<Set<Integer>> repeatSlotIdList = repeat.computeRepeatSlotIdList(slotIdList, outputSlots);
        Set<Integer> allSlotId = repeatSlotIdList.stream()
                .flatMap(Set::stream)
                .collect(ImmutableSet.toImmutableSet());

        RepeatNode repeatNode = new RepeatNode(context.nextPlanNodeId(),
                inputPlanFragment.getPlanRoot(), groupingInfo, repeatSlotIdList,
                allSlotId, repeat.computeGroupingFunctionsValues());
        repeatNode.setNereidsId(repeat.getId());
        context.getNereidsIdToPlanNodeIdMap().put(repeat.getId(), repeatNode.getId());
        repeatNode.setDistributeExprLists(getDistributeExpr(repeat));
        repeatNode.setChildrenDistributeExprLists(distributeExprLists);
        addPlanRoot(inputPlanFragment, repeatNode, repeat);
        updateLegacyPlanIdToPhysicalPlan(inputPlanFragment.getPlanRoot(), repeat);
        return inputPlanFragment;
    }

    @Override
    public PlanFragment visitPhysicalWindow(PhysicalWindow<? extends Plan> physicalWindow,
            PlanTranslatorContext context) {
        PlanFragment inputPlanFragment = physicalWindow.child(0).accept(this, context);
        List<List<Expr>> distributeExprLists = getDistributeExprs(physicalWindow.child(0));

        // 1. translate to old optimizer variable
        // variable in Nereids
        WindowFrameGroup windowFrameGroup = physicalWindow.getWindowFrameGroup();
        List<Expression> partitionKeyList = Lists.newArrayList(windowFrameGroup.getPartitionKeys());
        List<OrderExpression> orderKeyList = windowFrameGroup.getOrderKeys();
        List<NamedExpression> windowFunctionList = windowFrameGroup.getGroups();
        WindowFrame windowFrame = windowFrameGroup.getWindowFrame();

        // partition by clause
        List<Expr> partitionExprs = partitionKeyList.stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toList());

        // order by clause
        List<OrderByElement> orderByElements = orderKeyList.stream()
                .map(orderKey -> new OrderByElement(
                        ExpressionTranslator.translate(orderKey.child(), context),
                        orderKey.isAsc(), orderKey.isNullFirst()))
                .collect(Collectors.toList());

        // function calls
        List<Expr> analyticFnCalls = windowFunctionList.stream()
                .map(e -> {
                    Expression function = e.child(0).child(0);
                    AggregateParam param = AggregateParam.LOCAL_RESULT;
                    function = function.rewriteDownShortCircuit(
                            expr -> {
                                if (expr instanceof AggregateFunction) {
                                    return new AggregateExpression((AggregateFunction) expr, param);
                                }
                                return expr;
                            }
                    );
                    return ExpressionTranslator.translate(function, context);
                })
                .map(FunctionCallExpr.class::cast)
                .peek(fnCall -> {
                    fnCall.setIsAnalyticFnCall(true);
                    ((org.apache.doris.catalog.AggregateFunction) fnCall.getFn()).setIsAnalyticFn(true);
                })
                .collect(Collectors.toList());

        // analytic window
        AnalyticWindow analyticWindow = physicalWindow.translateWindowFrame(windowFrame, context);

        // 2. generate tupleDesc
        List<Slot> windowSlotList = windowFunctionList.stream()
                .map(NamedExpression::toSlot)
                .collect(Collectors.toList());
        TupleDescriptor outputTupleDesc = generateTupleDesc(windowSlotList, null, context);

        // 3. generate AnalyticEvalNode
        AnalyticEvalNode analyticEvalNode = new AnalyticEvalNode(
                context.nextPlanNodeId(),
                inputPlanFragment.getPlanRoot(),
                analyticFnCalls,
                partitionExprs,
                orderByElements,
                analyticWindow,
                outputTupleDesc
        );
        analyticEvalNode.setNereidsId(physicalWindow.getId());
        context.getNereidsIdToPlanNodeIdMap().put(physicalWindow.getId(), analyticEvalNode.getId());
        analyticEvalNode.setDistributeExprLists(getDistributeExpr(physicalWindow));
        analyticEvalNode.setChildrenDistributeExprLists(distributeExprLists);
        PlanNode root = inputPlanFragment.getPlanRoot();
        if (root instanceof SortNode) {
            ((SortNode) root).setIsAnalyticSort(true);
        }
        inputPlanFragment.addPlanRoot(analyticEvalNode);

        // in pipeline engine, we use parallel scan by default, but it broke the rule of data distribution
        // we need turn of parallel scan to ensure to get correct result.
        // TODO: nereids forbid all parallel scan under PhysicalSetOperation temporary
        if (findOlapScanNodesByPassExchangeNode(inputPlanFragment.getPlanRoot())) {
            inputPlanFragment.setHasColocatePlanNode(true);
            analyticEvalNode.setColocate(true);
            if (root instanceof SortNode) {
                ((SortNode) root).setColocate(true);
            }
        }
        return inputPlanFragment;
    }

    @Override
    public PlanFragment visitPhysicalLazyMaterialize(PhysicalLazyMaterialize<? extends Plan> materialize,
            PlanTranslatorContext context) {
        PlanFragment inputPlanFragment = materialize.child(0).accept(this, context);
        TupleDescriptor materializeTupleDesc = generateTupleDesc(materialize.getOutput(), null, context);

        MaterializationNode materializeNode = new MaterializationNode(context.nextPlanNodeId(), materializeTupleDesc,
                inputPlanFragment.getPlanRoot());

        List<Expr> rowIds = materialize.getRowIds().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toList());
        materializeNode.setRowIds(rowIds);

        materializeNode.setLazyColumns(materialize.getLazyColumns());
        materializeNode.setLocations(materialize.getLazySlotLocations());
        materializeNode.setColumnIdxsLists(materialize.getLazyBaseColumnIndices());
        materializeNode.setDistributeExprLists(getDistributeExpr(materialize));

        List<Boolean> rowStoreFlags = new ArrayList<>();
        for (Relation relation : materialize.getRelations()) {
            rowStoreFlags.add(shouldUseRowStore(relation, materialize.getLazySlots(relation)));
        }
        materializeNode.setRowStoreFlags(rowStoreFlags);

        materializeNode.setTopMaterializeNode(context.isTopMaterializeNode());
        if (context.isTopMaterializeNode()) {
            context.setTopMaterializeNode(false);
        }

        inputPlanFragment.addPlanRoot(materializeNode);
        return inputPlanFragment;
    }

    /** The names of the columns a lazily materialized scan leaves to the second phase. */
    private static List<String> lazyColumnNames(List<Slot> lazySlots) {
        return lazySlots.stream()
                .map(slot -> ((SlotReference) slot).getOriginalColumn().map(Column::getName).orElse(slot.getName()))
                .collect(Collectors.toList());
    }

    static boolean canUseRowStoreForLazySlots(List<Slot> lazySlots) {
        return RowStoreFetchChecker.canUseRowStoreForLazySlots(lazySlots);
    }

    private boolean shouldUseRowStore(Relation rel, List<Slot> lazySlots) {
        boolean useRowStore = false;
        if (rel instanceof PhysicalOlapScan) {
            OlapTable olapTable = ((PhysicalOlapScan) rel).getTable();
            useRowStore = olapTable.storeRowColumn()
                    && CollectionUtils.isEmpty(olapTable.getTableProperty().getCopiedRowStoreColumns());
        }
        return useRowStore && canUseRowStoreForLazySlots(lazySlots)
                && !hasNestedAccessPaths(rel, lazySlots);
    }

    private boolean hasNestedAccessPaths(Relation rel, List<Slot> lazySlots) {
        Set<Integer> lazyColumnUniqueIds = new HashSet<>();
        for (Slot lazySlot : lazySlots) {
            SlotReference slotReference = (SlotReference) lazySlot;
            lazyColumnUniqueIds.add(slotReference.getOriginalColumn().get().getUniqueId());
        }
        for (Slot outputSlot : rel.getOutput()) {
            if (outputSlot instanceof SlotReference) {
                SlotReference slotReference = (SlotReference) outputSlot;
                if (slotReference.getOriginalColumn().isPresent()
                        && lazyColumnUniqueIds.contains(slotReference.getOriginalColumn().get().getUniqueId())
                        && hasNestedAccessPaths(slotReference)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean hasNestedAccessPaths(SlotReference slotReference) {
        return slotReference.getAllAccessPaths().map(paths -> !paths.isEmpty()).orElse(false)
                || slotReference.getPredicateAccessPaths().map(paths -> !paths.isEmpty()).orElse(false);
    }

    @Override
    public PlanFragment visitPhysicalLazyMaterializeTVFScan(PhysicalLazyMaterializeTVFScan tvfRelation,
            PlanTranslatorContext context) {
        TableValuedFunctionIf catalogFunction = tvfRelation.getFunction().getCatalogFunction();
        List<Slot> slots = tvfRelation.getOutput();
        TupleDescriptor tupleDescriptor = generateTupleDesc(slots, tvfRelation.getFunction().getTable(), context);
        SessionVariable sv = ConnectContext.get().getSessionVariable();
        ScanNode scanNode = catalogFunction.getScanNode(context.nextPlanNodeId(), tupleDescriptor, sv);
        populateSearchPrefilter(tvfRelation, scanNode, context);
        if (scanNode instanceof PluginDrivenScanNode) {
            ((PluginDrivenScanNode) scanNode).setTopnLazyMaterializedColumns(
                    lazyColumnNames(tvfRelation.getLazySlots()));
        }
        scanNode.setEnableConditionCache(true);
        scanNode.setDistributeExprLists(getDistributeExpr(tvfRelation));
        scanNode.setNereidsId(tvfRelation.getId());
        context.getNereidsIdToPlanNodeIdMap().put(tvfRelation.getId(), scanNode.getId());
        Utils.execWithUncheckedException(scanNode::init);
        context.getRuntimeTranslator().ifPresent(
                runtimeFilterGenerator -> runtimeFilterGenerator.getContext().getTargetListByScan(tvfRelation)
                        .forEach(expr -> runtimeFilterGenerator.translateRuntimeFilterTarget(expr, scanNode, context)
                        )
        );
        context.addScanNode(scanNode, tvfRelation);

        // TODO: it is weird update label in this way
        // set label for explain
        for (Slot slot : slots) {
            String tableColumnName = TableValuedFunctionIf.TVF_TABLE_PREFIX + tvfRelation.getFunction().getName()
                    + "." + slot.getName();
            context.findSlotRef(slot.getExprId()).setLabel(tableColumnName);
        }

        PlanFragment planFragment = createPlanFragment(scanNode, DataPartition.RANDOM, tvfRelation);
        context.addPlanFragment(planFragment);
        updateLegacyPlanIdToPhysicalPlan(planFragment.getPlanRoot(), tvfRelation);
        return planFragment;
    }

    @Override
    public PlanFragment visitPhysicalLazyMaterializeOlapScan(PhysicalLazyMaterializeOlapScan lazyScan,
            PlanTranslatorContext context) {
        PlanFragment planFragment = computePhysicalOlapScan(lazyScan.getScan(), context);
        OlapScanNode olapScanNode = (OlapScanNode) planFragment.getPlanRoot();
        // set lazy materialized context
        olapScanNode.setIsTopnLazyMaterialize(true);
        olapScanNode.setGlobalRowIdColumn(lazyScan.getRowId().getOriginalColumn().get());
        Set<SlotId> scanIds = lazyScan.getOutput().stream().map(NamedExpression::getExprId)
                .map(context::findSlotRef).filter(Objects::nonNull).map(SlotRef::getSlotId)
                .collect(Collectors.toSet());

        olapScanNode.updateRequiredSlots(context, scanIds);
        preserveStorageSemanticSlots(olapScanNode, scanIds, true);
        preserveExtraStorageKeySlots(olapScanNode, scanIds);
        olapScanNode.getTupleDesc().getSlots().removeIf(slot -> !scanIds.contains(slot.getId()));
        context.createSlotDesc(olapScanNode.getTupleDesc(), lazyScan.getRowId());
        for (Slot slot : lazyScan.getOutput()) {
            if (((SlotReference) slot).getOriginalColumn().isPresent()) {
                olapScanNode.addTopnLazyMaterializeOutputColumns(((SlotReference) slot).getOriginalColumn().get());
            }
        }

        translateRuntimeFilter(lazyScan, olapScanNode, context);

        return planFragment;
    }

    /* ********************************************************************************************
     * private functions
     * ******************************************************************************************** */

    private PartitionSortNode translatePartitionSortNode(PhysicalPartitionTopN<? extends Plan> partitionTopN,
            PlanNode childNode, PlanTranslatorContext context) {
        List<Expr> partitionExprs = partitionTopN.getPartitionKeys().stream()
                .map(e -> ExpressionTranslator.translate(e, context))
                .collect(Collectors.toList());
        // partition key should on child tuple, sort key should on partition top's tuple
        TupleDescriptor sortTuple = generateTupleDesc(partitionTopN.child().getOutput(), null, context);
        final SortInfo sortInfo = getSortInfo(partitionTopN.getOrderKeys(), context, sortTuple);
        PartitionSortNode partitionSortNode = new PartitionSortNode(context.nextPlanNodeId(), childNode,
                partitionTopN.getFunction(), partitionExprs, sortInfo, partitionTopN.hasGlobalLimit(),
                partitionTopN.getPartitionLimit(), partitionTopN.getPhase());
        partitionSortNode.setNereidsId(partitionTopN.getId());
        context.getNereidsIdToPlanNodeIdMap().put(partitionTopN.getId(), partitionSortNode.getId());
        if (partitionTopN.getStats() != null) {
            partitionSortNode.setCardinality((long) partitionTopN.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(partitionSortNode, partitionTopN);
        return partitionSortNode;
    }

    private static @NonNull SortInfo getSortInfo(List<OrderKey> orderKeys, PlanTranslatorContext context,
            TupleDescriptor sortTuple) {
        List<Expr> orderingExprs = Lists.newArrayList();
        List<Boolean> ascOrders = Lists.newArrayList();
        List<Boolean> nullsFirstParams = Lists.newArrayList();
        orderKeys.forEach(k -> {
            orderingExprs.add(ExpressionTranslator.translate(k.getExpr(), context));
            ascOrders.add(k.isAsc());
            nullsFirstParams.add(k.isNullFirst());
        });
        return new SortInfo(orderingExprs, ascOrders, nullsFirstParams, sortTuple);
    }

    private SortNode translateSortNode(AbstractPhysicalSort<? extends Plan> sort, PlanNode childNode,
            PlanTranslatorContext context) {
        TupleDescriptor sortTuple = generateTupleDesc(sort.child().getOutput(), null, context);
        final SortInfo sortInfo = getSortInfo(sort.getOrderKeys(), context, sortTuple);
        SortNode sortNode = new SortNode(context.nextPlanNodeId(), childNode, sortInfo, sort instanceof PhysicalTopN);
        sortNode.setNereidsId(sort.getId());
        context.getNereidsIdToPlanNodeIdMap().put(sort.getId(), sortNode.getId());
        if (sort.getStats() != null) {
            sortNode.setCardinality((long) sort.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(sortNode, sort);
        return sortNode;
    }

    private void updateScanSlotsMaterialization(ScanNode scanNode,
            Set<SlotId> requiredSlotIdSet, Set<SlotId> requiredByProjectSlotIdSet,
            PlanTranslatorContext context) {
        Set<SlotId> requiredWithVirtualColumns = Sets.newHashSet(requiredByProjectSlotIdSet);
        for (SlotDescriptor virtualSlot : scanNode.getTupleDesc().getSlots()) {
            Expr virtualColumn = virtualSlot.getVirtualColumn();
            if (virtualColumn == null) {
                continue;
            }
            Set<Expr> slotRefs = Sets.newHashSet();
            virtualColumn.collect(e -> e instanceof SlotRef, slotRefs);
            Set<SlotId> virtualColumnInputSlotIds = slotRefs.stream()
                    .filter(s -> s instanceof SlotRef)
                    .map(s -> (SlotRef) s)
                    .map(SlotRef::getSlotId)
                    .collect(Collectors.toSet());
            requiredWithVirtualColumns.addAll(virtualColumnInputSlotIds);
        }
        if (scanNode instanceof PluginDrivenScanNode) {
            PluginDrivenScanNode pluginScan = (PluginDrivenScanNode) scanNode;
            preserveConnectorMustReadSlots(pluginScan, requiredWithVirtualColumns);
            // Only predicate inputs outside the projection, virtual inputs and mandatory reads can disappear.
            Set<SlotId> filterOnly = Sets.newHashSet(requiredSlotIdSet);
            filterOnly.removeAll(requiredWithVirtualColumns);
            pluginScan.setFilterOnlySlots(filterOnly);
        }
        requiredWithVirtualColumns.addAll(requiredSlotIdSet);
        if (scanNode instanceof OlapScanNode) {
            preserveStorageSemanticSlots((OlapScanNode) scanNode, requiredWithVirtualColumns, false);
            preserveExtraStorageKeySlots((OlapScanNode) scanNode, requiredWithVirtualColumns);
        }
        // Find the smallest column, for count(*) or other situation that slot is empty after prune
        SlotDescriptor smallest = getSmallestSlot(scanNode.getTupleDesc().getSlots());
        scanNode.getTupleDesc().getSlots().removeIf(s -> !requiredWithVirtualColumns.contains(s.getId()));
        if (scanNode.getTupleDesc().getSlots().isEmpty()) {
            // COUNT(*) hides source types from expression checks, but BE still constructs this scan slot.
            if (smallest == null) {
                TableIf table = scanNode.getTupleDesc().getTable();
                throw new AnalysisException("No supported columns available to scan "
                        + (table == null ? "tuple " + scanNode.getTupleDesc().getId()
                                : "table '" + table.getName() + "'"));
            }
            scanNode.getTupleDesc().getSlots().add(smallest);
        }
        if (context.getSessionVariable() != null
                && context.getSessionVariable().forbidUnknownColStats
                && !StatisticConstants.isSystemTable(scanNode.getTupleDesc().getTable())) {
            for (SlotId slotId : requiredByProjectSlotIdSet) {
                if (context.isColumnStatsUnknown(scanNode, slotId)) {
                    String colName = scanNode.getTupleDesc().getSlot(slotId.asInt()).getColumn().getName();
                    throw new AnalysisException("meet unknown column stats: " + colName);
                }
            }
            context.removeScanFromStatsUnknownColumnsMap(scanNode);
        }
    }

    /**
     * AGG and UNIQUE-without-MoW readers merge rows by key, so the keys must stay in the scan tuple
     * even when the query selects none of them: {@code SELECT v1 FROM agg_table} still has to group
     * by (k1, k2). They go through {@code extra_key_column_slot_ids} because direct readers may
     * synthesize placeholders for them instead of reading them.
     */
    private void preserveExtraStorageKeySlots(OlapScanNode scanNode, Set<SlotId> requiredSlotIds) {
        if (!shouldPreserveStorageKeySlots(scanNode)) {
            return;
        }
        for (SlotDescriptor slot : scanNode.getTupleDesc().getSlots()) {
            Column column = slot.getColumn();
            if (column == null || !column.isKey()) {
                // OLAP scan tuples follow the storage schema, where key columns form the prefix.
                break;
            }
            if (!requiredSlotIds.contains(slot.getId())) {
                scanNode.getExtraKeyColumnSlotIds().add(slot.getId().asInt());
                requiredSlotIds.add(slot.getId());
            }
        }
    }

    /**
     * Keeps the slots of the columns a plugin connector must read for this scan even when the query
     * references none of them — the plugin-table counterpart of {@link #preserveExtraStorageKeySlots}, and
     * for the same reason: a reader that merges or suppresses rows by key needs the key whether or not the
     * user selected it. The connector answers per scan
     * ({@code ConnectorScanPlanProvider.getMustReadColumns}, empty by default), so every connector that needs
     * nothing beyond the projection prunes exactly as before.
     *
     * <p>Only the scan's tuple is widened. The project above it was already given its own output tuple and
     * project list a few lines up, so a column preserved here is read and then dropped — it never reaches the
     * query's output.</p>
     *
     * <p>A name that matches no slot fails the query loud rather than being skipped: it means the connector
     * and the engine disagree about the table's columns, and the connector's reader would then be handed a
     * scan missing a column it said it needs — silently wrong rows, not an error. Static + visible for testing
     * so the ask-and-preserve step is pinned without a live connector.</p>
     */
    @VisibleForTesting
    static void preserveConnectorMustReadSlots(PluginDrivenScanNode scanNode, Set<SlotId> requiredSlotIds) {
        Set<String> mustRead = scanNode.mustReadColumnsFromConnector();
        if (mustRead.isEmpty()) {
            return;
        }
        Set<String> missing = Sets.newLinkedHashSet(mustRead);
        for (SlotDescriptor slot : scanNode.getTupleDesc().getSlots()) {
            Column column = slot.getColumn();
            if (column != null && mustRead.contains(column.getName())) {
                requiredSlotIds.add(slot.getId());
                missing.remove(column.getName());
            }
        }
        if (!missing.isEmpty()) {
            throw new AnalysisException("connector requires column(s) " + missing
                    + " to be read, but the scan has no such column");
        }
    }

    /**
     * Adds the columns the storage reader needs beyond the query's projection, routing to the one
     * case the table and read mode call for: changelog bookkeeping, the snapshot commit TSO, or
     * the merge sequence column. No SQL statement names any of them.
     */
    private void preserveStorageSemanticSlots(OlapScanNode scanNode, Set<SlotId> requiredSlotIds,
            boolean requireSequenceForLazyMaterialization) {
        if (scanNode.getOlapTable() instanceof OlapChangelogTableWrapper
                && scanNode.getScanParams() != null
                && scanNode.getScanParams().incrementalRead()) {
            preserveChangelogSemanticSlots(scanNode, requiredSlotIds);
            return;
        }
        if (scanNode.getOlapTable() instanceof OlapTableWrapper
                && !(scanNode.getOlapTable() instanceof OlapChangelogTableWrapper)) {
            preserveSnapshotCommitTsoSlot(scanNode, requiredSlotIds);
        }
        preserveMergeSequenceSlots(scanNode, requiredSlotIds, requireSequenceForLazyMaterialization);
    }

    /**
     * A snapshot read keeps only the rows committed at or before the stream's snapshot TSO, and BE
     * builds that predicate on the commit-TSO column ({@code OlapScanner::_init_tso_predicates}
     * fails the scan outright when it is absent), yet {@code SELECT id, v FROM s@snapshot()} never
     * names it.
     */
    private void preserveSnapshotCommitTsoSlot(OlapScanNode scanNode, Set<SlotId> requiredSlotIds) {
        SlotDescriptor commitTsoSlot = scanNode.getTupleDesc().getSlots().stream()
                .filter(slot -> slot.getColumn() != null
                        && slot.getColumn().getName().equals(Column.COMMIT_TSO_COL))
                .findFirst()
                .orElse(null);
        Preconditions.checkState(commitTsoSlot != null,
                "commit TSO slot is missing from snapshot scan tuple");
        preserveStorageSlot(commitTsoSlot, requiredSlotIds);
    }

    /**
     * An {@code @incr} read folds all changes to a row into one record: TSO is the tie-break column
     * ordering them, and the folded result is written back into OP as the change kind the user
     * sees, so every scan type needs both slots present. MIN_DELTA compares the complete first
     * BEFORE and last AFTER row images, including value columns omitted by the SQL projection.
     * DETAIL needs BEFORE images only for projected values. APPEND_ONLY never groups and needs
     * neither keys nor BEFORE images.
     */
    private void preserveChangelogSemanticSlots(OlapScanNode scanNode, Set<SlotId> requiredSlotIds) {
        OlapChangelogTableWrapper wrapper = (OlapChangelogTableWrapper) scanNode.getOlapTable();
        TChangelogScanType scanType = OlapScanNode.parseChangelogScanType(
                scanNode.getScanParams(), wrapper.getOriginTable());
        if (scanType == TChangelogScanType.NONE) {
            return;
        }

        List<SlotDescriptor> scanSlots = scanNode.getTupleDesc().getSlots();
        Map<String, SlotDescriptor> slotByName = scanSlots.stream()
                .filter(slot -> slot.getColumn() != null)
                .collect(Collectors.toMap(
                        slot -> slot.getColumn().getName(), slot -> slot, (left, right) -> left));

        preserveStorageSlot(slotByName.get(Column.CHANGELOG_TSO_COL), requiredSlotIds);
        preserveStorageSlot(slotByName.get(Column.CHANGELOG_OP_COL), requiredSlotIds);
        if (scanType == TChangelogScanType.APPEND_ONLY) {
            return;
        }

        for (SlotDescriptor slot : scanSlots) {
            Column column = slot.getColumn();
            if (column != null && column.isKey()) {
                preserveStorageSlot(slot, requiredSlotIds);
            }
        }

        Map<Integer, SlotDescriptor> slotByUid = scanSlots.stream()
                .filter(slot -> slot.getColumn() != null)
                .collect(Collectors.toMap(slot -> slot.getColumn().getUniqueId(), slot -> slot));
        boolean preserveCompleteRow = scanType == TChangelogScanType.MIN_DELTA;
        for (Pair<Column, Column> pair : wrapper.getChangelogReadColumnPairs()) {
            SlotDescriptor current = slotByUid.get(pair.first.getUniqueId());
            SlotDescriptor before = slotByUid.get(pair.second.getUniqueId());
            // A preceding lazy-materialization projection may already have removed an
            // unrelated DETAIL pair. MIN_DELTA must retain every pair at each pruning pass.
            if (!preserveCompleteRow && current == null && before == null) {
                continue;
            }
            Preconditions.checkState(current != null && before != null,
                    "Changelog semantic slots must exist before physical pruning");
            if (preserveCompleteRow || requiredSlotIds.contains(current.getId())
                    || requiredSlotIds.contains(before.getId())) {
                preserveStorageSlot(current, requiredSlotIds);
                preserveStorageSlot(before, requiredSlotIds);
            }
        }
    }

    /**
     * When rows share a key the sequence column decides the winner, so {@code SELECT v1 FROM
     * mor_table} without it can hand back the losing row's value. Key-only projections are exempt:
     * the key reads the same whichever row wins. {@code getColumnSeqMapping()} covers tables where
     * value columns carry their own sequence column rather than one table-wide column.
     */
    private void preserveMergeSequenceSlots(OlapScanNode scanNode, Set<SlotId> requiredSlotIds,
            boolean requireSequenceForLazyMaterialization) {
        if (!shouldPreserveStorageKeySlots(scanNode)) {
            return;
        }

        List<SlotDescriptor> scanSlots = scanNode.getTupleDesc().getSlots();
        Set<String> sequenceColumnNames = Sets.newHashSet();
        boolean requiresSequenceColumn = requireSequenceForLazyMaterialization;
        Map<String, List<String>> columnSeqMapping = getStorageSemanticTable(scanNode).getColumnSeqMapping();
        for (SlotDescriptor slot : scanSlots) {
            Column column = slot.getColumn();
            if (column == null || column.isKey() || column.isSequenceColumn()
                    || !requiredSlotIds.contains(slot.getId())) {
                continue;
            }
            requiresSequenceColumn = true;
            for (Map.Entry<String, List<String>> entry : columnSeqMapping.entrySet()) {
                if (entry.getValue().stream().anyMatch(column.getName()::equalsIgnoreCase)) {
                    sequenceColumnNames.add(entry.getKey());
                }
            }
        }

        for (SlotDescriptor slot : scanSlots) {
            Column column = slot.getColumn();
            if (column == null) {
                continue;
            }
            if ((requiresSequenceColumn && column.isSequenceColumn())
                    || sequenceColumnNames.stream().anyMatch(column.getName()::equalsIgnoreCase)) {
                preserveStorageSlot(slot, requiredSlotIds);
            }
        }
    }

    private void preserveStorageSlot(SlotDescriptor slot, Set<SlotId> requiredSlotIds) {
        Preconditions.checkNotNull(slot, "storage semantic dependency slot is missing");
        requiredSlotIds.add(slot.getId());
    }

    private boolean shouldPreserveStorageKeySlots(OlapScanNode scanNode) {
        OlapTable storageSemanticTable = getStorageSemanticTable(scanNode);
        long selectedIndexId = scanNode.getSelectedIndexId() == -1
                ? scanNode.getOlapTable().getBaseIndexId()
                : scanNode.getSelectedIndexId();
        KeysType keysType = scanNode.getOlapTable().getIndexMetaByIndexId(selectedIndexId).getKeysType();
        return keysType == KeysType.AGG_KEYS
                || (keysType == KeysType.UNIQUE_KEYS
                        && !storageSemanticTable.getEnableUniqueKeyMergeOnWrite());
    }

    private OlapTable getStorageSemanticTable(OlapScanNode scanNode) {
        OlapTable scanTable = scanNode.getOlapTable();
        return scanTable instanceof OlapTableWrapper
                ? ((OlapTableWrapper) scanTable).getOriginTable()
                : scanTable;
    }

    /**
     * Get the smallest slot whose type has no unsupported fields.
     *
     * @param slots slot list
     * @return the smallest eligible slot, or null if none is available
     */
    @VisibleForTesting
    @Nullable
    public static SlotDescriptor getSmallestSlot(List<SlotDescriptor> slots) {
        if (slots == null || slots.isEmpty()) {
            return null;
        }
        // Scan tuples still expose unused schema columns after logical expression validation.
        return slots.stream()
                .filter(slot -> !slot.getType().typeContainsUnsupported())
                .min(new SlotSizeComparator())
                .orElse(null);
    }

    /**
     * Comparator to compare the size of two slots.
     */
    public static class SlotSizeComparator implements Comparator<SlotDescriptor> {
        @Override
        public int compare(SlotDescriptor s1, SlotDescriptor s2) {
            int p1 = typePriority(s1);
            int p2 = typePriority(s2);

            if (p1 != p2) {
                return Integer.compare(p1, p2);
            }

            int res = Integer.compare(s1.getType().getSlotSize(), s2.getType().getSlotSize());
            if (res != 0) {
                return res;
            } else {
                return Integer.compare(s1.getType().getLength(), s2.getType().getLength());
            }
        }

        private int typePriority(SlotDescriptor s) {
            if (s.getType().isNumericType() || s.getType().isDateType() || s.getType().isBoolean()
                    || s.getType().isTimeType() || s.getType().isIP() || s.getType().isUuid()) {
                return 1;
            } else if (s.getType().isStringType()) {
                return 2;
            } else if (s.getType().isComplexType()) {
                return 3;
            } else {
                return Integer.MAX_VALUE;
            }
        }
    }

    private void addConjunctsToPlanNode(PhysicalFilter<? extends Plan> filter,
            PlanNode planNode,
            PlanTranslatorContext context) {
        if (planNode instanceof ScanNode
                && ExpressionUtils.containsNonCacheableExpression(filter.getConjuncts())) {
            planNode.setEnableConditionCache(false);
        }
        for (Expression conjunct : filter.getConjuncts()) {
            for (Expression singleConjunct : ExpressionUtils.extractConjunctionToSet(conjunct)) {
                planNode.addConjunct(ExpressionTranslator.translate(singleConjunct, context));
            }
        }
        updateLegacyPlanIdToPhysicalPlan(planNode, filter);
    }

    private TupleDescriptor generateTupleDesc(List<Slot> slotList, TableIf table, PlanTranslatorContext context) {
        TupleDescriptor tupleDescriptor = context.generateTupleDesc();
        tupleDescriptor.setTable(table);
        for (Slot slot : slotList) {
            context.createSlotDesc(tupleDescriptor, (SlotReference) slot);
        }
        return tupleDescriptor;
    }

    private PlanFragment connectJoinNode(HashJoinNode hashJoinNode, PlanFragment leftFragment,
            PlanFragment rightFragment, PlanTranslatorContext context, AbstractPlan join) {
        hashJoinNode.setChild(0, leftFragment.getPlanRoot());
        hashJoinNode.setChild(1, rightFragment.getPlanRoot());
        setPlanRoot(leftFragment, hashJoinNode, join);
        context.mergePlanFragment(rightFragment, leftFragment);
        for (PlanFragment rightChild : rightFragment.getChildren()) {
            leftFragment.addChild(rightChild);
        }
        return leftFragment;
    }

    private PlanFragment connectGroupJoinNode(GroupJoinNode groupJoinNode, PlanFragment leftFragment,
            PlanFragment rightFragment, PlanTranslatorContext context, AbstractPlan groupJoin) {
        groupJoinNode.setChild(0, leftFragment.getPlanRoot());
        groupJoinNode.setChild(1, rightFragment.getPlanRoot());
        setPlanRoot(leftFragment, groupJoinNode, groupJoin);
        context.mergePlanFragment(rightFragment, leftFragment);
        for (PlanFragment rightChild : rightFragment.getChildren()) {
            leftFragment.addChild(rightChild);
        }
        return leftFragment;
    }

    /**
     * V2: Try to fuse HashAggregate(HashJoin) into GroupJoin directly in the translator stage.
     * <p>
     * When the aggregate's child is an INNER hash join with compatible group-by/join-key,
     * generate a GroupJoinNode instead of separate AggregationNode + HashJoinNode.
     * Returns null if conditions are not met — caller falls through to normal translation.
     */
    private PlanFragment maybeTranslateToGroupJoin(
            Plan aggregate,
            PlanTranslatorContext context) {
        ConnectContext connectContext = ConnectContext.get();
        if (connectContext == null || !GroupJoinFusionUtils.isEnabled(connectContext)) {
            return null;
        }

        // Child must be PhysicalHashJoin, optionally through one Project whose aggregate
        // arguments can be inlined (see the project gate in GroupJoinFusionUtils).
        Plan child = aggregate.child(0);
        PhysicalProject<?> project = null;
        if (child instanceof PhysicalProject) {
            project = (PhysicalProject<?>) child;
            child = child.child(0);
        }
        if (!(child instanceof PhysicalHashJoin)) {
            return null;
        }
        PhysicalHashJoin<?, ?> join = (PhysicalHashJoin<?, ?>) child;

        // Full fusion eligibility (join shape + aggregate constraints) is decided by
        // GroupJoinFusionUtils.alignedConjunctsForGroupJoin, the single source of truth shared
        // with the AlignGroupJoinConjunctOrder post-processor that pre-aligns the child join's
        // conjunct order with the group-by keys. The translator emits the join's conjuncts as
        // they are, so fusion additionally requires the conjuncts to be listed in exactly the
        // group-by order: the processor guarantees this for every eligible shape, and anything
        // that is not aligned stays on the regular HashJoinNode + AggregationNode path.
        List<Expression> alignedConjuncts = GroupJoinFusionUtils.alignedConjunctsForGroupJoin(
                (Aggregate<?>) aggregate, project, join);
        if (alignedConjuncts == null
                || !GroupJoinFusionUtils.sameConjunctOrder(
                        alignedConjuncts, join.getHashJoinConjuncts())) {
            return null;
        }

        // All checks passed — generate GroupJoinNode
        Aggregate<?> groupJoinAggregate = (Aggregate<?>) aggregate;
        if (project != null) {
            groupJoinAggregate = GroupJoinFusionUtils.inlineJoinBasedProject(groupJoinAggregate, project);
        }
        return translateToGroupJoinNode(groupJoinAggregate, join, context);
    }

    /** Translate Aggregate(HashJoin) pattern into a GroupJoinNode fragment. */
    private PlanFragment translateToGroupJoinNode(
            Aggregate<?> aggregate,
            PhysicalHashJoin<?, ?> join,
            PlanTranslatorContext context) {
        PhysicalHashJoin<PhysicalPlan, PhysicalPlan> physicalJoin
                = (PhysicalHashJoin<PhysicalPlan, PhysicalPlan>) join;

        // maybeTranslateToGroupJoin only lets joins without residual conjuncts reach this
        // point. Enforce it here as well: the fused operator has no per-pair filtering, so
        // a residual conjunct that slipped through would be silently dropped and produce
        // wrong aggregation results (the failure mode this guard exists for).
        Preconditions.checkState(join.getOtherJoinConjuncts().isEmpty(),
                "GroupJoin fusion requires the join to have no residual conjuncts, got: %s",
                join.getOtherJoinConjuncts());

        // maybeTranslateToGroupJoin also only lets aggregates whose inputs are all directly
        // produced by the join children reach this point. Enforce it here as well: aggregate
        // arguments that reference slots computed by an intermediate Project between the
        // aggregate and the join (e.g. hoisted type-coercion casts of binary aggregates) do
        // not exist on the join children, and translating them would abort fragment
        // serialization with an NPE in GroupJoinNode.toThrift.
        Set<Slot> joinChildrenOutputs = Sets.newHashSet();
        joinChildrenOutputs.addAll(join.left().getOutputSet());
        joinChildrenOutputs.addAll(join.right().getOutputSet());
        Preconditions.checkState(joinChildrenOutputs.containsAll(aggregate.getInputSlots()),
                "GroupJoin fusion requires all aggregate inputs to be join-child outputs, got: %s",
                aggregate.getInputSlots());

        // Visit children right-to-left (right = build, left = probe).
        // connectGroupJoinNode merges both child fragments into this one, exactly like
        // connectJoinNode does for a plain hash join, so the children must be translated under
        // the same fragment-merge context. Without it a child aggregate could take the
        // bucketed-aggregation path (shouldUseBucketedFusion), which drops the exchange that
        // keeps its olap scan in its own fragment and leaves two olap scans inside the
        // GroupJoin fragment: the scan-assignment job then rejects the fragment with
        // "Not supported multiple scan multiple OlapTable but not contains colocate join or
        // bucket shuffle join". The GroupJoin would also lose the hash distribution its
        // PARTITIONED input relies on, since that exchange is what enforces it.
        context.enterFragmentMergeChild();
        PlanFragment rightFragment;
        PlanFragment leftFragment;
        try {
            rightFragment = join.child(1).accept(this, context);
            leftFragment = join.child(0).accept(this, context);
        } finally {
            context.exitFragmentMergeChild();
        }
        PlanNode leftPlanRoot = leftFragment.getPlanRoot();
        PlanNode rightPlanRoot = rightFragment.getPlanRoot();

        // Create GroupJoinNode
        GroupJoinNode groupJoinNode = new GroupJoinNode(
                context.nextPlanNodeId(), leftPlanRoot, rightPlanRoot);
        groupJoinNode.setNereidsId(join.getId());
        context.getNereidsIdToPlanNodeIdMap().put(join.getId(), groupJoinNode.getId());

        // Join operator
        groupJoinNode.setJoinOp(JoinType.toJoinOperator(join.getJoinType()));

        // Distribute expr lists
        List<List<Expr>> distributeExprLists = getDistributeExprs(
                physicalJoin.left(), physicalJoin.right());
        groupJoinNode.setChildrenDistributeExprLists(distributeExprLists);

        // Equi-join conjuncts
        List<Expression> hashJoinConjuncts = join.getHashJoinConjuncts();
        for (Expression hashConjunct : hashJoinConjuncts) {
            EqualPredicate equalTo = JoinUtils.swapEqualToForChildrenOrder(
                    (EqualPredicate) hashConjunct, join.left().getOutputSet());
            groupJoinNode.addEqJoinConjunct(
                    (BinaryPredicate) ExpressionTranslator.translate(equalTo, context));
        }

        // Group-by expressions
        List<Expr> groupingExprs = new ArrayList<>();
        for (Expression e : aggregate.getGroupByExpressions()) {
            groupingExprs.add(ExpressionTranslator.translate(e, context));
        }
        groupJoinNode.setGroupingExprs(groupingExprs);

        // Aggregate functions with side annotations
        List<Pair<SlotReference, AggregateExpression>> aggregateOutputs =
                collectGroupJoinAggregateOutputs(aggregate.getOutputExpressions());
        List<Expr> aggFuncExprs = new ArrayList<>();
        List<TGroupJoinAggSide> aggSides = new ArrayList<>();
        Set<Slot> rightOutput = join.right().getOutputSet();
        for (Pair<SlotReference, AggregateExpression> output : aggregateOutputs) {
            AggregateExpression aggExpr = output.second;
            Expr translated = ExpressionTranslator.translate(aggExpr, context);
            aggFuncExprs.add(translated);
            boolean fromBuild = aggExpr.getInputSlots().stream()
                    .anyMatch(rightOutput::contains);
            boolean fromProbe = aggExpr.getInputSlots().stream()
                    .anyMatch(join.left().getOutputSet()::contains);
            // Computed arguments (such as strict casts) can fail on unmatched rows.
            // Evaluate them on matched row pairs even when they reference only one side.
            boolean hasComputedArgument = translated.getChildren().stream()
                    .anyMatch(arg -> !(arg instanceof SlotRef || arg instanceof LiteralExpr));
            // BUILD expands literals over the entire build partition. JOINED bounds them
            // to one match batch, while PROBE already evaluates one input block at a time.
            boolean hasBuildLiteral = fromBuild && translated.getChildren().stream()
                    .anyMatch(LiteralExpr.class::isInstance);
            if ((fromBuild && fromProbe) || hasComputedArgument || hasBuildLiteral) {
                aggSides.add(TGroupJoinAggSide.JOINED);
            } else {
                aggSides.add(fromBuild ? TGroupJoinAggSide.BUILD : TGroupJoinAggSide.PROBE);
            }
        }
        groupJoinNode.setAggregateFunctions(aggFuncExprs);
        groupJoinNode.setAggSides(aggSides);
        groupJoinNode.setAggOutputMode(TGroupJoinAggOutputMode.FINAL_RESULT);

        // Connect fragments
        PlanFragment currentFragment = connectGroupJoinNode(
                groupJoinNode, leftFragment, rightFragment, context, join);

        // Distribution mode
        if (JoinUtils.shouldColocateJoin(physicalJoin)) {
            groupJoinNode.setColocate(true);
            leftFragment.setHasColocatePlanNode(true);
        } else if (JoinUtils.shouldBroadcastJoin(physicalJoin)) {
            Preconditions.checkState(rightPlanRoot instanceof ExchangeNode,
                    "right child of broadcast GroupJoin must be ExchangeNode");
            ((ExchangeNode) rightPlanRoot).setRightChildOfBroadcastHashJoin(true);
            groupJoinNode.setDistributionMode(DistributionMode.BROADCAST);
        } else if (JoinUtils.shouldBucketShuffleJoin(physicalJoin)) {
            groupJoinNode.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        } else {
            groupJoinNode.setDistributionMode(DistributionMode.PARTITIONED);
        }

        // Runtime filters
        context.getRuntimeTranslator().ifPresent(rt ->
                rt.createLegacyRuntimeFilters(
                        physicalJoin.getRuntimeFilters(), groupJoinNode, context));

        // Output tuple descriptor
        createGroupJoinOutputTuple(aggregate, aggregateOutputs, join, groupJoinNode, context);

        if (join.getStats() != null) {
            groupJoinNode.setCardinality((long) join.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(currentFragment.getPlanRoot(), join);
        return currentFragment;
    }

    /** Keep one aggregate per output slot, even when Project inlining makes expressions equal. */
    private List<Pair<SlotReference, AggregateExpression>> collectGroupJoinAggregateOutputs(
            List<NamedExpression> outputExpressions) {
        List<Pair<SlotReference, AggregateExpression>> aggregateOutputs = new ArrayList<>();
        for (NamedExpression outputExpr : outputExpressions) {
            if (outputExpr.containsType(AggregateExpression.class)) {
                Preconditions.checkState(outputExpr instanceof Alias
                                && outputExpr.child(0) instanceof AggregateExpression,
                        "GroupJoin requires normalized aggregate outputs, got: %s", outputExpr);
                aggregateOutputs.add(Pair.of((SlotReference) outputExpr.toSlot(),
                        (AggregateExpression) outputExpr.child(0)));
            }
        }
        return aggregateOutputs;
    }

    /** Build output tuple descriptor using the same aggregate order as the evaluators. */
    private void createGroupJoinOutputTuple(
            Aggregate<?> aggregate,
            List<Pair<SlotReference, AggregateExpression>> aggregateOutputs,
            PhysicalHashJoin<?, ?> join,
            GroupJoinNode groupJoinNode,
            PlanTranslatorContext context) {
        PlanNode leftNode = groupJoinNode.getChild(0);
        PlanNode rightNode = groupJoinNode.getChild(1);

        List<TupleDescriptor> leftTuples = context.getTupleDesc(leftNode);
        List<SlotDescriptor> leftSlotDescriptors = leftTuples.stream()
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        List<TupleDescriptor> rightTuples = context.getTupleDesc(rightNode);
        List<SlotDescriptor> rightSlotDescriptors = rightTuples.stream()
                .map(TupleDescriptor::getSlots)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());

        Map<ExprId, SlotReference> outputSlotRefMap = new HashMap<>();
        for (Slot slot : join.getOutput()) {
            SlotReference sf = (SlotReference) slot;
            outputSlotRefMap.putIfAbsent(sf.getExprId(), sf);
        }

        // Intermediate tuple for hash output slots
        TupleDescriptor intermediateDescriptor = context.generateTupleDesc();
        Map<ExprId, SlotReference> leftOutputMap = join.left().getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s,
                        (existing, replacement) -> existing));

        for (SlotDescriptor leftSlotDesc : leftSlotDescriptors) {
            SlotReference sf = leftOutputMap.get(
                    context.findExprId(leftSlotDesc.getId()));
            if (sf != null && outputSlotRefMap.get(sf.getExprId()) != null) {
                context.createSlotDesc(intermediateDescriptor, sf);
                groupJoinNode.addSlotIdToHashOutputSlotIds(leftSlotDesc.getId());
            }
        }
        Map<ExprId, SlotReference> rightOutputMap = join.right().getOutput().stream()
                .map(SlotReference.class::cast)
                .collect(Collectors.toMap(Slot::getExprId, s -> s,
                        (existing, replacement) -> existing));
        for (SlotDescriptor rightSlotDesc : rightSlotDescriptors) {
            SlotReference sf = rightOutputMap.get(
                    context.findExprId(rightSlotDesc.getId()));
            if (sf != null && outputSlotRefMap.get(sf.getExprId()) != null) {
                context.createSlotDesc(intermediateDescriptor, sf);
                groupJoinNode.addSlotIdToHashOutputSlotIds(rightSlotDesc.getId());
            }
        }

        // Output tuple
        TupleDescriptor outputTupleDesc = context.generateTupleDesc();
        for (Expression groupByExpr : aggregate.getGroupByExpressions()) {
            if (groupByExpr instanceof SlotReference) {
                context.createSlotDesc(outputTupleDesc, (SlotReference) groupByExpr);
            }
        }
        for (Pair<SlotReference, AggregateExpression> output : aggregateOutputs) {
            context.createSlotDesc(outputTupleDesc, output.first);
        }
        groupJoinNode.setMaterializedTupleDesc(outputTupleDesc);
    }

    /**
     * Check whether the one-phase GLOBAL hash aggregate can be fused with its
     * distribute child into a BucketedAggregationNode. This eliminates exchange
     * overhead on single-BE deployments by using in-memory per-bucket merging.
     */
    private boolean shouldUseBucketedFusion(PhysicalHashAggregate<? extends Plan> aggregate,
            PlanTranslatorContext context) {
        // Child must be PhysicalDistribute with hash distribution matching group keys
        Plan child = aggregate.child(0);
        if (!(child instanceof PhysicalDistribute)) {
            return false;
        }
        // Shared eligibility (also used by the regulator, the cost model and the
        // output property deriver):
        // session var, single-BE, GROUP BY, spill / query cache off, smooth upgrade,
        // no UDAF, one-phase GLOBAL INPUT_TO_RESULT, no partial (buffer-producing)
        // function, two-phase capable functions, no pushed TopN, child hash-distributed
        // by exactly the GROUP BY keys. A distribute on a strict subset of them
        // (agg_shuffle_use_parent_key) must be kept: the parent consumes the aggregate
        // without an exchange and relies on that distribution.
        if (!AggregateUtils.isBucketedHashAggFusible(aggregate,
                ((PhysicalDistribute<?>) child).getDistributionSpec())) {
            return false;
        }
        // Bucketed fusion bypasses the distribute/exchange and builds directly on the
        // child fragment. When the child subtree contains a CTE consumer (materialized
        // multicast CTE), the child fragment is the MultiCastPlanFragment; a parent
        // distribute would then treat the aggregate output slots as consumer slots and
        // fail with "Required producer slot ... doesn't exist". Fall back to the
        // regular one-phase path (which keeps the exchange) for such plans.
        if (containsCTEConsumer(child)) {
            return false;
        }
        // The distribute's child subtree must be a unary pipeline over exactly one
        // olap scan. Fusing an aggregate whose input contains a join / set-op / CTE
        // subtree would leave multiple olap scans in a single fragment (rejected by
        // UnassignedJobBuilder: "Not supported multiple scan multiple OlapTable but
        // not contains colocate join or bucket shuffle join"), and fusing over a
        // nested aggregate would break the bucket alignment between stages.
        if (!AggregateUtils.isSingleOlapScanPipeline(aggregate.child(0).child(0))) {
            return false;
        }
        // The parent is a fragment-merging node (join / set-op / recursive union) that
        // consumes this fragment without an exchange boundary: fusing removes the
        // exchange that keeps the scan in its own fragment, so multiple scans would end
        // up in the same fragment and the scan-assignment would fail. A distribute
        // between the merging node and this aggregate clears the context (see
        // visitPhysicalDistribute), because its exchange keeps the fused fragment apart.
        return !context.isInFragmentMergeChild();
    }

    /** Returns true if the plan subtree contains a physical CTE consumer. */
    private boolean containsCTEConsumer(Plan plan) {
        if (plan instanceof PhysicalCTEConsumer) {
            return true;
        }
        for (Plan child : plan.children()) {
            if (containsCTEConsumer(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Fuse a one-phase GLOBAL hash aggregate and its PhysicalDistribute child
     * into a BucketedAggregationNode, skipping the exchange node entirely.
     * Visits the distribute's child directly to keep everything in one fragment.
     */
    private PlanFragment visitBucketedFusion(
            PhysicalHashAggregate<? extends Plan> aggregate,
            PlanTranslatorContext context) {
        // Visit the distribute's direct child, bypassing the distribute entirely.
        // This avoids creating an ExchangeNode that bucketed agg does not need.
        Plan distributeChild = aggregate.child(0).child(0);
        PlanFragment inputPlanFragment = distributeChild.accept(this, context);

        List<Expression> groupByExpressions = aggregate.getGroupByExpressions();
        List<NamedExpression> outputExpressions = aggregate.getOutputExpressions();

        // 1. generate slot reference for each group expression
        List<SlotReference> groupSlots = collectGroupBySlots(groupByExpressions, outputExpressions);
        ArrayList<Expr> execGroupingExpressions = translateGroupByExprs(groupByExpressions, context);

        // 2. collect agg expressions and generate agg function to slot reference map.
        //    Reuse the shared helper from visitPhysicalHashAggregate; the bucketed
        //    path passes null for hasPartialOut (never partial, always needsFinalize).
        Pair<List<Slot>, ArrayList<FunctionCallExpr>> aggResult =
                collectAggFunctions(outputExpressions, null, context);
        List<Slot> aggFunctionOutput = aggResult.first;
        ArrayList<FunctionCallExpr> execAggregateFunctions = aggResult.second;

        // 3. generate output tuple
        Pair<TupleDescriptor, List<Integer>> tupleAndIds =
                buildAggOutputTuple(groupSlots, aggFunctionOutput, context);
        TupleDescriptor outputTupleDesc = tupleAndIds.first;
        List<Integer> aggFunOutputIds = tupleAndIds.second;

        // Bucketed agg uses AggPhase.FIRST (update semantics): raw input -> final result.
        // Not partial — always needsFinalize.
        AggregateInfo aggInfo = AggregateInfo.create(execGroupingExpressions, execAggregateFunctions,
                aggFunOutputIds, false /* isPartial */, outputTupleDesc,
                AggregateInfo.AggPhase.FIRST);

        BucketedAggregationNode bucketedAggNode = new BucketedAggregationNode(
                context.nextPlanNodeId(), inputPlanFragment.getPlanRoot(), aggInfo, true,
                context.getSessionVariable().bucketedAggNumBuckets);

        bucketedAggNode.setNereidsId(aggregate.getId());
        context.getNereidsIdToPlanNodeIdMap().put(aggregate.getId(), bucketedAggNode.getId());

        // Do NOT set hasColocatePlanNode — bucketed agg uses its own hash-based
        // bucket assignment, not colocate semantics. This allows the fragment to
        // route through UnassignedScanSingleOlapTableJob, which respects
        // parallel_pipeline_task_num as an upper bound on parallelism.
        setPlanRoot(inputPlanFragment, bucketedAggNode, aggregate);
        if (aggregate.getStats() != null) {
            bucketedAggNode.setCardinality((long) aggregate.getStats().getRowCount());
        }
        updateLegacyPlanIdToPhysicalPlan(inputPlanFragment.getPlanRoot(), aggregate);
        return inputPlanFragment;
    }

    /**
     * Collect aggregate function outputs and translate them to legacy FunctionCallExpr.
     * Shared by visitPhysicalHashAggregate and visitBucketedFusion.
     *
     * @param hasPartialOut if non-null and length >= 1, hasPartialOut[0] is set to
     *        true when any aggregate function produces a buffer (i.e. is partial).
     *        The bucketed path passes null.
     */
    private Pair<List<Slot>, ArrayList<FunctionCallExpr>> collectAggFunctions(
            List<NamedExpression> outputExpressions,
            boolean[] hasPartialOut,
            PlanTranslatorContext context) {
        List<Slot> aggFunctionOutput = Lists.newArrayList();
        ArrayList<FunctionCallExpr> execAggregateFunctions =
                Lists.newArrayListWithCapacity(outputExpressions.size());
        Set<AggregateExpression> processed = Sets.newIdentityHashSet();
        for (NamedExpression o : outputExpressions) {
            if (o.containsType(AggregateExpression.class)) {
                aggFunctionOutput.add(o.toSlot());
                collectAggInTree(o, processed, execAggregateFunctions, hasPartialOut, context);
            }
        }
        return Pair.of(aggFunctionOutput, execAggregateFunctions);
    }

    /** Walk the expression tree to find and translate AggregateExpression nodes. */
    private void collectAggInTree(Expression expr,
            Set<AggregateExpression> processed,
            ArrayList<FunctionCallExpr> out,
            boolean[] hasPartialOut,
            PlanTranslatorContext context) {
        if (expr instanceof SessionVarGuardExpr) {
            SessionVarGuardExpr guard = (SessionVarGuardExpr) expr;
            if (guard.child() instanceof AggregateExpression) {
                AggregateExpression ae = (AggregateExpression) guard.child();
                if (processed.add(ae)) {
                    out.add((FunctionCallExpr) ExpressionTranslator.translate(guard, context));
                    if (hasPartialOut != null) {
                        hasPartialOut[0] |= ae.getAggregateParam().aggMode.productAggregateBuffer;
                    }
                }
            }
            return;
        }
        if (expr instanceof AggregateExpression) {
            AggregateExpression ae = (AggregateExpression) expr;
            if (processed.add(ae)) {
                out.add((FunctionCallExpr) ExpressionTranslator.translate(ae, context));
                if (hasPartialOut != null) {
                    hasPartialOut[0] |= ae.getAggregateParam().aggMode.productAggregateBuffer;
                }
            }
            return;
        }
        for (Expression child : expr.children()) {
            collectAggInTree(child, processed, out, hasPartialOut, context);
        }
    }

    /**
     * Translate group-by expressions from Nereids Expression to legacy Expr.
     * Shared by visitPhysicalHashAggregate.
     */
    private ArrayList<Expr> translateGroupByExprs(List<Expression> groupByExpressions,
            PlanTranslatorContext context) {
        ArrayList<Expr> execGroupingExpressions = Lists.newArrayListWithCapacity(groupByExpressions.size());
        for (Expression e : groupByExpressions) {
            Expr result = ExpressionTranslator.translate(e, context);
            if (result == null) {
                throw new RuntimeException("translate " + e + " failed");
            }
            execGroupingExpressions.add(result);
        }
        return execGroupingExpressions;
    }

    /**
     * Build output tuple descriptor and aggregate function output slot IDs.
     * Returns Pair(outputTupleDesc, aggFunOutputIds).
     * Shared by visitPhysicalHashAggregate.
     */
    private Pair<TupleDescriptor, List<Integer>> buildAggOutputTuple(
            List<SlotReference> groupSlots, List<Slot> aggFunctionOutput,
            PlanTranslatorContext context) {
        List<Slot> slotList = Lists.newArrayList();
        slotList.addAll(groupSlots);
        slotList.addAll(aggFunctionOutput);
        TupleDescriptor outputTupleDesc = generateTupleDesc(slotList, null, context);

        List<Integer> aggFunOutputIds = ImmutableList.of();
        if (!aggFunctionOutput.isEmpty()) {
            aggFunOutputIds = Lists.newArrayListWithCapacity(
                    outputTupleDesc.getSlots().size() - groupSlots.size());
            ArrayList<SlotDescriptor> slots = outputTupleDesc.getSlots();
            for (int i = groupSlots.size(); i < slots.size(); i++) {
                aggFunOutputIds.add(slots.get(i).getId().asInt());
            }
        }
        return Pair.of(outputTupleDesc, aggFunOutputIds);
    }

    private List<SlotReference> collectGroupBySlots(List<Expression> groupByExpressions,
            List<NamedExpression> outputExpressions) {
        List<SlotReference> groupSlots = Lists.newArrayList();
        for (Expression e : groupByExpressions) {
            if (e instanceof SlotReference && outputExpressions.stream().anyMatch(o -> o.anyMatch(e::equals))) {
                groupSlots.add((SlotReference) e);
            } else if (!(e instanceof SlotReference)) {
                SlotReference outputAliasSlot = outputExpressions.stream()
                        .filter(Alias.class::isInstance)
                        .map(Alias.class::cast)
                        .filter(outputAlias -> outputAlias.child().equals(e))
                        .map(Alias::toSlot)
                        .map(SlotReference.class::cast)
                        .findFirst()
                        .orElse(null);
                if (outputAliasSlot != null) {
                    groupSlots.add(outputAliasSlot);
                    continue;
                }
                groupSlots.add(new SlotReference(e.toSql(), e.getDataType(), e.nullable(), ImmutableList.of()));
            } else {
                groupSlots.add(new SlotReference(e.toSql(), e.getDataType(), e.nullable(), ImmutableList.of()));
            }
        }
        return groupSlots;
    }

    private List<Integer> getSlotIds(TupleDescriptor tupleDescriptor) {
        return tupleDescriptor.getSlots()
                .stream()
                .map(slot -> slot.getId().asInt())
                .collect(ImmutableList.toImmutableList());
    }

    private PlanFragment createPlanFragment(PlanNode planNode, DataPartition dataPartition, AbstractPlan physicalPlan) {
        PlanFragment planFragment = new PlanFragment(context.nextFragmentId(), planNode, dataPartition);
        updateLegacyPlanIdToPhysicalPlan(planNode, physicalPlan);
        return planFragment;
    }

    // TODO: refactor this, call it every where is not a good way
    private void setPlanRoot(PlanFragment fragment, PlanNode planNode, AbstractPlan physicalPlan) {
        fragment.setPlanRoot(planNode);
        updateLegacyPlanIdToPhysicalPlan(planNode, physicalPlan);
    }

    // TODO: refactor this, call it every where is not a good way
    private void addPlanRoot(PlanFragment fragment, PlanNode planNode, AbstractPlan physicalPlan) {
        fragment.addPlanRoot(planNode);
        updateLegacyPlanIdToPhysicalPlan(planNode, physicalPlan);
    }

    private DataPartition toDataPartition(DistributionSpec distributionSpec/* target distribution */,
                    List<ExprId> childOutputIds, PlanTranslatorContext context) {
        if (distributionSpec instanceof DistributionSpecAny
                || distributionSpec instanceof DistributionSpecStorageAny
                || distributionSpec instanceof DistributionSpecExecutionAny) {
            return DataPartition.RANDOM;
        } else if (distributionSpec instanceof DistributionSpecGather // gather to one. will set instance later
                // gather to one which has its storage. not useful now.
                || distributionSpec instanceof DistributionSpecStorageGather
                || distributionSpec instanceof DistributionSpecReplicated // broadcast to all
                || distributionSpec instanceof DistributionSpecAllSingleton // broadcast to all. one BE one instance
        ) {
            // broadcast to all (if only one, one equals all)
            return DataPartition.UNPARTITIONED;
        } else if (distributionSpec instanceof DistributionSpecHash) {
            DistributionSpecHash distributionSpecHash = (DistributionSpecHash) distributionSpec;
            List<Expr> partitionExprs = Lists.newArrayList();
            for (int i = 0; i < distributionSpecHash.getEquivalenceExprIds().size(); i++) {
                Set<ExprId> equivalenceExprId = distributionSpecHash.getEquivalenceExprIds().get(i);
                for (ExprId exprId : equivalenceExprId) {
                    if (childOutputIds.contains(exprId)) {
                        partitionExprs.add(context.findSlotRef(exprId));
                        break;
                    }
                }
                if (partitionExprs.size() != i + 1) {
                    throw new RuntimeException("Cannot translate DistributionSpec to DataPartition,"
                            + " DistributionSpec: " + distributionSpec
                            + ", child output: " + childOutputIds);
                }
            }
            TPartitionType partitionType;
            switch (distributionSpecHash.getShuffleType()) {
                case STORAGE_BUCKETED:
                    partitionType = TPartitionType.BUCKET_SHFFULE_HASH_PARTITIONED;
                    break;
                case EXECUTION_BUCKETED:
                    partitionType = TPartitionType.HASH_PARTITIONED;
                    break;
                case NATURAL:
                default:
                    throw new RuntimeException("Do not support shuffle type: "
                            + distributionSpecHash.getShuffleType());
            }
            return new DataPartition(partitionType, partitionExprs);
        } else if (distributionSpec instanceof DistributionSpecOlapTableSinkHashPartitioned) {
            return DataPartition.TABLET_ID;
        } else if (distributionSpec instanceof DistributionSpecExternalTableSinkHashPartitioned) {
            DistributionSpecExternalTableSinkHashPartitioned externalSpec
                    = (DistributionSpecExternalTableSinkHashPartitioned) distributionSpec;
            List<Expr> partitionExprs = Lists.newArrayList();
            for (ExprId partitionExprId : externalSpec.getOutputColumnExprIds()) {
                if (childOutputIds.contains(partitionExprId)) {
                    partitionExprs.add(context.findSlotRef(partitionExprId));
                }
            }
            Preconditions.checkState(partitionExprs.size()
                            == externalSpec.getOutputColumnExprIds().size(),
                    "External sink route expressions must be present in child output");
            TExternalTableSinkWriterAssignment writerAssignment;
            switch (externalSpec.getWriterAssignment()) {
                case IDENTITY:
                    writerAssignment = TExternalTableSinkWriterAssignment.IDENTITY;
                    break;
                case SKEWED:
                    writerAssignment = TExternalTableSinkWriterAssignment.SKEWED;
                    break;
                default:
                    throw new IllegalStateException("Unsupported external sink writer assignment: "
                            + externalSpec.getWriterAssignment());
            }
            return new DataPartition(TPartitionType.EXTERNAL_TABLE_SINK_HASH_PARTITIONED,
                    partitionExprs, externalSpec.getPartitionFunction(),
                    externalSpec.getPartitionFunctionOptions(), writerAssignment);
        } else if (distributionSpec instanceof DistributionSpecExternalTableSinkUnPartitioned) {
            return new DataPartition(TPartitionType.EXTERNAL_TABLE_SINK_UNPARTITIONED);
        } else if (distributionSpec instanceof DistributionSpecHiveTableSinkHashPartitioned) {
            DistributionSpecHiveTableSinkHashPartitioned partitionSpecHash =
                    (DistributionSpecHiveTableSinkHashPartitioned) distributionSpec;
            List<Expr> partitionExprs = Lists.newArrayList();
            List<ExprId> partitionExprIds = partitionSpecHash.getOutputColExprIds();
            for (ExprId partitionExprId : partitionExprIds) {
                if (childOutputIds.contains(partitionExprId)) {
                    partitionExprs.add(context.findSlotRef(partitionExprId));
                }
            }
            return DataPartition.forHiveTableSink(partitionExprs, context.getBeExecVersion());
        } else if (distributionSpec instanceof DistributionSpecHiveTableSinkUnPartitioned) {
            return DataPartition.forHiveTableSink(Collections.emptyList(), context.getBeExecVersion());
        } else if (distributionSpec instanceof DistributionSpecMerge) {
            DistributionSpecMerge mergeSpec = (DistributionSpecMerge) distributionSpec;
            Expr operationExpr = context.findSlotRef(mergeSpec.getOperationExprId());
            List<Expr> insertPartitionExprs = Lists.newArrayList();
            for (ExprId exprId : mergeSpec.getInsertPartitionExprIds()) {
                insertPartitionExprs.add(context.findSlotRef(exprId));
            }
            List<Expr> deletePartitionExprs = Lists.newArrayList();
            for (ExprId exprId : mergeSpec.getDeletePartitionExprIds()) {
                deletePartitionExprs.add(context.findSlotRef(exprId));
            }
            List<DataPartition.MergePartitionField> insertPartitionFields = Lists.newArrayList();
            for (DistributionSpecMerge.MergePartitionField field : mergeSpec.getInsertPartitionFields()) {
                Expr sourceExpr = context.findSlotRef(field.getSourceExprId());
                insertPartitionFields.add(new DataPartition.MergePartitionField(
                        sourceExpr,
                        field.getTransform(),
                        field.getParam(),
                        field.getName(),
                        field.getSourceId(),
                        field.getSourceFieldPath()));
            }
            return new DataPartition(TPartitionType.MERGE_PARTITIONED, operationExpr,
                    insertPartitionExprs, deletePartitionExprs, mergeSpec.isInsertRandom(),
                    insertPartitionFields, mergeSpec.getPartitionSpecId());
        } else {
            throw new RuntimeException("Unknown DistributionSpec: " + distributionSpec);
        }
    }

    // TODO: refactor this, call it every where is not a good way
    private void updateLegacyPlanIdToPhysicalPlan(PlanNode planNode, AbstractPlan physicalPlan) {
        if (statsErrorEstimator != null) {
            statsErrorEstimator.updateLegacyPlanIdToPhysicalPlan(planNode, physicalPlan);
        }
    }

    /**
     * topN opt: using storage data ordering to accelerate topn operation.
     * refer pr: optimize topn query if order by columns is prefix of sort keys of table (#10694)
     */
    private boolean checkPushSort(SortNode sortNode, OlapTable olapTable) {
        if (olapTable.hasRowTtl()) {
            return false;
        }
        // Ensure limit is less than threshold
        if (sortNode.getLimit() <= 0
                || sortNode.getLimit() > context.getSessionVariable().topnOptLimitThreshold) {
            return false;
        }

        if (sortNode.getSortInfo().getOrderingExprs().stream().anyMatch(e -> e.getType().isComplexType())) {
            return false;
        }

        // Ensure all isAscOrder is same, ande length != 0. Can't be z-order.
        if (sortNode.getSortInfo().getIsAscOrder().stream().distinct().count() != 1 || olapTable.isZOrderSort()) {
            return false;
        }

        // Tablet's order by key only can be the front part of schema.
        // Like: schema: a.b.c.d.e.f.g order by key: a.b.c (no a,b,d)
        // Do **prefix match** to check if order by key can be pushed down.
        // olap order by key: a.b.c.d
        // sort key: (a) (a,b) (a,b,c) (a,b,c,d) is ok
        //           (a,c) (a,c,d), (a,c,b) (a,c,f) (a,b,c,d,e)is NOT ok
        List<Expr> sortExprs = sortNode.getSortInfo().getOrderingExprs();
        List<Boolean> nullsFirsts = sortNode.getSortInfo().getNullsFirst();
        List<Boolean> isAscOrders = sortNode.getSortInfo().getIsAscOrder();
        if (sortExprs.size() > olapTable.getDataSortInfo().getColNum()) {
            return false;
        }
        List<Column> sortKeyColumns = new ArrayList<>(olapTable.getFullSchema());
        if (olapTable.getEnableUniqueKeyMergeOnWrite()) {
            Map<Integer, Column> clusterKeyMap = new TreeMap<>();
            for (Column column : olapTable.getFullSchema()) {
                if (column.getClusterKeyId() != -1) {
                    clusterKeyMap.put(column.getClusterKeyId(), column);
                }
            }
            if (!clusterKeyMap.isEmpty()) {
                sortKeyColumns.clear();
                sortKeyColumns.addAll(clusterKeyMap.values());
            }
        }
        for (int i = 0; i < sortExprs.size(); i++) {
            // sort key.
            Column sortColumn = sortKeyColumns.get(i);
            // sort slot.
            Expr sortExpr = sortExprs.get(i);
            if (sortExpr instanceof SlotRef) {
                SlotRef slotRef = (SlotRef) sortExpr;
                if (sortColumn.equals(slotRef.getColumn())) {
                    // [ORDER BY DESC NULLS FIRST] or [ORDER BY ASC NULLS LAST] can not be optimized
                    // to only read file tail, since NULLS is at file head but data is at tail
                    if (sortColumn.isAllowNull() && nullsFirsts.get(i) != isAscOrders.get(i)) {
                        return false;
                    }
                } else {
                    return false;
                }
            } else {
                return false;
            }
        }

        return true;
    }

    private List<Expr> translateOutputExprs(List<? extends Slot> outputSlots) {
        List<Expr> outputExprs = Lists.newArrayListWithCapacity(outputSlots.size());
        for (Slot slot : outputSlots) {
            SlotRef slotRef = context.findSlotRef(slot.getExprId());
            Preconditions.checkNotNull(slotRef,
                    "missing SlotRef for ExprId %s (%s) during output expr translation",
                    slot.getExprId(), slot);
            outputExprs.add(slotRef);
        }
        return outputExprs;
    }

    private boolean isComplexDataType(DataType dataType) {
        return dataType instanceof ArrayType || dataType instanceof MapType || dataType instanceof JsonType
                || dataType instanceof StructType;
    }

    private PhysicalCTEConsumer getCTEConsumerChild(PhysicalPlan root) {
        if (root == null) {
            return null;
        } else if (root instanceof PhysicalCTEConsumer) {
            return (PhysicalCTEConsumer) root;
        } else if (root.children().size() != 1) {
            return null;
        } else {
            return getCTEConsumerChild((PhysicalPlan) root.child(0));
        }
    }

    private boolean findOlapScanNodesByPassExchangeNode(PlanNode root) {
        if (root instanceof OlapScanNode) {
            return true;
        } else if (!(root instanceof ExchangeNode)) {
            return root.getChildren().stream().anyMatch(this::findOlapScanNodesByPassExchangeNode);
        }
        return false;
    }

    private List<List<Expr>> getDistributeExprs(Plan... plans) {
        List<List<Expr>> distributeExprLists = Lists.newArrayList();
        for (Plan child : plans) {
            DistributionSpec spec = ((PhysicalPlan) child).getPhysicalProperties().getDistributionSpec();
            distributeExprLists.add(getDistributeExpr(child.getOutputExprIds(), spec));
        }
        return distributeExprLists;
    }

    private List<Expr> getDistributeExpr(PhysicalPlan physicalPlan) {
        // physicalProperties is set during property derivation; guard against translator-only
        // paths and test fixtures that bypass the derivation step.
        PhysicalProperties props = physicalPlan.getPhysicalProperties();
        if (props == null) {
            return Lists.newArrayList();
        }
        return getDistributeExpr(physicalPlan.getOutputExprIds(), props.getDistributionSpec());
    }

    private List<Expr> getDistributeExpr(List<ExprId> childOutputIds, DistributionSpec spec) {
        if (spec instanceof DistributionSpecHash) {
            DistributionSpecHash distributionSpecHash = (DistributionSpecHash) spec;
            List<Expr> partitionExprs = Lists.newArrayList();
            for (int i = 0; i < distributionSpecHash.getEquivalenceExprIds().size(); i++) {
                Set<ExprId> equivalenceExprId = distributionSpecHash.getEquivalenceExprIds().get(i);
                for (ExprId exprId : equivalenceExprId) {
                    if (childOutputIds.contains(exprId)) {
                        partitionExprs.add(context.findSlotRef(exprId));
                        break;
                    }
                }
            }
            return partitionExprs;
        }
        return Lists.newArrayList();
    }

    // matching the simple query:
    // 1. select xxx from tbl
    // 2. select xxx from tbl where xxx=yyy
    private boolean isSimpleQuery(PhysicalPlan root) {
        if (!(root instanceof PhysicalResultSink)) {
            return false;
        }
        Plan child = root.child(0);
        if (child instanceof PhysicalLimit) {
            child = child.child(0);
        }
        if (child instanceof PhysicalDistribute) {
            child = child.child(0);
        }
        if (child instanceof PhysicalLimit) {
            child = child.child(0);
        }
        if (child instanceof PhysicalProject) {
            child = child.child(0);
        }
        if (child instanceof PhysicalFilter) {
            child = child.child(0);
        }
        return child instanceof PhysicalRelation;
    }

    private boolean setQueryCacheCandidate(
            PhysicalHashAggregate<? extends Plan> aggregate, AggregationNode aggregationNode) {
        if (hasUndeterministicExpression(aggregate)) {
            return false;
        }

        PlanNode child = aggregationNode.getChild(0);
        if (child instanceof AggregationNode) {
            if (((AggregationNode) child).isQueryCacheCandidate()) {
                aggregationNode.setQueryCacheCandidate(true);
                return true;
            }
        } else if (child instanceof OlapScanNode) {
            aggregationNode.setQueryCacheCandidate(true);
            return true;
        }
        return false;
    }

    private boolean hasUndeterministicExpression(Plan plan) {
        String cacheKey = "hasUndeterministicExpression";
        Optional<Boolean> hasUndeterministicExpressionCache = plan.getMutableState(cacheKey);
        if (hasUndeterministicExpressionCache.isPresent()) {
            return hasUndeterministicExpressionCache.get();
        }
        boolean result;
        if (plan instanceof PhysicalHashAggregate) {
            PhysicalHashAggregate<? extends Plan> aggregate = (PhysicalHashAggregate<? extends Plan>) plan;
            if (ExpressionUtils.containsNonCacheableExpression(aggregate.getGroupByExpressions())
                    || ExpressionUtils.containsNonCacheableExpression(aggregate.getOutputExpressions())) {
                result = true;
            } else {
                result = hasUndeterministicExpression(aggregate.child());
            }
        } else if (plan instanceof PhysicalFilter) {
            PhysicalFilter<? extends Plan> filter = (PhysicalFilter<? extends Plan>) plan;
            if (ExpressionUtils.containsNonCacheableExpression(filter.getExpressions())) {
                result = true;
            } else {
                result = hasUndeterministicExpression(filter.child());
            }
        } else if (plan instanceof PhysicalProject) {
            PhysicalProject<? extends Plan> project = (PhysicalProject<? extends Plan>) plan;
            if (ExpressionUtils.containsNonCacheableExpression(project.getProjects())) {
                result = true;
            } else {
                result = hasUndeterministicExpression(project.child());
            }
        } else if (plan instanceof PhysicalOlapScan) {
            result = ExpressionUtils.containsNonCacheableExpression(((PhysicalOlapScan) plan).getVirtualColumns());
        } else {
            // unsupported for query cache
            result = true;
        }
        plan.setMutableState(cacheKey, result);
        return result;
    }
}
