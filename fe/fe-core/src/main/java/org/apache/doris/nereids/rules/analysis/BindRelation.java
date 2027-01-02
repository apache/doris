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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.AggStateType;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.NameSpaceContext;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper.PartitionScanState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.SchemaTable;
import org.apache.doris.catalog.SchemaTable.SchemaColumn;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.BaseTableStream.StreamScanType;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.Config;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.ExternalView;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.doris.RemoteDorisExternalTable;
import org.apache.doris.datasource.mvcc.MvccReadSelector;
import org.apache.doris.datasource.plugin.ExternalViewDialect;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenSysExternalTable;
import org.apache.doris.datasource.systable.SysTableResolver;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.CTEContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.StatementContext.TableFrom;
import org.apache.doris.nereids.analyzer.Unbound;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.hint.LeadingHint;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.parser.SqlDialectHelper;
import org.apache.doris.nereids.pattern.MatchingContext;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.AggCombinerFunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapUnion;
import org.apache.doris.nereids.trees.expressions.functions.agg.HllUnion;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.QuantileUnion;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RowTtlIsVisible;
import org.apache.doris.nereids.trees.expressions.functions.table.TableValuedFunction;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOdbcScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPreAggOnHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSchemaScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTestScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalView;
import org.apache.doris.nereids.trees.plans.logical.LogicalWorkTableReference;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.qe.AutoCloseSessionVariable;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Rule to bind relations in query plan.
 */
public class BindRelation extends OneAnalysisRuleFactory {
    private static final Logger LOG = LogManager.getLogger(StatementContext.class);

    @Override
    public Rule build() {
        return unboundRelation().thenApply(ctx -> {
            Plan plan = doBindRelation(ctx);
            if (!(plan instanceof Unbound) && plan instanceof Relation) {
                // init output and allocate slot id immediately, so that the slot id increase
                // in the order in which the table appears.
                LogicalProperties logicalProperties = plan.getLogicalProperties();
                logicalProperties.getOutput();
            }
            return plan;
        }).toRule(RuleType.BINDING_RELATION);
    }

    private Plan doBindRelation(MatchingContext<UnboundRelation> ctx) {
        List<String> nameParts = ctx.root.getNameParts();
        switch (nameParts.size()) {
            case 1: {
                // table
                // Use current database name from catalog.
                return bindWithCurrentDb(ctx.cascadesContext, ctx.root);
            }
            case 2:
                // db.table
                // Use database name from table name parts.
            case 3: {
                // catalog.db.table
                // Use catalog and database name from name parts.
                return bind(ctx.cascadesContext, ctx.root);
            }
            default:
                // A view read through SUPPORTS_VIEW_METADATA may name a table in a multi-level namespace.
                if (!ctx.cascadesContext.getStatementContext().inExternalViewScope()) {
                    throw new IllegalStateException("Table name [" + ctx.root.getTableName() + "] is invalid.");
                }
                return bind(ctx.cascadesContext, ctx.root);
        }
    }

    private LogicalPlan bindWithCurrentDb(CascadesContext cascadesContext, UnboundRelation unboundRelation) {
        String tableName = unboundRelation.getNameParts().get(0);
        // check if it is a CTE's name
        CTEContext cteContext = cascadesContext.getCteContext().findCTEContext(tableName).orElse(null);
        if (cteContext != null) {
            rejectScanParamsOnCte(unboundRelation);
            Optional<LogicalPlan> analyzedCte = cteContext.getAnalyzedCTEPlan(tableName);
            if (analyzedCte.isPresent()) {
                LogicalCTEConsumer consumer = new LogicalCTEConsumer(unboundRelation.getRelationId(),
                        cteContext.getCteId(), tableName, analyzedCte.get());
                if (cascadesContext.isLeadingJoin()) {
                    LeadingHint leading = (LeadingHint) cascadesContext.getHintMap().get("Leading");
                    leading.putRelationIdAndTableName(Pair.of(consumer.getRelationId(), tableName));
                    leading.getRelationIdToScanMap().put(consumer.getRelationId(), consumer);
                }
                if (cascadesContext.getRecursiveCteContext().isPresent()) {
                    // we are analyzing recursive CTE's recursive child, must inline all used CTEs
                    cascadesContext.getStatementContext().addToMustLineCTEs(cteContext.getCteId());
                }
                return consumer;
            }
        }
        LogicalPlan plan;
        // check if it is a recursive CTE's name
        if (cascadesContext.getRecursiveCteContext().isPresent()
                && cascadesContext.getRecursiveCteContext().get().findCTEContext(tableName).isPresent()) {
            rejectScanParamsOnCte(unboundRelation);
            if (cascadesContext.isAnalyzingRecursiveCteAnchorChild()) {
                throw new AnalysisException(
                        String.format("recursive reference to query %s must not appear within its non-recursive term",
                                tableName));
            }
            plan = new LogicalWorkTableReference(cascadesContext.getStatementContext().getNextRelationId(),
                    cascadesContext.getRecursiveCteContext().get().getCteId(),
                    cascadesContext.getRecursiveCteOutputs(), unboundRelation.getNameParts());
        } else {
            List<String> tableQualifier = cascadesContext.getStatementContext()
                    .qualifyViewRelation(unboundRelation.getNameParts());
            TableIf table = cascadesContext.getStatementContext().getAndCacheTable(tableQualifier, TableFrom.QUERY,
                    Optional.of(unboundRelation));

            plan = getLogicalPlan(table, unboundRelation, tableQualifier, cascadesContext);
            if (cascadesContext.isLeadingJoin()) {
                LeadingHint leading = (LeadingHint) cascadesContext.getHintMap().get("Leading");
                leading.putRelationIdAndTableName(Pair.of(unboundRelation.getRelationId(), tableName));
                leading.getRelationIdToScanMap().put(unboundRelation.getRelationId(), plan);
            }
        }
        return plan;
    }

    private void rejectScanParamsOnCte(UnboundRelation unboundRelation) {
        if (unboundRelation.getScanParams() != null) {
            // A CTE reference has no physical table handle on which scan parameters can be applied.
            throw new AnalysisException("Table scan parameters are not supported on CTE references.");
        }
    }

    private LogicalPlan bind(CascadesContext cascadesContext, UnboundRelation unboundRelation) {
        List<String> tableQualifier = cascadesContext.getStatementContext()
                .qualifyViewRelation(unboundRelation.getNameParts());
        TableIf table = cascadesContext.getStatementContext().getAndCacheTable(tableQualifier, TableFrom.QUERY,
                Optional.of(unboundRelation));
        return getLogicalPlan(table, unboundRelation, tableQualifier, cascadesContext);
    }

    private LogicalPlan makeOlapScan(TableIf table, UnboundRelation unboundRelation, List<String> qualifier,
            CascadesContext cascadesContext) {
        checkNotLegacyChangelog((OlapTable) table);
        LogicalOlapScan scan;
        List<Long> partIds = getPartitionIds(table, unboundRelation, qualifier);
        List<Long> tabletIds = unboundRelation.getTabletIds();
        StreamScanType changeScanType = checkChangeScanCondition((OlapTable) table, unboundRelation.getScanParams());
        if (changeScanType != null) {
            OlapTable originTable = (OlapTable) table;
            Pair<Long, Long> timestampRange = parseTimestampRange(unboundRelation.getScanParams());
            timestampRange = applyChangelogTtl(timestampRange, originTable, changeScanType,
                    unboundRelation.getScanParams().getMapParams().containsKey(OlapScanNode.OLAP_START_TIMESTAMP),
                    cascadesContext.getStatementContext());
            table = new OlapChangelogTableWrapper((OlapTable) table,
                    CollectionUtils.isEmpty(partIds)
                            ? makeUniformedTimestampScanStates(originTable.getPartitionIds(), timestampRange)
                            : makeUniformedTimestampScanStates(partIds, timestampRange));
        } else if (unboundRelation.getScanParams() != null) {
            unboundRelation.getScanParams().validateOlapTable();
        }
        if (!CollectionUtils.isEmpty(partIds) && !unboundRelation.getIndexName().isPresent()) {
            scan = new LogicalOlapScan(unboundRelation.getRelationId(),
                    (OlapTable) table, qualifier, partIds,
                    tabletIds, unboundRelation.getHints(),
                    unboundRelation.getTableSample(),
                    ImmutableList.of(), Optional.ofNullable(unboundRelation.getScanParams()));
        } else {
            Optional<String> indexName = unboundRelation.getIndexName();
            // For direct mv scan.
            if (indexName.isPresent()) {
                OlapTable olapTable = (OlapTable) table;
                Long indexId = olapTable.getIndexIdByName(indexName.get());
                if (indexId == null) {
                    throw new AnalysisException("Table " + olapTable.getName()
                        + " doesn't have materialized view " + indexName.get());
                }
                if (changeScanType != null && olapTable.getBaseIndexId() != indexId) {
                    throw new AnalysisException("Change read is not supported on non-base index " + indexName.get());
                }
                if (unboundRelation.getTableSnapshot().isPresent() && olapTable.getBaseIndexId() != indexId) {
                    throw new AnalysisException("Time travel is not supported on non-base index " + indexName.get());
                }
                PreAggStatus preAggStatus = olapTable.isDupKeysOrMergeOnWrite() ? PreAggStatus.unset()
                        : PreAggStatus.off("For direct index scan on mor/agg.");

                scan = new LogicalOlapScan(unboundRelation.getRelationId(),
                    (OlapTable) table, qualifier, tabletIds,
                    CollectionUtils.isEmpty(partIds) ? ((OlapTable) table).getPartitionIds() : partIds, indexId,
                    preAggStatus, CollectionUtils.isEmpty(partIds) ? ImmutableList.of() : partIds,
                    unboundRelation.getHints(), unboundRelation.getTableSample(), ImmutableList.of(),
                        Optional.ofNullable(unboundRelation.getScanParams()));
            } else {
                scan = new LogicalOlapScan(unboundRelation.getRelationId(),
                    (OlapTable) table, qualifier, tabletIds, unboundRelation.getHints(),
                    unboundRelation.getTableSample(), ImmutableList.of(),
                        Optional.ofNullable(unboundRelation.getScanParams()));
            }
        }
        if (!tabletIds.isEmpty()) {
            // This tabletIds is set manually, so need to set specifiedTabletIds
            scan = scan.withManuallySpecifiedTabletIds(tabletIds);
        }
        if (changeScanType != null) {
            if (cascadesContext.getStatementContext().isHintForcePreAggOn()) {
                throw new AnalysisException(
                        "PREAGGOPEN hint is not supported on @incr (change-read) scans.");
            }
            return checkAndAddChangeScanFilter(scan, changeScanType, false);
        }
        // Time-travel (FOR VERSION/TIME AS OF): wrap the scan with a __DORIS_COMMIT_TSO_COL__
        // predicate (dup) or a base/changelog union (mow).
        if (unboundRelation.getTableSnapshot().isPresent()) {
            return buildTimeTravelPlan(scan, (OlapTable) table,
                    unboundRelation.getTableSnapshot().get(), unboundRelation, qualifier,
                    partIds, tabletIds, cascadesContext);
        }
        if (cascadesContext.getStatementContext().isHintForcePreAggOn()) {
            if (((OlapTable) table).hasRowTtl()) {
                throw new AnalysisException(
                        "PREAGGOPEN hint is not supported on tables with row TTL: " + table.getName());
            }
            return scan.withPreAggStatus(PreAggStatus.on());
        }
        if (needGenerateLogicalAggForRandomDistAggTable(scan)) {
            // it's a random distribution agg table
            // add agg on olap scan
            return preAggForRandomDistribution(scan);
        } else {
            // it's a duplicate, unique or hash distribution agg table
            // add post-merge row visibility conditions on olap scan if needed
            return addRowVisibilityFilters(scan, ConnectContext.get(), (OlapTable) table);
        }
    }

    private LogicalOlapTableStreamScan makeOlapTableStreamScan(OlapTableStream olapTableStream,
            UnboundRelation unboundRelation, List<String> qualifier) {
        OlapTable baseTable = (OlapTable) olapTableStream.getBaseTableOrNereidsAnalysisException();
        checkNotLegacyChangelog(baseTable);
        List<Long> partIds = getPartitionIds(baseTable, unboundRelation, qualifier).stream()
                .distinct().collect(ImmutableList.toImmutableList());
        boolean hasSpecifiedPartitions = !partIds.isEmpty();
        List<Long> selectedPartitionIds = hasSpecifiedPartitions ? partIds : baseTable.getPartitionIds();
        OlapTableStreamWrapper wrapper = new OlapTableStreamWrapper(olapTableStream, baseTable, selectedPartitionIds);
        LogicalOlapTableStreamScan scan;
        List<Long> tabletIds = unboundRelation.getTabletIds();
        if (!tabletIds.isEmpty()) {
            throw new AnalysisException("select tabletIds is not supported on olap table stream scan.");
        }
        if (hasSpecifiedPartitions) {
            scan = new LogicalOlapTableStreamScan(unboundRelation.getRelationId(),
                    wrapper, qualifier, partIds, tabletIds, unboundRelation.getHints(),
                    unboundRelation.getTableSample(), ImmutableList.of());
        } else {
            scan = new LogicalOlapTableStreamScan(unboundRelation.getRelationId(),
                    wrapper, qualifier, tabletIds, unboundRelation.getHints(),
                    unboundRelation.getTableSample(), ImmutableList.of());
        }
        if (unboundRelation.getScanParams() != null) {
            unboundRelation.getScanParams().validateOlapTableStream();
            if (unboundRelation.getScanParams().isSnapshot()) {
                scan = scan.withReadMode(StreamReadMode.SNAPSHOT);
            } else if (unboundRelation.getScanParams().isReset()) {
                scan = scan.withReadMode(StreamReadMode.RESET);
            }
        }
        if (!tabletIds.isEmpty()) {
            // This tabletIds is set manually, so need to set specifiedTabletIds
            scan = scan.withManuallySpecifiedTabletIds(tabletIds);
        }
        // for olap table stream scan we filter delete sign in rewrite phase
        return scan;
    }

    // A table that still enables changelog through "binlog.format" = "ROW" can only be dropped.
    private static void checkNotLegacyChangelog(OlapTable table) {
        if (table.isLegacyChangelog()) {
            throw new AnalysisException(table.getLegacyChangelogMessage());
        }
    }

    private boolean needGenerateLogicalAggForRandomDistAggTable(LogicalOlapScan olapScan) {
        if (ConnectContext.get() != null && ConnectContext.get().getState() != null
                && ConnectContext.get().getState().isQuery()) {
            // we only need to add an agg node for query, and should not do it for deleting
            // from random distributed table. see https://github.com/apache/doris/pull/37985 for more info
            OlapTable olapTable = olapScan.getTable();
            KeysType keysType = olapTable.getKeysType();
            DistributionInfo distributionInfo = olapTable.getDefaultDistributionInfo();
            return keysType == KeysType.AGG_KEYS
                    && distributionInfo.getType() == DistributionInfo.DistributionInfoType.RANDOM;
        } else {
            return false;
        }
    }

    /**
     * add LogicalAggregate above olapScan for preAgg
     * @param olapScan olap scan plan
     * @return rewritten plan
     */
    private LogicalPlan preAggForRandomDistribution(LogicalOlapScan olapScan) {
        OlapTable olapTable = olapScan.getTable();
        List<Slot> childOutputSlots = olapScan.computeOutput();
        List<Expression> groupByExpressions = new ArrayList<>();
        List<NamedExpression> outputExpressions = new ArrayList<>();
        List<Column> columns = olapScan.isIndexSelected()
                ? olapTable.getSchemaByIndexId(olapScan.getSelectedIndexId())
                : olapTable.getBaseSchema();

        IdGenerator<ExprId> exprIdGenerator = StatementScopeIdGenerator.getExprIdGenerator();
        for (Column col : columns) {
            // use exist slot in the plan
            SlotReference slot = SlotReference.fromColumn(
                    exprIdGenerator.getNextId(), olapTable, col, olapScan.qualified()
            );
            ExprId exprId = slot.getExprId();
            for (Slot childSlot : childOutputSlots) {
                if (childSlot instanceof SlotReference && childSlot.getName().equals(col.getName())) {
                    exprId = childSlot.getExprId();
                    slot = slot.withExprId(exprId);
                    break;
                }
            }
            if (col.isKey()) {
                groupByExpressions.add(slot);
                outputExpressions.add(slot);
            } else {
                Expression function = generateAggFunction(slot, col);
                // DO NOT rewrite
                if (function == null) {
                    return olapScan;
                }
                Alias alias = new Alias(exprIdGenerator.getNextId(), ImmutableList.of(function),
                        col.getName(), olapScan.qualified(), true);
                outputExpressions.add(alias);
            }
        }
        LogicalAggregate<LogicalOlapScan> aggregate = new LogicalAggregate<>(groupByExpressions, outputExpressions,
                olapScan);
        return aggregate;
    }

    /**
     * generate aggregation function according to the aggType of column
     *
     * @param slot slot of column
     * @return aggFunction generated
     */
    private Expression generateAggFunction(SlotReference slot, Column column) {
        AggregateType aggregateType = column.getAggregationType();
        switch (aggregateType) {
            case SUM:
                return new Sum(slot);
            case MAX:
                return new Max(slot);
            case MIN:
                return new Min(slot);
            case HLL_UNION:
                return new HllUnion(slot);
            case BITMAP_UNION:
                return new BitmapUnion(slot);
            case QUANTILE_UNION:
                return new QuantileUnion(slot);
            case GENERIC:
                Type type = column.getType();
                if (!type.isAggStateType()) {
                    return null;
                }
                AggStateType aggState = (AggStateType) type;
                // use AGGREGATE_FUNCTION_UNION to aggregate multiple agg_state into one
                String funcName = aggState.getFunctionName() + AggCombinerFunctionBuilder.UNION_SUFFIX;
                FunctionRegistry functionRegistry = Env.getCurrentEnv().getFunctionRegistry();
                FunctionBuilder builder = functionRegistry.findFunctionBuilder(funcName, slot);
                return builder.build(funcName, ImmutableList.of(slot)).first;
            default:
                return null;
        }
    }

    /** Add the ordinary row-visibility conditions after storage merge. */
    public static LogicalPlan addRowVisibilityFilters(LogicalOlapScan scan, ConnectContext connectContext,
            OlapTable olapTable) {
        if (!olapTable.hasRowTtl()) {
            return checkAndAddDeleteSignFilter(scan, connectContext, olapTable, false);
        }
        if (olapTable.isMorTable()) {
            scan = scan.withPreAggStatus(PreAggStatus.off(
                    Column.TTL_COL + " is used as conjuncts."));
        }
        LogicalPlan plan = checkAndAddDeleteSignFilter(scan, connectContext, olapTable, false);
        Slot ttlSlot = plan.getOutput().stream()
                .filter(slot -> slot.getName().equalsIgnoreCase(Column.TTL_COL))
                .findFirst()
                .orElseThrow(() -> new AnalysisException(
                        "row ttl hidden column is missing from table " + olapTable.getName()));
        Expression rowTtlIsVisible;
        if (ttlSlot.getDataType().isDateLikeType()) {
            String rowTtlCol = olapTable.getRowTtlCol();
            Column sourceColumn = rowTtlCol == null ? null : olapTable.getColumn(rowTtlCol);
            if (sourceColumn == null) {
                throw new AnalysisException("row ttl column does not exist: " + rowTtlCol);
            }
            if (sourceColumn.isGeneratedColumn()) {
                throw new AnalysisException("row ttl column does not support generated columns: " + rowTtlCol);
            }
            int timeZoneOffsetSeconds = olapTable.getRowTtlTimeZoneOffsetSeconds();
            rowTtlIsVisible = new RowTtlIsVisible(ttlSlot, new BigIntLiteral(olapTable.getRowTtlDurationMicros()),
                    new IntegerLiteral(timeZoneOffsetSeconds));
        } else {
            rowTtlIsVisible = new RowTtlIsVisible(ttlSlot);
        }
        return new LogicalFilter<>(ImmutableSet.of(rowTtlIsVisible), plan);
    }

    public static LogicalPlan checkAndAddDeleteSignFilter(LogicalOlapScan scan, ConnectContext connectContext,
            OlapTable olapTable) {
        return checkAndAddDeleteSignFilter(scan, connectContext, olapTable, false);
    }

    private static LogicalPlan checkAndAddDeleteSignFilter(LogicalOlapScan scan, ConnectContext connectContext,
            OlapTable olapTable, boolean force) {
        if (scan.getTable().hasDeleteSign()
                && (force || (!Util.showHiddenColumns()
                && !connectContext.getSessionVariable().skipDeleteSign()
                && !(olapTable.isMorTable()
                    && connectContext.getSessionVariable().isReadMorAsDupEnabled(
                        olapTable.getQualifiedDbName(), olapTable.getName()))))) {
            // table qualifier is catalog.db.table, we make db.table.column
            Slot deleteSlot = null;
            for (Slot slot : scan.getOutput()) {
                if (slot.getName().equals(Column.DELETE_SIGN)) {
                    deleteSlot = slot;
                    break;
                }
            }
            Preconditions.checkArgument(deleteSlot != null);
            Expression conjunct = new EqualTo(deleteSlot, new TinyIntLiteral((byte) 0));
            if (!olapTable.getEnableUniqueKeyMergeOnWrite()) {
                scan = scan.withPreAggStatus(PreAggStatus.off(
                        Column.DELETE_SIGN + " is used as conjuncts."));
            }
            return new LogicalFilter<>(ImmutableSet.of(conjunct), scan);
        }
        return scan;
    }

    /**
     * Build the time-travel (FOR VERSION/TIME AS OF) plan for an olap scan.
     * dup: Filter(__DORIS_COMMIT_TSO_COL__ &lt; targetTso), targetTso being the exclusive upper bound.
     * mow: base(survived rows, tso &lt; targetTso) UNION ALL changelog(before-image of UPDATE_BEFORE/DELETE).
     */
    private LogicalPlan buildTimeTravelPlan(LogicalOlapScan scan, OlapTable olapTable,
            TableSnapshot snapshot, UnboundRelation unboundRelation, List<String> qualifier,
            List<Long> partIds, List<Long> tabletIds, CascadesContext cascadesContext) {
        validateTimeTravel(olapTable);
        // Time-travel queries must not prune empty partitions or read stale snapshots from an outdated
        // FE CloudPartition version cache (e.g. a follower cached at v=1 while changelog reads MS).
        cascadesContext.getStatementContext().markCloudBypassVersionCacheTable(olapTable.getId());
        long targetTso = resolveSnapshotTso(snapshot);
        if (olapTable.getKeysType() == KeysType.DUP_KEYS) {
            return addCommitTsoFilter(scan, targetTso, olapTable);
        }
        // Reconstructing a MoW snapshot needs every before-image since the target TSO.
        // Reuse MIN_DELTA's explicit-start validation; clamping would silently lose rows.
        applyChangelogTtl(Pair.of(targetTso, null), olapTable, StreamScanType.MIN_DELTA,
                true, cascadesContext.getStatementContext());
        return buildMowTimeTravelUnion(scan, olapTable, targetTso, unboundRelation,
                qualifier, partIds, tabletIds, cascadesContext);
    }

    /**
     * Validate that the table supports time travel: changelog enabled, dup or mow key type,
     * and (for mow) historical value recorded in changelog for the union right branch.
     */
    private void validateTimeTravel(OlapTable olapTable) {
        if (olapTable.hasRowTtl()) {
            throw new AnalysisException("FOR VERSION/TIME AS OF is not supported on tables with row TTL. Table "
                    + olapTable.getQualifiedName() + ".");
        }
        if (!olapTable.enableTso()) {
            throw new AnalysisException("FOR VERSION/TIME AS OF requires changelog "
                    + "(PROPERTIES('changelog.enable'='true')) on table "
                    + olapTable.getQualifiedName());
        }
        KeysType keysType = olapTable.getKeysType();
        if (keysType != KeysType.DUP_KEYS && !olapTable.isUniqKeyMergeOnWrite()) {
            throw new AnalysisException("FOR VERSION/TIME AS OF is only supported on duplicate "
                    + "or unique merge-on-write tables. Table " + olapTable.getQualifiedName()
                    + " is " + keysType + ".");
        }
        if (olapTable.isUniqKeyMergeOnWrite()
                && !olapTable.getChangelogConfig().getNeedHistoricalValue()) {
            throw new AnalysisException("FOR VERSION/TIME AS OF on merge-on-write table requires "
                    + "changelog.need_historical_value=true. Table " + olapTable.getQualifiedName());
        }
    }

    /**
     * Add Filter(__DORIS_COMMIT_TSO_COL__ &lt; targetTso) on top of {@code child}, where targetTso is
     * the right-open (exclusive) upper bound from resolveSnapshotTso. The tso slot is resolved from
     * {@code child} output; {@code child} must pass through the scan output slots.
     */
    private LogicalPlan addCommitTsoFilter(LogicalPlan child, long targetTso, OlapTable olapTable) {
        Slot tsoSlot = null;
        for (Slot slot : child.getOutput()) {
            if (slot.getName().equals(Column.COMMIT_TSO_COL)) {
                tsoSlot = slot;
                break;
            }
        }
        Preconditions.checkArgument(tsoSlot != null,
                "%s not found on table %s", Column.COMMIT_TSO_COL, olapTable.getQualifiedName());
        Expression conjunct = new LessThan(tsoSlot, new BigIntLiteral(targetTso));
        return new LogicalFilter<>(ImmutableSet.of(conjunct), child);
    }

    /**
     * Resolve a TableSnapshot to the right-open (exclusive) commit-tso upper bound: the scan keeps
     * rows with commit_tso &lt; the returned value. VERSION: literal tso + 1 (so the literal itself is
     * included). TIME: successor of (requested millisecond, logical counter 0), so that exact TSO
     * is included but larger logical counters in the same millisecond are excluded. Used uniformly
     * by the dup filter, the mow union left filter and the mow union right-branch lower bound.
     */
    private long resolveSnapshotTso(TableSnapshot snapshot) {
        if (snapshot.getType() == TableSnapshot.VersionType.VERSION) {
            long version;
            try {
                version = Long.parseLong(snapshot.getValue().trim());
            } catch (NumberFormatException e) {
                throw new AnalysisException(
                        "Invalid version in FOR VERSION AS OF: " + snapshot.getValue());
            }
            // UNBOUNDED_TSO (Long.MAX_VALUE) is the "latest / unbounded" sentinel: keep it as the
            // exclusive upper bound above every real TSO. A real version is converted to its
            // right-open successor so that commit_tso < result includes the requested version.
            return version == TSOTimestamp.UNBOUNDED_TSO
                    ? TSOTimestamp.UNBOUNDED_TSO
                    : TSOTimestamp.nextTso(version);
        }

        long ms = OlapScanNode.parseChangeTimestamp(snapshot.getValue());
        return TSOTimestamp.nextTso(TSOTimestamp.composePhysicalTimestamp(ms));
    }

    /**
     * mow time-travel: A|t1 = base(survived rows, tso &lt; targetTso) UNION ALL changelog(before-image of
     * UPDATE_BEFORE/DELETE from targetTso). The changelog right branch reuses the @incr (MIN_DELTA) machinery;
     * BE splits each change into rows where UPDATE_BEFORE/DELETE rows already carry the before value.
     */
    private LogicalPlan buildMowTimeTravelUnion(LogicalOlapScan baseScan, OlapTable olapTable,
            long targetTso, UnboundRelation unboundRelation, List<String> qualifier,
            List<Long> partIds, List<Long> tabletIds, CascadesContext cascadesContext) {
        // Use unbound visible columns so each branch projection binds after its policy is expanded.
        // Otherwise the projections keep the scan's raw slots and can bypass data masking.
        // Keep the original qualifier in the UnboundSlot name parts so projectFromUnboundSlots can
        // preserve it on the projection alias.
        List<UnboundSlot> visibleOutput = baseScan.getOutput().stream()
                .filter(slot -> !(slot instanceof SlotReference)
                        || ((SlotReference) slot).isVisible())
                .map(slot -> new UnboundSlot(Utils.qualifiedNameParts(slot.getQualifier(), slot.getName())))
                .collect(Collectors.toList());

        // left: base survived rows at t1 = delete_sign=0 AND commit_tso < targetTso, projected to visible.
        LogicalPlan left = checkAndAddDeleteSignFilter(baseScan, ConnectContext.get(), olapTable, true);
        left = addCommitTsoFilter(left, targetTso, olapTable);
        left = projectFromUnboundSlots(new LogicalCheckPolicy<>(left), visibleOutput);

        // right: changelog MIN_DELTA over tso >= targetTso, keep UPDATE_BEFORE/DELETE rows (before image),
        // projected to the same visible schema. BE splits each change so UPDATE_BEFORE/DELETE rows
        // already carry the pre-change value in the (same-named) value columns.
        OlapChangelogTableWrapper changelogTable = new OlapChangelogTableWrapper(olapTable,
                CollectionUtils.isEmpty(partIds)
                // targetTso is the exclusive upper bound; the right branch reads tso >= targetTso,
                // seamlessly meeting the left branch's commit_tso < targetTso.
                ? makeUniformedTimestampScanStates(olapTable.getPartitionIds(), Pair.of(targetTso, null)) :
                makeUniformedTimestampScanStates(partIds, Pair.of(targetTso, null)));
        RelationId changelogRelationId = cascadesContext.getStatementContext().getNextRelationId();
        LogicalOlapScan changelogScan = CollectionUtils.isEmpty(partIds)
                ? new LogicalOlapScan(changelogRelationId, changelogTable, qualifier, tabletIds,
                        unboundRelation.getHints(), unboundRelation.getTableSample(), ImmutableList.of())
                : new LogicalOlapScan(changelogRelationId, changelogTable, qualifier, partIds, tabletIds,
                        unboundRelation.getHints(), unboundRelation.getTableSample(), ImmutableList.of());
        Map<String, String> incrParams = new HashMap<>();
        incrParams.put(OlapScanNode.OLAP_INCREMENT_TYPE, StreamScanType.MIN_DELTA.name());
        incrParams.put(OlapScanNode.OLAP_START_TIMESTAMP, String.valueOf(targetTso));
        changelogScan = changelogScan.withTableScanParams(
                new TableScanParams(TableScanParams.INCREMENTAL_READ, incrParams, Lists.newArrayList()));

        LogicalPlan right = checkAndAddChangeScanFilter(changelogScan, StreamScanType.MIN_DELTA, true);
        right = projectFromUnboundSlots(new LogicalCheckPolicy<>(right), visibleOutput);

        // BindExpression binds both branch projections, aligns them by position, and fills the union output.
        // buildNewOutputs() rebuilds the union output slots with empty qualifiers, so wrap the union
        // in a subquery alias to restore the original catalog.db.table qualifier. Use the scan's
        // fully-qualified name (catalog.db.table) rather than the table-less qualifier, otherwise
        // qualified references such as t.k / t.* fail to bind (the dup path keeps the original scan
        // slots that already carry the table name in their qualifier).
        return new LogicalSubQueryAlias<>(baseScan.qualified(),
                new LogicalUnion(Qualifier.ALL, ImmutableList.of(left, right)));
    }

    private Optional<LogicalPlan> handleMetaTable(TableIf table, UnboundRelation unboundRelation,
            List<String> qualifiedTableName, CascadesContext cascadesContext) {
        Optional<SysTableResolver.SysTablePlan> sysTablePlanOpt = SysTableResolver.resolveForPlan(
                table, qualifiedTableName.get(0), qualifiedTableName.get(1), qualifiedTableName.get(2));
        if (!sysTablePlanOpt.isPresent()) {
            return Optional.empty();
        }

        SysTableResolver.SysTablePlan sysTablePlan = sysTablePlanOpt.get();
        // System tables lack SQL cache dependencies, even when a rewrite eliminates the scan.
        cascadesContext.getStatementContext().getSqlCacheContext()
                .ifPresent(cache -> cache.setHasUnsupportedTables(true));

        // Native path: create system external table and return LogicalFileScan
        if (sysTablePlan.isNative()) {
            List<String> qualifierWithoutTableName = qualifiedTableName.subList(0, qualifiedTableName.size() - 1);
            ExternalTable sysExternalTable = sysTablePlan.getSysExternalTable();
            if (sysExternalTable instanceof PluginDrivenSysExternalTable) {
                Optional<TableSnapshot> tableSnapshot = unboundRelation.getTableSnapshot();
                Optional<TableScanParams> scanParams = Optional.ofNullable(unboundRelation.getScanParams());
                StatementContext statementContext = cascadesContext.getStatementContext();
                ((PluginDrivenSysExternalTable) sysExternalTable).resolveScanPin(
                        tableSnapshot, scanParams, () -> {
                            // System and plain aliases must enter the same latest-fence map regardless
                            // of bind order; the system table's private memo alone cannot provide that.
                            statementContext.loadSnapshots(table, tableSnapshot, scanParams);
                            return statementContext.getSnapshot(table, tableSnapshot, scanParams);
                        });
            }
            // Per-system-table scan-param capability (which metadata view honors @incr / @options) is
            // asked of the connector at split generation by PluginDrivenScanNode.checkSysTableScanConstraints,
            // which owns the user-facing message. Binding only needs the base table's gate above.
            return Optional.of(new LogicalFileScan(
                    unboundRelation.getRelationId(),
                    sysExternalTable,
                    qualifierWithoutTableName,
                    ImmutableList.of(),
                    unboundRelation.getTableSample(),
                    unboundRelation.getTableSnapshot(),
                    Optional.ofNullable(unboundRelation.getScanParams()),
                    Optional.empty()));
        }

        // TVF path: create table-valued function and return LogicalTVFRelation
        TableValuedFunction tvf = sysTablePlan.getTvf();
        return Optional.of(new LogicalTVFRelation(unboundRelation.getRelationId(), tvf, ImmutableList.of()));
    }

    private StreamScanType checkChangeScanCondition(OlapTable olapTable, TableScanParams scanParams)
            throws AnalysisException {
        if (scanParams == null || !scanParams.incrementalRead()) {
            return null;
        }
        if (olapTable.hasRowTtl()) {
            throw new AnalysisException("INCR query is not supported on tables with row TTL. Table "
                    + olapTable.getQualifiedName() + ".");
        }
        if (!olapTable.hasChangelog()) {
            throw new AnalysisException("INCR query requires changelog enabled on base table.");
        }
        HashSet<String> keys = new HashSet(scanParams.getMapParams().keySet());
        keys.remove(OlapScanNode.OLAP_INCREMENT_TYPE);
        keys.remove(OlapScanNode.OLAP_START_TIMESTAMP);
        keys.remove(OlapScanNode.OLAP_END_TIMESTAMP);
        if (!keys.isEmpty()) {
            throw new ParseException("Unsupported parameter in incr query: " + keys);
        }
        StreamScanType streamScanType = StreamScanType.getType(scanParams.getMapParams().getOrDefault(
                OlapScanNode.OLAP_INCREMENT_TYPE, StreamScanType.MIN_DELTA.name()));
        if (streamScanType == StreamScanType.UNKNOWN) {
            throw new AnalysisException("Unsupported parameter in incr query: " + keys);
        }
        if (olapTable.getKeysType().equals(KeysType.DUP_KEYS)) {
            return streamScanType;
        }
        if (streamScanType.equals(StreamScanType.MIN_DELTA)) {
            if (!olapTable.isUniqKeyMergeOnWrite()) {
                throw new AnalysisException("MIN_DELTA INCR query requires base table to be UNIQUE KEY with "
                        + "enable_unique_key_merge_on_write=true. Table " + olapTable.getQualifiedName()
                        + " is " + olapTable.getKeysType() + ".");
            }
            if (!olapTable.getChangelogConfig().getNeedHistoricalValue()) {
                throw new AnalysisException("MIN_DELTA INCR query requires base table to enable "
                        + "changelog.need_historical_value=true. Table " + olapTable.getQualifiedName()
                        + " doesn't enable historical value in changelog.");
            }
        }
        return streamScanType;
    }

    private Pair<Long, Long> parseTimestampRange(TableScanParams scanParams) {
        Map<String, String> params = scanParams.getMapParams();
        // @incr reads a left-closed right-open range [startTso, endTso): BE applies GE/LT directly.
        // composePhysicalTimestamp maps a millisecond to its start (logical counter 0), so GE includes
        // the whole startMs and LT excludes the whole endMs. No +1 shift is needed here.
        // Keep an omitted start distinct from an explicit one until the TTL window is applied.
        Long startTimestamp = params.containsKey(OlapScanNode.OLAP_START_TIMESTAMP)
                ? TSOTimestamp.composePhysicalTimestamp(OlapScanNode.parseChangeTimestamp(
                        params.get(OlapScanNode.OLAP_START_TIMESTAMP)))
                : null;
        Long endTimestamp = null;
        if (params.containsKey((OlapScanNode.OLAP_END_TIMESTAMP))) {
            endTimestamp = OlapScanNode.parseChangeTimestamp(params.get(OlapScanNode.OLAP_END_TIMESTAMP));
            endTimestamp = TSOTimestamp.composePhysicalTimestamp(endTimestamp);
        }
        return Pair.of(startTimestamp, endTimestamp);
    }

    private Pair<Long, Long> applyChangelogTtl(Pair<Long, Long> range, OlapTable table,
            StreamScanType scanType, boolean explicitStart, StatementContext statementContext) {
        if (!table.hasChangelogTtl()) {
            return Pair.of(range.first == null ? TSOTimestamp.composePhysicalTimestamp(0) : range.first, range.second);
        }
        long cutoffTso = TSOTimestamp.calculateCutoff(statementContext.getChangelogReferenceTso(),
                table.getChangelogConfig().getTtlSeconds());
        return Pair.of(ChangelogUtils.effectiveStartTso(range.first, cutoffTso,
                explicitStart && scanType == StreamScanType.MIN_DELTA), range.second);
    }

    /**
     * Add op filter on append only table stream olap scan if need.
     */
    public static LogicalPlan addAppendOnlyFilter(LogicalPlan scan) {
        Set<Expression> conjuncts = Sets.newHashSet();
        // add append only op filter
        Slot opSlot = null;
        for (Slot slot : scan.getOutput()) {
            if (slot.getName().equals(Column.STREAM_CHANGE_TYPE_COL)) {
                opSlot = slot;
                break;
            }
        }
        Preconditions.checkArgument(opSlot != null);
        Expression conjunct = new EqualTo(new VarcharLiteral("APPEND"), opSlot);
        conjuncts.add(conjunct);
        return new LogicalFilter<>(conjuncts, scan);
    }

    private boolean isScanAppendOnlyTableStream(OlapTableStream table) {
        return table.getStreamScanType().equals(BaseTableStream.StreamScanType.APPEND_ONLY);
    }

    private LogicalPlan getLogicalPlan(TableIf table, UnboundRelation unboundRelation,
                                       List<String> qualifiedTableName, CascadesContext cascadesContext) {
        // for create view stmt replace tableName to ctl.db.tableName
        unboundRelation.getIndexInSqlString().ifPresent(pair -> {
            StatementContext statementContext = cascadesContext.getStatementContext();
            statementContext.addIndexInSqlToString(pair,
                    Utils.qualifiedNameWithBackquote(qualifiedTableName));
        });

        validateOptionsTarget(table, unboundRelation.getScanParams());

        // Handle meta table like "table_name$partitions"
        // qualifiedTableName should be like "ctl.db.tbl$partitions"
        Optional<LogicalPlan> logicalPlan = handleMetaTable(
                table, unboundRelation, qualifiedTableName, cascadesContext);
        if (logicalPlan.isPresent()) {
            return logicalPlan.get();
        }

        List<String> qualifierWithoutTableName = qualifiedTableName.subList(0, qualifiedTableName.size() - 1);
        cascadesContext.getStatementContext().loadSnapshots(
                table,
                unboundRelation.getTableSnapshot(),
                Optional.ofNullable(unboundRelation.getScanParams()));
        boolean isView = false;
        try {
            switch (table.getType()) {
                case OLAP:
                case MATERIALIZED_VIEW:
                    return makeOlapScan(table, unboundRelation, qualifierWithoutTableName, cascadesContext);
                case VIEW:
                    View view = (View) table;
                    isView = true;
                    Plan viewBody = parseAndAnalyzeDorisView(view, qualifiedTableName, cascadesContext);
                    LogicalView<Plan> logicalView = new LogicalView<>(view, viewBody);
                    return new LogicalSubQueryAlias<>(qualifiedTableName, logicalView);
                case PLUGIN_EXTERNAL_TABLE:
                    // The table collection records isView() where it collected the view's body; binding follows it.
                    if (table instanceof PluginDrivenExternalTable && cascadesContext.getStatementContext()
                            .isConnectorView((PluginDrivenExternalTable) table)) {
                        // Plugin view (hive after the hms cutover, or iceberg): any connector that declares
                        // SUPPORTS_VIEW serves its view here, unconditionally — the legacy
                        // enable_query_hive_views / enable_query_iceberg_views switches are deprecated no-ops,
                        // so a view is served regardless of them. The view body is converted by the session
                        // dialect inside parseAndAnalyzeExternalView (shared with the legacy HMS hive-view
                        // path), which is fully neutral.
                        PluginDrivenExternalTable pluginViewTable = (PluginDrivenExternalTable) table;
                        if (unboundRelation.getTableSnapshot().isPresent()) {
                            // A view cannot be combined with snapshot time/version travel (meaningless for a
                            // view, for hive and iceberg alike).
                            // note that enable_fallback_to_original_planner should be set with false
                            // or else this exception will not be thrown
                            // because legacy planner will retry and thrown other exception
                            throw new UnsupportedOperationException(
                                "view not supported with snapshot time/version travel");
                        }
                        isView = true;
                        Plan pluginViewPlan;
                        if (pluginViewTable.usesViewMetadata()) {
                            pluginViewPlan = analyzeConnectorView(pluginViewTable, cascadesContext);
                        } else {
                            pluginViewPlan = analyzeStoredDefinitionView(pluginViewTable, cascadesContext);
                        }
                        return new LogicalSubQueryAlias<>(qualifiedTableName, pluginViewPlan);
                    }
                    return new LogicalFileScan(unboundRelation.getRelationId(), (ExternalTable) table,
                            qualifierWithoutTableName, ImmutableList.of(),
                            unboundRelation.getTableSample(),
                            unboundRelation.getTableSnapshot(),
                            Optional.ofNullable(unboundRelation.getScanParams()), Optional.empty());
                case DORIS_EXTERNAL_TABLE:
                    RemoteDorisExternalTable externalTable = (RemoteDorisExternalTable) table;
                    if (!externalTable.useArrowFlight()) {
                        OlapTable olapTable = externalTable.getOlapTable();
                        return makeOlapScan(olapTable, unboundRelation, qualifierWithoutTableName, cascadesContext);
                    }
                    return new LogicalFileScan(unboundRelation.getRelationId(), (ExternalTable) table,
                            qualifierWithoutTableName, ImmutableList.of(),
                            unboundRelation.getTableSample(),
                            unboundRelation.getTableSnapshot(),
                            Optional.ofNullable(unboundRelation.getScanParams()), Optional.empty());
                case SCHEMA:
                    LogicalSchemaScan schemaScan = new LogicalSchemaScan(unboundRelation.getRelationId(), table,
                            qualifierWithoutTableName);
                    LogicalSubQueryAlias<LogicalSchemaScan> subQueryAlias = new LogicalSubQueryAlias<>(
                            qualifiedTableName, schemaScan);
                    TableIf tableIf = schemaScan.getTable();
                    // may be ExternalInfoSchemaTable
                    if (!(tableIf instanceof SchemaTable)) {
                        return subQueryAlias;
                    }
                    SchemaTable schemaTable = (SchemaTable) tableIf;
                    if (!schemaTable.shouldAddAgg()) {
                        return subQueryAlias;
                    }
                    List<Expression> groupByExpressions = new ArrayList<>();
                    List<NamedExpression> outputExpressions = new ArrayList<>();
                    List<Slot> output = subQueryAlias.getOutput();
                    for (Slot slot : output) {
                        SchemaColumn column = (SchemaColumn) schemaTable.getColumn(slot.getName());
                        if (column.isKey()) {
                            groupByExpressions.add(slot);
                            outputExpressions.add(slot);
                        } else {
                            Expression function = SchemaTable.generateAggBySchemaAggType(slot,
                                    column.getSchemaTableAggregateType());
                            Alias alias = new Alias(StatementScopeIdGenerator.newExprId(),
                                    ImmutableList.of(function),
                                    slot.getName(), qualifiedTableName, true);
                            outputExpressions.add(alias);
                        }
                    }
                    return new LogicalAggregate<>(groupByExpressions, outputExpressions, subQueryAlias);
                case ODBC:
                    return new LogicalOdbcScan(unboundRelation.getRelationId(), table, qualifierWithoutTableName);
                case TEST_EXTERNAL_TABLE:
                    return new LogicalTestScan(unboundRelation.getRelationId(), table, qualifierWithoutTableName);
                case STREAM:
                    return makeTableStreamScan(table, unboundRelation, qualifierWithoutTableName,
                            cascadesContext.getStatementContext());
                default:
                    throw new AnalysisException("Unsupported tableType " + table.getType());
            }
        } finally {
            if (!isView) {
                Optional<SqlCacheContext> sqlCacheContextOpt
                        = cascadesContext.getStatementContext().getSqlCacheContext();
                if (sqlCacheContextOpt.isPresent()) {
                    SqlCacheContext sqlCacheContext = sqlCacheContextOpt.get();
                    try {
                        if (table.isTemporary()) {
                            sqlCacheContext.setHasUnsupportedTables(true);
                        } else if (table instanceof OlapTable) {
                            sqlCacheContext.addUsedTable(table);
                        } else if (table instanceof ExternalTable && table instanceof MTMVRelatedTableIf
                                && cascadesContext.getConnectContext().getSessionVariable().enableHiveSqlCache) {
                            // Record a connector's lightweight SQL-cache version when available, otherwise
                            // retain the legacy freshness path. The external cache opt-in applies to both.
                            // Incremental/options scans need their own cache identity contract; point-in-time
                            // references use the same selector and snapshot as ordinary analysis and scanning.
                            TableScanParams params = unboundRelation.getScanParams();
                            if (params != null && !params.isBranch() && !params.isTag()) {
                                sqlCacheContext.setHasUnsupportedTables(true);
                            } else {
                                MvccReadSelector selector = MvccReadSelector.of(unboundRelation.getTableSnapshot(),
                                        Optional.ofNullable(params));
                                sqlCacheContext.addUsedTable(table, cascadesContext.getStatementContext()
                                        .getSnapshot(table, selector.getTableSnapshot(), selector.getScanParams()),
                                        selector);
                            }
                        } else {
                            sqlCacheContext.setHasUnsupportedTables(true);
                        }
                    } catch (Throwable t) {
                        sqlCacheContext.setHasUnsupportedTables(true);
                    }
                }
            }
        }
    }

    /**
     * Rejects {@code @options(...)} on any table whose connector cannot honor it. This gate is
     * REQUIRED, not cosmetic: {@code @options} changes WHICH version a relation reads, and the
     * option map only reaches a connector through the MVCC pin path ({@link StatementContext#loadSnapshots}
     * -> {@code ConnectorMetadata.resolveTimeTravel}). A table that is not MVCC-capable never enters that
     * path, so without this check the clause would be silently dropped and a historical question answered
     * with latest data. The option KEYS are not inspected here — the declaring connector owns the whole
     * vocabulary and validates them while resolving the pin.
     */
    private void validateOptionsTarget(TableIf table, TableScanParams scanParams) {
        if (scanParams == null || !scanParams.isOptions()) {
            return;
        }
        if (!(table instanceof PluginDrivenExternalTable)
                || !((PluginDrivenExternalTable) table).supportsScanParamOptions()) {
            throw new AnalysisException(
                    "OPTIONS scan params are not supported for table " + table.getName() + ".");
        }
    }

    private Plan analyzeConnectorView(PluginDrivenExternalTable table, CascadesContext context) {
        ConnectorViewMetadata view = table.getViewMetadata();
        String viewName = qualifiedConnectorViewName(table);
        StatementContext statement = context.getStatementContext();
        String identity = connectorViewIdentity(table, view);
        // The cycle is reported before the view's SQL is chosen: ALTER VIEW ... ADD DIALECT validates a query with
        // the view on the expansion path while the view stores no Doris SQL yet (ExternalViewDialectValidator).
        if (!statement.enterExternalView(identity)) {
            throw new AnalysisException("Circular external view reference: " + viewName);
        }
        try {
            ExternalViewDialect.Selection selection = ExternalViewDialect.select(view, Set.of());
            if (selection.diagnostic() != null) {
                throw new AnalysisException(selection.diagnostic());
            }
            if (view.requiresDefinerRights()) {
                throw new AnalysisException("External view " + viewName + " requires definer rights");
            }
            statement.getSqlCacheContext().ifPresent(cache -> cache.setHasUnsupportedTables(true));
            String currentCatalog = table.getCatalog().getName();
            Function<List<String>, List<String>> previous = statement.exchangeExternalViewQualifier(
                    view.legacyDefinition() == null
                            ? names -> qualifyConnectorView(view, viewName, currentCatalog, names) : null);
            try {
                if (view.legacyDefinition() != null) {
                    return parseAndAnalyzeExternalView(table, currentCatalog,
                            table.getDatabase().getFullName(), view.legacyDefinition(), context);
                }
                Plan body = parseAndAnalyzeView(table, selection.sql(), context, true).second;
                List<Column> columns = ConnectorColumnConverter.convertColumns(view.columns());
                return new LogicalView<>(new ExternalView(table, selection.sql(), columns),
                        projectDeclaredColumns(viewName, columns, body));
            } finally {
                statement.exchangeExternalViewQualifier(previous);
            }
        } finally {
            statement.leaveExternalView(identity);
        }
    }

    /**
     * Analyzes a view of a catalog without view metadata from its stored definition.
     * Met inside an external view expansion, it joins the expansion path under the identity the table
     * collection gives it ({@link CollectRelation#parseAndCollectFromConnectorView}), so that a cycle through such
     * views fails as a cycle instead of recursing. Read on its own, it keeps the original path, which has no cycle
     * check and reads no view metadata for an identity.
     */
    private Plan analyzeStoredDefinitionView(PluginDrivenExternalTable table, CascadesContext context) {
        String catalog = table.getCatalog().getName();
        String database = table.getDatabase().getFullName();
        StatementContext statement = context.getStatementContext();
        ConnectorViewMetadata view = table.getViewMetadata(true);
        if (!statement.inExternalViewExpansion()) {
            return parseAndAnalyzeExternalView(table, catalog, database, view.legacyDefinition(), context);
        }
        String identity = connectorViewIdentity(table, view);
        if (!statement.enterExternalView(identity)) {
            throw new AnalysisException("Circular external view reference: " + qualifiedConnectorViewName(table));
        }
        try {
            return parseAndAnalyzeExternalView(table, catalog, database, view.legacyDefinition(), context);
        } finally {
            statement.leaveExternalView(identity);
        }
    }

    /**
     * Names a view body's output by the view's declared columns. An output whose type widens to the declared type
     * ({@link ExternalViewTypes#widens}), such as a string literal to STRING or an integer literal to INT, is cast to
     * it; any other difference fails, so that the view returns what it declares.
     */
    static Plan projectDeclaredColumns(String viewName, List<Column> columns, Plan body) {
        return projectDeclaredColumns(viewName, columns, body, true);
    }

    private static Plan projectDeclaredColumns(String viewName, List<Column> columns, Plan body,
            boolean dialectMode) {
        List<Slot> slots = body.getOutput();
        if (slots.size() != columns.size()) {
            throw new AnalysisException("View " + viewName + " returns " + slots.size()
                    + " columns, but declares " + columns.size());
        }
        List<NamedExpression> projects = new ArrayList<>(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            Slot slot = slots.get(i);
            Expression value = slot;
            if (dialectMode) {
                DataType declared = DataType.fromCatalogType(column.getType());
                if (!ExternalViewTypes.widens(slot.getDataType(), declared)) {
                    throw new AnalysisException("View " + viewName + ": column " + column.getName() + " returns "
                            + slot.getDataType().toSql() + ", which does not widen to its declared type "
                            + declared.toSql());
                }
                value = TypeCoercionUtils.castIfNotSameTypeStrict(slot, declared);
            }
            // Stored views already bind case-insensitively, but existing column grants use the exact spelling.
            String name = !dialectMode && column.getName().equalsIgnoreCase(slot.getName())
                    ? slot.getName() : column.getName();
            projects.add(new Alias(value, name));
        }
        return new LogicalProject<>(projects, body);
    }

    /** Whether a parsed view body is a query: neither a command nor a query that writes a file (INTO OUTFILE). */
    static boolean isQuery(LogicalPlan parsedViewPlan) {
        return !(parsedViewPlan instanceof Command) && !(parsedViewPlan instanceof LogicalFileSink);
    }

    /**
     * Parses the SQL of a view read through view metadata under the default SQL mode, as a security policy's text
     * is ({@link SqlModeHelper#withSqlMode}): {@code NO_BACKSLASH_ESCAPES} and {@code PIPES_AS_CONCAT} change what
     * text means, and the view must mean the same to every reader, inside a Doris view with its own saved
     * {@code sql_mode} or not. The table collection parses it the same way, so both phases read the same text.
     */
    static LogicalPlan parseConnectorViewSql(String sql) {
        return SqlModeHelper.withSqlMode(SqlModeHelper.MODE_DEFAULT, () -> new NereidsParser().parseSingle(sql));
    }

    /**
     * Identifies a view on the current expansion path: the Doris catalog and the view's UUID when it is versioned,
     * otherwise its qualified name. A body's names mean what the reading catalog maps them to, so one Iceberg view
     * read through two catalogs is two expansions; a real cycle still repeats a catalog and a view.
     */
    static String connectorViewIdentity(PluginDrivenExternalTable table, ConnectorViewMetadata view) {
        return view.version() == null ? qualifiedConnectorViewName(table)
                : table.getCatalog().getId() + "/" + view.version().uuid();
    }

    static String qualifiedConnectorViewName(PluginDrivenExternalTable table) {
        return Utils.qualifiedNameWithBackquote(
                List.of(table.getCatalog().getName(), table.getRemoteDbName(), table.getRemoteName()));
    }

    /**
     * Qualifies a table name in the body of a view read through view metadata. Its catalog is the name's first part
     * when it has more than two, else the view's default catalog; a name without either is this catalog's. That
     * catalog means what {@code iceberg.view.catalog-mapping} maps it to, also when it is this catalog's own name or
     * its backend's, since another engine's catalog can share that name; unmapped, those two mean this catalog, and
     * any other name fails.
     */
    static List<String> qualifyConnectorView(ConnectorViewMetadata view, String viewName, String currentCatalog,
            List<String> name) {
        int last = name.size() - 1;
        String sourceCatalog = name.size() > 2 ? name.get(0) : view.defaultCatalog();
        String catalog = currentCatalog;
        if (sourceCatalog != null && !sourceCatalog.isEmpty()) {
            String mapped = view.catalogMapping().get(sourceCatalog);
            if (mapped != null) {
                catalog = mapped;
            } else if (!sourceCatalog.equals(view.backendCatalog()) && !sourceCatalog.equals(currentCatalog)) {
                throw new AnalysisException("Missing catalog mapping for " + sourceCatalog + " in view " + viewName);
            }
        }
        List<String> namespace = last == 0 ? view.defaultNamespace() : name.subList(last == 1 ? 0 : 1, last);
        if (namespace.isEmpty()) {
            throw new AnalysisException("No default namespace in external view " + viewName);
        }
        return List.of(catalog, String.join(".", namespace), name.get(last));
    }

    private Plan parseAndAnalyzeExternalView(
            ExternalTable table, String externalCatalog, String externalDb,
            ConnectorViewDefinition definition, CascadesContext cascadesContext) {
        String ddlSql = definition.getSql();
        ConnectContext ctx = cascadesContext.getConnectContext();
        NameSpaceContext previousNamespace = ctx.getNameSpaceContext();
        String convertedSql = SqlDialectHelper.convertSqlByDialect(ddlSql, ctx.getSessionVariable());
        // Only bare table names use the saved database. Functions still resolve in the owning database.
        StatementContext statement = cascadesContext.getStatementContext();
        Function<List<String>, List<String>> previousQualifier = statement.exchangeStoredViewQualifier(
                table, definition);
        // CheckPrivileges treats the legacy ExternalView as a boundary for its definition.
        boolean previousBoundary = statement.exchangeViewPrivilegeBoundary(true);
        // change catalog and db to external catalog and db,
        // so that we can parse and analyze the view sql in external context.
        try {
            ctx.changeDefaultCatalog(externalCatalog);
            ctx.setDatabase(externalDb);
            Pair<Plan, Plan> plans = parseAndAnalyzeView(table, convertedSql, cascadesContext, false);
            Plan body = plans.second;
            if (definition.getColumns().isEmpty()) {
                return new LogicalView<>(new ExternalView(table, ddlSql), body);
            }
            List<Column> columns = ConnectorColumnConverter.convertColumns(definition.getColumns());
            // The projection would hide an unbounded sort from EliminateSortUnderSubqueryOrView.
            if (body instanceof LogicalSort<?> sort) {
                body = sort.child();
            }
            Plan projected = projectDeclaredColumns(table.getNameWithFullQualifiers(), columns, body, false);
            Set<String> replaced = replacedColumnNames(plans.first, body, projected.getOutput());
            return new LogicalView<>(new ExternalView(table, ddlSql, columns, replaced), projected);
        } finally {
            // Also restore failed namespace entry without masking analysis errors with metadata IO.
            ctx.restoreNameSpaceContext(previousNamespace);
            statement.exchangeExternalViewQualifier(previousQualifier);
            statement.exchangeViewPrivilegeBoundary(previousBoundary);
        }
    }

    // A plain SELECT * from one view preserves positions even when a mask creates new slots.
    // An explicit select list or derived table defines its own names.
    private static List<Slot> forwardedViewColumns(Plan parsed, Plan body) {
        while (parsed instanceof LogicalLimit<?> || parsed instanceof LogicalSort<?>
                || parsed instanceof LogicalSelectHint<?> || parsed instanceof LogicalPreAggOnHint<?>) {
            parsed = parsed.child(0);
        }
        if (!(parsed instanceof LogicalProject<?> project) || project.getProjects().size() != 1
                || !(project.getProjects().get(0) instanceof UnboundStar star)
                || !star.getExceptedSlots().isEmpty() || !star.getReplacedAlias().isEmpty()) {
            return List.of();
        }
        Plan source = project.child();
        if (source instanceof LogicalFilter<?> filter) {
            source = filter.child();
        }
        if (source instanceof LogicalSubQueryAlias<?> alias && alias.getColumnAliases().isEmpty()) {
            source = alias.child();
        }
        if (!(source instanceof LogicalCheckPolicy<?> check && check.child() instanceof UnboundRelation)) {
            return List.of();
        }
        // A subquery in WHERE can add an Apply whose right side is unrelated to the wildcard.
        Plan input = body;
        while (!(input instanceof LogicalView) && input.arity() > 0) {
            input = input.child(0);
        }
        if (input instanceof LogicalView<?> view && view.getView() instanceof ExternalView external
                && !external.getReplacedColumnNames().isEmpty()
                && view.getOutput().size() == body.getOutput().size()) {
            // A star that omitted hidden columns would not preserve all positions.
            return view.child().child(0).getOutput();
        }
        return List.of();
    }

    private static Set<String> replacedColumnNames(Plan parsed, Plan body, List<Slot> outputs) {
        List<Slot> slots = body.getOutput();
        checkColumnPositions(slots, outputs);
        checkColumnPositions(forwardedViewColumns(parsed, body), outputs);

        Set<String> declaredNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Set<String> replaced = new HashSet<>();
        for (int i = 0; i < slots.size(); i++) {
            String label = slots.get(i).getName();
            String name = outputs.get(i).getName();
            if (!declaredNames.add(name)) {
                throw new AnalysisException("Duplicate view column '" + name + "'");
            }
            if (!label.equalsIgnoreCase(name)) {
                replaced.add(label);
            }
        }
        return replaced;
    }

    // Moving a name to another position would move its grants and row filters too.
    private static void checkColumnPositions(List<Slot> inputs, List<Slot> outputs) {
        Set<String> sourceNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        inputs.forEach(slot -> sourceNames.add(slot.getName()));
        for (int i = 0; i < inputs.size(); i++) {
            String name = outputs.get(i).getName();
            if (!inputs.get(i).getName().equalsIgnoreCase(name) && sourceNames.contains(name)) {
                throw new AnalysisException("View column '" + name + "' changes position. "
                        + "Align the stored SQL aliases with the declared view columns");
            }
        }
    }

    private Plan parseAndAnalyzeDorisView(View view, List<String> tableQualifier, CascadesContext parentContext) {
        Pair<String, Map<String, String>> viewInfo = parentContext.getStatementContext()
                .getAndCacheViewInfo(tableQualifier, view);
        Plan analyzedPlan;
        Map<String, String> currentSessionVars =
                parentContext.getConnectContext().getSessionVariable().getAffectQueryResultInPlanVariables();
        try (AutoCloseSessionVariable autoClose = new AutoCloseSessionVariable(parentContext.getConnectContext(),
                viewInfo.second)) {
            StatementContext statement = parentContext.getStatementContext();
            Function<List<String>, List<String>> previous = statement.exchangeExternalViewQualifier(null);
            boolean previousBoundary = statement.exchangeViewPrivilegeBoundary(true);
            try {
                analyzedPlan = parseAndAnalyzeView(view, viewInfo.first, parentContext, false).second;
            } finally {
                statement.exchangeViewPrivilegeBoundary(previousBoundary);
                statement.exchangeExternalViewQualifier(previous);
            }
            if (!SessionVarGuardRewriter.checkSessionVariablesMatch(currentSessionVars, viewInfo.second)) {
                SessionVarGuardRewriter exprRewriter = new SessionVarGuardRewriter(viewInfo.second, parentContext);
                analyzedPlan = SessionVarGuardRewriter.rewritePlanTree(exprRewriter, analyzedPlan);
            }
        }
        return analyzedPlan;
    }

    /**
     * Returns the parsed and analyzed bodies. {@code viewMetadataSql} is true for the SQL of a view read through view
     * metadata, which is parsed by {@link #parseConnectorViewSql} and must be a query.
     */
    private Pair<Plan, Plan> parseAndAnalyzeView(TableIf view, String ddlSql, CascadesContext parentContext,
            boolean viewMetadataSql) {
        parentContext.getStatementContext().addViewDdlSql(ddlSql);
        Optional<SqlCacheContext> sqlCacheContextOpt = parentContext.getStatementContext().getSqlCacheContext();
        if (sqlCacheContextOpt.isPresent()) {
            SqlCacheContext sqlCacheContext = sqlCacheContextOpt.get();
            try {
                if (view.isTemporary()) {
                    sqlCacheContext.setHasUnsupportedTables(true);
                } else {
                    try {
                        sqlCacheContext.addUsedView(view, ddlSql);
                    } catch (Throwable t) {
                        sqlCacheContext.setHasUnsupportedTables(true);
                    }
                }
            } catch (Throwable t) {
                sqlCacheContext.setHasUnsupportedTables(true);
            }
        }
        LogicalPlan parsedViewPlan = viewMetadataSql ? parseConnectorViewSql(ddlSql)
                : new NereidsParser().parseSingle(ddlSql);
        if (viewMetadataSql && !isQuery(parsedViewPlan)) {
            throw new AnalysisException("View " + view.getNameWithFullQualifiers() + " must contain a query");
        }
        // TODO: use a good to do this, such as eliminate UnboundResultSink
        if (parsedViewPlan instanceof UnboundResultSink) {
            parsedViewPlan = (LogicalPlan) ((UnboundResultSink<?>) parsedViewPlan).child();
        }
        CascadesContext viewContext = CascadesContext.initContext(
                parentContext.getStatementContext(), parsedViewPlan, PhysicalProperties.ANY);
        viewContext.keepOrShowPlanProcess(parentContext.showPlanProcess(), () -> {
            viewContext.newAnalyzer().analyze();
        });
        parentContext.addPlanProcesses(viewContext.getPlanProcesses());
        // we should remove all group expression of the plan which in other memo, so the groupId would not conflict
        return Pair.of(parsedViewPlan, viewContext.getRewritePlan());
    }

    private List<Long> getPartitionIds(TableIf t, UnboundRelation unboundRelation, List<String> qualifier) {
        List<String> parts = unboundRelation.getPartNames();
        if (CollectionUtils.isEmpty(parts)) {
            return ImmutableList.of();
        }
        if (!t.isManagedTable()) {
            throw new AnalysisException(String.format(
                    "Only OLAP table is support select by partition for now,"
                            + "Table: %s is not OLAP table", t.getName()));
        }
        return parts.stream().map(name -> {
            Partition part = ((OlapTable) t).getPartition(name, unboundRelation.isTempPart());
            if (part == null) {
                List<String> qualified = Lists.newArrayList();
                if (!CollectionUtils.isEmpty(qualifier)) {
                    qualified.addAll(qualifier);
                }
                qualified.add(unboundRelation.getTableName());
                throw new AnalysisException(String.format("Partition: %s is not exists on table %s",
                        name, String.join(".", qualified)));
            }
            return part.getId();
        }).collect(ImmutableList.toImmutableList());
    }

    private LogicalPlan makeTableStreamScan(TableIf table, UnboundRelation unboundRelation, List<String> qualifier,
            StatementContext statementContext)
            throws AnalysisException {
        if (table instanceof OlapTableStream) {
            if (Config.isCloudMode()) {
                statementContext.addPlannerHook(CloudTableStreamReadStateHook.INSTANCE);
            }
            OlapTableStream olapTableStream = (OlapTableStream) table;
            LogicalOlapTableStreamScan scan = makeOlapTableStreamScan(olapTableStream,
                    unboundRelation, qualifier);
            if (scan.isIncremental() && isScanAppendOnlyTableStream(olapTableStream)) {
                LOG.debug("Add append only filter on olap scan if need.");
                return addAppendOnlyFilter(scan);
            }
            return scan;
        }
        throw new AnalysisException("Unsupported stream Type: " + table.getClass().getName());
    }

    /**
     * Add append only filter on olap scan with changes if need.
     */
    public static LogicalPlan checkAndAddChangeScanFilter(LogicalOlapScan scan,
                                                          StreamScanType scanType, boolean beforeImageOnly) {
        Slot opSlot = null;
        for (Slot slot : scan.getOutput()) {
            if (slot.getName().equals(Column.CHANGELOG_OP_COL)) {
                opSlot = slot;
                break;
            }
        }
        if (scanType.equals(StreamScanType.APPEND_ONLY)) {
            Preconditions.checkArgument(opSlot != null, "opSlot is null");
            return new LogicalFilter<>(ImmutableSet.of(new EqualTo(opSlot,
                    new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_APPEND))), scan);
        } else if (beforeImageOnly) {
            return new LogicalFilter<>(ImmutableSet.of(new InPredicate(opSlot, ImmutableList.of(
                    new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_DELETE),
                    new BigIntLiteral(ChangelogUtils.CHANGE_TYPE_UPDATE_BEFORE)))), scan);
        }
        return scan;
    }

    private LogicalPlan projectFromUnboundSlots(LogicalPlan plan, List<UnboundSlot> wantedSlots) {
        List<NamedExpression> project = new ArrayList<>(wantedSlots.size());
        for (UnboundSlot wanted : wantedSlots) {
            List<String> nameParts = wanted.getNameParts();
            int nameIndex = nameParts.size() - 1;
            project.add(new Alias(wanted, nameParts.get(nameIndex),
                    nameParts.subList(0, nameIndex)));
        }
        return new LogicalProject<>(project, plan);
    }

    private Map<Long, PartitionScanState> makeUniformedTimestampScanStates(List<Long> partIds,
                                                                       Pair<Long, Long> timestampRange) {
        return partIds.stream().collect(Collectors.toMap(partId -> partId,
                partId -> new PartitionScanState(timestampRange,
                null,
                null)));
    }
}
