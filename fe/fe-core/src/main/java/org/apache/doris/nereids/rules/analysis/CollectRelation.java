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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.NameSpaceContext;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.common.Pair;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.plugin.ExternalViewDialect;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.nereids.CTEContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.StatementContext.TableFrom;
import org.apache.doris.nereids.analyzer.UnboundDictionarySink;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundTVFRelation;
import org.apache.doris.nereids.analyzer.UnboundTVFTableSink;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.parser.SqlDialectHelper;
import org.apache.doris.nereids.pattern.MatchingContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.exploration.mv.MaterializedViewUtils;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.logical.UnboundLogicalSink;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.AutoCloseSessionVariable;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.tablefunction.QueryTableValueFunction;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Rule to bind relations in query plan.
 */
public class CollectRelation implements AnalysisRuleFactory {

    private static final Logger LOG = LogManager.getLogger(CollectRelation.class);

    private boolean firstLevel;

    public CollectRelation(boolean firstLevel) {
        this.firstLevel = firstLevel;
    }

    @Override
    public List<Rule> buildRules() {
        return ImmutableList.of(
                // should collect table from cte first to fill collect all cte name to avoid collect wrong table.
                logicalCTE()
                        .thenApply(ctx -> {
                            ctx.cascadesContext.setCteContext(collectFromCte(ctx.root, ctx.cascadesContext));
                            return null;
                        })
                        .toRule(RuleType.COLLECT_TABLE_FROM_CTE),
                unboundRelation()
                        .thenApply(this::collectFromUnboundRelation)
                        .toRule(RuleType.COLLECT_TABLE_FROM_RELATION),
                unboundLogicalSink()
                        .thenApply(this::collectFromUnboundSink)
                        .toRule(RuleType.COLLECT_TABLE_FROM_SINK),
                any().whenNot(UnboundRelation.class::isInstance)
                        .whenNot(UnboundTableSink.class::isInstance)
                        .thenApply(this::collectFromAny)
                        .toRule(RuleType.COLLECT_TABLE_FROM_OTHER)
        );
    }

    /**
     * register and store CTEs in CTEContext
     */
    private CTEContext collectFromCte(
            LogicalCTE<Plan> logicalCTE, CascadesContext cascadesContext) {
        CTEContext outerCteCtx = cascadesContext.getCteContext();
        List<LogicalSubQueryAlias<Plan>> aliasQueries = logicalCTE.getAliasQueries();
        for (LogicalSubQueryAlias<Plan> aliasQuery : aliasQueries) {
            // we should use a chain to ensure visible of cte
            LogicalPlan parsedCtePlan = (LogicalPlan) aliasQuery.child();
            CascadesContext innerCascadesCtx = CascadesContext.newContextWithCteContext(
                    cascadesContext, parsedCtePlan, outerCteCtx, aliasQuery.isRecursiveCte()
                            ? new CTEContext(CTEId.DEFAULT, aliasQuery.getAlias(), null) : null);
            innerCascadesCtx.newTableCollector(true).collect();
            LogicalPlan analyzedCtePlan = (LogicalPlan) innerCascadesCtx.getRewritePlan();
            // cteId is not used in CollectTable stage
            CTEId cteId = new CTEId(0);
            LogicalSubQueryAlias<Plan> logicalSubQueryAlias =
                    aliasQuery.withChildren(ImmutableList.of(analyzedCtePlan));
            outerCteCtx = new CTEContext(cteId, logicalSubQueryAlias, outerCteCtx);
            outerCteCtx.setAnalyzedPlan(logicalSubQueryAlias);
        }
        return outerCteCtx;
    }

    private Plan collectFromAny(MatchingContext<Plan> ctx) {
        if (ctx.root instanceof UnboundTVFRelation) {
            UnboundTVFRelation tvf = (UnboundTVFRelation) ctx.root;
            if (QueryTableValueFunction.NAME.equalsIgnoreCase(tvf.getFunctionName())) {
                ctx.statementContext.registerQueryTableFunction(tvf.getProperties());
            }
        }
        for (Expression expression : ctx.root.getExpressions()) {
            expression.foreach(e -> {
                if (e instanceof SubqueryExpr) {
                    SubqueryExpr subqueryExpr = (SubqueryExpr) e;
                    CascadesContext subqueryContext = CascadesContext.newContextWithCteContext(
                            ctx.cascadesContext, subqueryExpr.getQueryPlan(), ctx.cteContext, null);
                    subqueryContext.keepOrShowPlanProcess(ctx.cascadesContext.showPlanProcess(),
                            () -> subqueryContext.newTableCollector(true).collect());
                    ctx.cascadesContext.addPlanProcesses(subqueryContext.getPlanProcesses());
                }
            });
        }
        return null;
    }

    private Plan collectFromUnboundSink(MatchingContext<UnboundLogicalSink<Plan>> ctx) {
        // TVF sink (local/s3/hdfs) is not a real table, skip table collection
        if (ctx.root instanceof UnboundTVFTableSink) {
            return null;
        }
        List<String> nameParts = ctx.root.getNameParts();
        switch (nameParts.size()) {
            case 1:
                // table
                // Use current database name from catalog.
            case 2:
                // db.table
                // Use database name from table name parts.
            case 3:
                // catalog.db.table
                // Use catalog and database name from name parts.
                collectFromUnboundRelation(ctx.cascadesContext, nameParts, TableFrom.INSERT_TARGET, Optional.empty());
                return null;
            default:
                throw new IllegalStateException("Insert target name is invalid.");
        }
    }

    private Plan collectFromUnboundRelation(MatchingContext<UnboundRelation> ctx) {
        List<String> nameParts = ctx.root.getNameParts();
        // table, db.table or catalog.db.table; only a view read through SUPPORTS_VIEW_METADATA may name a table
        // in a multi-level namespace.
        if (nameParts.size() > 3 && !ctx.cascadesContext.getStatementContext().inExternalViewScope()) {
            throw new IllegalStateException("Table name [" + ctx.root.getTableName() + "] is invalid.");
        }
        collectFromUnboundRelation(ctx.cascadesContext, nameParts, TableFrom.QUERY, Optional.of(ctx.root));
        return null;
    }

    private void collectFromUnboundRelation(CascadesContext cascadesContext,
            List<String> nameParts, TableFrom tableFrom, Optional<UnboundRelation> unboundRelation) {
        if (nameParts.size() == 1) {
            String tableName = nameParts.get(0);
            // check if it is a recursive CTE's name
            if (cascadesContext.getRecursiveCteContext().isPresent()
                    && cascadesContext.getRecursiveCteContext().get().findCTEContext(tableName).isPresent()) {
                return;
            }

            // check if it is a CTE's name
            CTEContext cteContext = cascadesContext.getCteContext().findCTEContext(tableName).orElse(null);
            if (cteContext != null) {
                Optional<LogicalPlan> analyzedCte = cteContext.getAnalyzedCTEPlan(tableName);
                if (analyzedCte.isPresent()) {
                    return;
                }
            }
        }

        List<String> tableQualifier = cascadesContext.getStatementContext().qualifyViewRelation(nameParts);
        TableIf table;
        if (cascadesContext.getRewritePlan() instanceof UnboundDictionarySink) {
            table = ((UnboundDictionarySink) cascadesContext.getRewritePlan()).getDictionary();
        } else {
            StatementContext statementContext = cascadesContext.getStatementContext();
            table = statementContext.getAndCacheTable(tableQualifier, tableFrom, unboundRelation);
            // Record relation-level metadata so the planner can preload latest external metadata before locking.
            if (tableFrom == TableFrom.QUERY && unboundRelation.isPresent()) {
                Optional<Expression> initialPredicate = initialScanPredicate(cascadesContext,
                        cascadesContext.getRewritePlan(), unboundRelation.get());
                statementContext.registerExternalTableForPreload(table,
                        unboundRelation.get().getTableSnapshot(),
                        Optional.ofNullable(unboundRelation.get().getScanParams()), initialPredicate.isPresent());
                if (!unboundRelation.get().getTableSnapshot().isPresent()
                        && unboundRelation.get().getScanParams() == null) {
                    statementContext.getExternalTablePreloadInfo(table.getId()).ifPresent(info ->
                            initialPredicate.ifPresent(predicate ->
                                    info.registerScanPredicate(unboundRelation.get().getRelationId(), predicate)));
                }
                registerChangelogTtl(table, unboundRelation.get(), statementContext);
            }
            if (firstLevel) {
                statementContext.getOneLevelTables().put(tableQualifier, table);
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("collect table {} from {}", nameParts, tableFrom);
        }
        if (tableFrom == TableFrom.QUERY) {
            collectMVCandidates(table, cascadesContext);
            collectMTMVCandidates(table, cascadesContext);
        }
        if (tableFrom == TableFrom.INSERT_TARGET) {
            if (!cascadesContext.getStatementContext().getInsertTargetSchema().isEmpty()) {
                LOG.warn("collect insert target table '{}' more than once.", tableQualifier);
            }
            cascadesContext.getStatementContext().getInsertTargetSchema().clear();
            cascadesContext.getStatementContext().getInsertTargetSchema().addAll(table.getFullSchema());
        }
        if (table instanceof View) {
            parseAndCollectFromView(tableQualifier, (View) table, cascadesContext);
        }
        // Mirrors the view branch of BindRelation, which rejects time travel on a view. An external view's body is
        // collected when its catalog reads views through SUPPORTS_VIEW_METADATA, or when it is met inside the body of
        // an external view being collected, whose tables all have to be locked. Elsewhere it is not collected and
        // isView() is not asked here, as before. Binding follows the isView() answer recorded here.
        if (tableFrom == TableFrom.QUERY && unboundRelation.isPresent()
                && !unboundRelation.get().getTableSnapshot().isPresent()
                && table instanceof PluginDrivenExternalTable && table.getType() == TableType.PLUGIN_EXTERNAL_TABLE) {
            PluginDrivenExternalTable external = (PluginDrivenExternalTable) table;
            StatementContext statement = cascadesContext.getStatementContext();
            if ((external.usesViewMetadata() || statement.inExternalViewExpansion())
                    && statement.recordConnectorView(external)) {
                parseAndCollectFromConnectorView(external, cascadesContext);
            }
        }
        // we need to collect stream table's base table as well
        if (table instanceof BaseTableStream) {
            collectFromTableStream((BaseTableStream) table, cascadesContext, tableFrom, unboundRelation);
        }
    }

    // collect sync materialized view which maybe used for rewrite later
    private void collectMVCandidates(TableIf tableIf, CascadesContext cascadesContext) {
        StatementContext statementContext = cascadesContext.getStatementContext();
        boolean shouldCollect = MaterializedViewUtils.containMaterializedViewHook(statementContext);
        if (shouldCollect && tableIf instanceof OlapTable) {
            OlapTable olapTable = (OlapTable) tableIf;
            long baseIndexId = olapTable.getBaseIndexId();
            for (Map.Entry<Long, MaterializedIndexMeta> entry : olapTable.getVisibleIndexIdToMeta().entrySet()) {
                if (entry.getKey() != baseIndexId) {
                    statementContext.getCandidateMVs().add(entry.getValue());
                }
            }
        }
    }

    // collect async materialized view which maybe used for rewrite later
    private void collectMTMVCandidates(TableIf table, CascadesContext cascadesContext) {
        boolean shouldCollect = MaterializedViewUtils.containMaterializedViewHook(
                cascadesContext.getStatementContext());
        if (shouldCollect) {
            boolean isDebugEnabled = LOG.isDebugEnabled();
            Set<MTMV> mtmvSet = Env.getCurrentEnv().getMtmvService().getRelationManager()
                    .getCandidateMTMVs(Lists.newArrayList(new BaseTableInfo(table)));
            if (isDebugEnabled) {
                LOG.debug("table {} related mv set is {}", new BaseTableInfo(table), mtmvSet);
            }
            for (MTMV mtmv : mtmvSet) {
                cascadesContext.getStatementContext().getCandidateMTMVs().add(mtmv);
                cascadesContext.getStatementContext().getMtmvRelatedTables().put(mtmv.getFullQualifiers(), mtmv);
                // Record candidate MTMV baseline revisions before table read locks are acquired;
                // only MTMVs actually scanned by the final plan are promoted into cache dependencies.
                cascadesContext.getStatementContext().watchTableMetadata(mtmv);
                List<List<String>> baseTableQualifiers;
                mtmv.readMvLock();
                try {
                    // Copy names under the MV lock, but resolve external metadata after releasing it:
                    // catalog retirement holds the catalog monitor while invalidating MV rewrite caches.
                    baseTableQualifiers = mtmv.getRelation().getBaseTables().stream()
                            .filter(BaseTableInfo::isValid)
                            .map(BaseTableInfo::toList)
                            .collect(Collectors.toList());
                } finally {
                    mtmv.readMvUnlock();
                }
                for (List<String> baseTableQualifier : baseTableQualifiers) {
                    if (isDebugEnabled) {
                        LOG.debug("mtmv {} related base table include {}", new BaseTableInfo(mtmv), baseTableQualifier);
                    }
                    try {
                        // Collect all base tables and lock them before querying
                        cascadesContext.getStatementContext().getAndCacheTable(baseTableQualifier,
                                TableFrom.MTMV, Optional.empty());
                    } catch (AnalysisException exception) {
                        LOG.warn("mtmv related base table get err, related table is {}", baseTableQualifier, exception);
                    }
                }
            }
        }
    }

    protected void parseAndCollectFromView(List<String> tableQualifier, View view, CascadesContext parentContext) {
        Pair<String, Map<String, String>> viewInfo = parentContext.getStatementContext()
                .getAndCacheViewInfo(tableQualifier, view);
        LogicalPlan parsedViewPlan;
        try (AutoCloseSessionVariable autoClose = new AutoCloseSessionVariable(parentContext.getConnectContext(),
                viewInfo.second)) {
            parsedViewPlan = new NereidsParser().parseSingle(viewInfo.first);
        }
        if (parsedViewPlan instanceof UnboundResultSink) {
            parsedViewPlan = (LogicalPlan) ((UnboundResultSink<?>) parsedViewPlan).child();
        }
        // A Doris view's names resolve in the session's namespace, also inside a view read through view metadata,
        // as BindRelation.parseAndAnalyzeDorisView binds them. Binding analyzes the body, and the stored view
        // definitions nested in it, under the view's saved session variables, so those are read under them here too.
        StatementContext statement = parentContext.getStatementContext();
        Function<List<String>, List<String>> previous = statement.exchangeExternalViewQualifier(null);
        Map<String, String> previousVariables = statement.exchangeCollectedViewSessionVariables(
                viewInfo.second == null || viewInfo.second.isEmpty()
                        ? statement.getCollectedViewSessionVariables() : viewInfo.second);
        try {
            collectFromViewBody(parsedViewPlan, parentContext);
        } finally {
            statement.exchangeCollectedViewSessionVariables(previousVariables);
            statement.exchangeExternalViewQualifier(previous);
        }
    }

    /**
     * Collects the tables an external view's body reads, the way binding analyzes that body, so that they are in the
     * statement before the read locks are taken: an internal table reached through iceberg.view.catalog-mapping is
     * locked like any other, and the view's metadata is read outside the locks. A body read through view metadata
     * comes from the per-statement snapshot BindRelation.analyzeConnectorView expands, with the same name
     * resolution; a stored definition (a Hive view, or a view of a catalog without SUPPORTS_VIEW_METADATA) is
     * converted by the session dialect and uses its saved database for bare names when present, as
     * BindRelation.parseAndAnalyzeExternalView does. A view that binding rejects (no Doris SQL, definer rights, a
     * body that is not a query) is skipped, and binding reports it. So is a view already on the expansion path:
     * binding enters the same identities, a stored definition met inside an expansion included
     * (BindRelation.analyzeStoredDefinitionView), and reports the cycle.
     */
    protected void parseAndCollectFromConnectorView(PluginDrivenExternalTable table, CascadesContext parentContext) {
        ConnectorViewMetadata view = table.getViewMetadata();
        ExternalViewDialect.Selection selection = ExternalViewDialect.select(view, Set.of());
        if (selection.diagnostic() != null || view.requiresDefinerRights()) {
            return;
        }
        StatementContext statement = parentContext.getStatementContext();
        String identity = BindRelation.connectorViewIdentity(table, view);
        if (!statement.enterExternalView(identity)) {
            return;
        }
        try {
            if (view.legacyDefinition() != null) {
                collectFromStoredDefinition(table, view.legacyDefinition(), parentContext);
                return;
            }
            String currentCatalog = table.getCatalog().getName();
            String viewName = BindRelation.qualifiedConnectorViewName(table);
            Function<List<String>, List<String>> previous = statement.exchangeExternalViewQualifier(
                    names -> BindRelation.qualifyConnectorView(view, viewName, currentCatalog, names));
            try {
                LogicalPlan parsedViewPlan = BindRelation.parseConnectorViewSql(selection.sql());
                if (!BindRelation.isQuery(parsedViewPlan)) {
                    return;
                }
                if (parsedViewPlan instanceof UnboundResultSink) {
                    parsedViewPlan = (LogicalPlan) ((UnboundResultSink<?>) parsedViewPlan).child();
                }
                collectFromViewBody(parsedViewPlan, parentContext);
            } finally {
                statement.exchangeExternalViewQualifier(previous);
            }
        } finally {
            statement.leaveExternalView(identity);
        }
    }

    /**
     * Collects a view's stored definition the way BindRelation.parseAndAnalyzeExternalView analyzes it. Inside a
     * Doris view binding converts and parses it under that view's saved session variables, whose SQL mode and
     * dialect decide what the text means, so it is read under them here too.
     */
    private void collectFromStoredDefinition(PluginDrivenExternalTable table, ConnectorViewDefinition definition,
            CascadesContext parentContext) {
        ConnectContext ctx = parentContext.getConnectContext();
        LogicalPlan parsedViewPlan;
        try (AutoCloseSessionVariable autoClose = new AutoCloseSessionVariable(ctx,
                parentContext.getStatementContext().getCollectedViewSessionVariables())) {
            parsedViewPlan = new NereidsParser().parseSingle(
                    SqlDialectHelper.convertSqlByDialect(definition.getSql(), ctx.getSessionVariable()));
        }
        if (parsedViewPlan instanceof UnboundResultSink) {
            parsedViewPlan = (LogicalPlan) ((UnboundResultSink<?>) parsedViewPlan).child();
        }
        StatementContext statement = parentContext.getStatementContext();
        NameSpaceContext previousNamespace = ctx.getNameSpaceContext();
        Function<List<String>, List<String>> previousQualifier = statement.exchangeStoredViewQualifier(
                table, definition);
        try {
            ctx.changeDefaultCatalog(table.getCatalog().getName());
            ctx.setDatabase(table.getDatabase().getFullName());
            collectFromViewBody(parsedViewPlan, parentContext);
        } finally {
            ctx.restoreNameSpaceContext(previousNamespace);
            statement.exchangeExternalViewQualifier(previousQualifier);
        }
    }

    private void collectFromViewBody(LogicalPlan parsedViewPlan, CascadesContext parentContext) {
        CascadesContext viewContext = CascadesContext.initContext(
                parentContext.getStatementContext(), parsedViewPlan, PhysicalProperties.ANY);
        Set<RelationId> outerFilteredRelations = parentContext.getStatementContext().getExternalTablePreloadInfos()
                .stream().flatMap(info -> info.getInitialScanPredicates().keySet().stream())
                .collect(Collectors.toSet());
        viewContext.keepOrShowPlanProcess(parentContext.showPlanProcess(),
                () -> viewContext.newTableCollector(false).collect());
        // View binding reparses the definition and allocates new RelationIds. Use the actual collector's
        // registrations, including CTE and expression-subquery plans that are not ordinary plan children.
        // Keep unrelated outer aliases intact and preload the view's full fallback before the outer locks.
        Set<RelationId> collectedRelations = parentContext.getStatementContext().getExternalTablePreloadInfos()
                .stream().flatMap(info -> info.getInitialScanPredicates().keySet().stream())
                .filter(relationId -> !outerFilteredRelations.contains(relationId)).collect(Collectors.toSet());
        parentContext.getStatementContext().markReparsedViewRelationsForPreload(collectedRelations);
        parentContext.addPlanProcesses(viewContext.getPlanProcesses());
    }

    private void collectFromTableStream(BaseTableStream tableStream, CascadesContext cascadesContext,
                                        TableFrom tableFrom, Optional<UnboundRelation> unboundRelation) {
        StatementContext statementContext = cascadesContext.getStatementContext();
        List<String> tableQualifier = tableStream.getBaseTableFullQualifiers();
        statementContext.getAndCacheTable(tableQualifier, tableFrom, unboundRelation);
    }

    private void registerChangelogTtl(TableIf table, UnboundRelation relation,
            StatementContext statementContext) {
        if (table instanceof OlapTable) {
            TableScanParams scanParams = relation.getScanParams();
            // IVM creates stream scans during analysis, after the collector has visited ordinary base scans.
            // Full refresh can also reconstruct a non-PCT table at its stream snapshot using changelog.
            boolean ivmReadsChangelog = statementContext.getIvmRewriteContext()
                    .map(context -> context.isIncrementalRefresh()
                            || context.isPartitionBasedRefresh()
                            && context.getFullRefreshNonPctReadMode().orElse(null) == StreamReadMode.SNAPSHOT)
                    .orElse(false);
            if (((OlapTable) table).hasChangelogTtl()
                    && (ivmReadsChangelog || scanParams != null && scanParams.incrementalRead()
                            || relation.getTableSnapshot().isPresent()
                            && ((OlapTable) table).isUniqKeyMergeOnWrite())) {
                statementContext.requireChangelogReferenceTso();
            }
            return;
        }
        if (table instanceof BaseTableStream
                && (relation.getScanParams() == null || relation.getScanParams().isSnapshot())) {
            TableIf baseTable = ((BaseTableStream) table).getBaseTableNullable();
            if (baseTable instanceof OlapTable && ((OlapTable) baseTable).hasChangelogTtl()) {
                statementContext.requireChangelogReferenceTso();
            }
        }
    }

    private boolean isUnderInitialFilter(
            CascadesContext cascadesContext, Plan plan, UnboundRelation relation) {
        return initialScanPredicate(cascadesContext, plan, relation).isPresent();
    }

    private Optional<Expression> initialScanPredicate(CascadesContext context, Plan plan, UnboundRelation relation) {
        List<Expression> predicates = new ArrayList<>();
        collectInitialScanPredicates(context, plan, relation, predicates);
        return predicates.isEmpty() ? Optional.empty() : Optional.of(ExpressionUtils.and(predicates));
    }

    private void collectInitialScanPredicates(CascadesContext context, Plan plan, UnboundRelation relation,
            List<Expression> predicates) {
        if (plan instanceof LogicalFilter && isTransparentFilterChild(context, plan.child(0), relation)) {
            for (Expression conjunct : ExpressionUtils.extractConjunction(((LogicalFilter<?>) plan).getPredicate())) {
                Set<Slot> inputSlots = conjunct.getInputSlots();
                if (!inputSlots.isEmpty()
                        && inputSlots.stream().allMatch(slot -> slot instanceof UnboundSlot
                                && belongsToRelation(context, (UnboundSlot) slot, plan.child(0), relation))) {
                    predicates.add(conjunct);
                }
            }
        }
        for (Plan child : plan.children()) {
            collectInitialScanPredicates(context, child, relation, predicates);
        }
    }

    /** Only descend through shapes where pushing a relation-only WHERE predicate preserves rows. */
    private boolean isTransparentFilterChild(CascadesContext context, Plan plan, UnboundRelation relation) {
        if (plan == relation) {
            return true;
        }
        if (plan instanceof LogicalCheckPolicy) {
            if (!isTransparentFilterChild(context, plan.child(0), relation)) {
                return false;
            }
            if (context.getConnectContext().getCurrentUserIdentity().isSystemUser()
                    || context.getStatementContext().getMtmvRefreshTargetId() != -1L
                    || context.getStatementContext().isForceRecordTmpPlan()) {
                TableIf table = context.getStatementContext().getTables().get(
                        context.getStatementContext().qualifyViewRelation(relation.getNameParts()));
                if (table instanceof PluginDrivenExternalTable) {
                    context.getStatementContext().registerSystemPartitionFilter(
                            relation.getRelationId(), context.getConnectContext().getCurrentUserIdentity());
                }
                return true;
            }
            TableIf table = context.getStatementContext().getTables().get(
                    context.getStatementContext().qualifyViewRelation(relation.getNameParts()));
            return table != null && context.getStatementContext().proveInitialPartitionValues(relation, table);
        }
        if (plan instanceof LogicalSubQueryAlias || plan instanceof LogicalFilter) {
            return isTransparentFilterChild(context, plan.child(0), relation);
        }
        if (plan instanceof LogicalJoin) {
            JoinType type = ((LogicalJoin<?, ?>) plan).getJoinType();
            return (type == JoinType.INNER_JOIN || type == JoinType.CROSS_JOIN)
                    && plan.children().stream().anyMatch(child -> isTransparentFilterChild(context, child, relation));
        }
        return false;
    }

    private boolean belongsToRelation(CascadesContext context, UnboundSlot slot, Plan plan, UnboundRelation relation) {
        List<String> qualifier = slot.getQualifier();
        if (plan == relation) {
            List<String> names = relation.getNameParts();
            return qualifier.isEmpty() || qualifier.size() <= names.size()
                    && qualifier.equals(names.subList(names.size() - qualifier.size(), names.size()));
        }
        if (plan instanceof LogicalSubQueryAlias) {
            // A direct table alias hides its original name. Derived/projected aliases are not transparent.
            return isTransparentFilterChild(context, plan.child(0), relation)
                    && (qualifier.isEmpty() || qualifier.equals(((LogicalSubQueryAlias<?>) plan).getQualifier()));
        }
        if (plan instanceof LogicalJoin && qualifier.isEmpty()) {
            // Binding must resolve ambiguous bare names; do not guess a branch before analysis.
            return false;
        }
        return plan.children().stream().anyMatch(child -> isTransparentFilterChild(context, child, relation)
                && belongsToRelation(context, slot, child, relation));
    }
}
