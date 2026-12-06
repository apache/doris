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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.CTEContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.pattern.GeneratedPlanPatterns;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.RulePromise;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSchemaScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanRewriter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

class BindRelationTest extends TestWithFeService implements GeneratedPlanPatterns {
    private static final String DB1 = "db1";
    private static final String DB2 = "db2";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase(DB1);
        createTable("CREATE TABLE db1.t ( \n"
                + " \ta INT,\n"
                + " \tb VARCHAR\n"
                + ")ENGINE=OLAP\n"
                + "DISTRIBUTED BY HASH(`a`) BUCKETS 3\n"
                + "PROPERTIES (\"replication_num\"= \"1\");");
        createTable("CREATE TABLE db1.tagg ( \n"
                + " \ta INT,\n"
                + " \tb INT SUM\n"
                + ")ENGINE=OLAP AGGREGATE KEY(a)\n "
                + "DISTRIBUTED BY random BUCKETS 3\n"
                + "PROPERTIES (\"replication_num\"= \"1\");");
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
    }

    @Test
    void connectorViewQualifiesNamesInItsCreationScope() {
        // Saved namespace levels join with dots, the way the catalog names a nested namespace's database.
        ConnectorViewMetadata view = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v",
                List.of("where_view_is_registered"), List.of(), List.of(), null, "spark",
                List.of("nested", "db"), "spark", Map.of("warehouse", "mapped"),
                List.of("spark"), null, false);
        Assertions.assertEquals(List.of("current", "nested.db", "t"),
                BindRelation.qualifyConnectorView(view, "current", List.of("t")));
        Assertions.assertEquals(List.of("current", "other", "t"),
                BindRelation.qualifyConnectorView(view, "current", List.of("other", "t")));
        Assertions.assertEquals(List.of("mapped", "parent.child", "t"),
                BindRelation.qualifyConnectorView(view, "current", List.of("warehouse", "parent", "child", "t")));
        Assertions.assertThrows(AnalysisException.class,
                () -> BindRelation.qualifyConnectorView(view, "current", List.of("unmapped", "db", "t")));
        // A default catalog that names neither this catalog nor its backend needs a mapping even for a bare name.
        ConnectorViewMetadata foreignDefault = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW,
                "v", List.of("db"), List.of(), List.of(), null, "spark_cat", List.of("db"), "current", Map.of(),
                List.of("spark"), null, false);
        Assertions.assertThrows(AnalysisException.class,
                () -> BindRelation.qualifyConnectorView(foreignDefault, "current", List.of("t")));
    }

    @Test
    void connectorViewBodyIsCollectedBeforeTheLocks() throws Exception {
        // WHY: StatementContext.lock() read-locks only the tables collected before it, so the tables a view read
        // through view metadata reads, among them internal tables reached through iceberg.view.catalog-mapping,
        // must be collected from its body first. A Doris view inside it keeps the session's name resolution.
        // MUTATION: skip the view body in CollectRelation -> db1.t and db1.tagg are missing -> red; keep the
        // view's resolver for the Doris view -> "Missing catalog mapping for internal" -> red.
        createView("CREATE VIEW db1.v_collect AS SELECT a FROM db1.tagg");
        ConnectorViewMetadata view = connectorView("doris",
                "SELECT t.a FROM src_cat.db1.t JOIN src_cat.db1.v_collect v ON t.a = v.a");
        PluginDrivenExternalTable table = connectorViewTable(view);
        StatementContext statement = createStatementCtx("SELECT 1");

        new CollectRelation(false).parseAndCollectFromConnectorView(table, cascadesContextOf(statement));

        Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", DB1, "t")));
        Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", DB1, "tagg")));
        Assertions.assertFalse(statement.inExternalViewScope(), "the view's name resolution ends with its body");
        Assertions.assertTrue(statement.enterExternalView(BindRelation.connectorViewIdentity(table, view)),
                "the view leaves the expansion path after its body");
    }

    @Test
    void connectorViewsThatBindingRejectsAreNotCollected() {
        // WHY: binding reports these views with its own errors, so collection must neither fail before it nor
        // recurse into a view that is already being expanded. MUTATION: drop either early return -> db1.t is
        // collected -> red.
        StatementContext statement = createStatementCtx("SELECT 1");
        CascadesContext context = cascadesContextOf(statement);
        ConnectorViewMetadata sparkOnly = connectorView("spark", "SELECT a FROM src_cat.db1.t");
        new CollectRelation(false).parseAndCollectFromConnectorView(connectorViewTable(sparkOnly), context);
        ConnectorViewMetadata cyclic = connectorView("doris", "SELECT a FROM src_cat.db1.t");
        PluginDrivenExternalTable cyclicTable = connectorViewTable(cyclic);
        Assertions.assertTrue(statement.enterExternalView(BindRelation.connectorViewIdentity(cyclicTable, cyclic)));
        new CollectRelation(false).parseAndCollectFromConnectorView(cyclicTable, context);

        Assertions.assertTrue(statement.getTables().isEmpty());
    }

    @Test
    void legacyExternalViewIgnoresTheEnclosingViewNamespace() {
        // WHY: a view of a catalog without dialect mode, read from the body of a dialect-mode view, resolves its
        // names in its own catalog and database, and the enclosing view's resolver is back afterwards.
        // MUTATION: drop the exchange in parseAndAnalyzeExternalView -> the enclosing resolver sees "t" -> red.
        StatementContext statement = createStatementCtx("SELECT 1");
        Function<List<String>, List<String>> enclosing = names -> {
            throw new AssertionError("resolved in the enclosing view's namespace: " + names);
        };
        statement.exchangeExternalViewQualifier(enclosing);
        PluginDrivenExternalTable legacyView = Mockito.mock(PluginDrivenExternalTable.class);

        Plan plan = Deencapsulation.invoke(new BindRelation(), "parseAndAnalyzeExternalView", legacyView,
                "internal", DB1, "SELECT a FROM t", cascadesContextOf(statement));

        Assertions.assertTrue(plan.anyMatch(LogicalOlapScan.class::isInstance));
        Assertions.assertSame(enclosing, statement.exchangeExternalViewQualifier(null));
    }

    @Test
    void collectionExpandsOnlyQueriedViewsReadThroughViewMetadata() {
        // WHY: without SUPPORTS_VIEW_METADATA the collector must work as before and never ask isView(); a view read
        // with time travel or named as an INSERT target is left to binding, which rejects it. MUTATION: drop the
        // usesViewMetadata() check -> isView() asked in off mode -> red; drop the time travel or QUERY check -> the
        // view body is expanded -> red.
        LogicalPlan query = new NereidsParser().parseSingle("SELECT * FROM lake.lake_db.v");
        UnboundRelation relation = query.<UnboundRelation>collectFirst(UnboundRelation.class::isInstance).get();
        PluginDrivenExternalTable dialectView = pluginView(true);
        CollectRelation collector = collectFrom(query, relation, dialectView, StatementContext.TableFrom.QUERY);
        Mockito.verify(collector).parseAndCollectFromConnectorView(Mockito.same(dialectView), Mockito.any());

        PluginDrivenExternalTable offView = pluginView(false);
        collector = collectFrom(query, relation, offView, StatementContext.TableFrom.QUERY);
        Mockito.verify(collector, Mockito.never()).parseAndCollectFromConnectorView(Mockito.any(), Mockito.any());
        Mockito.verify(offView, Mockito.never()).isView();

        LogicalPlan travel = new NereidsParser().parseSingle("SELECT * FROM lake.lake_db.v FOR VERSION AS OF 1");
        UnboundRelation travelRelation = travel.<UnboundRelation>collectFirst(UnboundRelation.class::isInstance).get();
        collector = collectFrom(travel, travelRelation, pluginView(true), StatementContext.TableFrom.QUERY);
        Mockito.verify(collector, Mockito.never()).parseAndCollectFromConnectorView(Mockito.any(), Mockito.any());

        PluginDrivenExternalTable target = pluginView(true);
        collector = collectFrom(query, relation, target, StatementContext.TableFrom.INSERT_TARGET);
        Mockito.verify(collector, Mockito.never()).parseAndCollectFromConnectorView(Mockito.any(), Mockito.any());
        Mockito.verify(target, Mockito.never()).isView();
    }

    private static PluginDrivenExternalTable pluginView(boolean viewMetadata) {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getType()).thenReturn(TableType.PLUGIN_EXTERNAL_TABLE);
        Mockito.when(table.usesViewMetadata()).thenReturn(viewMetadata);
        Mockito.when(table.isView()).thenReturn(true);
        return table;
    }

    private static CollectRelation collectFrom(Plan plan, UnboundRelation relation, PluginDrivenExternalTable table,
            StatementContext.TableFrom tableFrom) {
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        Mockito.when(connectContext.getCurrentUserIdentity()).thenReturn(UserIdentity.ROOT);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        CascadesContext cascadesContext = Mockito.mock(CascadesContext.class);
        Mockito.when(cascadesContext.getConnectContext()).thenReturn(connectContext);
        Mockito.when(cascadesContext.getStatementContext()).thenReturn(statementContext);
        Mockito.when(cascadesContext.getRewritePlan()).thenReturn(plan);
        Mockito.when(cascadesContext.getRecursiveCteContext()).thenReturn(Optional.empty());
        Mockito.when(cascadesContext.getCteContext()).thenReturn(new CTEContext());
        Mockito.when(statementContext.qualifyViewRelation(relation.getNameParts()))
                .thenReturn(relation.getNameParts());
        Mockito.when(statementContext.getAndCacheTable(Mockito.eq(relation.getNameParts()), Mockito.eq(tableFrom),
                Mockito.any())).thenReturn(table);
        Mockito.when(statementContext.getPlannerHooks()).thenReturn(Collections.emptySet());
        CollectRelation collector = Mockito.spy(new CollectRelation(false));
        Mockito.doNothing().when(collector).parseAndCollectFromConnectorView(Mockito.any(), Mockito.any());
        // A query names its relation; an INSERT target reaches the collector without one, as from an INSERT sink.
        Optional<UnboundRelation> unboundRelation = tableFrom == StatementContext.TableFrom.QUERY
                ? Optional.of(relation) : Optional.empty();
        Deencapsulation.invoke(collector, "collectFromUnboundRelation", cascadesContext, relation.getNameParts(),
                tableFrom, unboundRelation);
        return collector;
    }

    private static ConnectorViewMetadata connectorView(String dialect, String sql) {
        return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v", List.of("lake_db"),
                List.of(), List.of(new ConnectorViewMetadata.Representation("sql", dialect, sql)), null, null,
                List.of("lake_db"), null, Map.of("src_cat", "internal"), List.of("spark"), null, false);
    }

    private static PluginDrivenExternalTable connectorViewTable(ConnectorViewMetadata view) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("lake");
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getRemoteDbName()).thenReturn("lake_db");
        Mockito.when(table.getRemoteName()).thenReturn("v");
        Mockito.when(table.getViewMetadata()).thenReturn(view);
        return table;
    }

    private static CascadesContext cascadesContextOf(StatementContext statement) {
        return CascadesContext.initContext(statement, new NereidsParser().parseSingle("SELECT 1"),
                PhysicalProperties.ANY);
    }

    @Test
    void bindInCurrentDb() {
        connectContext.setDatabase(DEFAULT_CLUSTER_PREFIX + DB1);
        Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of("t")),
                connectContext, new BindRelation());

        Assertions.assertInstanceOf(LogicalOlapScan.class, plan);
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "t"),
                ((LogicalOlapScan) plan).qualified());
    }

    @Test
    void bindByDbQualifier() {
        connectContext.setDatabase(DEFAULT_CLUSTER_PREFIX + DB2);
        Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of("db1", "t")),
                connectContext, new BindRelation());

        Assertions.assertInstanceOf(LogicalOlapScan.class, plan);
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "t"),
                ((LogicalOlapScan) plan).qualified());
    }

    @Test
    void rejectIncrementalReadWithoutChangelog() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("SELECT a, b, __DORIS_CHANGELOG_OP__ "
                                + "FROM db1.t@incr(\"incrementType\" = \"DETAIL\")"));

        Assertions.assertEquals("INCR query requires changelog enabled on base table.", exception.getMessage());
    }

    @Test
    void rejectOptionsOnUnsupportedTableType() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("SELECT * FROM db1.t@options('scan.snapshot-id'='1')"));

        // WHY the wording differs from upstream ("only supported for Paimon tables"): post-cutover the gate
        // is a CONNECTOR CAPABILITY (SUPPORTS_SCAN_PARAM_OPTIONS), not a table class, so any connector may
        // declare it and naming paimon would be wrong. The rejection itself is what matters and must stay:
        // @options only reaches a connector through the MVCC pin path, so a table that never enters it would
        // silently drop the clause and answer a historical query with latest data.
        // MUTATION: dropping validateOptionsTarget -> no exception -> red.
        Assertions.assertEquals(
                "OPTIONS scan params are not supported for table t.", exception.getMessage());
    }

    @Test
    void rejectOptionsOnCteReference() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("WITH c AS (SELECT * FROM db1.t) "
                                + "SELECT * FROM c@options('scan.snapshot-id'='1')"));

        Assertions.assertEquals(
                "Table scan parameters are not supported on CTE references.", exception.getMessage());
    }

    @Test
    void bindSchemaTable() {
        boolean originValue = connectContext.getSessionVariable().isFetchAllFeForSystemTable();
        try {
            connectContext.getSessionVariable().setFetchAllFeForSystemTable(true);
            // test table which should fetch all fe
            Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of("information_schema", "sql_block_rule_status")),
                    connectContext, new BindRelation());
            Assertions.assertInstanceOf(LogicalAggregate.class, plan);
            Assertions.assertInstanceOf(LogicalSubQueryAlias.class, plan.child(0));
            Assertions.assertInstanceOf(LogicalSchemaScan.class, plan.child(0).child(0));
            // test table which should not fetch all fe
            plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of("information_schema", "tables")),
                    connectContext, new BindRelation());
            Assertions.assertInstanceOf(LogicalSubQueryAlias.class, plan);
            Assertions.assertInstanceOf(LogicalSchemaScan.class, plan.child(0));
            // test table which should fetch all fe but close session variable
            connectContext.getSessionVariable().setFetchAllFeForSystemTable(false);
            plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(),
                            ImmutableList.of("information_schema", "sql_block_rule_status")),
                    connectContext, new BindRelation());
            Assertions.assertInstanceOf(LogicalSubQueryAlias.class, plan);
            Assertions.assertInstanceOf(LogicalSchemaScan.class, plan.child(0));
        } finally {
            connectContext.getSessionVariable().setFetchAllFeForSystemTable(originValue);
        }
    }

    @Test
    void bindRandomAggTable() {
        connectContext.setDatabase(DEFAULT_CLUSTER_PREFIX + DB1);
        connectContext.getState().setIsQuery(true);
        Plan plan = PlanRewriter.bottomUpRewrite(new UnboundRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of("tagg")),
                connectContext, new BindRelation());

        Assertions.assertInstanceOf(LogicalAggregate.class, plan);
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "tagg"),
                plan.getOutput().get(0).getQualifier());
        Assertions.assertEquals(
                ImmutableList.of("internal", DEFAULT_CLUSTER_PREFIX + DB1, "tagg"),
                plan.getOutput().get(1).getQualifier());
    }

    @Test
    void testBindRandomAggTableExprIdSame() {
        connectContext.getSessionVariable().setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        connectContext.getState().setIsQuery(true);
        PlanChecker.from(connectContext)
                .checkPlannerResult("select * from db1.tagg",
                        planner -> {
                            List<Alias> collectedAlias = new ArrayList<>();
                            planner.getCascadesContext().getRewritePlan().accept(
                                    new DefaultPlanVisitor<Void, List<Alias>>() {
                                        @Override
                                        public Void visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate,
                                                List<Alias> context) {
                                            for (Expression expression : aggregate.getExpressions()) {
                                                collectedAlias.addAll(
                                                        expression.collectToList(Alias.class::isInstance));
                                            }
                                            return super.visitLogicalAggregate(aggregate, context);
                                        }
                                    }, collectedAlias);
                            for (Alias alias : collectedAlias) {
                                for (Expression child : alias.children()) {
                                    Set<ExprId> childExpressionSet =
                                            child.collectToSet(NamedExpression.class::isInstance).stream()
                                                    .map(expr -> ((NamedExpression) expr).getExprId())
                                                    .collect(Collectors.toSet());
                                    Assertions.assertFalse(childExpressionSet.contains(alias.getExprId()));
                                }
                            }
                        });
    }

    @Override
    public RulePromise defaultPromise() {
        return RulePromise.REWRITE;
    }
}
