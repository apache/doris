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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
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
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSchemaScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanRewriter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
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
        Config.enable_feature_changelog = true;
        createTable("CREATE TABLE db1.t_mow_no_history ( \n"
                + " \ta INT,\n"
                + " \tb INT\n"
                + ")ENGINE=OLAP UNIQUE KEY(a)\n"
                + "DISTRIBUTED BY HASH(a) BUCKETS 1\n"
                + "PROPERTIES (\"replication_num\"= \"1\", "
                + "\"enable_unique_key_merge_on_write\"= \"true\", "
                + "\"changelog.enable\"= \"true\", "
                + "\"changelog.need_historical_value\"= \"false\");");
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
                BindRelation.qualifyConnectorView(view, "`lake`.`db`.`v`", "current", List.of("t")));
        Assertions.assertEquals(List.of("current", "other", "t"),
                BindRelation.qualifyConnectorView(view, "`lake`.`db`.`v`", "current", List.of("other", "t")));
        Assertions.assertEquals(List.of("mapped", "parent.child", "t"), BindRelation.qualifyConnectorView(view,
                "`lake`.`db`.`v`", "current", List.of("warehouse", "parent", "child", "t")));
        AnalysisException unmapped = Assertions.assertThrows(AnalysisException.class, () -> BindRelation
                .qualifyConnectorView(view, "`lake`.`db`.`v`", "current", List.of("unmapped", "db", "t")));
        // The error names the view with its catalog and namespace, not only its bare name.
        Assertions.assertTrue(unmapped.getMessage().contains("Missing catalog mapping for unmapped in view `lake`"),
                unmapped.getMessage());
        // A default catalog that names neither this catalog nor its backend needs a mapping even for a bare name.
        ConnectorViewMetadata foreignDefault = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW,
                "v", List.of("db"), List.of(), List.of(), null, "spark_cat", List.of("db"), "current", Map.of(),
                List.of("spark"), null, false);
        Assertions.assertThrows(AnalysisException.class,
                () -> BindRelation.qualifyConnectorView(foreignDefault, "v", "current", List.of("t")));
    }

    @Test
    void catalogMappingAppliesToThisCatalogsOwnName() {
        // WHY (review r4867019452): another engine's catalog can share the name of the Doris catalog that reads the
        // view, so a mapping for that name, or for the backend catalog's, decides what it means, in a qualified name
        // and as the view's default catalog alike; only an unmapped one means this catalog. MUTATION: compare with
        // this catalog before the mapping -> "current" -> red.
        ConnectorViewMetadata mapped = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v",
                List.of("lake_db"), List.of(), List.of(), null, "current", List.of("db"), "backend",
                Map.of("current", "internal", "backend", "other"), List.of("spark"), null, false);
        Assertions.assertEquals(List.of("internal", "db", "t"),
                BindRelation.qualifyConnectorView(mapped, "v", "current", List.of("t")));
        Assertions.assertEquals(List.of("internal", "db2", "t"),
                BindRelation.qualifyConnectorView(mapped, "v", "current", List.of("current", "db2", "t")));
        Assertions.assertEquals(List.of("other", "db2", "t"),
                BindRelation.qualifyConnectorView(mapped, "v", "current", List.of("backend", "db2", "t")));
        ConnectorViewMetadata unmapped = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v",
                List.of("lake_db"), List.of(), List.of(), null, "current", List.of("db"), "backend", Map.of(),
                List.of("spark"), null, false);
        Assertions.assertEquals(List.of("current", "db", "t"),
                BindRelation.qualifyConnectorView(unmapped, "v", "current", List.of("t")));
        Assertions.assertEquals(List.of("current", "db2", "t"),
                BindRelation.qualifyConnectorView(unmapped, "v", "current", List.of("backend", "db2", "t")));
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
        String sql = "SELECT a FROM t";
        LogicalPlan body = new NereidsParser().parseSingle(sql);
        CascadesContext parent = cascadesContextOf(statement);

        try (MockedConstruction<NereidsParser> ignored = Mockito.mockConstruction(NereidsParser.class,
                (parser, context) -> Mockito.when(parser.parseSingle(sql)).thenAnswer(invocation -> {
                    Assertions.assertTrue(statement.isInViewPrivilegeBoundary());
                    return body;
                }))) {
            for (boolean enclosingBoundary : List.of(false, true)) {
                statement.exchangeViewPrivilegeBoundary(enclosingBoundary);
                Plan plan = Deencapsulation.invoke(new BindRelation(), "parseAndAnalyzeExternalView", legacyView,
                        "internal", DB1, new ConnectorViewDefinition(sql, "doris", List.of()), parent);
                Assertions.assertTrue(plan.anyMatch(LogicalOlapScan.class::isInstance));
                Assertions.assertEquals(enclosingBoundary, statement.isInViewPrivilegeBoundary());
            }
        } finally {
            statement.exchangeViewPrivilegeBoundary(false);
        }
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

    @Test
    void collectionExpandsViewsOutsideDialectModeInsideAnExternalView() {
        // WHY (review F-02, shape a): binding expands every view it meets, also a view of a catalog without
        // dialect mode inside a dialect-mode view, so that view's body has to be collected before the locks too;
        // outside an external view the off-mode view stays uncollected and isView() unasked, as before.
        // MUTATION: drop the inExternalViewExpansion() alternative -> not collected -> red.
        LogicalPlan query = new NereidsParser().parseSingle("SELECT * FROM lake.lake_db.v");
        UnboundRelation relation = query.<UnboundRelation>collectFirst(UnboundRelation.class::isInstance).get();
        PluginDrivenExternalTable offView = pluginView(false);
        CollectRelation collector = collectFrom(query, relation, offView, StatementContext.TableFrom.QUERY, true);
        Mockito.verify(collector).parseAndCollectFromConnectorView(Mockito.same(offView), Mockito.any());
        // A table, not a view: nothing to expand.
        PluginDrivenExternalTable offTable = pluginView(false);
        Mockito.when(offTable.isView()).thenReturn(false);
        collector = collectFrom(query, relation, offTable, StatementContext.TableFrom.QUERY, true);
        Mockito.verify(collector, Mockito.never()).parseAndCollectFromConnectorView(Mockito.any(), Mockito.any());
    }

    @Test
    void storedViewDefinitionIsCollectedInTheViewsOwnNamespace() {
        // WHY (review F-02, shape a): a view whose snapshot carries a stored definition (a Hive view in a
        // dialect-mode catalog) is analyzed by binding in its own catalog and database, without the enclosing view's
        // resolver, so its tables, and the dialect views it reads, must be collected that way before the locks.
        // MUTATION: return early for a stored definition -> db1.t missing -> red; keep the session's namespace ->
        // "t" does not resolve -> red.
        ConnectorViewMetadata hiveView = ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.HIVE_VIEW,
                DB1, "hv", new ConnectorViewDefinition("SELECT a FROM t", "hive", List.of()));
        PluginDrivenExternalTable table = connectorViewTable(hiveView);
        PluginDrivenExternalCatalog internalCatalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(internalCatalog.getName()).thenReturn("internal");
        Mockito.when(table.getCatalog()).thenReturn(internalCatalog);
        PluginDrivenExternalDatabase database = Mockito.mock(PluginDrivenExternalDatabase.class);
        Mockito.when(database.getFullName()).thenReturn(DB1);
        Mockito.when(table.getDatabase()).thenReturn(database);
        StatementContext statement = createStatementCtx("SELECT 1");
        Function<List<String>, List<String>> enclosing = names -> {
            throw new AssertionError("resolved in the enclosing view's namespace: " + names);
        };
        statement.exchangeExternalViewQualifier(enclosing);
        String catalogBefore = connectContext.getDefaultCatalog();
        String databaseBefore = connectContext.getDatabase();

        new CollectRelation(false).parseAndCollectFromConnectorView(table, cascadesContextOf(statement));

        Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", DB1, "t")));
        Assertions.assertSame(enclosing, statement.exchangeExternalViewQualifier(null));
        Assertions.assertEquals(catalogBefore, connectContext.getDefaultCatalog());
        Assertions.assertEquals(databaseBefore, connectContext.getDatabase());
    }

    @Test
    void connectorViewSqlIsCollectedWhereverItIsNestedAndHoweverTheReaderSetsSqlMode() {
        // WHY (review F-02, shape d; F-14): the collection must read the text binding reads. A view's Doris SQL is
        // parsed under the default SQL mode in both phases, so a reader or an enclosing Doris view with
        // NO_BACKSLASH_ESCAPES does not turn 'it\'s' into a different text; CTEs and expression subqueries in it
        // are collected like plan children. MUTATION: parse with the session's mode -> parse error -> red; skip
        // CTE or subquery plans -> db1.tagg missing -> red.
        long sqlMode = connectContext.getSessionVariable().getSqlMode();
        connectContext.getSessionVariable().setSqlMode(sqlMode | SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
        try {
            ConnectorViewMetadata view = connectorView("doris", "WITH s AS (SELECT a FROM src_cat.db1.t "
                    + "WHERE b <> 'it\\'s') SELECT a FROM s WHERE a IN (SELECT a FROM src_cat.db1.tagg)");
            StatementContext statement = createStatementCtx("SELECT 1");

            new CollectRelation(false).parseAndCollectFromConnectorView(connectorViewTable(view),
                    cascadesContextOf(statement));

            Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", DB1, "t")));
            Assertions.assertTrue(statement.getTables().containsKey(List.of("internal", DB1, "tagg")));
            LogicalPlan parsed = BindRelation.parseConnectorViewSql("SELECT 'it\\'s' AS v");
            Assertions.assertTrue(parsed.anyMatch(node -> ((Plan) node).getExpressions().stream().anyMatch(
                    expression -> expression.anyMatch(e -> e instanceof Literal
                            && "it's".equals(((Literal) e).getStringValue())))), parsed.treeString());
        } finally {
            connectContext.getSessionVariable().setSqlMode(sqlMode);
        }
    }

    @Test
    void connectorViewBodiesThatWriteFilesAreNotQueries() {
        // WHY (review F-06): CREATE VIEW refuses SELECT ... INTO OUTFILE; a view body of that shape is not a query
        // either, so binding reports it like a command and the collection skips it. MUTATION: drop the
        // LogicalFileSink check -> collected, and binding fails later without a message -> red.
        String outfile = "SELECT a FROM src_cat.db1.t INTO OUTFILE 'file:///tmp/view_p0_' FORMAT AS CSV";
        Assertions.assertFalse(BindRelation.isQuery(new NereidsParser().parseSingle(outfile)));
        Assertions.assertFalse(BindRelation.isQuery(new NereidsParser().parseSingle("DROP TABLE db1.t")));
        Assertions.assertTrue(BindRelation.isQuery(new NereidsParser().parseSingle("SELECT a FROM db1.t")));
        ConnectorViewMetadata view = connectorView("doris", outfile);
        PluginDrivenExternalTable table = connectorViewTable(view);
        Mockito.when(table.getNameWithFullQualifiers()).thenReturn("lake.lake_db.v");
        StatementContext statement = createStatementCtx("SELECT 1");

        new CollectRelation(false).parseAndCollectFromConnectorView(table, cascadesContextOf(statement));
        Assertions.assertTrue(statement.getTables().isEmpty());

        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> Deencapsulation.invoke(
                new BindRelation(), "parseAndAnalyzeView", table, outfile, cascadesContextOf(statement), true));
        Assertions.assertTrue(error.getMessage().contains("View lake.lake_db.v must contain a query"),
                error.getMessage());
    }

    @Test
    void tablesFirstResolvedInsideAnExternalViewAfterTheLocksAreRefused() {
        // WHY (review F-02, backstop): lock() read-locks only what was collected before it. A table that binding
        // resolves afterwards while it expands an external view holds no lock, so it is refused rather than planned
        // unlocked; outside external views, and before or after the locks, resolution is unchanged.
        // MUTATION: drop the check -> db1.t is returned -> red; drop the expansion scope or the lock condition ->
        // the outside or before-lock resolution fails -> red.
        StatementContext statement = createStatementCtx("SELECT 1");
        statement.getAndCacheTable(List.of("internal", DB1, "tagg"), StatementContext.TableFrom.QUERY,
                Optional.empty());
        Assertions.assertTrue(statement.enterExternalView("collected-view"));
        statement.getAndCacheTable(List.of("internal", DB1, "t"), StatementContext.TableFrom.QUERY,
                Optional.empty());
        statement.leaveExternalView("collected-view");
        StatementContext locked = createStatementCtx("SELECT 1");
        locked.getAndCacheTable(List.of("internal", DB1, "tagg"), StatementContext.TableFrom.QUERY,
                Optional.empty());
        locked.lock();
        try {
            Assertions.assertTrue(locked.enterExternalView("uncollected-view"));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> locked.getAndCacheTable(List.of("internal", DB1, "t"), StatementContext.TableFrom.QUERY,
                            Optional.empty()));
            Assertions.assertTrue(error.getMessage().contains("Cannot read table internal.db1.t from an external "
                    + "view"), error.getMessage());
            // Collected before the locks: served from the statement.
            Assertions.assertNotNull(locked.getAndCacheTable(List.of("internal", DB1, "tagg"),
                    StatementContext.TableFrom.QUERY, Optional.empty()));
            locked.leaveExternalView("uncollected-view");
            // Outside an external view later resolutions keep their behavior.
            Assertions.assertNotNull(locked.getAndCacheTable(List.of("internal", DB1, "t"),
                    StatementContext.TableFrom.QUERY, Optional.empty()));
            // Review r4816841092: that resolution took no lock either, so an external view that reads the table
            // afterwards is refused although the statement now has it cached; the order of the reads decides nothing.
            // MUTATION: check only when the table is not cached -> served from the cache -> red.
            Assertions.assertTrue(locked.enterExternalView("uncollected-view"));
            AnalysisException cached = Assertions.assertThrows(AnalysisException.class,
                    () -> locked.getAndCacheTable(List.of("internal", DB1, "t"), StatementContext.TableFrom.QUERY,
                            Optional.empty()));
            Assertions.assertTrue(cached.getMessage().contains("Cannot read table internal.db1.t from an external "
                    + "view"), cached.getMessage());
            locked.leaveExternalView("uncollected-view");
        } finally {
            locked.releasePlannerResources();
        }
    }

    @Test
    void tablesTheLocksCoverAreReadInsideAnExternalView() {
        // WHY (review r4816841092): the check asks whether lock() read-locked the table, not whether a query
        // relation of the same name was collected. A table an MTMV candidate brought into the locks is read-locked,
        // so an external view may read it. MUTATION: check the collected query relations instead -> refused -> red.
        StatementContext statement = createStatementCtx("SELECT 1");
        statement.getAndCacheTable(List.of("internal", DB1, "t"), StatementContext.TableFrom.MTMV, Optional.empty());
        statement.lock();
        try {
            Assertions.assertTrue(statement.enterExternalView("view"));
            Assertions.assertNotNull(statement.getAndCacheTable(List.of("internal", DB1, "t"),
                    StatementContext.TableFrom.QUERY, Optional.empty()));
            statement.leaveExternalView("view");
        } finally {
            statement.releasePlannerResources();
        }
    }

    @Test
    void oneVersionedViewReadThroughTwoCatalogsIsTwoExpansions() {
        // WHY (review r4816841513): a view's body means what the reading catalog maps its names to, so the same
        // Iceberg view (one UUID) read through two catalogs is two expansions, and only a repeat within one catalog
        // is a cycle. MUTATION: key a versioned view by its UUID alone -> the second catalog's entry is refused ->
        // red.
        ConnectorViewMetadata view = new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, "v",
                List.of("lake_db"), List.of(), List.of(new ConnectorViewMetadata.Representation("sql", "doris",
                        "SELECT 1")), new ConnectorViewMetadata.Version("uuid-1", 2, 0, "file:///v.metadata.json",
                        Map.of()), null, List.of("lake_db"), null, Map.of(), List.of("spark"), null, false);
        String inA = BindRelation.connectorViewIdentity(connectorViewTable(view, 1L), view);
        String inB = BindRelation.connectorViewIdentity(connectorViewTable(view, 2L), view);
        Assertions.assertEquals(inA, BindRelation.connectorViewIdentity(connectorViewTable(view, 1L), view));
        StatementContext statement = createStatementCtx("SELECT 1");
        Assertions.assertTrue(statement.enterExternalView(inA));
        Assertions.assertTrue(statement.enterExternalView(inB), "the same view through another catalog");
        Assertions.assertFalse(statement.enterExternalView(inA), "the same view through the same catalog");
    }

    @Test
    void cyclesThroughViewsOutsideDialectModeInsideAnExternalViewAreReported() {
        // WHY (review r4817368589, promised in its reply): binding joins a view of a catalog without dialect mode
        // that it meets inside an external view expansion to the expansion path, as the table collection does, so
        // the cycle vb -> vc -> vb under a dialect-mode view fails with the cycle error instead of recursing until
        // the stack overflows; read on its own, it loads its stored definition once.
        // MUTATION: skip registration -> StackOverflowError; never leave the path -> the leaf is still on it.
        PluginDrivenExternalTable vb = storedDefinitionView("vb", "SELECT * FROM internal.db1.vc");
        PluginDrivenExternalTable vc = storedDefinitionView("vc", "SELECT * FROM internal.db1.vb");
        StatementContext statement = createStatementCtx("SELECT 1");
        statement.getTables().put(List.of("internal", DB1, "vb"), vb);
        statement.getTables().put(List.of("internal", DB1, "vc"), vc);
        Assertions.assertTrue(statement.enterExternalView("the dialect-mode view that reads vb"));
        AnalysisException cycle = Assertions.assertThrows(AnalysisException.class, () -> bindView(vb, statement));
        Assertions.assertTrue(cycle.getMessage().contains("Circular external view reference: `internal`.`db1`.`vb`"),
                cycle.getMessage());

        PluginDrivenExternalTable leaf = storedDefinitionView("vleaf", "SELECT a FROM internal.db1.t");
        Plan alone = bindView(leaf, createStatementCtx("SELECT 1"));
        Assertions.assertTrue(alone.anyMatch(LogicalOlapScan.class::isInstance));
        Mockito.verify(leaf).getViewMetadata(true);

        StatementContext inside = createStatementCtx("SELECT 1");
        Assertions.assertTrue(inside.enterExternalView("the dialect-mode view that reads vleaf"));
        Assertions.assertTrue(bindView(leaf, inside).anyMatch(LogicalOlapScan.class::isInstance));
        Assertions.assertTrue(inside.enterExternalView(BindRelation.qualifiedConnectorViewName(leaf)),
                "the view leaves the expansion path after its body");
    }

    @Test
    void bindingFollowsTheViewDecisionsOfTheCollection() {
        // WHY (review F-02, shapes b and c): an ALTER CATALOG or a REFRESH between the collection and binding must
        // not make binding expand a view body the collection did not read, so both phases take the first answer.
        // MUTATION: ask the catalog again -> true -> red; ask isView() again -> false -> red.
        StatementContext statement = createStatementCtx("SELECT 1");
        Assertions.assertFalse(statement.viewMetadataMode(7L, () -> false));
        Assertions.assertFalse(statement.viewMetadataMode(7L, () -> true), "ALTER CATALOG in between");
        Assertions.assertTrue(statement.viewMetadataMode(8L, () -> true), "per catalog");
        PluginDrivenExternalTable view = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(view.isView()).thenReturn(true);
        Assertions.assertTrue(statement.recordConnectorView(view));
        Mockito.when(view.isView()).thenReturn(false);
        Assertions.assertTrue(statement.isConnectorView(view), "REFRESH in between");
        PluginDrivenExternalTable unrecorded = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(unrecorded.isView()).thenReturn(true);
        Assertions.assertTrue(statement.isConnectorView(unrecorded), "no record: the table answers, as before");
        // A new planning attempt asks again.
        statement.resetConnectorStatementScope();
        Assertions.assertTrue(statement.viewMetadataMode(7L, () -> true));
        Assertions.assertFalse(statement.isConnectorView(view));
    }

    @Test
    void unqualifiedFunctionsInAViewReadThroughViewMetadataResolveGlobally() throws Exception {
        // WHY (review F-07): a view read through view metadata resolves its names in its saved namespace, so an
        // unqualified function must not resolve in the reader's current database, which would make one view run
        // different functions for different readers; a qualified one still names its database.
        // MUTATION: keep the reader's database in scope -> db1's function found -> red.
        createFunction("CREATE ALIAS FUNCTION db1.view_scope_fn(INT) WITH PARAMETER(x) AS abs(x)");
        connectContext.setDatabase(DB1);
        StatementContext statement = createStatementCtx("SELECT 1");
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        Assertions.assertFalse(registry.findUdfBuilder(null, "view_scope_fn").isEmpty(), "the reader's database");
        statement.exchangeExternalViewQualifier(names -> names);
        try {
            Assertions.assertTrue(registry.findUdfBuilder(null, "view_scope_fn").isEmpty());
            Assertions.assertFalse(registry.findUdfBuilder(DB1, "view_scope_fn").isEmpty());
        } finally {
            statement.exchangeExternalViewQualifier(null);
        }
    }

    @Test
    void declaredColumnsAcceptWideningResultsAndCastToThem() {
        // WHY (review F-01, F-11): Doris derives other types than a view declares for ordinary bodies, such as a
        // string literal (VARCHAR(3)) for STRING or an integer literal (TINYINT) for INT; those widen and are cast to
        // the declared type. Narrowing or a change of family still fails, naming both types in Doris notation.
        // MUTATION: compare types exactly -> the widening body fails -> red; skip the cast -> VARCHAR(3) output ->
        // red.
        Plan body = new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of(
                new Alias(new VarcharLiteral("web"), "channel"), new Alias(new TinyIntLiteral((byte) 42), "answer")));
        List<Column> declared = List.of(new Column("channel", Type.STRING), new Column("answer", Type.INT));

        Plan projected = BindRelation.projectDeclaredColumns("`lake`.`db`.`v`", declared, body);
        Assertions.assertEquals(List.of("channel", "answer"), projected.getOutput().stream()
                .map(Slot::getName).collect(Collectors.toList()));
        Assertions.assertEquals(List.of(StringType.INSTANCE, IntegerType.INSTANCE), projected.getOutput().stream()
                .map(Slot::getDataType).collect(Collectors.toList()));

        AnalysisException narrowing = Assertions.assertThrows(AnalysisException.class,
                () -> BindRelation.projectDeclaredColumns("`lake`.`db`.`v`",
                        List.of(new Column("channel", Type.STRING), new Column("answer", Type.TINYINT)),
                        new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(), ImmutableList.of(
                                new Alias(new VarcharLiteral("web"), "channel"),
                                new Alias(new IntegerLiteral(42), "answer")))));
        Assertions.assertEquals("View `lake`.`db`.`v`: column answer returns INT, which does not widen to its "
                + "declared type TINYINT", narrowing.getMessage());
        AnalysisException count = Assertions.assertThrows(AnalysisException.class,
                () -> BindRelation.projectDeclaredColumns("`lake`.`db`.`v`", declared.subList(0, 1), body));
        Assertions.assertEquals("View `lake`.`db`.`v` returns 2 columns, but declares 1", count.getMessage());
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
        return collectFrom(plan, relation, table, tableFrom, false);
    }

    private static CollectRelation collectFrom(Plan plan, UnboundRelation relation, PluginDrivenExternalTable table,
            StatementContext.TableFrom tableFrom, boolean insideExternalView) {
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
        Mockito.when(statementContext.recordConnectorView(Mockito.any())).thenAnswer(
                invocation -> invocation.<PluginDrivenExternalTable>getArgument(0).isView());
        Mockito.when(statementContext.inExternalViewExpansion()).thenReturn(insideExternalView);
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
        return connectorViewTable(view, 0L);
    }

    private static PluginDrivenExternalTable connectorViewTable(ConnectorViewMetadata view, long catalogId) {
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("lake");
        Mockito.when(catalog.getId()).thenReturn(catalogId);
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getRemoteDbName()).thenReturn("lake_db");
        Mockito.when(table.getRemoteName()).thenReturn("v");
        Mockito.when(table.getViewMetadata()).thenReturn(view);
        return table;
    }

    /** A view of a catalog without view metadata, whose stored definition binds in the internal catalog's db1. */
    private static PluginDrivenExternalTable storedDefinitionView(String name, String sql) {
        PluginDrivenExternalTable table = pluginView(false);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.when(table.getCatalog()).thenReturn(catalog);
        PluginDrivenExternalDatabase database = Mockito.mock(PluginDrivenExternalDatabase.class);
        Mockito.when(database.getFullName()).thenReturn(DB1);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(table.getRemoteDbName()).thenReturn(DB1);
        Mockito.when(table.getRemoteName()).thenReturn(name);
        Mockito.when(table.getName()).thenReturn(name);
        Mockito.when(table.getViewMetadata(true)).thenReturn(ConnectorViewMetadata.unversioned(
                ConnectorViewMetadata.Kind.LEGACY, DB1, name, new ConnectorViewDefinition(sql, "doris", List.of())));
        return table;
    }

    /** Binds {@code SELECT * FROM internal.db1.<view>} the way BindRelation binds a relation it resolved to it. */
    private static Plan bindView(PluginDrivenExternalTable view, StatementContext statement) {
        LogicalPlan query = new NereidsParser().parseSingle("SELECT * FROM internal.db1." + view.getName());
        UnboundRelation relation = query.<UnboundRelation>collectFirst(UnboundRelation.class::isInstance).get();
        return Deencapsulation.invoke(new BindRelation(), "getLogicalPlan", view, relation,
                List.of("internal", DB1, view.getName()), cascadesContextOf(statement));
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
    void rejectDetailIncrementalReadWithoutHistoricalValue() {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> PlanChecker.from(connectContext)
                        .analyze("SELECT a, b, __DORIS_CHANGELOG_OP__ "
                                + "FROM db1.t_mow_no_history@incr(\"incrementType\" = \"DETAIL\")"));

        Assertions.assertTrue(exception.getMessage().contains(
                "DETAIL INCR query requires base table to enable changelog.need_historical_value=true"));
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
