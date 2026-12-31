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

package org.apache.doris.qe;

import org.apache.doris.analysis.AccessTestUtil;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.ConnectorSessionBuilder;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.systable.NativeSysTable;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.commands.DescribeCommand;
import org.apache.doris.nereids.trees.plans.commands.HelpCommand;
import org.apache.doris.nereids.trees.plans.commands.ShowDatabasesCommand;
import org.apache.doris.nereids.trees.plans.commands.ShowStorageEnginesCommand;
import org.apache.doris.nereids.trees.plans.commands.ShowTableCommand;
import org.apache.doris.nereids.trees.plans.commands.ShowViewCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.help.HelpModule;
import org.apache.doris.qe.protocol.ClientRequest;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.net.URL;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public class ShowExecutorTest {
    private static final String internalCtl = InternalCatalog.INTERNAL_CATALOG_NAME;
    private ConnectContext ctx;
    private Env env;
    private InternalCatalog catalog;
    private MockedStatic<Env> mockedEnvStatic;
    private MockedStatic<ConnectContext> mockedConnectContextStatic;

    @BeforeEach
    public void setUp() throws Exception {
        ctx = new ConnectContext();
        ctx.setCommand(ClientRequest.IDLE);

        Column column1 = new Column("col1", PrimitiveType.BIGINT);
        Column column2 = new Column("col2", PrimitiveType.DOUBLE);
        column1.setIsKey(true);
        column2.setIsKey(true);
        // mock index 1
        MaterializedIndex index1 = new MaterializedIndex();

        // mock partition
        Partition partition = Mockito.spy(Deencapsulation.newInstance(Partition.class));
        Mockito.doReturn(index1).when(partition).getBaseIndex();

        // mock table
        OlapTable table = Mockito.spy(new OlapTable());
        Mockito.doReturn("testTbl").when(table).getName();
        Mockito.doReturn(TableType.OLAP).when(table).getType();
        Mockito.doReturn(Lists.newArrayList(column1, column2)).when(table).getBaseSchema();
        Mockito.doReturn(KeysType.AGG_KEYS).when(table).getKeysType();
        Mockito.doReturn(new SinglePartitionInfo()).when(table).getPartitionInfo();
        Mockito.doReturn(new RandomDistributionInfo(10)).when(table).getDefaultDistributionInfo();
        Mockito.doReturn(0L).when(table).getIndexIdByName(Mockito.anyString());
        Mockito.doReturn(TStorageType.COLUMN).when(table).getStorageTypeByIndexId(0L);
        Mockito.doReturn(partition).when(table).getPartition(Mockito.anyLong());
        Mockito.doReturn(null).when(table).getCopiedBfColumns();

        // mock database
        Database db = Mockito.spy(new Database());
        Mockito.doNothing().when(db).readLock();
        Mockito.doNothing().when(db).readUnlock();
        Mockito.doReturn(table).when(db).getTableNullable(Mockito.anyString());

        // mock auth
        AccessControllerManager accessManager = AccessTestUtil.fetchAdminAccess();

        // mock catalog
        catalog = Mockito.spy(Deencapsulation.newInstance(InternalCatalog.class));
        Mockito.doReturn(db).when(catalog).getDbNullable("testDb");
        Mockito.doReturn(null).when(catalog).getDbNullable("emptyDb");

        CatalogMgr dsMgr = Mockito.spy(new CatalogMgr());
        Mockito.doReturn(catalog).when(dsMgr).getCatalog(Mockito.anyString());
        Mockito.doReturn(catalog).when(dsMgr).getCatalogOrException(Mockito.anyString(), Mockito.any());
        Mockito.doReturn(catalog).when(dsMgr).getCatalogOrAnalysisException(Mockito.anyString());

        // mock catalog.
        env = Mockito.spy(Deencapsulation.newInstance(Env.class));
        Mockito.doReturn(catalog).when(env).getInternalCatalog();
        Mockito.doReturn(catalog).when(env).getCurrentCatalog();
        Mockito.doReturn(accessManager).when(env).getAccessManager();
        Mockito.doReturn(dsMgr).when(env).getCatalogMgr();

        mockedEnvStatic = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnvStatic.when(() -> Env.getDdlStmt(
                Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyBoolean(), Mockito.anyLong()
        )).thenAnswer(inv -> null);

        // mock scheduler
        ConnectScheduler scheduler = Mockito.spy(new ConnectScheduler(10));
        Mockito.doReturn(Lists.newArrayList(ctx.toThreadInfo(false))).when(scheduler)
                .listConnection(Mockito.eq("testUser"), Mockito.anyBoolean());

        ctx.changeDefaultCatalog(InternalCatalog.INTERNAL_CATALOG_NAME);
        ctx.setConnectScheduler(scheduler);
        ctx.setEnv(AccessTestUtil.fetchAdminCatalog());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);

        mockedConnectContextStatic = Mockito.mockStatic(ConnectContext.class, Mockito.CALLS_REAL_METHODS);
        mockedConnectContextStatic.when(ConnectContext::get).thenReturn(ctx);
    }

    @AfterEach
    public void tearDown() {
        if (mockedEnvStatic != null) {
            mockedEnvStatic.close();
        }
        if (mockedConnectContextStatic != null) {
            mockedConnectContextStatic.close();
        }
    }

    @Test
    public void testShowDb() throws AnalysisException {
        ShowDatabasesCommand command = new ShowDatabasesCommand(null, null, null);
        ShowResultSet resultSet = null;
        try {
            resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("testDb", resultSet.getString(0));
    }

    @Test
    public void testShowDbPattern() throws AnalysisException {
        ShowDatabasesCommand command = new ShowDatabasesCommand(null, "empty%", null);
        ShowResultSet resultSet = null;
        try {
            resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        Assertions.assertFalse(resultSet.next());
    }

    @Test
    public void testShowDbFromCatalog() throws AnalysisException {
        ShowDatabasesCommand command = new ShowDatabasesCommand(InternalCatalog.INTERNAL_CATALOG_NAME, null, null);
        ShowResultSet resultSet = null;
        try {
            resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("testDb", resultSet.getString(0));
    }

    @Test
    public void testShowDbPriv() throws Exception {
        ctx.setEnv(AccessTestUtil.fetchBlockCatalog());
        ShowDatabasesCommand command = new ShowDatabasesCommand(null, null, null);
        command.doRun(ctx, new StmtExecutor(ctx, ""));
    }

    @Test
    public void testShowTable() throws Exception {
        ShowTableCommand command = new ShowTableCommand("testDb",
                null, false, PlanType.SHOW_TABLES);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("testTbl", resultSet.getString(0));
        Assertions.assertFalse(resultSet.next());
    }

    @Test
    public void testShowViews() throws Exception {
        ShowTableCommand command = new ShowTableCommand("testDb",
                null, false, PlanType.SHOW_VIEWS);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertFalse(resultSet.next());
    }

    @Test
    public void testShowStream() throws Exception {
        ShowTableCommand command = new ShowTableCommand("testDb",
                null, false, PlanType.SHOW_STREAMS);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertFalse(resultSet.next());
    }

    @Test
    public void testShowTableFromCatalog() throws Exception {
        ShowTableCommand command = new ShowTableCommand("testDb",
                "internal", false, PlanType.SHOW_TABLES);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("testTbl", resultSet.getString(0));
        Assertions.assertFalse(resultSet.next());
    }

    @Test
    public void testShowTableFromUnknownDatabase() throws Exception {
        ShowTableCommand command = new ShowTableCommand("emptyDb",
                null, false, PlanType.SHOW_TABLES);

        Exception e = Assertions.assertThrows(Exception.class, () -> {
            command.doRun(ctx, new StmtExecutor(ctx, ""));
        });
        Assertions.assertTrue(e.getMessage().contains("Unknown database 'emptyDb'"),
                "unexpected message: " + e.getMessage());
    }

    @Test
    public void testShowTablePattern() throws Exception {
        ShowTableCommand command = new ShowTableCommand("testDb",
                null, false, "empty%", null, PlanType.SHOW_TABLES);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertFalse(resultSet.next());
    }

    @Disabled
    @Test
    public void testDescribe() {
        SystemInfoService clusterInfo = AccessTestUtil.fetchSystemInfoService();
        Env env = AccessTestUtil.fetchAdminCatalog();

        mockedEnvStatic.when(Env::getCurrentEnv).thenReturn(env);
        mockedEnvStatic.when(Env::getCurrentSystemInfo).thenReturn(clusterInfo);

        TableNameInfo tableNameInfo = new TableNameInfo(internalCtl, "testDb", "testTbl");
        DescribeCommand command = new DescribeCommand(tableNameInfo, false, null);
        ShowResultSet resultSet = null;
        try {
            resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));
            Assertions.assertFalse(resultSet.next());
        } catch (Exception e) {
            e.printStackTrace();
            Assertions.fail();
        }
    }

    /**
     * DESC of a native (data-shaped) system table lists its BASE schema, the way DESC of the table it is
     * derived from does. Such a sys table may forward invisible columns of that table -- fluss's
     * {@code tbl$lake} carries paimon's {@code __paimon_file_path} / {@code __paimon_row_index} -- and those
     * must stay hidden unless show_hidden_columns is set, exactly as on the table itself. MUTATION: listing
     * {@code getFullSchema()} instead makes the invisible column appear -> red.
     */
    @Test
    public void testDescribeNativeSysTableListsBaseSchemaOnly() throws Exception {
        Column visible = new Column("id", PrimitiveType.INT);
        Column invisible = new Column("__paimon_file_path", PrimitiveType.STRING);
        invisible.setIsVisible(false);
        ExternalTable sysTable = Mockito.mock(ExternalTable.class);
        Mockito.doReturn(Lists.newArrayList(visible, invisible)).when(sysTable).getFullSchema();
        Mockito.doReturn(Lists.newArrayList(visible)).when(sysTable).getBaseSchema();
        NativeSysTable lake = new NativeSysTable("lake") {
            @Override
            public ExternalTable createSysExternalTable(ExternalTable sourceTable) {
                return sysTable;
            }
        };
        ExternalTable baseTable = Mockito.mock(ExternalTable.class);
        Mockito.doReturn(Optional.of(lake)).when(baseTable).findSysTable("testTbl$lake");
        ExternalDatabase<?> extDb = Mockito.mock(ExternalDatabase.class);
        Mockito.doReturn(null).when(extDb).getTableNullable("testTbl$lake");
        Mockito.doReturn(baseTable).when(extDb).getTableOrDdlException("testTbl");
        ExternalCatalog extCatalog = Mockito.mock(ExternalCatalog.class);
        Mockito.doReturn(extDb).when(extCatalog).getDbOrAnalysisException("testDb");
        CatalogMgr catalogMgr = env.getCatalogMgr();
        Mockito.doReturn(extCatalog).when(catalogMgr).getCatalogOrAnalysisException("extCtl");

        DescribeCommand command = new DescribeCommand(new TableNameInfo("extCtl", "testDb", "testTbl$lake"),
                false, null);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("id", resultSet.getString(0));
        Assertions.assertFalse(resultSet.next(), "the invisible column leaked into DESC");
    }

    @Test
    public void testShowTableVerbose() throws Exception {
        ShowTableCommand command = new ShowTableCommand("testDb",
                null, true, PlanType.SHOW_TABLES);
        ShowResultSet resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("testTbl", resultSet.getString(0));
        Assertions.assertEquals("BASE TABLE", resultSet.getString(1));
        Assertions.assertFalse(resultSet.next());
    }

    @Test
    public void testShowView() throws UserException {
        ctx.setEnv(env);
        ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("testUser", "%"));
        TableNameInfo tableNameInfo = new TableNameInfo(internalCtl, "testDb", "testTbl");
        ShowViewCommand command = new ShowViewCommand("testDb", tableNameInfo);
        ShowResultSet resultSet = null;
        try {
            resultSet = command.doRun(ctx, new StmtExecutor(ctx, ""));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        Assertions.assertFalse(resultSet.next());
    }

    @ParameterizedTest
    @CsvSource({
            "false, false, false", "false, true, false", "false, false, true",
            "true, false, false", "true, true, false"
    })
    void testShowViewScopesStoredViewAnalysis(boolean borrowOuterScope, boolean failAnalysis, boolean failCleanup)
            throws Exception {
        ctx.setEnv(env);
        StmtExecutor executor = new StmtExecutor(ctx, "");
        ctx.setExecutor(executor);
        StatementContext previous = borrowOuterScope ? new StatementContext(100) : null;
        ctx.setStatementContext(previous);
        ConnectorStatementScope outerScope = previous == null ? null : previous.getOrCreateConnectorStatementScope();
        Object outerPlanningValue = new Object();
        if (outerScope != null) {
            outerScope.computeIfAbsentForPlanning("outer-planning", () -> outerPlanningValue);
        }
        String viewSql = "SELECT 1 AS literal_col";
        View view = Mockito.mock(View.class);
        Mockito.when(view.getInlineViewDef()).thenReturn(viewSql);
        View secondView = Mockito.mock(View.class);
        Mockito.when(secondView.getInlineViewDef()).thenReturn(viewSql);
        Database database = catalog.getDbNullable("testDb");
        Mockito.doReturn(Lists.newArrayList(view, secondView)).when(database).getViewsOnIdOrder();
        CascadesContext cascades = Mockito.mock(CascadesContext.class);
        Mockito.doReturn(new NereidsParser().parseSingle(viewSql)).when(cascades).getRewritePlan();
        IllegalStateException failure = new IllegalStateException("Test analysis failure");
        AssertionError cleanupFailure = new AssertionError("Test cleanup failure");
        AutoCloseable connectorResource = Mockito.mock(AutoCloseable.class);
        List<StatementContext> viewStatements = Lists.newArrayList();
        List<ConnectorStatementScope> viewScopes = Lists.newArrayList();
        AtomicInteger loads = new AtomicInteger();
        if (failCleanup) {
            Mockito.doThrow(cleanupFailure).when(connectorResource).close();
        }

        try (MockedConstruction<NereidsPlanner> ignored = Mockito.mockConstruction(NereidsPlanner.class,
                (planner, construction) -> {
                    StatementContext statement = (StatementContext) construction.arguments().get(0);
                    Mockito.when(planner.getCascadesContext()).thenReturn(cascades);
                    Mockito.when(planner.planWithLock(Mockito.any(), Mockito.any(), Mockito.any()))
                            .thenAnswer(invocation -> {
                                Assertions.assertSame(statement, ConnectContext.get().getStatementContext());
                                Assertions.assertTrue(statement.isInViewPrivilegeBoundary());
                                LogicalPlan parsed = invocation.getArgument(0);
                                UnboundOneRowRelation literal = parsed.<UnboundOneRowRelation>collectFirst(
                                        UnboundOneRowRelation.class::isInstance).orElseThrow();
                                Assertions.assertTrue(literal.getProjects().get(0).getExprId().asInt()
                                        < statement.getNextExprId().asInt());
                                ConnectorStatementScope scope = ConnectorSessionBuilder.from(ctx)
                                        .withCatalogId(1).build().getStatementScope();
                                viewStatements.add(statement);
                                viewScopes.add(scope);
                                Assertions.assertSame(connectorResource, scope.computeIfAbsent("view-resource", () -> {
                                    loads.incrementAndGet();
                                    return connectorResource;
                                }));
                                Mockito.verify(connectorResource, Mockito.never()).close();
                                try {
                                    if (failAnalysis && viewStatements.size() == 2) {
                                        throw failure;
                                    }
                                    return invocation.getArgument(0);
                                } finally {
                                    statement.releasePlannerResources();
                                }
                            });
                })) {
            ShowViewCommand command = new ShowViewCommand("testDb", new TableNameInfo(internalCtl, "testDb", "testTbl"));
            if (failAnalysis) {
                Assertions.assertSame(failure,
                        Assertions.assertThrows(IllegalStateException.class, () -> command.doRun(ctx, null)));
            } else if (failCleanup) {
                Assertions.assertSame(cleanupFailure,
                        Assertions.assertThrows(AssertionError.class, () -> command.doRun(ctx, null)));
            } else {
                Assertions.assertFalse(command.doRun(ctx, null).next());
            }
            Assertions.assertSame(previous, ctx.getStatementContext());
            Assertions.assertEquals(2, viewStatements.size());
            Assertions.assertNotSame(viewStatements.get(0), viewStatements.get(1));
            Assertions.assertSame(viewScopes.get(0), viewScopes.get(1));
            Assertions.assertEquals(1, loads.get());
            List<Runnable> callbacks = Deencapsulation.getField(executor, "queryCancelCallbacks");
            Assertions.assertEquals(1, callbacks.size());
            if (outerScope == null) {
                Assertions.assertSame(ConnectorStatementScope.NONE,
                        viewStatements.get(0).getConnectorStatementScopeForNewSession());
            } else {
                Assertions.assertSame(outerScope, viewScopes.get(0));
                Assertions.assertSame(outerScope, previous.getConnectorStatementScopeForNewSession());
                Assertions.assertSame(outerPlanningValue, outerScope.getIfPresent("outer-planning"));
                Mockito.verify(connectorResource, Mockito.never()).close();
                previous.closeConnectorStatementScope();
            }
            Mockito.verify(connectorResource).close();
        }
    }

    @Test
    public void testShowEngine() throws Exception {
        ShowStorageEnginesCommand command = new ShowStorageEnginesCommand();
        ShowResultSet resultSet = command.doRun(ctx, null);

        Assertions.assertTrue(resultSet.next());
        Assertions.assertEquals("Olap engine", resultSet.getString(0));
    }

    @Test
    public void testHelp() throws Exception {
        HelpModule module = new HelpModule();
        URL help = getClass().getClassLoader().getResource("test-help-resource-show-help.zip");
        module.setUpByZip(help.getPath());
        try (MockedStatic<HelpModule> mockedHelpModule = Mockito.mockStatic(HelpModule.class)) {
            mockedHelpModule.when(HelpModule::getInstance).thenReturn(module);

            // topic
            HelpCommand command = new HelpCommand("ADD");
            ShowResultSet resultSet = command.doRun(ctx, null);

            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("ADD", resultSet.getString(0));
            Assertions.assertEquals("add function\n", resultSet.getString(1));
            Assertions.assertFalse(resultSet.next());

            // topic
            command = new HelpCommand("logical");
            resultSet = command.doRun(ctx, null);

            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("OR", resultSet.getString(0));
            Assertions.assertFalse(resultSet.next());

            // keywords
            command = new HelpCommand("MATH");
            resultSet = command.doRun(ctx, null);

            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("ADD", resultSet.getString(0));
            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("MINUS", resultSet.getString(0));
            Assertions.assertFalse(resultSet.next());

            // category
            command = new HelpCommand("functions");
            resultSet = command.doRun(ctx, null);

            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("HELP", resultSet.getString(0));
            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("binary function", resultSet.getString(0));
            Assertions.assertTrue(resultSet.next());
            Assertions.assertEquals("bit function", resultSet.getString(0));
            Assertions.assertFalse(resultSet.next());

            // empty
            command = new HelpCommand("empty");
            resultSet = command.doRun(ctx, null);

            Assertions.assertFalse(resultSet.next());
        }
    }
}
