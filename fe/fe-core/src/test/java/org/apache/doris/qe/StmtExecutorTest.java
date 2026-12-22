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

import org.apache.doris.analysis.ColumnRenameClause;
import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.InternalSchemaInitializer;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.fs.remote.RemoteFileSystem;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.authenticate.TestLogAppender;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.StatementContext.TableFrom;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.commands.insert.AbstractInsertExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapTableSink;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.planner.DataPartition;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanFragmentId;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.proto.InternalService.POutfileWriteSuccessRequest;
import org.apache.doris.proto.InternalService.POutfileWriteSuccessResult;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.CommonResultSet.CommonResultSetMetaData;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TResultBatch;
import org.apache.doris.thrift.TResultFileSink;
import org.apache.doris.thrift.TResultFileSinkOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.apache.thrift.TDeserializer;
import org.junit.Assert;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class StmtExecutorTest extends TestWithFeService {
    private static final String AI_RESOURCE_LOG_SECRET = "sk-test-secret";
    private static final String MASKED_STMT_FALLBACK = "/* masked statement unavailable */";

    @Test
    public void testLateCoordinatorReceivesFirstCancelReason() {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status first = new Status(TStatusCode.CANCELLED, "first cancellation");
        Status second = new Status(TStatusCode.CANCELLED, "second cancellation");

        stmtExecutor.cancel(first, false);
        stmtExecutor.cancel(second, false);

        Assertions.assertSame(first, stmtExecutor.getPendingCancelReason());
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        stmtExecutor.setCoord(coordinator);
        Mockito.verify(coordinator).cancel(first);
        Mockito.verifyNoMoreInteractions(coordinator);
    }

    @Test
    public void testPublishedCoordinatorRetainsFirstCancelReason() {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        stmtExecutor.setCoord(coordinator);
        Status first = new Status(TStatusCode.CANCELLED, "first cancellation");
        Status second = new Status(TStatusCode.CANCELLED, "second cancellation");

        stmtExecutor.cancel(first, false);
        stmtExecutor.cancel(second, false);

        Assertions.assertSame(first, stmtExecutor.getPendingCancelReason());
        Mockito.verify(coordinator, Mockito.times(2)).cancel(first);
        Mockito.verifyNoMoreInteractions(coordinator);
    }

    @Test
    public void testInsertSourceCollectionDoesNotHoldTargetLock() throws Exception {
        assertInsertSourceCollectionFence(false);
    }

    @Test
    public void testInsertReplansWhenNormalizationSchemaChanges() throws Exception {
        assertInsertSourceCollectionFence(true);
    }

    @Test
    public void testInsertDefaultAfterRealColumnRenameFastPath() throws Exception {
        assertInsertDefaultAfterRealColumnRename(true, true);
    }

    @Test
    public void testInsertDefaultAfterRealColumnRenameOrdinaryPath() throws Exception {
        assertInsertDefaultAfterRealColumnRename(false, true);
    }

    @Test
    public void testInsertReplansAfterColumnRenameRestoresSchemaNames() throws Exception {
        assertInsertDefaultAfterRealColumnRename(true, false);
        assertEmptyStatementSucceedsAfterCleanup();
        assertInsertDefaultAfterRealColumnRename(false, false);
        assertEmptyStatementSucceedsAfterCleanup();
    }

    private void assertInsertDefaultAfterRealColumnRename(boolean fastPath, boolean reuseName) throws Exception {
        boolean originalFastPath = connectContext.getSessionVariable().isEnableFastAnalyzeInsertIntoValues();
        connectContext.getSessionVariable().setEnableFastAnalyzeInsertIntoValues(fastPath);
        try {
            for (boolean beginTransaction : Arrays.asList(false, true)) {
                String targetName = "hms_backport_rename_" + (fastPath ? "fast" : "ordinary")
                        + (reuseName ? "_reuse" : "_restore") + (beginTransaction ? "_exec" : "_plan");
                createTable("create table if not exists testDb." + targetName
                        + " (a int not null default '1', b int not null default '2', c int not null default '9') "
                        + "duplicate key(a) distributed by hash(a) buckets 1 "
                        + "properties('replication_num'='1', 'light_schema_change'='true')");
                Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("testDb");
                OlapTable target = (OlapTable) database.getTableOrMetaException(targetName);
                List<Column> originalSchema = target.getFullSchema();
                int originalVersion = target.getIndexMetaByIndexId(target.getBaseIndexId()).getSchemaVersion();
                String sql = "insert into testDb." + targetName + "(b) values(default)";
                connectContext.setQueryId(new TUniqueId(68363L, target.getId()));
                AtomicBoolean renamed = new AtomicBoolean();
                AtomicInteger retries = new AtomicInteger();
                StatementContext statement = new StatementContext(connectContext, new OriginStatement(sql, 0)) {
                    @Override
                    public TableIf getAndCacheTable(List<String> tableQualifier, TableFrom tableFrom,
                            Optional<UnboundRelation> unboundRelation) {
                        TableIf table = super.getAndCacheTable(tableQualifier, tableFrom, unboundRelation);
                        if (tableFrom == TableFrom.INSERT_TARGET && renamed.compareAndSet(false, true)) {
                            Assertions.assertSame(target, table);
                            Assertions.assertTrue(target.tryWriteLock(1, TimeUnit.SECONDS));
                            target.writeUnlock();
                            try {
                                Env.getCurrentEnv().renameColumn(database, target,
                                        new ColumnRenameClause("b", "old_b"));
                                Env.getCurrentEnv().renameColumn(database, target,
                                        new ColumnRenameClause(reuseName ? "c" : "old_b", "b"));
                            } catch (Exception exception) {
                                throw new IllegalStateException(exception);
                            }
                            Assertions.assertEquals(originalSchema, target.getFullSchema());
                            Assertions.assertEquals(originalVersion + 2,
                                    target.getIndexMetaByIndexId(target.getBaseIndexId()).getSchemaVersion());
                            Assertions.assertSame(originalSchema.get(reuseName ? 2 : 1), target.getColumn("b"));
                        }
                        return table;
                    }

                    @Override
                    public void resetMvccSnapshotsForRetry() {
                        retries.incrementAndGet();
                        super.resetMvccSnapshotsForRetry();
                    }
                };
                StmtExecutor executor = new StmtExecutor(connectContext, sql);
                executor.setStatementContext(statement);
                AbstractInsertExecutor insert = null;
                try {
                    InsertIntoTableCommand command = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
                    insert = command.initPlan(connectContext, executor, beginTransaction);
                    Assertions.assertSame(target, insert.getTable());
                    Assertions.assertTrue(renamed.get());
                    Assertions.assertEquals(1, retries.get());
                    NereidsPlanner planner = (NereidsPlanner) executor.planner();
                    boolean plannedFastPath = Deencapsulation.getField(planner, "fastInsertIntoValues");
                    Assertions.assertEquals(fastPath, plannedFastPath);
                    PhysicalOlapTableSink<?> sink = planner.getPhysicalPlan()
                            .<PhysicalOlapTableSink<?>>collect(PhysicalOlapTableSink.class::isInstance)
                            .iterator().next();
                    Assertions.assertEquals(Collections.singletonList("b"),
                            sink.getCols().stream().map(Column::getName).collect(Collectors.toList()));
                    Assertions.assertSame(target.getColumn("b"), sink.getCols().get(0));
                    List<Slot> targetSlots = sink.getTargetTableSlots();
                    Assertions.assertEquals(Arrays.asList("a", reuseName ? "old_b" : "b", reuseName ? "b" : "c"),
                            targetSlots.stream().map(Slot::getName).collect(Collectors.toList()));
                    Assertions.assertEquals(targetSlots.size(), sink.getOutput().size());
                    List<String> boundValues = new ArrayList<>();
                    for (int columnIndex = 0; columnIndex < targetSlots.size(); columnIndex++) {
                        Expression value = ExpressionUtils.shuttleExpressionWithLineage(
                                sink.getOutput().get(columnIndex), sink.child());
                        value = FoldConstantRuleOnFE.evaluate(value,
                                new ExpressionRewriteContext(planner.getCascadesContext()));
                        Assertions.assertInstanceOf(Literal.class, value);
                        boundValues.add(((Literal) value).getStringValue());
                    }
                    Assertions.assertEquals(Arrays.asList("1", "2", "9"), boundValues);
                } finally {
                    if (insert != null && insert.getTxnId() != -1) {
                        try {
                            Deencapsulation.invoke(insert, "onFail", new RuntimeException("test cleanup"));
                        } finally {
                            connectContext.getState().reset();
                        }
                    }
                    statement.close();
                }
            }
        } finally {
            connectContext.getSessionVariable().setEnableFastAnalyzeInsertIntoValues(originalFastPath);
        }
    }

    private void assertInsertSourceCollectionFence(boolean changeSchema) throws Exception {
        String targetName = changeSchema ? "hms_backport_schema_target" : "hms_backport_lock_target";
        createTable("create table if not exists testDb.hms_backport_source (a int not null) "
                + "duplicate key(a) distributed by hash(a) buckets 1 properties('replication_num'='1')");
        createTable("create table if not exists testDb." + targetName + " (a int not null, "
                + "b int not null default '2') duplicate key(a) distributed by hash(a) buckets 1 "
                + "properties('replication_num'='1')");
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("testDb");
        OlapTable target = (OlapTable) database.getTableOrMetaException(targetName);
        TableIf source = database.getTableOrMetaException("hms_backport_source");
        List<Column> originalSchema = target.getFullSchema();
        String sql = "insert into testDb." + targetName + "(a) select a from testDb.hms_backport_source";
        connectContext.setQueryId(new TUniqueId(68363L, changeSchema ? 2L : 1L));
        AtomicInteger attempts = new AtomicInteger();
        StatementContext statement = new StatementContext(connectContext, new OriginStatement(sql, 0)) {
            @Override
            public void registerExternalTableForPreload(TableIf table, Optional<TableSnapshot> snapshot,
                    Optional<TableScanParams> scanParams) {
                super.registerExternalTableForPreload(table, snapshot, scanParams);
                if (table == source && attempts.incrementAndGet() == 1) {
                    Assertions.assertTrue(target.tryWriteLock(1, TimeUnit.SECONDS),
                            "INSERT must release its target lock before source metadata collection");
                    try {
                        if (changeSchema) {
                            List<Column> changed = originalSchema.stream()
                                    .map(Column::new).collect(Collectors.toList());
                            changed.get(1).setDefaultValueInfo(new Column("b",
                                    originalSchema.get(1).getType(), false, null, "9", ""));
                            target.setNewFullSchema(changed);
                        }
                    } finally {
                        target.writeUnlock();
                    }
                }
            }
        };
        StmtExecutor executor = new StmtExecutor(connectContext, sql);
        executor.setStatementContext(statement);
        try {
            InsertIntoTableCommand command = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
            Assertions.assertNotNull(command.initPlan(connectContext, executor, false));
            Assertions.assertEquals(changeSchema ? 2 : 1, attempts.get());
            Assertions.assertEquals(target.getFullSchema(), statement.getInsertTargetSchema());
        } finally {
            target.writeLock();
            try {
                target.setNewFullSchema(originalSchema);
            } finally {
                target.writeUnlock();
            }
            statement.close();
        }
    }

    @Test
    public void testInsertReplansAfterRealTargetReplacementBeforeBinding() throws Exception {
        createTable("create table if not exists testDb.hms_backport_replace_source (a int not null) "
                + "duplicate key(a) distributed by hash(a) buckets 1 properties('replication_num'='1')");
        for (boolean beginTransaction : Arrays.asList(false, true)) {
            String suffix = beginTransaction ? "exec" : "plan";
            String targetName = "hms_backport_replace_target_" + suffix;
            String replacementName = "hms_backport_replacement_" + suffix;
            createTable("create table if not exists testDb." + targetName + " (a int not null) "
                    + "duplicate key(a) distributed by hash(a) buckets 1 properties('replication_num'='1')");
            createTable("create table if not exists testDb." + replacementName
                    + " (a int not null, b int not null default '7') duplicate key(a) "
                    + "distributed by hash(a) buckets 1 properties('replication_num'='1')");
            Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("testDb");
            OlapTable target = (OlapTable) database.getTableOrMetaException(targetName);
            OlapTable replacement = (OlapTable) database.getTableOrMetaException(replacementName);
            TableIf source = database.getTableOrMetaException("hms_backport_replace_source");
            String sql = "insert into testDb." + targetName
                    + "(a) select a from testDb.hms_backport_replace_source";
            connectContext.setQueryId(new TUniqueId(68363L, beginTransaction ? 4L : 3L));
            AtomicInteger attempts = new AtomicInteger();
            StatementContext statement = new StatementContext(connectContext, new OriginStatement(sql, 0)) {
                @Override
                public void registerExternalTableForPreload(TableIf table, Optional<TableSnapshot> snapshot,
                        Optional<TableScanParams> scanParams) {
                    super.registerExternalTableForPreload(table, snapshot, scanParams);
                    if (table == source && attempts.incrementAndGet() == 1) {
                        try {
                            Assertions.assertTrue(target.tryWriteLock(1, TimeUnit.SECONDS));
                            target.writeUnlock();
                            Env.getCurrentEnv().getAlterInstance().processReplaceTable(
                                    database, target, replacementName, true, false);
                        } catch (Exception exception) {
                            throw new IllegalStateException(exception);
                        }
                    }
                }
            };
            StmtExecutor executor = new StmtExecutor(connectContext, sql);
            executor.setStatementContext(statement);
            AbstractInsertExecutor insert = null;
            try {
                InsertIntoTableCommand command = (InsertIntoTableCommand) new NereidsParser().parseSingle(sql);
                insert = command.initPlan(connectContext, executor, beginTransaction);
                Assertions.assertSame(replacement, insert.getTable());
                Assertions.assertEquals(2, attempts.get());
                Assertions.assertEquals(replacement.getFullSchema(), statement.getInsertTargetSchema());
            } finally {
                if (insert != null && insert.getTxnId() != -1) {
                    try {
                        Deencapsulation.invoke(insert, "onFail", new RuntimeException("test cleanup"));
                    } finally {
                        connectContext.getState().reset();
                    }
                }
                if (database.getTableOrMetaException(targetName) == replacement) {
                    Env.getCurrentEnv().getAlterInstance().processReplaceTable(
                            database, replacement, replacementName, true, false);
                }
                statement.close();
            }
        }
        assertEmptyStatementSucceedsAfterCleanup();
    }

    private void assertEmptyStatementSucceedsAfterCleanup() throws Exception {
        new StmtExecutor(connectContext, "").execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Override
    protected void runBeforeAll() throws Exception {
        Config.allow_replica_on_same_host = true;
        FeConstants.runningUnitTest = true;
        InternalSchemaInitializer.createDb();
        InternalSchemaInitializer.createTbl();
        createDatabase("testDb");
    }

    @Test
    public void testShow() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testShowNull() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @ParameterizedTest
    @EnumSource(value = TStatusCode.class, names = {"CANCELLED", "TIMEOUT"})
    public void testTerminateBeforeCoordinatorIsPublished(TStatusCode statusCode) {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status cancelReason = new Status(statusCode, "terminate before coordinator publication");
        Coordinator coordinator = Mockito.mock(Coordinator.class);

        stmtExecutor.cancel(cancelReason, false);
        stmtExecutor.setCoord(coordinator);

        Mockito.verify(coordinator).cancel(cancelReason);
    }

    @Test
    public void testCancelAfterCoordinatorIsPublished() {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status cancelReason = new Status(TStatusCode.CANCELLED, "cancel after coordinator publication");
        Coordinator coordinator = Mockito.mock(Coordinator.class);

        stmtExecutor.setCoord(coordinator);
        stmtExecutor.cancel(cancelReason, false);

        Mockito.verify(coordinator).cancel(cancelReason);
    }

    @Test
    public void testFirstTerminalReasonWinsAcrossCoordinatorPublication() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        Status timeout = new Status(TStatusCode.TIMEOUT, "first timeout");
        Status cancelled = new Status(TStatusCode.CANCELLED, "later cancellation");
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        CountDownLatch publicationReachedCoordinator = new CountDownLatch(1);
        CountDownLatch finishPublication = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        List<Status> delivered = new CopyOnWriteArrayList<>();
        Mockito.doAnswer(invocation -> {
            delivered.add(invocation.getArgument(0));
            if (calls.getAndIncrement() == 0) {
                publicationReachedCoordinator.countDown();
                Assertions.assertTrue(finishPublication.await(10, TimeUnit.SECONDS));
            }
            return null;
        }).when(coordinator).cancel(Mockito.any(Status.class));

        stmtExecutor.cancel(timeout, false);
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            Future<?> publication = executorService.submit(() -> stmtExecutor.setCoord(coordinator));
            Assertions.assertTrue(publicationReachedCoordinator.await(10, TimeUnit.SECONDS));
            stmtExecutor.cancel(cancelled, false);
            finishPublication.countDown();
            publication.get(10, TimeUnit.SECONDS);
        } finally {
            finishPublication.countDown();
            executorService.shutdownNow();
        }

        Assertions.assertEquals(2, delivered.size());
        Assertions.assertTrue(delivered.stream().allMatch(status -> status.getErrorCode() == TStatusCode.TIMEOUT));
        Assertions.assertTrue(delivered.stream().allMatch(status -> "first timeout".equals(status.getErrorMsg())));
    }

    // The deferral gate (#67503): a coordinator is kept alive past GetFlightInfo only when the BE
    // still fetches splits from it (Coordinator.hasBatchSplitSource), and the execution timeout it
    // ran with is frozen at that moment. SET_VAR hint values are reverted when execute() ends, so
    // the idle reaper must not read the session value later.
    @Test
    public void testDeferForArrowFlightFreezesExecTimeoutInEffect() throws Exception {
        int savedQueryTimeout = connectContext.getSessionVariable().getQueryTimeoutS();
        int savedIdleTimeout = Config.arrow_flight_deferred_query_idle_timeout_second;
        connectContext.setQueryId(new TUniqueId(0x67503L, 0x1L));
        try {
            Config.arrow_flight_deferred_query_idle_timeout_second = 1;
            connectContext.getSessionVariable().setQueryTimeoutS(1234);
            StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
            Assertions.assertFalse(stmtExecutor.isDeferredForArrowFlight());
            Assertions.assertEquals(-1, stmtExecutor.getDeferredExecTimeoutS());

            stmtExecutor.deferForArrowFlight();

            Assertions.assertTrue(stmtExecutor.isDeferredForArrowFlight());
            Assertions.assertEquals(1234, stmtExecutor.getDeferredExecTimeoutS());
            // the reaper's bound is floored at the frozen value ...
            Assertions.assertEquals(1234L, connectContext.getFlightSqlDeferredExecutorsIdleTimeoutS());
            // ... even after the session value moved on, as it does when a SET_VAR hint is reverted
            connectContext.getSessionVariable().setQueryTimeoutS(5);
            Assertions.assertEquals(1234, stmtExecutor.getDeferredExecTimeoutS());
            Assertions.assertEquals(1234L, connectContext.getFlightSqlDeferredExecutorsIdleTimeoutS());
        } finally {
            connectContext.closeFlightSqlDeferredExecutors();
            connectContext.getSessionVariable().setQueryTimeoutS(savedQueryTimeout);
            Config.arrow_flight_deferred_query_idle_timeout_second = savedIdleTimeout;
        }
    }

    // ExecuteCommand swaps in a fresh per-EXECUTE StatementContext through this setter (see
    // ExecuteCommandTest). Both the executor's own field and the owning ConnectContext must follow,
    // because the execution and result-sending paths read them (StmtExecutor.executeAndSendResult,
    // sendFields). If they keep pointing at the previous context, the freshly allocated one is dead
    // weight and the per-execution OOM fix has no effect.
    @Test
    public void testSetStatementContextSwitchesExecutorAndConnectContext() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "select 1");
        StatementContext previous = connectContext.getStatementContext();
        StatementContext fresh = new StatementContext(connectContext, new OriginStatement("select 1", 0));
        Assertions.assertNotSame(previous, fresh);

        stmtExecutor.setStatementContext(fresh);

        Assertions.assertSame(fresh, connectContext.getStatementContext(),
                "the ConnectContext must follow the executor onto the fresh context");
        Assertions.assertSame(connectContext, fresh.getConnectContext());
        Assertions.assertEquals("select 1", fresh.getOriginStatement().originStmt);
        Field field = StmtExecutor.class.getDeclaredField("statementContext");
        field.setAccessible(true);
        Assertions.assertSame(fresh, field.get(stmtExecutor),
                "the executor's own field must be switched too");
    }

    // Arrow Flight SQL keeps a query's coordinator alive across GetFlightInfo -> DoGet (see #62259);
    // it is released later by finalizeArrowFlightQuery(), which closes the coordinator and then
    // unregisters the query. The close and the unregister must be independent: if coord.close()
    // throws, the query registration must still be released (the try/finally), otherwise the query
    // leaks in QeProcessorImpl forever. The thrown error is expected to propagate to the caller
    // (ConnectContext.closeFlightSqlDeferredExecutors), which catches and logs it.
    @Test
    public void testFinalizeArrowFlightQueryUnregistersQueryEvenIfCoordCloseThrows() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        TUniqueId queryId = new TUniqueId(0x6226259L, 0x62259L);
        connectContext.setQueryId(queryId);

        Coordinator coord = Mockito.mock(Coordinator.class);
        Mockito.when(coord.getQueryOptions()).thenReturn(new TQueryOptions());
        Mockito.doThrow(new RuntimeException("coord close failed")).when(coord).close();
        stmtExecutor.setCoord(coord);

        // Simulate the in-flight query whose results DoGet is still pulling.
        QeProcessorImpl.INSTANCE.registerQuery(queryId, new QeProcessorImpl.QueryInfo(coord));
        Assert.assertNotNull(QeProcessorImpl.INSTANCE.getCoordinator(queryId));

        try {
            stmtExecutor.finalizeArrowFlightQuery();
            Assert.fail("expected coord.close() failure to propagate after the query is unregistered");
        } catch (RuntimeException e) {
            Assert.assertEquals("coord close failed", e.getMessage());
        }

        // The coordinator close was attempted (releases SplitSource + query queue slot) ...
        Mockito.verify(coord).close();
        // ... and despite it failing, the query registration was still released (no leak).
        Assert.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(queryId));
    }

    @Test
    public void testKill() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testKillOtherFail() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "kill 1000");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testKillNoCtx() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "kill 1");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testSet() throws Exception {
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, "");
        stmtExecutor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testDdlFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "CREATE FILE \\\"ca.pem\\\"\\n\"\n"
                + "                + \"PROPERTIES\\n\"\n"
                + "                + \"(\\n\"\n"
                + "                + \"   \\\"url\\\" = \\\"https://test.bj.bcebos.com/kafka-key/ca.pem\\\",\\n\"\n"
                + "                + \"   \\\"catalog\\\" = \\\"kafka\\\"\\n\"\n"
                + "                + \");");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testUse() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testUseFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use nondb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testUseWithCatalog() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use internal.testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testUseWithCatalogFail() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext, "use internal.nondb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType());
    }

    @Test
    public void testBlockSqlAst() throws Exception {
        useDatabase("testDb");
        Config.block_sql_ast_names = "CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        StmtExecutor executor = new StmtExecutor(connectContext, "CREATE FILE \"ca.pem\"\n"
                + "PROPERTIES\n"
                + "(\n"
                + "   \"url\" = \"https://test.bj.bcebos.com/kafka-key/ca.pem\",\n"
                + "   \"catalog\" = \"kafka\"\n"
                + ");");
        try {
            executor.execute();
        } catch (Exception ignore) {
            // do nothing
            ignore.printStackTrace();
            Assert.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        Config.block_sql_ast_names = "AlterStmt, CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "CREATE FILE \"ca.pem\"\n"
                + "PROPERTIES\n"
                + "(\"file_type\" = \"PEM\")");
        try {
            executor.execute();
        } catch (Exception ignore) {
            ignore.printStackTrace();
            Assert.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        Config.block_sql_ast_names = "CreateFunctionStmt, CreateFileCommand";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "CREATE FUNCTION java_udf_add_one(int) RETURNS int PROPERTIES (\n"
                + "   \"file\"=\"file:///path/to/java-udf-demo-jar-with-dependencies.jar\",\n"
                + "   \"symbol\"=\"org.apache.doris.udf.AddOne\",\n"
                + "   \"always_nullable\"=\"true\",\n"
                + "   \"type\"=\"JAVA_UDF\"\n"
                + ");");
        try {
            executor.execute();
        } catch (Exception ignore) {
            ignore.printStackTrace();
            Assert.assertTrue(ignore.getMessage().contains("SQL is blocked with AST name: CreateFileCommand"));
        }

        executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());

        Config.block_sql_ast_names = "";
        StmtExecutor.initBlockSqlAstNames();
        executor = new StmtExecutor(connectContext, "use testDb");
        executor.execute();
        Assert.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testSendTextResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        List<String> row1 = Lists.newArrayList();
        row1.add(null);
        row1.add("row1");
        List<String> row2 = Lists.newArrayList();
        row2.add("1234");
        row2.add("row2");
        rows.add(row1);
        rows.add(row2);
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column());
        columns.add(new Column());
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(new Answer<Void>() {
            @Override
            public Void answer(InvocationOnMock invocation) {
                byte[] expected0 = new byte[] {-5, 4, 114, 111, 119, 49};
                byte[] expected1 = new byte[] {4, 49, 50, 51, 52, 4, 114, 111, 119, 50};
                ByteBuffer buffer = invocation.getArgument(0);
                if (i.get() == 0) {
                    Assertions.assertArrayEquals(expected0, buffer.array());
                    i.getAndIncrement();
                } else if (i.get() == 1) {
                    Assertions.assertArrayEquals(expected1, buffer.array());
                    i.getAndIncrement();
                }
                return null;
            }
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendTextResultRow(resultSet);
    }

    @Test
    public void testSendBinaryResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        List<String> row1 = Lists.newArrayList();
        row1.add(null);
        row1.add("2025-01-01 01:02:03");
        List<String> row2 = Lists.newArrayList();
        row2.add("1234");
        row2.add("2025-01-01 01:02:03.123456");
        rows.add(row1);
        rows.add(row2);
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("col1", PrimitiveType.BIGINT));
        columns.add(new Column("col2", PrimitiveType.DATETIMEV2));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(new Answer<Void>() {
            @Override
            public Void answer(InvocationOnMock invocation) {
                byte[] expected0 = new byte[] {0, 4, 7, -23, 7, 1, 1, 1, 2, 3};
                byte[] expected1 = new byte[] {0, 0, -46, 4, 0, 0, 0, 0, 0, 0, 11, -23, 7, 1, 1, 1, 2, 3,
                        64, -30, 1, 0};
                ByteBuffer buffer = invocation.getArgument(0);
                if (i.get() == 0) {
                    Assertions.assertArrayEquals(expected0, buffer.array());
                    i.getAndIncrement();
                } else if (i.get() == 1) {
                    Assertions.assertArrayEquals(expected1, buffer.array());
                    i.getAndIncrement();
                }
                return null;
            }
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendBinaryResultRow(resultSet);
    }

    @Test
    public void testCursorFetchMetadataTerminatorDependsOnConnectorJVersion() throws IOException {
        List<byte[]> connector82Packets = sendEmptyResultSet(true, "MySQL Connector/J", "8.2.0");
        Assertions.assertEquals(3, connector82Packets.size());
        Assertions.assertEquals(0xFE, Byte.toUnsignedInt(connector82Packets.get(2)[0]));
        Assertions.assertTrue(connector82Packets.get(2).length > 5);

        Assertions.assertEquals(3, sendEmptyResultSet(true, "MySQL Connector Java", "5.1.49").size());
        Assertions.assertEquals(3, sendEmptyResultSet(true, "MySQL Connector/J", "6.0.6").size());
        Assertions.assertEquals(3, sendEmptyResultSet(true, "MySQL Connector/J", "9.4.0").size());
        Assertions.assertEquals(2, sendEmptyResultSet(true, "MySQL Connector/J", "9.5.0").size());
        Assertions.assertEquals(2, sendEmptyResultSet(false, "MySQL Connector/J", "8.2.0").size());
        Assertions.assertEquals(2, sendEmptyResultSet(true, "MariaDB Connector/J", "3.5.6").size());
        Assertions.assertEquals(3, sendEmptyResultSet(true, Collections.emptyMap()).size());

        List<byte[]> legacyEofPackets = sendEmptyResultSet(true, "MySQL Connector/J", "8.2.0", false);
        Assertions.assertEquals(3, legacyEofPackets.size());
        Assertions.assertEquals(5, legacyEofPackets.get(2).length);
    }

    @Test
    public void testPrepareMetadataTerminatorsFollowNegotiatedCapability() throws IOException {
        Assertions.assertEquals(3, sendPrepareMetadata(false).size());
        Assertions.assertEquals(2, sendPrepareMetadata(true).size());
    }

    @Test
    public void testPrepareMetadataPreservesColumnAliases() throws IOException {
        Column column = new Column("id", PrimitiveType.INT);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        Mockito.when(database.getFullName()).thenReturn("db1");
        TableIf table = Mockito.mock(TableIf.class);
        Mockito.when(table.getName()).thenReturn("tbl1");
        Mockito.when(table.getDatabase()).thenReturn(database);
        SlotReference output = SlotReference.fromColumn(new ExprId(1), table, column, Lists.newArrayList("tbl1"));

        List<byte[]> packets = sendPrepareMetadata(true, Collections.emptyList(),
                Lists.newArrayList(new Alias(new ExprId(2), output, "first_alias").toSlot(), output,
                        new Alias(new ExprId(3), new IntegerLiteral(1), "expr_alias").toSlot(),
                        new Alias(new ExprId(4), output, "second_alias").toSlot()));

        Assertions.assertEquals(5, packets.size()); // prepare OK + four column definitions
        Assertions.assertEquals(4, packets.get(0)[5]); // num_columns
        assertFieldNames(packets.get(1), "def", "db1", "tbl1", "tbl1", "first_alias", "id");
        assertFieldNames(packets.get(2), "def", "db1", "tbl1", "tbl1", "id", "id");
        assertFieldNames(packets.get(3), "def", "", "", "", "expr_alias");
        assertFieldNames(packets.get(4), "def", "db1", "tbl1", "tbl1", "second_alias", "id");
    }

    @Test
    public void testPrepareMetadataKeepsTableNameConsistent() throws IOException {
        Column column = new Column("id", PrimitiveType.INT);
        TableIf table = Mockito.mock(TableIf.class);
        // Simulate a table rename between successive reads after the planner releases its lock.
        Mockito.when(table.getName()).thenReturn("tbl1", "renamed_tbl");
        SlotReference output = SlotReference.fromColumn(new ExprId(1), table, column, Lists.newArrayList("tbl1"));

        List<byte[]> packets = sendPrepareMetadata(true, Collections.emptyList(), Collections.singletonList(output));

        Assertions.assertEquals(2, packets.size());
        assertFieldNames(packets.get(1), "def", "", "tbl1", "tbl1", "id", "id");
        Mockito.verify(table).getName();
    }

    private static void assertFieldNames(byte[] payload, String... names) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        for (String name : names) {
            Assertions.assertEquals(name, new String(MysqlProto.readLenEncodedString(buffer), StandardCharsets.UTF_8));
        }
    }

    private List<byte[]> sendPrepareMetadata(boolean clientDeprecatedEof) throws IOException {
        return sendPrepareMetadata(clientDeprecatedEof, Collections.singletonList("p"), Collections.emptyList());
    }

    private List<byte[]> sendPrepareMetadata(boolean clientDeprecatedEof, List<String> labels, List<Slot> output)
            throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        Mockito.when(mockCtx.getState()).thenReturn(new QueryState());
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(new SessionVariable());
        Mockito.when(channel.clientDeprecatedEOF()).thenReturn(clientDeprecatedEof);
        Mockito.when(channel.getSerializer()).thenReturn(MysqlSerializer.newInstance());

        List<byte[]> packets = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            ByteBuffer packet = invocation.getArgument(0);
            byte[] copy = new byte[packet.remaining()];
            packet.duplicate().get(copy);
            packets.add(copy);
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        new StmtExecutor(mockCtx, new OriginStatement("", 0), true).sendStmtPrepareOK(1, labels, output);
        return packets;
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested, String clientName,
            String clientVersion) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, clientName, clientVersion, true);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested, String clientName,
            String clientVersion, boolean clientDeprecatedEof) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, ImmutableMap.of(
                "_client_name", clientName, "_client_version", clientVersion), clientDeprecatedEof);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested,
            Map<String, String> connectAttributes) throws IOException {
        return sendEmptyResultSet(cursorFetchRequested, connectAttributes, true);
    }

    private List<byte[]> sendEmptyResultSet(boolean cursorFetchRequested,
            Map<String, String> connectAttributes, boolean clientDeprecatedEof) throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        Mockito.when(mockCtx.getState()).thenReturn(new QueryState());
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(VariableMgr.newSessionVariable());
        Mockito.when(mockCtx.isCursorFetchRequested()).thenReturn(cursorFetchRequested);
        Mockito.when(mockCtx.getConnectAttributes()).thenReturn(connectAttributes);
        Mockito.when(channel.clientDeprecatedEOF()).thenReturn(clientDeprecatedEof);
        Mockito.when(channel.getSerializer()).thenReturn(MysqlSerializer.newInstance());

        List<byte[]> packets = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            ByteBuffer packet = invocation.getArgument(0);
            byte[] copy = new byte[packet.remaining()];
            packet.duplicate().get(copy);
            packets.add(copy);
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        List<Column> columns = Collections.singletonList(new Column("c", PrimitiveType.INT));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), Collections.emptyList());
        new StmtExecutor(mockCtx, new OriginStatement("", 0), true).sendResultSet(resultSet);
        return packets;
    }

    @Test
    public void testSendBinaryBooleanResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        SessionVariable sessionVariable = VariableMgr.newSessionVariable();
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(sessionVariable);
        OriginStatement stmt = new OriginStatement("", 1);

        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList("false"));
        rows.add(Lists.newArrayList("1"));
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("col1", PrimitiveType.BOOLEAN));
        ResultSet resultSet = new CommonResultSet(new CommonResultSetMetaData(columns), rows);
        AtomicInteger i = new AtomicInteger();
        Mockito.doAnswer(new Answer<Void>() {
            @Override
            public Void answer(InvocationOnMock invocation) {
                byte[] expected0 = new byte[] {0, 0, 0};
                byte[] expected1 = new byte[] {0, 0, 1};
                ByteBuffer buffer = invocation.getArgument(0);
                if (i.get() == 0) {
                    Assertions.assertArrayEquals(expected0, buffer.array());
                    i.getAndIncrement();
                } else if (i.get() == 1) {
                    Assertions.assertArrayEquals(expected1, buffer.array());
                    i.getAndIncrement();
                }
                return null;
            }
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, stmt, false);
        executor.sendBinaryResultRow(resultSet);
    }

    @Test
    public void testClearDeleteExistingFilesInPlan() throws Exception {
        executeSql("CREATE RESOURCE 'rotating_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://objects.example.org', 's3.region'='us-east-1', 's3.bucket'='example-bucket',"
                + "'AWS_ACCESS_KEY'='original', 'AWS_SECRET_KEY'='original-secret', 's3_validity_check'='false')");
        String path = "s3://example-bucket/exports/part";
        Map<String, String> props = ImmutableMap.of("s3.resource", "rotating_store", "success_file_name", "_SUCCESS",
                "delete_existing_files", "true");
        OutFileClause planned = new OutFileClause(path, "orc", props);
        boolean previous = Config.enable_delete_existing_files;
        try {
            Config.enable_delete_existing_files = true;
            planned.analyze(Lists.newArrayList(new SlotRef(Type.INT, true)), Lists.newArrayList("id"));
        } finally {
            Config.enable_delete_existing_files = previous;
        }
        ResultFileSink sink = new ResultFileSink(new PlanNodeId(1), planned, Lists.newArrayList("id"));
        executeSql("ALTER RESOURCE 'rotating_store' PROPERTIES ('s3.access_key'='rotated',"
                + "'s3.secret_key'='rotated-secret')");
        RemoteFileSystem fs = Mockito.mock(RemoteFileSystem.class);
        Mockito.when(fs.deleteDirectory("s3://example-bucket/exports/")).thenReturn(org.apache.doris.backup.Status.OK);
        PlanFragment fragment = new PlanFragment(new PlanFragmentId(0), null, DataPartition.UNPARTITIONED);
        fragment.setSink(sink);
        Planner planner = Mockito.mock(Planner.class);
        Mockito.when(planner.getFragments()).thenReturn(Collections.singletonList(fragment));
        StmtExecutor executor = new StmtExecutor(connectContext, "select 1");
        executor.setPlanner(planner);
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        RowBatch end = new RowBatch();
        TResultBatch statistics = new TResultBatch();
        statistics.addToRows(ByteBuffer.wrap(new byte[] {1, '1'}));
        end.setBatch(statistics);
        end.setEos(true);
        Mockito.when(coordinator.getNext()).thenReturn(end);
        AtomicReference<TResultFileSinkOptions> writer = new AtomicReference<>();
        Mockito.doAnswer(invocation -> {
            // A BE fallback delete could hide a missing FE cleanup in a serial export.
            Mockito.verify(fs).deleteDirectory("s3://example-bucket/exports/");
            writer.set(fragment.toThrift().getOutputSink().getResultFileSink().getFileOptions().deepCopy());
            Assertions.assertFalse(writer.get().isDeleteExistingFiles());
            return null;
        }).when(coordinator).exec();
        EnvFactory factory = Mockito.mock(EnvFactory.class);
        Mockito.when(factory.createCoordinator(connectContext, planner, connectContext.getStatsErrorEstimator()))
                .thenReturn(coordinator);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        POutfileWriteSuccessResult success = POutfileWriteSuccessResult.newBuilder()
                .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.OK.getValue())).build();
        Mockito.when(proxy.outfileWriteSuccessAsync(Mockito.any(), Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(success));
        TUniqueId previousId = connectContext.queryId();
        TUniqueId queryId = new TUniqueId(1, 2);
        connectContext.setQueryId(queryId);
        try (MockedStatic<FileSystemFactory> files = Mockito.mockStatic(FileSystemFactory.class);
                MockedStatic<EnvFactory> factories = Mockito.mockStatic(EnvFactory.class);
                MockedStatic<BackendServiceProxy> proxies = Mockito.mockStatic(BackendServiceProxy.class)) {
            factories.when(EnvFactory::getInstance).thenReturn(factory);
            proxies.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            files.when(() -> FileSystemFactory.get(planned.getBrokerDesc().getStorageProperties())).thenReturn(fs);
            Assertions.assertTrue(sink.getSuccessFileOptions().isDeleteExistingFiles());
            executor.executeAndSendResult(true, false, null, connectContext.getMysqlChannel(), null, null);
            Mockito.verify(coordinator).exec();
            // Inspect the actual RPC after rotation, since the marker must use the dispatched snapshot.
            ArgumentCaptor<POutfileWriteSuccessRequest> marker = ArgumentCaptor.forClass(
                    POutfileWriteSuccessRequest.class);
            Mockito.verify(proxy).outfileWriteSuccessAsync(Mockito.any(), marker.capture());
            TResultFileSink decoded = new TResultFileSink();
            new TDeserializer().deserialize(decoded, marker.getValue().getResultFileSink().toByteArray());
            Assertions.assertEquals(writer.get(), decoded.getFileOptions());
            Mockito.verify(fs).deleteDirectory("s3://example-bucket/exports/");
            Mockito.verify(fs).close();
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
            connectContext.setQueryId(previousId);
        }
        Assertions.assertFalse(sink.getSuccessFileOptions().isDeleteExistingFiles());
        Assertions.assertEquals("original", planned.getBrokerDesc().getBackendConfigProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("original", writer.get().getBrokerProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("original-secret", writer.get().getBrokerProperties().get("AWS_SECRET_KEY"));
        OutFileClause next = new OutFileClause(path, "orc", ImmutableMap.of("s3.resource", "rotating_store"));
        next.analyze(Lists.newArrayList(new SlotRef(Type.INT, true)), Lists.newArrayList("id"));
        Map<String, String> rotated = next.toSinkOptions().getBrokerProperties();
        Assertions.assertEquals("rotated", rotated.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("rotated-secret", rotated.get("AWS_SECRET_KEY"));
    }

    @Test
    public void testParseByNereidsSetsParsedStatementOnStatementContext() throws Exception {
        // This test verifies the fix for a bug in multi-FE environments where
        // parseByNereids() did not propagate the parsed statement to the
        // StatementContext. In the proxy flow (e.g., when a follower FE forwards
        // a query to the master FE), the StmtExecutor is created via the proxy
        // constructor which creates a fresh StatementContext without a
        // parsedStatement. Without the fix, statementContext.getParsedStatement()
        // remains null, causing SessionVariable.canUseNereidsDistributePlanner()
        // to return false, which leads EnvFactory.createCoordinator() to create
        // a legacy Coordinator instead of NereidsCoordinator, resulting in
        // "fragment has no children" error.

        // Simulate the proxy flow: StmtExecutor(ConnectContext, OriginStatement, boolean isProxy)
        StmtExecutor executor = new StmtExecutor(connectContext,
                new OriginStatement("select 1", 0), true);

        // Before parsing, statementContext should exist but parsedStatement should be null
        Assertions.assertNotNull(connectContext.getStatementContext());
        Assertions.assertNull(connectContext.getStatementContext().getParsedStatement(),
                "ParsedStatement should be null before parseByNereids() in proxy flow");

        // Trigger parseByNereids via reflection (it's private)
        Method parseByNereidsMethod = StmtExecutor.class.getDeclaredMethod("parseByNereids");
        parseByNereidsMethod.setAccessible(true);
        parseByNereidsMethod.invoke(executor);

        // After parsing, parsedStatement should be set on the StatementContext
        org.apache.doris.analysis.StatementBase parsedStatement
                = connectContext.getStatementContext().getParsedStatement();
        Assertions.assertNotNull(parsedStatement,
                "ParsedStatement should not be null after parseByNereids() in proxy flow");
        Assertions.assertTrue(
                parsedStatement instanceof org.apache.doris.nereids.glue.LogicalPlanAdapter,
                "ParsedStatement should be a LogicalPlanAdapter after parseByNereids(), but was: "
                        + (parsedStatement == null ? "null" : parsedStatement.getClass().getName()));
    }

    @Test
    public void testShouldDisableCloudVersionCacheOnRetryForE230() {
        String originalCloudUniqueId = Config.cloud_unique_id;
        String originalDeployMode = Config.deploy_mode;
        long originalPartitionTtl = connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        long originalTableTtl = connectContext.getSessionVariable().cloudTableVersionCacheTtlMs;
        try {
            Config.cloud_unique_id = "test-cloud-id";
            StmtExecutor executor = new StmtExecutor(connectContext, "select 1");

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 1000L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 1000L;
            Assertions.assertTrue(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = some other error"));
            // null error message must not trigger the disable.
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(null));

            // Non-cloud mode must never disable the version cache, even on E-230.
            Config.cloud_unique_id = "";
            Config.deploy_mode = "";
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));
            Config.cloud_unique_id = "test-cloud-id";

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 0L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 1000L;
            Assertions.assertTrue(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 1000L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 0L;
            Assertions.assertTrue(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));

            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 0L;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = 0L;
            Assertions.assertFalse(executor.shouldDisableCloudVersionCacheOnRetry(
                    "errCode = 2, detailMessage = E-230 versions are already compacted"));
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            Config.deploy_mode = originalDeployMode;
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = originalPartitionTtl;
            connectContext.getSessionVariable().cloudTableVersionCacheTtlMs = originalTableTtl;
        }
    }

    @Test
    public void testSendBinaryTimestampNsResultRow() throws IOException {
        ConnectContext mockCtx = Mockito.mock(ConnectContext.class);
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(mockCtx.getConnectType()).thenReturn(ConnectType.MYSQL);
        Mockito.when(mockCtx.getMysqlChannel()).thenReturn(channel);
        MysqlSerializer mysqlSerializer = MysqlSerializer.newInstance();
        Mockito.when(channel.getSerializer()).thenReturn(mysqlSerializer);
        Mockito.when(mockCtx.getSessionVariable()).thenReturn(VariableMgr.newSessionVariable());

        String value = "2025-01-01 01:02:03.123456789";
        List<List<String>> rows = Lists.newArrayList();
        rows.add(Lists.newArrayList(value));
        ResultSet resultSet = new CommonResultSet(
                new CommonResultSetMetaData(Lists.newArrayList(
                        new Column("timestamp_ns", ScalarType.createTimeStampNsType()))),
                rows);
        Mockito.doAnswer(invocation -> {
            byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
            byte[] expected = new byte[valueBytes.length + 3];
            expected[2] = (byte) valueBytes.length;
            System.arraycopy(valueBytes, 0, expected, 3, valueBytes.length);
            ByteBuffer buffer = invocation.getArgument(0);
            Assertions.assertArrayEquals(expected, buffer.array());
            return null;
        }).when(channel).sendOnePacket(Mockito.any(ByteBuffer.class));

        StmtExecutor executor = new StmtExecutor(mockCtx, new OriginStatement("", 1), false);
        executor.sendBinaryResultRow(resultSet);
    }

    @Test
    public void testEmptyOriginStmtSkipsAuditMaskingReparse() throws Exception {
        org.apache.doris.nereids.trees.plans.logical.LogicalPlan logicalPlan = Mockito.mock(
                org.apache.doris.nereids.trees.plans.logical.LogicalPlan.class,
                Mockito.withSettings().extraInterfaces(
                        org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption.class));
        Mockito.doThrow(new AssertionError("empty SQL should not trigger audit masking reparse"))
                .when((org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption) logicalPlan)
                .geneEncryptionSQL("");

        org.apache.doris.analysis.StatementBase parsedStmt = new org.apache.doris.nereids.glue.LogicalPlanAdapter(
                logicalPlan, new org.apache.doris.nereids.StatementContext());
        parsedStmt.setOrigStmt(new OriginStatement("", 0));
        StmtExecutor executor = new StmtExecutor(connectContext, parsedStmt);

        // Empty internal SQL must bypass audit masking reparsing in both logging paths.
        Method getStmtForLogging = StmtExecutor.class.getDeclaredMethod("getStmtForLogging", String.class);
        getStmtForLogging.setAccessible(true);
        Assertions.assertEquals("", getStmtForLogging.invoke(executor, ""));

        Method getStmtForLoggingBeforeParse = StmtExecutor.class.getDeclaredMethod("getStmtForLoggingBeforeParse");
        getStmtForLoggingBeforeParse.setAccessible(true);
        Assertions.assertEquals("", getStmtForLoggingBeforeParse.invoke(executor));
    }

    @Test
    public void testNeedAuditEncryptionStatementLogsMaskedSql() throws Exception {
        String resourceName = newAiResourceName();
        boolean originalPrintRequest = Config.enable_print_request_before_execution;
        Config.enable_print_request_before_execution = true;
        try (TestLogAppender appender = TestLogAppender.attach(StmtExecutor.class)) {
            connectContext.getState().reset();
            StmtExecutor stmtExecutor = new StmtExecutor(connectContext, buildCreateAiResourceSql(resourceName,
                    AI_RESOURCE_LOG_SECRET));
            stmtExecutor.execute();

            Assertions.assertFalse(appender.contains(org.apache.logging.log4j.Level.INFO, AI_RESOURCE_LOG_SECRET));
            Assertions.assertTrue(appender.contains(org.apache.logging.log4j.Level.INFO, "*XXX"));
            Assertions.assertFalse(appender.contains(org.apache.logging.log4j.Level.DEBUG, AI_RESOURCE_LOG_SECRET));
            Assertions.assertTrue(appender.contains(org.apache.logging.log4j.Level.DEBUG, "*XXX"));
        } finally {
            Config.enable_print_request_before_execution = originalPrintRequest;
        }
        connectContext.getState().reset();
        StmtExecutor showExecutor = new StmtExecutor(connectContext, "");
        showExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    @Test
    public void testAlterResourceSuccessLogDoesNotPrintResourceObject() throws Exception {
        String resourceName = newAiResourceName();
        createResource(buildCreateAiResourceSql(resourceName, AI_RESOURCE_LOG_SECRET));
        String alterSql = "ALTER RESOURCE \"" + resourceName + "\" PROPERTIES ("
                + "\"ai.api_key\" = \"sk-updated-secret\")";
        String fullResourceJson = Env.getCurrentEnv().getResourceMgr().getResource(resourceName).toString();

        try (TestLogAppender appender = TestLogAppender.attach(ResourceMgr.class)) {
            connectContext.getState().reset();
            StmtExecutor stmtExecutor = new StmtExecutor(connectContext, alterSql);
            stmtExecutor.execute();

            Assertions.assertFalse(appender.contains(org.apache.logging.log4j.Level.INFO, "sk-updated-secret"));
            Assertions.assertFalse(appender.contains(org.apache.logging.log4j.Level.INFO, "\"properties\""));
            Assertions.assertFalse(appender.contains(org.apache.logging.log4j.Level.INFO, fullResourceJson));
        }
    }

    @Test
    public void testGetStmtForLoggingFailsClosedWhenMaskingThrows() throws Exception {
        org.apache.doris.nereids.trees.plans.logical.LogicalPlan logicalPlan = Mockito.mock(
                org.apache.doris.nereids.trees.plans.logical.LogicalPlan.class,
                Mockito.withSettings().extraInterfaces(
                        org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption.class));
        Mockito.doThrow(new IllegalStateException("masking failed"))
                .when((org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption) logicalPlan)
                .geneEncryptionSQL(Mockito.anyString());

        org.apache.doris.analysis.StatementBase parsedStmt = new org.apache.doris.nereids.glue.LogicalPlanAdapter(
                logicalPlan, new org.apache.doris.nereids.StatementContext());
        parsedStmt.setOrigStmt(new OriginStatement("CREATE EXTERNAL RESOURCE \"ai_resource\" PROPERTIES ("
                + "\"ai.api_key\" = \"" + AI_RESOURCE_LOG_SECRET + "\")", 0));
        StmtExecutor executor = new StmtExecutor(connectContext, parsedStmt);

        Method getStmtForLogging = StmtExecutor.class.getDeclaredMethod("getStmtForLogging", String.class);
        getStmtForLogging.setAccessible(true);
        Assertions.assertEquals(MASKED_STMT_FALLBACK, getStmtForLogging.invoke(executor,
                parsedStmt.getOrigStmt().originStmt));
    }

    @Test
    public void testGetStmtForLoggingBeforeParseFailsClosedOnParseError() throws Exception {
        StmtExecutor executor = new StmtExecutor(connectContext,
                "CREATE EXTERNAL RESOURCE \"broken_ai_resource\" PROPERTIES (\"ai.api_key\" = \""
                        + AI_RESOURCE_LOG_SECRET + "\"");

        Method getStmtForLoggingBeforeParse = StmtExecutor.class.getDeclaredMethod("getStmtForLoggingBeforeParse");
        getStmtForLoggingBeforeParse.setAccessible(true);
        Assertions.assertEquals(MASKED_STMT_FALLBACK, getStmtForLoggingBeforeParse.invoke(executor));
    }

    private void createResource(String sql) throws Exception {
        connectContext.getState().reset();
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, sql);
        stmtExecutor.execute();
        Assertions.assertEquals(QueryState.MysqlStateType.OK, connectContext.getState().getStateType());
    }

    // Use unique resource names to keep log-masking tests isolated across the PER_CLASS test fixture.
    private static String newAiResourceName() {
        return "ai_resource_log_test_" + System.nanoTime();
    }

    // Build resource SQL with a caller-provided name so tests do not share catalog state.
    private static String buildCreateAiResourceSql(String resourceName, String apiKey) {
        return "CREATE EXTERNAL RESOURCE \"" + resourceName + "\"\n"
                + "PROPERTIES\n"
                + "(\n"
                + "   \"type\" = \"ai\",\n"
                + "   \"ai.provider_type\" = \"openai\",\n"
                + "   \"ai.endpoint\" = \"https://api.test\",\n"
                + "   \"ai.model_name\" = \"gpt-test\",\n"
                + "   \"ai.api_key\" = \"" + apiKey + "\"\n"
                + ");";
    }
}
