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

package org.apache.doris.nereids;

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.utframe.TestWithFeService;

import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

class ExternalSplitPlanningTest extends TestWithFeService {
    @Test
    void mixedScansReleaseOnlyPlannerOwnedLocksAndCancelAbandonedSources() throws Exception {
        createDatabase("split_planning_test");
        connectContext.setDatabase("split_planning_test");
        createTable("create table split_planning_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createTable("create table split_planning_test.replacement (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        Database database = Env.getCurrentInternalCatalog().getDbNullable("split_planning_test");
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        OlapTable replacement = (OlapTable) database.getTableNullable("replacement");
        StmtExecutor originalExecutor = connectContext.getExecutor();
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        SummaryProfile profile = new SummaryProfile();
        Mockito.when(executor.getSummaryProfile()).thenReturn(profile);
        connectContext.setExecutor(executor);
        connectContext.setStartTime();
        try (StatementContext statement = new StatementContext(connectContext, new OriginStatement("select 1", 0))) {
            statement.setTables(Map.of(List.of("internal", "split_planning_test", "fact"), fact));
            statement.getStopwatch().start();
            OlapScanNode internal = Mockito.mock(OlapScanNode.class);
            Mockito.doAnswer(invocation -> {
                Assertions.assertTrue(statement.hasTableLocks());
                return null;
            }).when(internal).finalizeForNereids();
            PluginDrivenScanNode hive = createScan(statement, "hive", true);
            PluginDrivenScanNode paimon = createScan(statement, "paimon", true);
            PluginDrivenScanNode iceberg = createScan(statement, "iceberg", true);
            PluginDrivenScanNode hudi = createScan(statement, "hudi", true);
            PluginDrivenScanNode jdbc = createScan(statement, "jdbc", true);
            List<PluginDrivenScanNode> externalScans = List.of(hive, paimon, iceberg, hudi, jdbc);
            List<ScanNode> mixedScans = List.of(internal, hive, paimon, iceberg, hudi, jdbc);

            Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.OFF,
                    connectContext.getSessionVariable().getExternalScanSplitOutsideLockMode());
            for (PluginDrivenScanNode scan : externalScans) {
                expectLockState(scan, statement, true);
            }
            statement.lock();
            ExternalSplitPlanning.finalizeScans(statement, mixedScans);
            Assertions.assertEquals(-1, profile.getExternalSplitOutsideLockTime());
            Assertions.assertEquals(-1, profile.getOlapReadLockReacquireTimeMs());
            Assertions.assertFalse(JsonParser.parseString(profile.getPlanTime()).getAsJsonObject()
                    .has("reacquire_olap_read_locks"));

            for (String invalid : List.of("HIVE", "PAIMON", "ALL", "true")) {
                Assertions.assertThrows(DdlException.class, () -> setMode(invalid), invalid);
            }
            setMode("on");
            Assertions.assertEquals(SessionVariable.ExternalScanSplitOutsideLockMode.ON,
                    connectContext.getSessionVariable().getExternalScanSplitOutsideLockMode());
            PluginDrivenScanNode unsupported = createScan(statement, "unsupported", false);
            expectLockState(unsupported, statement, true);
            ExternalSplitPlanning.finalizeScans(statement, List.of(internal, hive, paimon, iceberg, hudi, jdbc, unsupported));
            Assertions.assertEquals(-1, profile.getExternalSplitOutsideLockTime());

            fact.readLock();
            try {
                ExternalSplitPlanning.finalizeScans(statement, mixedScans);
                Assertions.assertEquals(2, fact.getPlanningReadLockHoldCount());
                Assertions.assertEquals(-1, profile.getExternalSplitOutsideLockTime());
            } finally {
                fact.readUnlock();
            }

            for (PluginDrivenScanNode scan : externalScans) {
                expectLockState(scan, statement, false);
            }
            ExternalSplitPlanning.finalizeScans(statement, mixedScans);
            Assertions.assertTrue(statement.hasTableLocks());
            Assertions.assertTrue(profile.getExternalSplitOutsideLockTime() >= 0);
            Assertions.assertTrue(profile.getOlapReadLockReacquireTimeMs() >= 0);
            Assertions.assertTrue(statement.getStopwatch().isRunning());

            statement.getStopwatch().stop();
            ExternalSplitPlanning.finalizeScans(statement, mixedScans);
            Assertions.assertFalse(statement.getStopwatch().isRunning());
            Assertions.assertTrue(statement.hasTableLocks());
            statement.getStopwatch().start();

            Mockito.doAnswer(invocation -> {
                Assertions.assertFalse(statement.hasTableLocks());
                CompletableFuture.runAsync(() -> {
                    Assertions.assertTrue(fact.tryWriteLock(0, TimeUnit.MILLISECONDS));
                    fact.writeUnlock();
                }).get(5, TimeUnit.SECONDS);
                return null;
            }).when(hive).finalizeForNereids();
            Assertions.assertThrows(NereidsPlanner.RetryExternalSplitPlanning.class,
                    () -> ExternalSplitPlanning.finalizeScans(statement, mixedScans));
            verifyStopped(externalScans, 1);
            Assertions.assertFalse(statement.hasTableLocks());

            statement.lock();
            UserException failure = new UserException("Cannot enumerate external files");
            Mockito.doThrow(failure).when(hive).finalizeForNereids();
            RuntimeException thrown = Assertions.assertThrows(RuntimeException.class,
                    () -> ExternalSplitPlanning.finalizeScans(statement, mixedScans));
            Assertions.assertSame(failure, thrown.getCause());
            verifyStopped(externalScans, 2);
            Assertions.assertFalse(statement.hasTableLocks());

            statement.lock();
            Mockito.doAnswer(invocation -> {
                CompletableFuture.runAsync(() -> {
                    try {
                        Env.getCurrentEnv().getAlterInstance()
                                .processReplaceTable(database, fact, "replacement", true, false);
                    } catch (UserException e) {
                        throw new CompletionException(e);
                    }
                }).get(5, TimeUnit.SECONDS);
                return null;
            }).when(hive).finalizeForNereids();
            Assertions.assertThrows(NereidsPlanner.RetryExternalSplitPlanning.class,
                    () -> ExternalSplitPlanning.finalizeScans(statement, mixedScans));
            Assertions.assertSame(replacement, database.getTableNullable("fact"));
            verifyStopped(externalScans, 3);
            Assertions.assertFalse(statement.hasTableLocks());
        } finally {
            setMode("OFF");
            connectContext.setExecutor(originalExecutor);
        }
    }

    @Test
    void reacquisitionTimesOutAndReleasesTheEarlierTableLock() throws Exception {
        createDatabase("split_reacquire_test");
        connectContext.setDatabase("split_reacquire_test");
        createTable("create table split_reacquire_test.first_fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        createTable("create table split_reacquire_test.blocked_fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        Database database = Env.getCurrentInternalCatalog().getDbNullable("split_reacquire_test");
        OlapTable first = (OlapTable) database.getTableNullable("first_fact");
        OlapTable blocked = (OlapTable) database.getTableNullable("blocked_fact");
        Assertions.assertTrue(first.getId() < blocked.getId());
        StmtExecutor previousExecutor = connectContext.getExecutor();
        int previousTimeout = connectContext.getSessionVariable().getQueryTimeoutS();
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        SummaryProfile profile = new SummaryProfile();
        Mockito.when(executor.getSummaryProfile()).thenReturn(profile);
        connectContext.setExecutor(executor);
        connectContext.getSessionVariable().setQueryTimeoutS(1);
        setMode("ON");

        CountDownLatch startWriter = new CountDownLatch(1);
        CountDownLatch writerLocked = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);
        CompletableFuture<Void> writer = holdWriteLock(blocked, startWriter, writerLocked, releaseWriter, 5);

        try (StatementContext statement = new StatementContext(connectContext, new OriginStatement("select 1", 0))) {
            statement.setTables(Map.of(List.of("first_fact"), first, List.of("blocked_fact"), blocked));
            statement.lock();
            OlapScanNode internal = Mockito.mock(OlapScanNode.class);
            PluginDrivenScanNode external = createScan(statement, "hive", true);
            Mockito.doAnswer(invocation -> {
                startWriter.countDown();
                Assertions.assertTrue(writerLocked.await(3, TimeUnit.SECONDS));
                return null;
            }).when(external).finalizeForNereids();

            statement.getStopwatch().start();
            connectContext.setStartTime();
            AnalysisException failure = Assertions.assertTimeout(Duration.ofSeconds(4), () ->
                    Assertions.assertThrows(AnalysisException.class,
                            () -> ExternalSplitPlanning.finalizeScans(statement, List.of(internal, external))));
            Assertions.assertEquals("Query timed out during external split planning", failure.getMessage());
            Assertions.assertTrue(profile.getOlapReadLockReacquireTimeMs() > 0);
            Assertions.assertFalse(statement.hasTableLocks());
            Assertions.assertEquals(0, first.getPlanningReadLockHoldCount());
            Mockito.verify(external).stop();
        } finally {
            releaseWriter.countDown();
            startWriter.countDown();
            connectContext.getSessionVariable().setQueryTimeoutS(previousTimeout);
            connectContext.setExecutor(previousExecutor);
            setMode("OFF");
            writer.get(6, TimeUnit.SECONDS);
        }
    }

    @Test
    void reacquisitionDistinguishesCancellationFromTheTimeoutWatchdog() throws Exception {
        ConnectContext context = new ConnectContext();
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        context.setExecutor(executor);
        AtomicReference<Status> pendingReason = new AtomicReference<>();
        Mockito.when(executor.getPendingCancelReason()).thenAnswer(call -> pendingReason.get());

        for (Status reason : List.of(Status.CANCELLED, Status.TIMEOUT)) {
            pendingReason.set(null);
            OlapTable blocked = Mockito.mock(OlapTable.class);
            Mockito.when(blocked.needReadLockWhenPlan()).thenReturn(true);
            Mockito.when(blocked.tryReadLockInterruptibly(Mockito.anyLong(), Mockito.eq(TimeUnit.NANOSECONDS)))
                    .thenAnswer(call -> {
                        pendingReason.set(reason);
                        return false;
                    });
            try (StatementContext statement = new StatementContext(context, new OriginStatement("select 1", 0))) {
                statement.setTables(Map.of(List.of("blocked_fact"), blocked));
                AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                        () -> ExternalSplitPlanning.lockWithinQueryDeadline(statement));
                Assertions.assertEquals(reason == Status.TIMEOUT
                                ? "Query timed out during external split planning"
                                : "Query cancelled during external split planning",
                        failure.getMessage());
                Assertions.assertFalse(statement.hasTableLocks());
            }
        }
    }

    @Test
    void fallbackKeepsOriginalDeadlineWhenASecondWriterTakesTheLock() throws Exception {
        createDatabase("split_fallback_test");
        connectContext.setDatabase("split_fallback_test");
        createTable("create table split_fallback_test.fact (id int) duplicate key(id) "
                + "distributed by hash(id) buckets 1 properties('replication_num' = '1')");
        Database database = Env.getCurrentInternalCatalog().getDbNullable("split_fallback_test");
        OlapTable fact = (OlapTable) database.getTableNullable("fact");
        String sql = "select id from split_fallback_test.fact";
        StmtExecutor previousExecutor = connectContext.getExecutor();
        StatementContext previousStatement = connectContext.getStatementContext();
        int previousTimeout = connectContext.getSessionVariable().getQueryTimeoutS();
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        SummaryProfile profile = Mockito.spy(new SummaryProfile());
        Mockito.when(executor.getSummaryProfile()).thenReturn(profile);
        connectContext.setExecutor(executor);
        connectContext.getSessionVariable().setQueryTimeoutS(3);
        setMode("ON");

        CompletableFuture<Void> secondWriter = null;
        CountDownLatch releaseSecondWriter = new CountDownLatch(1);
        try (StatementContext first = new StatementContext(connectContext, new OriginStatement(sql, 0))) {
            connectContext.setStatementContext(first);
            first.setTables(Map.of(List.of("internal", "split_fallback_test", "fact"), fact));
            first.lock();
            OlapScanNode internal = Mockito.mock(OlapScanNode.class);
            PluginDrivenScanNode external = createScan(first, "hive", true);
            Mockito.doAnswer(call -> {
                CompletableFuture.runAsync(() -> {
                    Assertions.assertTrue(fact.tryWriteLock(1, TimeUnit.SECONDS));
                    fact.writeUnlock();
                }).get(2, TimeUnit.SECONDS);
                return null;
            }).when(external).finalizeForNereids();

            first.getStopwatch().start();
            connectContext.setStartTime();
            long queryStart = connectContext.getStartTime();
            Assertions.assertThrows(NereidsPlanner.RetryExternalSplitPlanning.class,
                    () -> ExternalSplitPlanning.finalizeScans(first, List.of(internal, external)));
            Assertions.assertFalse(first.hasTableLocks());

            CountDownLatch secondWriterLocked = new CountDownLatch(1);
            secondWriter = holdWriteLock(fact, new CountDownLatch(0), secondWriterLocked, releaseSecondWriter, 7);
            Assertions.assertTrue(secondWriterLocked.await(2, TimeUnit.SECONDS));

            LogicalPlanAdapter reparsed = (LogicalPlanAdapter) new NereidsParser()
                    .parseSQL(sql, connectContext.getSessionVariable()).get(0);
            reparsed.setOrigStmt(new OriginStatement(sql, 0));
            try (StatementContext retry = reparsed.getStatementContext()) {
                connectContext.setStatementContext(retry);
                retry.setParsedStatement(reparsed);
                NereidsPlanner fallback = NereidsPlanner.forExternalSplitFallback(retry);
                AnalysisException failure = Assertions.assertTimeout(Duration.ofSeconds(5), () ->
                        Assertions.assertThrows(AnalysisException.class,
                                () -> fallback.plan(reparsed, connectContext.getSessionVariable().toThrift())));
                Mockito.verify(profile).setNereidsLockTableStartTime(Mockito.anyLong());
                Assertions.assertEquals("Query timed out during external split planning", failure.getMessage());
                Assertions.assertEquals(queryStart, connectContext.getStartTime());
                Assertions.assertFalse(retry.hasTableLocks());
                Assertions.assertFalse(secondWriter.isDone());
            }
        } finally {
            releaseSecondWriter.countDown();
            connectContext.setStatementContext(previousStatement);
            connectContext.getSessionVariable().setQueryTimeoutS(previousTimeout);
            connectContext.setExecutor(previousExecutor);
            setMode("OFF");
            if (secondWriter != null) {
                secondWriter.get(8, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void expiredFallbackSkipsTableCollection() throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = Mockito.spy(new ConnectContext());
        context.getSessionVariable().setQueryTimeoutS(1);
        long queryStart = System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(2);
        Mockito.doReturn(queryStart).when(context).getStartTime();
        // The timeout watchdog has not yet published a cancellation status.
        context.setExecutor(Mockito.mock(StmtExecutor.class));
        context.setThreadLocalInfo();
        String sql = "select * from unreachable_catalog.remote_db.dimension";
        OriginStatement origin = new OriginStatement(sql, 0);

        try (StatementContext retry = new StatementContext(context, origin)) {
            context.setStatementContext(retry);
            LogicalPlanAdapter adapter = new LogicalPlanAdapter(new NereidsParser().parseSingle(sql), retry);
            adapter.setOrigStmt(origin);
            retry.setParsedStatement(adapter);
            NereidsPlanner fallback = NereidsPlanner.forExternalSplitFallback(retry);

            // Entering collection would resolve the catalog and fail on the missing relation.
            AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                    () -> fallback.plan(adapter, context.getSessionVariable().toThrift()));
            Assertions.assertEquals("Query timed out during external split planning", failure.getMessage());
            Assertions.assertTrue(retry.getExternalMetadataPreloadResult().isEmpty());
            Assertions.assertFalse(retry.hasTableLocks());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void fallbackPreservesLockTimingAndRestoresRuntimeFilterWaitTime(boolean explicitWait) throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        context.setCommand(MysqlCommand.COM_QUERY);
        SessionVariable variables = context.getSessionVariable();
        int defaultWait = VariableMgr.getDefaultSessionVariable().getRuntimeFilterWaitTimeMs();
        int initialWait = explicitWait ? defaultWait + 1000 : defaultWait;
        int firstEstimate = defaultWait + 2000;
        int replacementEstimate = defaultWait + 3000;
        variables.setRuntimeFilterWaitTimeMs(initialWait);
        StmtExecutor executor = new StmtExecutor(context, "select 1");
        SummaryProfile profile = executor.getSummaryProfile();
        long reacquireTimeMs = 237;

        try (MockedConstruction<NereidsPlanner> planners = Mockito.mockConstruction(NereidsPlanner.class,
                (planner, construction) -> Mockito.doAnswer(call -> {
                    if (construction.getCount() == 1) {
                        profile.setOlapReadLockReacquireTimeMs(reacquireTimeMs);
                        if (!explicitWait) {
                            variables.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS,
                                    String.valueOf(firstEstimate));
                            Assertions.assertEquals(firstEstimate, variables.getRuntimeFilterWaitTimeMs());
                        }
                        throw new NereidsPlanner.RetryExternalSplitPlanning();
                    }
                    Assertions.assertEquals(reacquireTimeMs, profile.getOlapReadLockReacquireTimeMs());
                    Assertions.assertEquals(initialWait, variables.getRuntimeFilterWaitTimeMs());
                    if (variables.getRuntimeFilterWaitTimeMs() == defaultWait) {
                        variables.setVarOnce(SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS,
                                String.valueOf(replacementEstimate));
                    }
                    return null;
                }).when(planner).plan(Mockito.any(), Mockito.any()))) {
            Deencapsulation.invoke(executor, "planQueryWithExternalSplitFallback");
            Assertions.assertEquals(2, planners.constructed().size());
            Assertions.assertEquals(explicitWait ? initialWait : replacementEstimate,
                    variables.getRuntimeFilterWaitTimeMs());
            profile.update(Map.of());
            Assertions.assertEquals("237ms",
                    profile.getExecutionSummary().getInfoString(SummaryProfile.OLAP_READ_LOCK_REACQUIRE_TIME));
            Assertions.assertEquals(reacquireTimeMs, JsonParser.parseString(profile.getPlanTime()).getAsJsonObject()
                    .get("reacquire_olap_read_locks").getAsLong());
            VariableMgr.revertSessionValue(variables);
            Assertions.assertEquals(initialWait, variables.getRuntimeFilterWaitTimeMs());
        } finally {
            context.getStatementContext().close();
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private static CompletableFuture<Void> holdWriteLock(OlapTable table, CountDownLatch start,
            CountDownLatch locked, CountDownLatch release, int maxHoldSeconds) {
        return CompletableFuture.runAsync(() -> {
            try {
                Assertions.assertTrue(start.await(5, TimeUnit.SECONDS));
                Assertions.assertTrue(table.tryWriteLock(1, TimeUnit.SECONDS));
                try {
                    locked.countDown();
                    release.await(maxHoldSeconds, TimeUnit.SECONDS);
                } finally {
                    table.writeUnlock();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            }
        });
    }

    private void setMode(String mode) throws Exception {
        VariableMgr.setVar(connectContext.getSessionVariable(),
                new SetVar(SessionVariable.EXTERNAL_SCAN_SPLIT_OUTSIDE_LOCK_MODE, new StringLiteral(mode)));
    }

    private static PluginDrivenScanNode createScan(StatementContext statement, String name, boolean supported) {
        PluginDrivenScanNode scan = Mockito.mock(PluginDrivenScanNode.class, name);
        Mockito.when(scan.supportsSplitPlanningOutsideLocks(statement)).thenReturn(supported);
        return scan;
    }

    private static void verifyStopped(List<PluginDrivenScanNode> scans, int attempts) {
        for (PluginDrivenScanNode scan : scans) {
            Mockito.verify(scan, Mockito.times(attempts)).stop();
        }
    }

    private static void expectLockState(PluginDrivenScanNode scan, StatementContext statement, boolean locked)
            throws UserException {
        Mockito.doAnswer(invocation -> {
            Assertions.assertEquals(locked, statement.hasTableLocks());
            return null;
        }).when(scan).finalizeForNereids();
    }
}
