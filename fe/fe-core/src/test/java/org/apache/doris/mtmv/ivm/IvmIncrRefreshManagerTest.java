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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class IvmIncrRefreshManagerTest {

    @Test
    public void testRefreshContextRejectsNulls() {
        MTMV mtmv = mockMtmv();
        Assertions.assertThrows(NullPointerException.class,
                () -> new IvmIncrRefreshContext(null, new ConnectContext(), null, false));
        Assertions.assertThrows(NullPointerException.class,
                () -> new IvmIncrRefreshContext(mtmv, null, null, false));
    }

    @Test
    public void testRefreshContextCarriesExecutorConsumer() {
        MTMV mtmv = mockMtmv();
        org.apache.doris.qe.StmtExecutor executor = Mockito.mock(org.apache.doris.qe.StmtExecutor.class);
        AtomicBoolean consumed = new AtomicBoolean(false);
        IvmIncrRefreshContext context = new IvmIncrRefreshContext(mtmv, new ConnectContext(), "audit",
                queryId -> { }, e -> consumed.set(true));

        Assertions.assertNotNull(context.getExecutorConsumer());
        context.getExecutorConsumer().accept(executor);
        Assertions.assertTrue(consumed.get());
    }

    @Test
    public void testExecuteInternalRefreshPassesExcludedTriggerTables() throws Exception {
        MTMV mtmv = mockMtmv();
        Set<TableNameInfo> excluded = Collections.singleton(new TableNameInfo("internal", "db", "dup_t"));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(excluded);
        Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT 1 AS k1");
        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(List.of("k1"));

        IvmIncrRefreshContext context = new IvmIncrRefreshContext(mtmv, new ConnectContext(), "audit",
                queryId -> { }, null);
        IvmIncrRefreshManager manager = new IvmIncrRefreshManager();

        AtomicReference<StatementContext> captured = new AtomicReference<>();
        try (MockedStatic<MTMVPlanUtil> mockedUtil = Mockito.mockStatic(MTMVPlanUtil.class)) {
            mockedUtil.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.<ConnectContext>any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenAnswer(inv -> {
                        captured.set(inv.getArgument(2));
                        return null;
                    });
            manager.executeInternalRefresh(context);
        }
        // The incremental analyze must see the MTMV's excluded trigger tables, otherwise
        // excluded base tables would be validated for changelog / key-type support.
        Assertions.assertNotNull(captured.get(), "executeCommand should have been invoked");
        Assertions.assertEquals(excluded, captured.get().getExcludedTriggerTables());
    }

    @Test
    public void testExecuteInternalRefreshPreAllocatesSequencePrefixOnlyForUniqueKeyIvm() throws Exception {
        MTMV uniqMv = mockMtmv();
        Mockito.when(uniqMv.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(uniqMv.getNextSequencePrefix()).thenReturn(42L);
        Mockito.when(uniqMv.getQuerySql()).thenReturn("SELECT 1 AS k1");
        Mockito.when(uniqMv.getInsertedColumnNames()).thenReturn(List.of("k1"));

        AtomicReference<StatementContext> capturedUniq = new AtomicReference<>();
        try (MockedStatic<MTMVPlanUtil> mockedUtil = Mockito.mockStatic(MTMVPlanUtil.class)) {
            mockedUtil.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.<ConnectContext>any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenAnswer(inv -> {
                        capturedUniq.set(inv.getArgument(2));
                        return null;
                    });
            new IvmIncrRefreshManager().executeInternalRefresh(
                    new IvmIncrRefreshContext(uniqMv, new ConnectContext(), "audit", queryId -> { }, null));
        }
        Mockito.verify(uniqMv, Mockito.times(1)).getNextSequencePrefix();
        Assertions.assertEquals(42L,
                capturedUniq.get().getIvmRewriteContext().orElseThrow().getSequencePrefix().getAsLong());

        MTMV dupMv = mockMtmv();
        Mockito.when(dupMv.isIvmUniqueKeysTable()).thenReturn(false);
        Mockito.when(dupMv.getQuerySql()).thenReturn("SELECT 1 AS k1");
        Mockito.when(dupMv.getInsertedColumnNames()).thenReturn(List.of("k1"));

        AtomicReference<StatementContext> capturedDup = new AtomicReference<>();
        try (MockedStatic<MTMVPlanUtil> mockedUtil = Mockito.mockStatic(MTMVPlanUtil.class)) {
            mockedUtil.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.<ConnectContext>any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenAnswer(inv -> {
                        capturedDup.set(inv.getArgument(2));
                        return null;
                    });
            new IvmIncrRefreshManager().executeInternalRefresh(
                    new IvmIncrRefreshContext(dupMv, new ConnectContext(), "audit", queryId -> { }, null));
        }
        Mockito.verify(dupMv, Mockito.never()).getNextSequencePrefix();
        Assertions.assertTrue(capturedDup.get().getIvmRewriteContext().orElseThrow().getSequencePrefix().isEmpty());
    }

    @Test
    public void testIncrementalRefreshParsesSetVarWithItsStatementContext() throws Exception {
        MTMV mtmv = mockMtmv();
        Mockito.when(mtmv.getQuerySql()).thenReturn("SELECT /*+ SET_VAR(query_timeout=10) */ 1 AS k1");
        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(List.of("k1"));
        ConnectContext connectContext = new ConnectContext();
        IvmIncrRefreshContext context = new IvmIncrRefreshContext(mtmv, connectContext, "audit",
                queryId -> { }, null);
        connectContext.setThreadLocalInfo();
        try (MockedStatic<MTMVPlanUtil> mockedUtil = Mockito.mockStatic(MTMVPlanUtil.class)) {
            mockedUtil.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.<ConnectContext>any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenAnswer(inv -> {
                        StatementContext stmtCtx = inv.getArgument(2);
                        Assertions.assertSame(stmtCtx, connectContext.getStatementContext());
                        Assertions.assertEquals(mtmv.getQuerySql(), stmtCtx.getOriginStatement().originStmt);
                        Assertions.assertEquals(10, connectContext.getSessionVariable().getQueryTimeoutS());
                        return null;
                    });
            new IvmIncrRefreshManager().executeInternalRefresh(context);
            mockedUtil.verify(() -> MTMVPlanUtil.executeCommand(
                    Mockito.eq(connectContext), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testManagerReturnsSuccessForEmptyBundles() throws Exception {
        MTMV mtmv = mockMtmv();
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), Collections.emptyList());
        IvmIncrRefreshResult result = manager.doRefresh(manager.context);
        Assertions.assertTrue(result.isSuccess());
        Assertions.assertFalse(manager.executeCalled);
    }

    @Test
    public void testManagerExecutesBundles() throws Exception {
        MTMV mtmv = mockMtmv();
        Command cmd = Mockito.mock(Command.class);
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), makeCommands(cmd));
        IvmIncrRefreshResult result = manager.doRefresh(manager.context);
        Assertions.assertTrue(result.isSuccess());
        Assertions.assertTrue(manager.executeCalled);
    }

    @Test
    public void testBuildInsertCommandUsesInsertedColumnNamesForIvmSink() {
        MTMV mtmv = mockMtmv();
        List<String> insertedColumns = List.of("k1", Column.IVM_ROW_ID_COL);
        Mockito.when(mtmv.getInsertedColumnNames()).thenReturn(insertedColumns);
        Mockito.when(mtmv.getQuerySql()).thenReturn("select 1 as k1, 2 as " + Column.IVM_ROW_ID_COL);

        IvmIncrRefreshManager manager = new IvmIncrRefreshManager();
        InsertIntoTableCommand command = manager.buildInsertCommand(mtmv);

        Assertions.assertInstanceOf(UnboundTableSink.class, command.getLogicalQuery());
        UnboundTableSink<?> sink = (UnboundTableSink<?>) command.getLogicalQuery();
        Assertions.assertEquals(insertedColumns, sink.getColNames());
    }

    @Test
    public void testManagerPropagatesUnknownExecutorFailure() throws Exception {
        MTMV mtmv = mockMtmv();
        Command cmd = Mockito.mock(Command.class);
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), makeCommands(cmd));
        manager.throwOnExecute = true;

        Assertions.assertThrows(RuntimeException.class, () -> manager.doRefresh(manager.context));
        Assertions.assertTrue(manager.executeCalled);
    }

    @Test
    public void testManagerReturnsFallbackWithKnownExecutionFailureReason() throws Exception {
        assertKnownExecutionFailureFallback(IvmFailureReason.MIN_MAX_BOUNDARY_HIT,
                IvmFailureClassifier.MIN_MAX_BOUNDARY_MSG_PREFIX + ": deleted row may be current MIN value");
        assertKnownExecutionFailureFallback(IvmFailureReason.BITMAP_AGG_DELETE,
                IvmFailureClassifier.BITMAP_AGG_DELETE_MSG_PREFIX);
        assertKnownExecutionFailureFallback(IvmFailureReason.NON_DETERMINISTIC_ROW_ID,
                IvmFailureClassifier.NON_DETERMINISTIC_ROW_ID_MSG_PREFIX);
    }

    @Test
    public void testNegativeAggregateCountRequiresCompleteRefresh() throws Exception {
        IvmFailureReason reason = IvmFailureReason.NEGATIVE_AGGREGATE_COUNT;
        for (String detail : List.of("negative group count", "negative hidden count for sum_score",
                "negative count for score_count")) {
            assertKnownExecutionFailureFallback(reason,
                    "(Invalid argument) " + IvmFailureClassifier.NEGATIVE_AGGREGATE_COUNT_MSG_PREFIX + detail);
        }
        Assertions.assertTrue(reason.requiresCompleteRefresh());
    }

    @Test
    public void testManagerReturnsChangelogBrokenFallbackForExpiredStreamOffset() throws Exception {
        // What planning a MIN_DELTA read throws once changelog.ttl_seconds has expired the stream offset.
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.effectiveStartTso(99L, 100L, true));
        MTMV mtmv = mockMtmv();
        Command cmd = Mockito.mock(Command.class);
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), makeCommands(cmd));
        manager.failureMessage = expired.getMessage();

        IvmIncrRefreshResult result = manager.doRefresh(manager.context);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_BROKEN, result.getFailureReason());
        // A strict refresh reports this detail, so it has to keep the offset and the cutoff.
        Assertions.assertTrue(result.getDetailMessage().contains(expired.getMessage()));
        Assertions.assertTrue(manager.executeCalled);
    }

    @Test
    public void testManagerReturnsChangelogNotEnabledFallbackOnIvmException() throws Exception {
        MTMV mtmv = mockMtmv();
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), Collections.emptyList());
        manager.throwChangelogNotEnabledOnAnalyze = true;

        IvmIncrRefreshResult result = manager.doRefresh(manager.context);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_NOT_ENABLED, result.getFailureReason());
        Assertions.assertTrue(result.getDetailMessage().contains("no_changelog"));
        Assertions.assertFalse(manager.executeCalled);
    }

    @Test
    public void testManagerReturnsPlanSignatureMismatchFallback() throws Exception {
        MTMV mtmv = mockMtmv();
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), Collections.emptyList());
        manager.planSignatureMismatch = new IvmPlanSignature("current plan", "current-signature", "plan tree");

        IvmIncrRefreshResult result = manager.doRefresh(manager.context);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertEquals(IvmFailureReason.PLAN_SIGNATURE_MISMATCH, result.getFailureReason());
    }

    @Test
    public void testManagerReturnsIvmExceptionFailureReasonWhenAnalyzeFails() throws Exception {
        MTMV mtmv = mockMtmv();
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), Collections.emptyList());
        manager.throwIvmExceptionOnAnalyze = true;

        IvmIncrRefreshResult result = manager.doRefresh(manager.context);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertEquals(IvmFailureReason.AGG_UNSUPPORTED, result.getFailureReason());
        Assertions.assertTrue(result.getDetailMessage().contains("unsupported aggregate"));
        Assertions.assertFalse(manager.executeCalled);
    }

    private void assertKnownExecutionFailureFallback(IvmFailureReason expectedReason, String detail) throws Exception {
        MTMV mtmv = mockMtmv();
        Command cmd = Mockito.mock(Command.class);
        TestIvmIncrRefreshManager manager = new TestIvmIncrRefreshManager(newContext(mtmv), makeCommands(cmd));
        manager.failureMessage = detail;

        IvmIncrRefreshResult result = manager.doRefresh(manager.context);

        Assertions.assertFalse(result.isSuccess());
        Assertions.assertEquals(expectedReason, result.getFailureReason());
        Assertions.assertTrue(manager.executeCalled);
    }

    private static IvmIncrRefreshContext newContext(MTMV mtmv) {
        return new IvmIncrRefreshContext(mtmv, new ConnectContext(), "audit", queryId -> { }, null);
    }

    private static MTMV mockMtmv() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getName()).thenReturn("mv");
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("db");
        Mockito.when(mtmv.getIvmInfo()).thenReturn(new IvmInfo());
        return mtmv;
    }

    private static List<Command> makeCommands(Command cmd) {
        return Collections.singletonList(cmd);
    }

    private static class TestIvmIncrRefreshManager extends IvmIncrRefreshManager {
        private final IvmIncrRefreshContext context;
        private final List<Command> commands;
        private boolean executeCalled;
        private boolean throwOnExecute;
        private String failureMessage;
        private boolean throwIvmExceptionOnAnalyze;
        private boolean throwChangelogNotEnabledOnAnalyze;
        private IvmPlanSignature planSignatureMismatch;

        private TestIvmIncrRefreshManager(IvmIncrRefreshContext context, List<Command> commands) {
            this.context = context;
            this.commands = commands;
        }

        @Override
        void executeInternalRefresh(IvmIncrRefreshContext ctx) throws Exception {
            if (planSignatureMismatch != null) {
                throw new IvmException(IvmFailureReason.PLAN_SIGNATURE_MISMATCH, "layout drift");
            }
            if (throwIvmExceptionOnAnalyze) {
                throw new IvmException(IvmFailureReason.AGG_UNSUPPORTED, "unsupported aggregate");
            }
            if (throwChangelogNotEnabledOnAnalyze) {
                throw new IvmException(IvmFailureReason.CHANGELOG_NOT_ENABLED,
                        "changelog is not enabled for table: no_changelog");
            }
            if (commands == null || commands.isEmpty()) {
                return;
            }
            executeCalled = true;
            if (throwOnExecute || failureMessage != null) {
                String message = failureMessage != null ? failureMessage : "executor failed";
                throw new RuntimeException(message);
            }
        }
    }
}
