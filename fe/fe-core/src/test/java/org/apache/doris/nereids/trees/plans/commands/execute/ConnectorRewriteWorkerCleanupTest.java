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

package org.apache.doris.nereids.trees.plans.commands.execute;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.insert.ConnectorRewriteExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.RewriteTableCommand;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.scheduler.exception.JobException;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public class ConnectorRewriteWorkerCleanupTest {

    private ConnectContext previous;
    private ConnectorRewriteGroupTask.RewriteResultCallback callback;
    private ConnectorRewriteGroupTask task;

    @BeforeEach
    public void setUp() {
        previous = ConnectContext.get();
        ConnectContext.remove();
        ExternalTable table = Mockito.mock(ExternalTable.class);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.doReturn(catalog).when(table).getCatalog();
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(table.getDbName()).thenReturn("db");
        Mockito.when(table.getName()).thenReturn("events");
        ConnectorRewriteGroup group = new ConnectorRewriteGroup(ImmutableSet.of("a.parquet"), 1, 100L, 0);
        ConnectContext parent = new ConnectContext();
        parent.getSessionVariable().setEnableSqlCache(false);
        callback = Mockito.mock(ConnectorRewriteGroupTask.RewriteResultCallback.class);
        task = new ConnectorRewriteGroupTask(group, 7L,
                Mockito.mock(ConnectorTransaction.class), table, parent, callback);
    }

    @AfterEach
    public void restoreContext() {
        if (previous == null) {
            ConnectContext.remove();
        } else {
            previous.setThreadLocalInfo();
        }
    }

    private MockedConstruction<RewriteTableCommand> mockPlanning(
            Function<ConnectContext, ConnectorRewriteExecutor> initPlan) {
        return Mockito.mockConstruction(RewriteTableCommand.class, (command, construction) ->
                Mockito.when(command.initPlan(Mockito.any(), Mockito.any())).thenAnswer(invocation -> {
                    ConnectContext context = invocation.getArgument(0);
                    Assertions.assertSame(context, ConnectContext.get());
                    return initPlan.apply(context);
                }));
    }

    @Test
    public void successfulRewriteClearsWorkerContextBeforeReportingCompletion() throws Exception {
        ScanNode scan = Mockito.mock(ScanNode.class);
        ConnectorRewriteExecutor executor = Mockito.mock(ConnectorRewriteExecutor.class);
        Mockito.when(executor.getCoordinator()).thenReturn(Mockito.mock(Coordinator.class));
        Mockito.doAnswer(invocation -> {
            Assertions.assertAll(
                    () -> Assertions.assertNull(ConnectContext.get()),
                    () -> Mockito.verify(scan).stop());
            return null;
        }).when(callback).onTaskCompleted(Mockito.anyLong());

        try (MockedConstruction<RewriteTableCommand> rewrite = mockPlanning(context -> {
            context.getStatementContext().stopScanNodeAtClose(scan);
            return executor;
        })) {
            task.execute();
            Mockito.verify(executor).executeSingleInsert(Mockito.any());
            Mockito.verify(callback).onTaskCompleted(Mockito.anyLong());
            Assertions.assertNull(ConnectContext.get());
        }
    }

    @Test
    public void planningFailureWithoutFinishCallbackClosesStatementAndRestoresContext() {
        ConnectContext scheduler = new ConnectContext();
        scheduler.setThreadLocalInfo();
        ScanNode scan = Mockito.mock(ScanNode.class);
        AutoCloseable resource = Mockito.mock(AutoCloseable.class);
        DorisConnectorException failure = new DorisConnectorException("planning failed before scan registration");
        Mockito.doAnswer(invocation -> {
            Assertions.assertAll(
                    () -> Assertions.assertSame(scheduler, ConnectContext.get()),
                    () -> Mockito.verify(scan).stop(),
                    () -> Mockito.verify(resource).close());
            return null;
        }).when(callback).onTaskFailed(Mockito.anyLong(), Mockito.same(failure));

        try (MockedConstruction<RewriteTableCommand> rewrite = mockPlanning(context -> {
            Assertions.assertNotSame(scheduler, context);
            StatementContext statement = context.getStatementContext();
            statement.stopScanNodeAtClose(scan);
            statement.getOrCreateConnectorStatementScope()
                    .computeIfAbsent("rewrite-test:metadata", () -> resource);
            throw failure;
        })) {
            JobException thrown = Assertions.assertThrows(JobException.class, task::execute);
            Assertions.assertSame(failure, thrown.getCause());
            Mockito.verify(callback).onTaskFailed(Mockito.anyLong(), Mockito.same(failure));
            Assertions.assertSame(scheduler, ConnectContext.get());
        }
    }

    @Test
    public void sinkBindingFailureReleasesWorkerScanResources() throws InterruptedException {
        CountDownLatch released = new CountDownLatch(1);
        CompletableFuture<Void> splitsFinished = new CompletableFuture<>();
        AtomicReference<StatementContext> worker = new AtomicReference<>();
        DorisConnectorException mismatch =
                new DorisConnectorException("rewrite source schema differs from write schema");
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(splitsFinished.isDone(), "stop split generation before reporting failure");
            return null;
        }).when(callback).onTaskFailed(Mockito.anyLong(), Mockito.same(mismatch));

        try (MockedConstruction<RewriteTableCommand> rewrite = mockPlanning(context -> {
            worker.set(context.getStatementContext());
            ConnectorStatementScope scope = context.getStatementContext().getOrCreateConnectorStatementScope();
            scope.computeIfAbsent("rewrite-test:borrowed-table",
                    () -> (AutoCloseable) released::countDown);
            String queryId = DebugUtil.printId(context.queryId());
            // Batch planning registers split shutdown before retaining the connector scope.
            QeProcessorImpl.INSTANCE.registerQueryFinishCallback(
                    queryId, () -> splitsFinished.complete(null));
            ConnectorSession session = Mockito.mock(ConnectorSession.class);
            Mockito.when(session.getQueryId()).thenReturn(queryId);
            Mockito.when(session.getStatementScope()).thenReturn(scope);
            SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
            Mockito.when(assignment.getTerminationFuture()).thenReturn(splitsFinished);
            Object cleanup = Deencapsulation.invoke(
                    PluginDrivenScanNode.class, "registerQueryFinishCleanup", session);
            Deencapsulation.invoke(cleanup, "waitFor", assignment);
            throw mismatch;
        })) {
            JobException failure = Assertions.assertThrows(JobException.class, task::execute);
            Assertions.assertSame(mismatch, failure.getCause());
            Mockito.verify(callback).onTaskFailed(Mockito.anyLong(), Mockito.same(mismatch));
            Assertions.assertTrue(released.await(5, TimeUnit.SECONDS),
                    "failed sink binding must release the retained scan scope");
        } finally {
            StatementContext statement = worker.get();
            if (statement != null) {
                QeProcessorImpl.INSTANCE.finishQueryCallbacks(statement.getConnectContext().queryId());
                statement.close();
            }
        }
    }
}
