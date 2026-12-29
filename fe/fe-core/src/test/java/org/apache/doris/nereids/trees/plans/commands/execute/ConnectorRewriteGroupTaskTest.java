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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.trees.plans.commands.insert.ConnectorRewriteExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.RewriteTableCommand;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.scheduler.exception.JobException;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Guards the cancellation/publication handoff of {@link ConnectorRewriteGroupTask}. The distributed write
 * path needs a live cluster, but the handoff itself is unit-testable: a queued task must report its
 * cancellation through the collector, and a cancel that lands after the executor is published must reach it.
 */
public class ConnectorRewriteGroupTaskTest {

    private ConnectorRewriteGroupTask newTask(
            AtomicBoolean completed,
            AtomicReference<Long> failedId,
            AtomicReference<Exception> failure) {
        ConnectorRewriteGroup group = new ConnectorRewriteGroup(
                ImmutableSet.of("s3://bucket/table/a.parquet"), 1, 1024L, 0);
        return new ConnectorRewriteGroupTask(
                group,
                7L,
                Mockito.mock(ConnectorTransaction.class),
                Mockito.mock(ExternalTable.class),
                Mockito.mock(ConnectContext.class),
                new ConnectorRewriteGroupTask.RewriteResultCallback() {
                    @Override
                    public void onTaskCompleted(Long taskId) {
                        completed.set(true);
                    }

                    @Override
                    public void onTaskFailed(Long taskId, Exception error) {
                        failedId.set(taskId);
                        failure.set(error);
                    }
                });
    }

    @Test
    public void onlyTrackedGroupsExposeLineageForTheTargetTable() throws Exception {
        var paths = ImmutableSet.of("part.parquet");
        checkRewriteContext(new ConnectorRewriteGroup(paths, 1, 1024L, 0, "group-1", true), Outcome.SUCCESS);
        checkRewriteContext(new ConnectorRewriteGroup(paths, 1, 1024L, 0, "group-2", false), Outcome.SUCCESS);
        checkRewriteContext(new ConnectorRewriteGroup(paths, 1, 1024L, 0), Outcome.SUCCESS);
    }

    @Test
    public void failedAndCancelledGroupsRestoreTheWorkerContext() throws Exception {
        var tracked = new ConnectorRewriteGroup(ImmutableSet.of("part.parquet"), 1, 1024L, 0, "group-1", true);
        checkRewriteContext(tracked, Outcome.PLAN_FAILURE);
        checkRewriteContext(tracked, Outcome.CANCEL);
    }

    private enum Outcome {
        SUCCESS, PLAN_FAILURE, CANCEL
    }

    private void checkRewriteContext(ConnectorRewriteGroup group, Outcome outcome) throws Exception {
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogs = Mockito.mock(CatalogMgr.class);
        InternalCatalog internal = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(internal);
        Mockito.when(internal.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogs);
        Mockito.when(catalogs.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(internal);
        // ConnectContext.setDatabase maps the optional database to its numeric ID.
        Mockito.when(internal.getDb(Mockito.anyString())).thenReturn(Optional.empty());
        ExternalTable table = Mockito.mock(ExternalTable.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(table.getId()).thenReturn(99L);
        Mockito.when(table.getCatalog().getName()).thenReturn("catalog");
        Mockito.when(table.getDbName()).thenReturn("db");
        Mockito.when(table.getName()).thenReturn("target");
        ConnectorTransaction tx = Mockito.mock(ConnectorTransaction.class);
        ConnectorRewriteExecutor writer = Mockito.mock(ConnectorRewriteExecutor.class);
        Mockito.when(writer.getCoordinator()).thenReturn(Mockito.mock(Coordinator.class));

        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            ConnectContext parent = new ConnectContext();
            parent.getSessionVariable().setEnableSqlCache(false);
            parent.setSyntheticWriteColTargetTableId(101L);
            var task = new ConnectorRewriteGroupTask(group, 7L, tx, table, parent, null);

            // Observe the real group context at the planner boundary without scheduling a BE write.
            Answer<ConnectorRewriteExecutor> planGroup = invocation -> {
                ConnectContext ctx = invocation.getArgument(0);
                Assertions.assertSame(ctx, ConnectContext.get());
                Assertions.assertNotSame(parent, ctx);
                Assertions.assertFalse(ctx.needsSyntheticWriteColForTable(101L));
                Assertions.assertEquals(group.isIncludeSyntheticPassthrough(), ctx.needsSyntheticWriteColForTable(99L));
                Assertions.assertSame(tx, ctx.getStatementContext().getRewriteSharedTransaction());
                Assertions.assertEquals(group.getGroupId(), ctx.getStatementContext().getRewriteGroupId());
                if (outcome == Outcome.PLAN_FAILURE) {
                    throw new IllegalStateException("injected planning failure");
                }
                if (outcome == Outcome.CANCEL) {
                    task.cancel();
                    StmtExecutor executor = invocation.getArgument(1);
                    Assertions.assertNotNull(executor.getPendingCancelReason());
                    ctx.getState().setError("cancelled during rewrite");
                }
                return writer;
            };
            try (AutoCloseConnectContext worker = new AutoCloseConnectContext(parent);
                    MockedConstruction<RewriteTableCommand> plans = Mockito.mockConstruction(
                            RewriteTableCommand.class, (plan, ignored) ->
                                    Mockito.when(plan.initPlan(Mockito.any(), Mockito.any())).thenAnswer(planGroup))) {
                if (outcome == Outcome.SUCCESS) {
                    task.execute();
                    Mockito.verify(writer).executeSingleInsert(Mockito.any());
                } else {
                    var failure = Assertions.assertThrows(JobException.class, task::execute);
                    String message = outcome == Outcome.CANCEL
                            ? "cancelled during rewrite" : "injected planning failure";
                    Assertions.assertTrue(failure.getMessage().contains(message), failure::getMessage);
                }
                Assertions.assertEquals(1, plans.constructed().size());
                Assertions.assertSame(worker.connectContext, ConnectContext.get());
                Assertions.assertTrue(parent.needsSyntheticWriteColForTable(101L));
            }
        }
    }

    @Test
    public void queuedCancellationIsReportedToTheCollector() throws Exception {
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Long> failedId = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        ConnectorRewriteGroupTask task = newTask(completed, failedId, failure);

        // Cancelled while still queued: the scheduler may still invoke execute().
        task.cancel();
        Assertions.assertThrows(JobException.class, task::execute);

        Assertions.assertFalse(completed.get(), "a cancelled task must never report completion");
        Assertions.assertEquals(task.getId(), failedId.get(), "the collector must be told this task failed");
        Assertions.assertNotNull(failure.get());
    }

    @Test
    public void cancelAfterExecutorPublicationCancelsTheExecutor() throws Exception {
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Long> failedId = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        ConnectorRewriteGroupTask task = newTask(completed, failedId, failure);

        // Simulate a running task whose executor has been published.
        StmtExecutor stmtExecutor = Mockito.mock(StmtExecutor.class);
        Deencapsulation.setField(task, "stmtExecutor", stmtExecutor);

        task.cancel();

        Mockito.verify(stmtExecutor).cancel(Mockito.any(Status.class));
        Assertions.assertFalse(completed.get());
    }

    @Test
    public void cancelAfterFinishIsIgnored() throws Exception {
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Long> failedId = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        ConnectorRewriteGroupTask task = newTask(completed, failedId, failure);
        ((AtomicBoolean) Deencapsulation.getField(task, "isFinished")).set(true);
        StmtExecutor stmtExecutor = Mockito.mock(StmtExecutor.class);
        Deencapsulation.setField(task, "stmtExecutor", stmtExecutor);

        task.cancel();

        Mockito.verify(stmtExecutor, Mockito.never()).cancel(Mockito.any(Status.class));
    }
}
