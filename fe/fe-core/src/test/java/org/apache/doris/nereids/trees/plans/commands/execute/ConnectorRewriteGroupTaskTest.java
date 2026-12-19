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

import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Status;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.ConnectorStatementScopeImpl;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.insert.RewriteTableCommand;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.scheduler.exception.JobException;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Guards the cancellation/publication handoff of {@link ConnectorRewriteGroupTask}. The distributed write
 * path needs a live cluster, but the handoff itself is unit-testable: a queued task must report its
 * cancellation through the collector, and a cancel that lands after the executor is published must reach it.
 */
public class ConnectorRewriteGroupTaskTest {

    @Test
    public void groupAnalysisKeepsTheOperationSnapshotAndSchema() {
        ExternalTable table = Mockito.mock(ExternalTable.class,
                Mockito.withSettings().extraInterfaces(MvccTable.class));
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("catalog");
        ConnectorMvccSnapshot identity = ConnectorMvccSnapshot.builder().snapshotId(100L).schemaId(7L).build();
        SchemaCacheValue schema = new SchemaCacheValue(Collections.emptyList());
        PluginDrivenMvccSnapshot snapshot = PluginDrivenMvccSnapshot.deferred(identity);
        PluginDrivenMvccSnapshot groupSnapshot = new PluginDrivenMvccSnapshot(
                identity, Collections.emptyMap(), Collections.emptyMap(), schema);
        Mockito.when(((MvccTable) table).loadSnapshot(Optional.empty(), Optional.empty(), Optional.of(snapshot)))
                .thenReturn(groupSnapshot);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorTableHandle input = Mockito.mock(ConnectorTableHandle.class);
        ConnectorTableHandle pinned = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(metadata.applySnapshot(session, input, identity)).thenReturn(pinned);
        ConnectorRewriteGroup group = new ConnectorRewriteGroup(ImmutableSet.of("a.parquet"), 1, 100L, 0);
        ConnectContext previous = ConnectContext.get();
        try {
            for (int i = 0; i < 2; i++) {
                ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, 7L,
                        Mockito.mock(ConnectorTransaction.class), table, new ConnectContext(),
                        Optional.of(snapshot), null);
                ConnectContext context = Deencapsulation.invoke(task, "buildConnectContext");
                // Each worker loads its own projection from the retained version.
                context.getStatementContext().loadSnapshots(table, Optional.empty(), Optional.empty());
                Optional<MvccSnapshot> read = MvccUtil.getSnapshotFromContext(
                        table, Optional.empty(), Optional.empty());
                Assertions.assertSame(groupSnapshot, read.orElseThrow(AssertionError::new));
                Assertions.assertSame(schema, ((PluginDrivenMvccSnapshot) read.get()).getPinnedSchema());
                Assertions.assertSame(pinned, PluginDrivenScanNode.applyMvccSnapshotPin(
                        metadata, session, input, read));
            }
            Mockito.verify((MvccTable) table, Mockito.times(2))
                    .loadSnapshot(Optional.empty(), Optional.empty(), Optional.of(snapshot));
            Mockito.verify((MvccTable) table, Mockito.never()).loadSnapshot(Mockito.any(), Mockito.any());
            Mockito.verify(metadata, Mockito.times(2)).applySnapshot(session, input, identity);
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void cancellationDuringPartitionLoadingClosesTheWorkerScope() {
        PluginDrivenMvccExternalTable table = Mockito.mock(PluginDrivenMvccExternalTable.class);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(table.getDbName()).thenReturn("db");
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.doReturn(catalog).when(table).getCatalog();
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getName()).thenReturn("catalog");
        List<String> name = List.of("catalog", "db", "events");
        ConnectorMvccSnapshot identity = ConnectorMvccSnapshot.builder().snapshotId(100L).schemaId(7L).build();
        PluginDrivenMvccSnapshot snapshot = PluginDrivenMvccSnapshot.deferred(identity);
        ConnectorRewriteGroup group = new ConnectorRewriteGroup(ImmutableSet.of("a.parquet"), 1, 100L, 0);
        ConnectContext parent = new ConnectContext();
        parent.getSessionVariable().setEnableSqlCache(false);
        parent.getSessionVariable().enableIcebergInternalPartitionPruning = true;
        ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, 7L,
                Mockito.mock(ConnectorTransaction.class), table, parent, Optional.of(snapshot), null);

        AtomicBoolean released = new AtomicBoolean(false);
        AtomicReference<StatementContext> workerStatement = new AtomicReference<>();
        PluginDrivenMvccSnapshot groupSnapshot = new PluginDrivenMvccSnapshot(
                identity, Collections.emptyMap(), Collections.emptyMap());
        Mockito.when(table.loadSnapshot(Optional.empty(), Optional.empty(), Optional.of(snapshot)))
                .thenAnswer(invocation -> {
                    ConnectContext worker = ConnectContext.get();
                    Assertions.assertTrue(worker.getSessionVariable().enableIcebergInternalPartitionPruning);
                    StatementContext statementContext = worker.getStatementContext();
                    workerStatement.set(statementContext);
                    statementContext.getOrCreateConnectorStatementScope().computeIfAbsent(
                            "rewrite-test:borrowed-table", () -> (AutoCloseable) () -> released.set(true));
                    task.cancel();
                    return groupSnapshot;
                });
        Env env = Mockito.mock(Env.class);
        InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(internalCatalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
        CatalogMgr catalogManager = Mockito.mock(CatalogMgr.class);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogManager);
        Mockito.when(catalogManager.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(internalCatalog);
        Mockito.when(internalCatalog.getDb(Mockito.anyString())).thenReturn(Optional.empty());
        AccessControllerManager privileges = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.getAccessManager()).thenReturn(privileges);
        Mockito.when(privileges.checkTblPriv(Mockito.any(ConnectContext.class),
                Mockito.eq("catalog"), Mockito.eq("db"), Mockito.eq("events"), Mockito.eq(PrivPredicate.LOAD)))
                .thenReturn(true);

        ConnectContext previous = ConnectContext.get();
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<RelationUtil> relations = Mockito.mockStatic(RelationUtil.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            relations.when(() -> RelationUtil.getQualifierName(Mockito.any(ConnectContext.class), Mockito.eq(name)))
                    .thenReturn(name);
            relations.when(() -> RelationUtil.getTable(name, env, Optional.empty())).thenReturn(table);

            JobException failure = Assertions.assertThrows(JobException.class, task::execute);
            Assertions.assertTrue(failure.getMessage().contains("Rewrite is cancelled"), failure::getMessage);
            Assertions.assertTrue(released.get(), "early cancellation must release the acquired table");
            Assertions.assertSame(groupSnapshot, workerStatement.get()
                    .getSnapshot(table, Optional.empty(), Optional.empty()).orElseThrow());
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void sinkBindingFailureReleasesWorkerScanResources() throws InterruptedException {
        ExternalTable table = Mockito.mock(ExternalTable.class);
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.doReturn(catalog).when(table).getCatalog();
        Mockito.when(catalog.getName()).thenReturn("catalog");
        Mockito.when(table.getDbName()).thenReturn("db");
        Mockito.when(table.getName()).thenReturn("events");
        ConnectorRewriteGroup group = new ConnectorRewriteGroup(ImmutableSet.of("a.parquet"), 1, 100L, 0);
        ConnectContext parent = new ConnectContext();
        parent.getSessionVariable().setEnableSqlCache(false);
        CountDownLatch released = new CountDownLatch(1);
        CompletableFuture<Void> splitsFinished = new CompletableFuture<>();
        AtomicReference<ConnectContext> worker = new AtomicReference<>();
        DorisConnectorException mismatch =
                new DorisConnectorException("rewrite source schema differs from write schema");
        ConnectorRewriteGroupTask.RewriteResultCallback callback =
                Mockito.mock(ConnectorRewriteGroupTask.RewriteResultCallback.class);
        Mockito.doAnswer(invocation -> {
            Assertions.assertTrue(splitsFinished.isDone(), "stop split generation before reporting failure");
            return null;
        }).when(callback).onTaskFailed(Mockito.anyLong(), Mockito.same(mismatch));
        ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, 7L,
                Mockito.mock(ConnectorTransaction.class), table, parent, Optional.empty(), callback);

        ConnectContext previous = ConnectContext.get();
        try (MockedConstruction<RewriteTableCommand> rewrite = Mockito.mockConstruction(RewriteTableCommand.class,
                (command, construction) -> Mockito.when(command.initPlan(Mockito.any(), Mockito.any()))
                        .thenAnswer(invocation -> {
                            ConnectContext context = invocation.getArgument(0);
                            worker.set(context);
                            ConnectorStatementScopeImpl scope = (ConnectorStatementScopeImpl)
                                    context.getStatementContext().getOrCreateConnectorStatementScope();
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
                        }))) {
            JobException failure = Assertions.assertThrows(JobException.class, task::execute);
            Assertions.assertSame(mismatch, failure.getCause());
            Mockito.verify(callback).onTaskFailed(Mockito.anyLong(), Mockito.same(mismatch));
            Assertions.assertTrue(released.await(5, TimeUnit.SECONDS),
                    "failed sink binding must release the retained scan scope");
        } finally {
            ConnectContext context = worker.get();
            if (context != null) {
                QeProcessorImpl.INSTANCE.finishQueryCallbacks(context.queryId());
                context.getStatementContext().closeConnectorStatementScope();
            }
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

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
                Optional.empty(),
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
