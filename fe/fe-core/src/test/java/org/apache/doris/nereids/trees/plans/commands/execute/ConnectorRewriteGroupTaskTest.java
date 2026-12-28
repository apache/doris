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
import org.apache.doris.common.cache.NereidsSqlCacheManager;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.ConnectorSessionBuilder;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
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
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.util.RelationUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.scheduler.exception.JobException;
import org.apache.doris.thrift.TQueryOptions;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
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
    public void writerTargetReachesChildQueryOptionsWithoutChangingTheCaller() {
        long callerTarget = 256L * 1024 * 1024;
        long rewriteTarget = 5L * 1024 * 1024 * 1024;
        SessionVariable callerVariables = new SessionVariable();
        callerVariables.setIcebergWriteTargetFileSizeBytes(callerTarget);
        callerVariables.parallelPipelineTaskNum = 1;
        ConnectContext caller = Mockito.mock(ConnectContext.class);
        Mockito.when(caller.getSessionVariable()).thenReturn(callerVariables);
        Mockito.when(caller.getDatabase()).thenReturn("rewrite_db");

        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(catalog.getDb("rewrite_db")).thenReturn(Optional.empty());
        Mockito.when(catalogMgr.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(catalog);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getSqlCacheManager()).thenReturn(new NereidsSqlCacheManager());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            for (OptionalLong target : List.of(OptionalLong.of(rewriteTarget), OptionalLong.empty())) {
                ConnectorRewriteGroup group = new ConnectorRewriteGroup(
                        ImmutableSet.of("s3://bucket/table/a.parquet"), 1, 1024L, 0, target);
                ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, 7L,
                        Mockito.mock(ConnectorTransaction.class), Mockito.mock(ExternalTable.class), caller, null);
                ConnectContext child = Deencapsulation.invoke(task, "buildConnectContext");

                Assertions.assertNotSame(callerVariables, child.getSessionVariable());
                TQueryOptions options = child.getSessionVariable().toThrift();
                Assertions.assertTrue(options.isSetIcebergWriteTargetFileSizeBytes());
                Assertions.assertEquals(target.orElse(callerTarget), options.getIcebergWriteTargetFileSizeBytes());
                Assertions.assertEquals(callerTarget, callerVariables.getIcebergWriteTargetFileSizeBytes());
            }
        } finally {
            ConnectContext.remove();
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
        ConnectContext parent = new ConnectContext();
        parent.setStatementContext(new StatementContext(parent, null));
        parent.getStatementContext().setSnapshot(new MvccTableInfo(table), snapshot);
        ConnectContext previous = ConnectContext.get();
        try {
            ConnectorTransaction transaction = Mockito.mock(ConnectorTransaction.class);
            for (int i = 0; i < 2; i++) {
                ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, 7L,
                        transaction, table, parent, null);
                ConnectContext context = Deencapsulation.invoke(task, "buildConnectContext");
                Assertions.assertSame(transaction,
                        ConnectorSessionBuilder.from(context).build().getCurrentTransaction().orElseThrow());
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
    public void cancellationDuringPartitionLoadingStopsPlanning() {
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
        parent.setStatementContext(new StatementContext(parent, null));
        parent.getStatementContext().setSnapshot(new MvccTableInfo(table), snapshot);
        parent.getSessionVariable().enableIcebergInternalPartitionPruning = true;
        ConnectorRewriteGroupTask task = new ConnectorRewriteGroupTask(group, 7L,
                Mockito.mock(ConnectorTransaction.class), table, parent, null);

        AtomicReference<StatementContext> workerStatement = new AtomicReference<>();
        PluginDrivenMvccSnapshot groupSnapshot = new PluginDrivenMvccSnapshot(
                identity, Collections.emptyMap(), Collections.emptyMap());
        Mockito.when(table.loadSnapshot(Optional.empty(), Optional.empty(), Optional.of(snapshot)))
                .thenAnswer(invocation -> {
                    ConnectContext worker = ConnectContext.get();
                    Assertions.assertTrue(worker.getSessionVariable().enableIcebergInternalPartitionPruning);
                    StatementContext statementContext = worker.getStatementContext();
                    workerStatement.set(statementContext);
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
}
