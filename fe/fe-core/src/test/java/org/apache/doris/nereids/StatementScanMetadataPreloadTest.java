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

import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.DescriptorToThriftConverter;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.connector.ConnectorSessionBuilder;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.ExternalRowCountCache;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.rules.analysis.PreloadExternalMetadata;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

class StatementScanMetadataPreloadTest {
    @Test
    void preparesHandleSchemaAndSynchronousEstimatesBeforeInternalLockInEachAttempt() throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnablePreloadExternalMetadata(true);
        context.getSessionVariable().fetchHiveRowCountSync = true;
        context.setThreadLocalInfo();
        ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        TableIf internal = Mockito.mock(TableIf.class);
        Mockito.when(internal.needReadLockWhenPlan()).thenReturn(true);
        Mockito.when(internal.tryReadLock(1, TimeUnit.MINUTES)).thenAnswer(call -> {
            lock.readLock().lock();
            return true;
        });
        Mockito.doAnswer(call -> {
            lock.readLock().unlock();
            return null;
        }).when(internal).readUnlock();

        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        PluginDrivenExternalDatabase database = Mockito.mock(PluginDrivenExternalDatabase.class);
        Mockito.when(catalog.getId()).thenReturn(21L);
        Mockito.when(catalog.getName()).thenReturn("jdbc_catalog");
        Mockito.when(catalog.getDbOrAnalysisException("remote_db")).thenReturn(database);
        Mockito.when(database.getId()).thenReturn(22L);
        Mockito.when(database.getFullName()).thenReturn("remote_db");
        Mockito.when(database.getRemoteName()).thenReturn("remote_db");
        Mockito.when(catalog.buildConnectorSession()).thenAnswer(call ->
                ConnectorSessionBuilder.create().withCatalogId(21L)
                        .withStatementScope(context.getStatementContext().getOrCreateConnectorStatementScope()).build());
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(connector.getCapabilities()).thenReturn(Set.of(ConnectorCapability.SUPPORTS_METADATA_PRELOAD,
                ConnectorCapability.SUPPORTS_STATEMENT_SCAN_METADATA_PRELOAD));
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        ConnectorTableHandle first = Mockito.mock(ConnectorTableHandle.class);
        ConnectorTableHandle replacement = Mockito.mock(ConnectorTableHandle.class);
        AtomicReference<ConnectorTableHandle> currentRemoteHandle = new AtomicReference<>(first);
        Mockito.doAnswer(call -> {
            assertWriterCanTakeLock(lock);
            return Optional.ofNullable(currentRemoteHandle.get());
        }).when(metadata).getTableHandle(Mockito.any(), Mockito.eq("remote_db"), Mockito.eq("dimension"));
        Mockito.doAnswer(call -> {
            assertWriterCanTakeLock(lock);
            ConnectorColumn oldColumn = new ConnectorColumn("old_column", ConnectorType.of("INT"),
                    null, true, null);
            ConnectorColumn newColumn = new ConnectorColumn("new_column", ConnectorType.of("INT"),
                    null, true, null);
            List<ConnectorColumn> columns = call.getArgument(1) == first
                    ? List.of(oldColumn) : List.of(newColumn, oldColumn);
            return new ConnectorTableSchema("dimension", columns, "JDBC", Map.of());
        }).when(metadata).getTableSchema(Mockito.any(), Mockito.any());

        Mockito.doAnswer(call -> new TTableDescriptor(23L, TTableType.JDBC_TABLE,
                call.getArgument(5), 0, "dimension", "remote_db"))
                .when(metadata).buildTableDescriptor(Mockito.any(), Mockito.eq(23L), Mockito.eq("dimension"),
                        Mockito.eq("remote_db"), Mockito.eq("dimension"), Mockito.anyInt(), Mockito.eq(21L));

        ExternalRowCountCache counts = Mockito.mock(ExternalRowCountCache.class);
        Mockito.when(counts.getCachedRowCount(21L, 22L, 23L, true)).thenAnswer(call -> {
            assertWriterCanTakeLock(lock);
            return 123L;
        });
        Env env = Mockito.mock(Env.class);
        ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);
        Mockito.when(caches.getRowCountCache()).thenReturn(counts);
        PluginDrivenExternalTable table = new PluginDrivenExternalTable(23L, "dimension", "dimension", catalog,
                database);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            checkAttempt(context, internal, table, catalog, metadata, first, List.of("old_column"));
            // The replacement has another column, while the shared cache still has the old schema.
            SchemaCacheValue oldSchema = Mockito.mock(SchemaCacheValue.class);
            Mockito.when(oldSchema.getSchema()).thenReturn(List.of(new Column("old_column", Type.INT)));
            Mockito.when(caches.getSchemaCacheValue(Mockito.same(table), Mockito.any()))
                    .thenReturn(Optional.of(oldSchema));
            currentRemoteHandle.set(replacement);
            checkAttempt(context, internal, table, catalog, metadata, replacement, List.of("new_column", "old_column"));
            currentRemoteHandle.set(null);
            try (StatementContext statement = new StatementContext(context, new OriginStatement("select 1", 0))) {
                context.setStatementContext(statement);
                statement.setPrepareStatementScanMetadata(true);
                Assertions.assertTrue(table.preloadStatementScanMetadata(false));
                IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class, table::toThrift);
                Assertions.assertEquals("Prepared schema missing for jdbc_catalog.remote_db.dimension",
                        failure.getMessage());
            }
            Mockito.verify(caches, Mockito.never()).getSchemaCacheValue(Mockito.same(table), Mockito.any());
            Mockito.verify(metadata, Mockito.times(3))
                    .getTableHandle(Mockito.any(), Mockito.eq("remote_db"), Mockito.eq("dimension"));
            Mockito.verify(metadata, Mockito.times(2)).getTableSchema(Mockito.any(), Mockito.any());
            Mockito.verify(counts, Mockito.times(2)).getCachedRowCount(21L, 22L, 23L, true);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void unpreparedSchemaLookupDoesNotOpenAConnectorScope() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        PluginDrivenExternalDatabase database = Mockito.mock(PluginDrivenExternalDatabase.class);
        Mockito.when(database.getFullName()).thenReturn("catalog_db");
        Mockito.when(database.getRemoteName()).thenReturn("catalog_db");
        PluginDrivenExternalTable table = new PluginDrivenExternalTable(31L, "dimension", "dimension", catalog,
                database);
        ExternalMetaCacheMgr caches = Mockito.mock(ExternalMetaCacheMgr.class);
        SchemaCacheValue cachedSchema = Mockito.mock(SchemaCacheValue.class);
        Mockito.when(caches.getSchemaCacheValue(Mockito.same(table), Mockito.any()))
                .thenReturn(Optional.of(cachedSchema));
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(caches);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                StatementContext statement = new StatementContext(context, new OriginStatement("select 1", 0))) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            context.setStatementContext(statement);
            statement.setPrepareStatementScanMetadata(true);
            Assertions.assertSame(cachedSchema, table.getSchemaCacheValue().orElseThrow());
            Assertions.assertSame(ConnectorStatementScope.NONE, statement.getConnectorStatementScopeIfPresent());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private static void checkAttempt(ConnectContext context, TableIf internal, PluginDrivenExternalTable table,
            PluginDrivenExternalCatalog catalog, ConnectorMetadata metadata, ConnectorTableHandle handle,
            List<String> columns) {
        try (StatementContext statement = new StatementContext(context, new OriginStatement("select 1", 0))) {
            context.setStatementContext(statement);
            statement.setPrepareStatementScanMetadata(true);
            statement.setTables(Map.of(List.of("internal", "db", "fact"), internal));
            statement.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());

            Assertions.assertTrue(new PreloadExternalMetadata().executePreload(statement).isExecuted());
            statement.lock();
            Assertions.assertTrue(statement.hasTableLocks());
            ConnectorSession scanSession = catalog.buildConnectorSession();
            Assertions.assertSame(handle, table.resolveConnectorTableHandle(scanSession, metadata).orElseThrow());
            Assertions.assertEquals(columns, table.getFullSchema().stream().map(Column::getName).toList());
            Assertions.assertEquals(123L, table.getRowCount());
            statement.releasePlannerResources();

            DescriptorTable descriptors = new DescriptorTable();
            descriptors.createTupleDescriptor().setTable(table);
            List<TTableDescriptor> thrift = DescriptorToThriftConverter.toThrift(descriptors).getTableDescriptors();
            Assertions.assertEquals(1, thrift.size());
            Assertions.assertEquals(columns.size(), thrift.get(0).getNumCols());
        }
    }

    private static void assertWriterCanTakeLock(ReentrantReadWriteLock lock) throws Exception {
        CompletableFuture.runAsync(() -> {
            Assertions.assertTrue(lock.writeLock().tryLock(), "JDBC metadata must not wait under the OLAP lock");
            lock.writeLock().unlock();
        }).get(5, TimeUnit.SECONDS);
    }
}
