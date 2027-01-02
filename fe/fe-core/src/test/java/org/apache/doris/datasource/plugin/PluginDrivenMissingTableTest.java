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

package org.apache.doris.datasource.plugin;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.RefreshManager;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.hive.HiveCatalogProperties;
import org.apache.doris.connector.hive.HiveConnectorMetadata;
import org.apache.doris.connector.hive.HiveWritePlanProvider;
import org.apache.doris.connector.hms.CachingHmsClient;
import org.apache.doris.connector.hms.HmsClientException;
import org.apache.doris.connector.hms.TestThriftHmsClient;
import org.apache.doris.connector.iceberg.IcebergCatalogOps;
import org.apache.doris.connector.iceberg.IcebergCatalogProperties;
import org.apache.doris.connector.iceberg.IcebergTableHandle;
import org.apache.doris.connector.iceberg.IcebergWritePlanProvider;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorTableNotFoundException;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.connector.spi.scan.ScanNodePropertiesResult;
import org.apache.doris.connector.spi.write.ConnectorRowLevelDmlRequest;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.datasource.CacheException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SchemaCacheKey;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.log.CatalogLog;
import org.apache.doris.datasource.log.ExternalObjectLog;
import org.apache.doris.datasource.metacache.ExternalMetaCache;
import org.apache.doris.datasource.metacache.FeMetaCacheEntry;
import org.apache.doris.datasource.metacache.IdNameIndex;
import org.apache.doris.datasource.metacache.NameCacheValue;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.datasource.split.SplitProducer;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.ShowPartitionsCommand;
import org.apache.doris.persist.TruncateTableInfo;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.tablefunction.MetadataGenerator;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/** Tests missing-table repair through real FE lookup/schema caches and a controllable connector. */
public class PluginDrivenMissingTableTest extends TestWithFeService {
    private static final AtomicLong IDS = new AtomicLong(910000);
    private final Map<String, String> remoteTables = new ConcurrentHashMap<>();
    private final Set<String> remoteViews = ConcurrentHashMap.newKeySet();
    private Connector connector;
    private ConnectorMetadata metadata;
    private TestCatalog catalog;
    private TestDatabase database;
    private final Map<String, String> remoteCache = new ConcurrentHashMap<>();
    private ExecutorService worker;
    private CountDownLatch missingStarted;
    private CountDownLatch releaseMissing;
    private AtomicBoolean blockMissing;
    private boolean mvccTables;
    private boolean partitionedTables;
    private boolean failLookup;
    private boolean failInvalidation;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDefaultCtx().setThreadLocalInfo();
    }

    @BeforeEach
    void setup() {
        mvccTables = false;
        partitionedTables = false;
        failLookup = false;
        failInvalidation = false;
        remoteTables.put("a", "old_column");
        remoteTables.put("b", "sibling_column");
        missingStarted = new CountDownLatch(1);
        releaseMissing = new CountDownLatch(1);
        blockMissing = new AtomicBoolean();
        worker = Executors.newFixedThreadPool(2);
        connector = Mockito.mock(Connector.class);
        metadata = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(metadata);
        Mockito.doAnswer(call -> {
            if (failInvalidation) {
                throw new IllegalStateException("connector cleanup failed");
            }
            remoteCache.remove(call.getArgument(1));
            return null;
        }).when(connector).invalidateTable(Mockito.anyString(), Mockito.anyString());
        Mockito.doAnswer(call -> {
            remoteCache.clear();
            return null;
        }).when(connector).invalidateDb(Mockito.anyString());
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> {
                    if (failLookup) {
                        throw new IllegalStateException("metastore timeout");
                    }
                    String name = call.getArgument(2);
                    if (remoteViews.contains(name)) {
                        return Optional.empty();
                    }
                    String column = remoteTables.get(name);
                    if (column == null) {
                        if (blockMissing.compareAndSet(true, false)) {
                            missingStarted.countDown();
                            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                        }
                        return Optional.empty();
                    }
                    return Optional.of(new Handle(name, column));
                });
        Mockito.when(metadata.viewExists(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> remoteViews.contains(call.getArgument(2)));
        Mockito.when(metadata.getTableSchema(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            Handle handle = call.getArgument(1);
            return new ConnectorTableSchema(handle.name, Collections.singletonList(new ConnectorColumn(
                    handle.column, ConnectorType.of("INT", -1, -1), "", true, null, true)),
                    null, partitionedTables
                            ? Collections.singletonMap(ConnectorTableSchema.PARTITION_COLUMNS_KEY, handle.column)
                            : Collections.emptyMap());
        });
        Mockito.when(metadata.fromRemoteColumnName(Mockito.any(), Mockito.anyString(),
                Mockito.anyString(), Mockito.anyString())).thenAnswer(call -> call.getArgument(3));
        Mockito.when(metadata.fromRemoteTableName(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> call.getArgument(2));
        Mockito.when(metadata.fromRemoteDatabaseName(Mockito.any(), Mockito.anyString()))
                .thenAnswer(call -> call.getArgument(1));
        Mockito.when(metadata.applySnapshot(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenAnswer(call -> call.getArgument(1));
        catalog = new TestCatalog(IDS.incrementAndGet());
        CatalogMgr manager = Env.getCurrentEnv().getCatalogMgr();
        manager.getIdToCatalog().put(catalog.getId(), catalog);
        Map<String, CatalogIf<?>> byName = Deencapsulation.getField(manager, "nameToCatalog");
        byName.put(catalog.getName(), catalog);
        installDatabase();
    }

    @AfterEach
    void cleanup() throws Exception {
        releaseMissing.countDown();
        worker.shutdownNow();
        Assertions.assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
        Env.getCurrentEnv().getExtMetaCacheMgr().removeCatalog(catalog.getId());
        CatalogMgr manager = Env.getCurrentEnv().getCatalogMgr();
        manager.getIdToCatalog().remove(catalog.getId());
        Map<String, CatalogIf<?>> byName = Deencapsulation.getField(manager, "nameToCatalog");
        byName.remove(catalog.getName());
        remoteTables.clear();
        remoteViews.clear();
        remoteCache.clear();
    }

    private void installDatabase() {
        catalog.setInitializedForTest(true);
        database = new TestDatabase();
        database.setInitializedForTest(true);
        catalog.addDatabaseForTest(database);
    }

    private org.apache.doris.connector.cache.MetaCache<SchemaCacheKey, SchemaCacheValue> schemas() {
        ExternalMetaCache cache = Deencapsulation.invoke(Env.getCurrentEnv().getExtMetaCacheMgr(), "engine", "default");
        return cache.entry(catalog.getId(), "schema", SchemaCacheKey.class, SchemaCacheValue.class);
    }

    private PluginDrivenExternalTable warmTarget() {
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
        PluginDrivenExternalTable table = database.getTableNullable("a");
        table.getFullSchema();
        database.getTableNullable("b").getFullSchema();
        remoteCache.put("a", "old");
        remoteCache.put("b", "sibling");
        // Keep membership/object entries hot while forcing the next schema read to consult the source.
        schemas().invalidateKey(new SchemaCacheKey(table.getOrBuildNameMapping()));
        return table;
    }

    @Test
    void showCreateFailureAfterHandleResolutionRepairsLookup() {
        PluginDrivenExternalTable old = warmTarget();
        Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            remoteTables.remove("a");
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Assertions.assertThrows(ConnectorTableNotFoundException.class, old::getShowCreateTableDdl);
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void commentFailureRepairsLookupAndKeepsEmptyDisplayValue() {
        PluginDrivenExternalTable old = warmTarget();
        remoteTables.remove("a");
        Mockito.when(metadata.getTableComment(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenThrow(new ConnectorTableNotFoundException("db", "a", null));
        Assertions.assertEquals("", old.getComment());
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
    }

    @Test
    void wideMissingRepairRetainsSiblingNumericRoute() {
        catalog.lowerCaseMode = 2;
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenExternalTable sibling = database.getTableNullable("b");
        remoteTables.remove("a");
        readMissingHandle(old);
        PluginDrivenExternalTable reloaded = database.getTableNullable(sibling.getId());
        Assertions.assertNotNull(reloaded);
        Assertions.assertNotSame(sibling, reloaded);
        Assertions.assertEquals("sibling_column", reloaded.getFullSchema().get(0).getName());
        Assertions.assertNull(database.getTableNullable(old.getId()));
    }

    @Test
    void delayedCommentMissCannotClearSameNameReplacement() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        Mockito.when(metadata.getTableComment(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> {
                    missingStarted.countDown();
                    Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                    throw new ConnectorTableNotFoundException("db", "a", null);
                });
        Future<String> result = worker.submit(() -> old.getComment());
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
        remoteTables.put("a", "replacement_column");
        new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
        PluginDrivenExternalTable replacement = database.getTableNullable("a");
        List<Column> schema = replacement.getFullSchema();
        remoteCache.put("a", "replacement");
        int loads = catalog.nameLoads.get();
        releaseMissing.countDown();
        Assertions.assertEquals("", result.get(10, TimeUnit.SECONDS));
        Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
        Assertions.assertSame(schema, replacement.getFullSchema());
        Assertions.assertEquals("replacement", remoteCache.get("a"));
        Assertions.assertEquals(loads, catalog.nameLoads.get());
    }

    @Test
    void liveViewAndOtherResourceFailuresDoNotRepairLookup() {
        PluginDrivenExternalTable old = warmTarget();
        Mockito.doThrow(new ConnectorTableNotFoundException("db", "other", null)).when(metadata)
                .getTableComment(Mockito.any(), Mockito.anyString(), Mockito.anyString());
        Assertions.assertEquals("", old.getComment());
        Assertions.assertSame(old, database.getTableNullable(old.getId()));
        Mockito.doThrow(new IllegalStateException("permission denied or missing metadata file")).when(metadata)
                .getTableComment(Mockito.any(), Mockito.anyString(), Mockito.anyString());
        Assertions.assertEquals("", old.getComment());
        Assertions.assertSame(old, database.getTableNullable(old.getId()));
        remoteViews.add("a");
        Mockito.doThrow(new ConnectorTableNotFoundException("db", "a", null)).when(metadata)
                .getTableComment(Mockito.any(), Mockito.anyString(), Mockito.anyString());
        Assertions.assertEquals("", old.getComment());
        Assertions.assertSame(old, database.getTableNullable(old.getId()));
        Assertions.assertEquals("old", remoteCache.get("a"));
        Assertions.assertEquals(1, catalog.nameLoads.get());
    }

    @Test
    void failedViewCheckDoesNotAuthorizeCleanupOrReplaceOriginalFailure() {
        PluginDrivenExternalTable old = warmTarget();
        ConnectorTableNotFoundException failure = new ConnectorTableNotFoundException("db", "a", null);
        Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenThrow(failure);
        Mockito.when(metadata.viewExists(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenThrow(new IllegalStateException("metastore timeout"));
        Assertions.assertSame(failure, Assertions.assertThrows(
                ConnectorTableNotFoundException.class, old::getShowCreateTableDdl));
        Assertions.assertEquals(1, failure.getSuppressed().length);
        Assertions.assertSame(old, database.getTableNullable(old.getId()));
    }

    @Test
    void wideRefreshProtectsReplacementPublishedBeforeItCompletes() throws Exception {
        verifyLookupRefreshProtectsReplacement(false);
    }

    @Test
    void coldTableRefreshProtectsReplacementPublishedBeforeItCompletes() throws Exception {
        verifyLookupRefreshProtectsReplacement(true);
    }

    private void verifyLookupRefreshProtectsReplacement(boolean coldTable) throws Exception {
        catalog.lowerCaseMode = 2;
        PluginDrivenExternalTable old = warmTarget();
        if (coldTable) {
            database.evictTableObjectForTest("a");
        }
        database.lookupRefreshPaused = new CountDownLatch(1);
        database.finishLookupRefresh = new CountDownLatch(1);
        Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            remoteTables.remove("a");
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Future<?> refresh = worker.submit(() -> {
            new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
            return null;
        });
        try {
            Assertions.assertTrue(database.lookupRefreshPaused.await(10, TimeUnit.SECONDS));
            PluginDrivenExternalTable replacement = database.getTableNullable("a");
            Assertions.assertNotSame(old, replacement);
            Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class,
                    replacement::getShowCreateTableDdl));
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            remoteTables.put("a", "recreated_column");
            database.finishLookupRefresh.countDown();
            refresh.get(10, TimeUnit.SECONDS);
            List<Column> freshSchema = replacement.getFullSchema();
            Assertions.assertEquals("recreated_column", freshSchema.get(0).getName());
            remoteCache.put("a", "recreated metadata");
            int loads = catalog.nameLoads.get();
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
            Assertions.assertSame(freshSchema, replacement.getFullSchema());
            Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            Assertions.assertEquals(loads, catalog.nameLoads.get());
        } finally {
            database.finishLookupRefresh.countDown();
            releaseMissing.countDown();
        }
    }

    @Test
    void overlappingLookupRefreshesKeepReplacementUnobservable() {
        PluginDrivenExternalTable table = warmTarget();
        catalog.beginTableLookupRefresh();
        catalog.beginTableLookupRefresh();
        Assertions.assertFalse(database.observeTableLookup(table, () -> { }).isPresent());
        catalog.endTableLookupRefresh();
        Assertions.assertFalse(database.observeTableLookup(table, () -> { }).isPresent());
        catalog.endTableLookupRefresh();
        Assertions.assertTrue(database.observeTableLookup(table, () -> { }).isPresent());
    }

    @Test
    void failedLookupRefreshReleasesTheDatabaseFence() {
        warmTarget();
        failInvalidation = true;
        Assertions.assertThrows(IllegalStateException.class,
                () -> new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a"));
        failInvalidation = false;
        PluginDrivenExternalTable replacement = database.getTableNullable("a");
        database.getTableNamesWithLock();
        Assertions.assertTrue(database.observeTableLookup(replacement, () -> { }).isPresent());
        remoteTables.remove("a");
        readMissingHandle(replacement);
        Assertions.assertNull(database.getTableNullable(replacement.getId()));
    }

    @Test
    void pinnedSysSchemaMissingRepairsSourceAndHonorsSessionLifecycle() throws Exception {
        verifyPinnedSysSchemaMissing(false);
    }

    @Test
    void delayedPinnedSysSchemaMissingPreservesRecreatedSource() throws Exception {
        verifyPinnedSysSchemaMissing(true);
    }

    private void verifyPinnedSysSchemaMissing(boolean recreate) throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder().snapshotId(1L).build();
        PluginDrivenMvccSnapshot pin = new PluginDrivenMvccSnapshot(snapshot,
                Collections.emptyMap(), Collections.emptyMap());
        AtomicInteger schemaSessionFinished = new AtomicInteger();
        PluginDrivenSysExternalTable sys = new PluginDrivenSysExternalTable(old, "snapshots") {
            @Override
            public Optional<MvccSnapshot> resolveScanPin(Optional<TableSnapshot> tableSnapshot,
                    Optional<TableScanParams> scanParams) {
                return Optional.of(pin);
            }

            @Override
            protected void closeSchemaSession(ConnectorSession session) {
                schemaSessionFinished.incrementAndGet();
                super.closeSchemaSession(session);
            }
        };
        Mockito.when(metadata.getSysTableHandle(Mockito.any(), Mockito.any(), Mockito.anyString()))
                .thenReturn(Optional.of(new Handle("a$snapshots", "snapshot_id")));
        Mockito.when(metadata.getTableSchema(Mockito.any(), Mockito.any(), Mockito.eq(snapshot))).thenAnswer(call -> {
            remoteTables.remove("a");
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class,
                () -> sys.getFullSchemaAt(Optional.empty(), Optional.empty())));
        try {
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            PluginDrivenExternalTable replacement = null;
            List<Column> freshSchema = null;
            if (recreate) {
                remoteTables.put("a", "recreated_column");
                new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
                replacement = database.getTableNullable("a");
                freshSchema = replacement.getFullSchema();
                remoteCache.put("a", "recreated metadata");
            }
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(1, schemaSessionFinished.get());
            if (recreate) {
                Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
                Assertions.assertSame(freshSchema, replacement.getFullSchema());
                Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            } else {
                Assertions.assertNull(database.getTableNullable(old.getId()));
                Assertions.assertNull(remoteCache.get("a"));
                Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
            }
        } finally {
            releaseMissing.countDown();
        }
    }

    @Test
    void droppedMappedRemoteDoesNotHideBehindDistinctFoldedRemote() {
        catalog.lowerCaseMode = 1;
        Mockito.when(metadata.fromRemoteTableName(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenAnswer(call -> {
                    String name = call.getArgument(2);
                    return "Foo".equals(name) ? "foo_old" : "FOO".equals(name) ? "foo_new" : name;
                });
        remoteTables.remove("a");
        remoteTables.put("Foo", "old_column");
        remoteTables.put("FOO", "new_column");
        Assertions.assertEquals(Set.of("foo_old", "foo_new", "b"), database.getTableNamesWithLock());
        PluginDrivenExternalTable old = database.getTableNullable("foo_old");
        PluginDrivenExternalTable sibling = database.getTableNullable("foo_new");
        remoteTables.remove("Foo");
        FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
        names.invalidateKey("");
        Assertions.assertEquals(Set.of("foo_new", "b"), database.getTableNamesWithLock());
        readMissingHandle(old);
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNotNull(database.getTableNullable(sibling.getId()));
        Assertions.assertEquals("FOO", database.getTableNullable("foo_new").getRemoteName());
    }

    @Test
    void sysSplitPlanningMissingRepairsSource() throws Exception {
        verifySysPlanningReadMissing(false, false);
    }

    @Test
    void delayedSysSplitPlanningMissingPreservesRecreatedSource() throws Exception {
        verifySysPlanningReadMissing(true, false);
    }

    @Test
    void sysPropertiesBeforeSplitPlanningRepairDroppedSource() throws Exception {
        verifySysPlanningReadMissing(false, true);
    }

    @Test
    void delayedSysPropertiesMissingPreservesRecreatedSource() throws Exception {
        verifySysPlanningReadMissing(true, true);
    }

    @Test
    void successfulScanPropertiesRemainMemoizedWithoutNameReload() {
        PluginDrivenExternalTable table = warmTarget();
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.getScanNodePropertiesResult(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(ScanNodePropertiesResult.of(Collections.emptyMap()));
        PluginDrivenScanNode scan = scanForProperties(table, provider);
        int loads = catalog.nameLoads.get();
        scan.getNodeExplainString("", TExplainLevel.NORMAL);
        scan.getNodeExplainString("", TExplainLevel.NORMAL);
        Mockito.verify(provider).getScanNodePropertiesResult(
                Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
        Assertions.assertSame(table, database.getTableNullable(table.getId()));
        Assertions.assertEquals(loads, catalog.nameLoads.get());
    }

    @Test
    void otherScanPropertyFailureDoesNotRetireTheSource() {
        PluginDrivenExternalTable table = warmTarget();
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        IllegalStateException denied = new IllegalStateException("permission denied");
        Mockito.when(provider.getScanNodePropertiesResult(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
                .thenThrow(denied);
        PluginDrivenScanNode scan = scanForProperties(table, provider);
        Assertions.assertSame(denied, Assertions.assertThrows(IllegalStateException.class,
                () -> scan.getNodeExplainString("", TExplainLevel.NORMAL)));
        Assertions.assertSame(table, database.getTableNullable(table.getId()));
        Assertions.assertEquals("old", remoteCache.get("a"));
    }

    private PluginDrivenScanNode scanForProperties(PluginDrivenExternalTable table,
            ConnectorScanPlanProvider provider) {
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(table);
        Mockito.when(connector.getScanPlanProvider(Mockito.any())).thenReturn(provider);
        return PluginDrivenScanNode.create(new PlanNodeId(0), tuple, false,
                new SessionVariable(), ScanContext.EMPTY, catalog, table);
    }

    private void verifySysPlanningReadMissing(boolean recreate, boolean properties) throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenSysExternalTable sys = new PluginDrivenSysExternalTable(old, "labels");
        Mockito.when(metadata.getSysTableHandle(Mockito.any(), Mockito.any(), Mockito.anyString()))
                .thenReturn(Optional.of(new Handle("a$labels", "label")));
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(sys);
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(connector.getScanPlanProvider(Mockito.any())).thenReturn(provider);
        PluginDrivenScanNode scan = PluginDrivenScanNode.create(new PlanNodeId(0), tuple, false,
                new SessionVariable(), ScanContext.EMPTY, catalog, sys);
        org.mockito.stubbing.Answer<?> missingRead = call -> {
            remoteTables.remove("a");
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new ConnectorTableNotFoundException("db", "a", null);
        };
        if (properties) {
            Mockito.when(provider.getScanNodePropertiesResult(Mockito.any(), Mockito.any(), Mockito.any(),
                    Mockito.any())).thenAnswer(missingRead);
        } else {
            Mockito.when(provider.planScan(Mockito.any(), Mockito.any())).thenAnswer(missingRead);
        }
        Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class, () -> {
            if (properties) {
                scan.getNodeExplainString("", TExplainLevel.NORMAL);
            } else {
                scan.getSplits(1);
            }
        }));
        try {
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            PluginDrivenExternalTable replacement = null;
            if (recreate) {
                remoteTables.put("a", "recreated_column");
                new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
                replacement = database.getTableNullable("a");
                replacement.getFullSchema();
                remoteCache.put("a", "recreated metadata");
            }
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            if (recreate) {
                Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
                Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            } else {
                Assertions.assertNull(database.getTableNullable(old.getId()));
                Assertions.assertNull(remoteCache.get("a"));
            }
        } finally {
            releaseMissing.countDown();
        }
    }

    @Test
    void explicitWideRefreshRetainsSiblingNumericRoute() throws Exception {
        catalog.lowerCaseMode = 2;
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenExternalTable sibling = database.getTableNullable("b");
        new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
        Assertions.assertNotNull(database.getTableNullable(sibling.getId()));
        Assertions.assertNotSame(old, database.getTableNullable("a"));
    }

    @Test
    void retainedObjectOmittedByNamesRefreshCanStillRepair() {
        PluginDrivenExternalTable old = warmTarget();
        remoteTables.remove("a");
        FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
        names.invalidateKey("");
        Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
        readMissingHandle(old);
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void omittedOldObjectCannotClearCurrentFoldedAlias() {
        catalog.lowerCaseMode = 2;
        remoteTables.put("Foo", "old_column");
        PluginDrivenExternalTable old = database.getTableNullable("foo");
        old.getFullSchema();
        remoteTables.remove("Foo");
        remoteTables.put("FOO", "replacement_column");
        FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
        names.invalidateKey("");
        PluginDrivenExternalTable replacement = database.getTableNullable("foo");
        List<Column> schema = replacement.getFullSchema();
        remoteCache.put("FOO", "replacement");
        readMissingHandle(old);
        Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
        Assertions.assertSame(schema, replacement.getFullSchema());
        Assertions.assertEquals("replacement", remoteCache.get("FOO"));
    }

    @Test
    void missingViewTextRepairsItsLookupIdentity() {
        warmTarget();
        remoteViews.add("v");
        FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
        names.invalidateKey("");
        Assertions.assertTrue(database.getTableNamesWithLock().contains("v"));
        PluginDrivenExternalTable view = database.getTableNullable("v");
        remoteCache.put("v", "view metadata");
        remoteViews.remove("v");
        Mockito.when(metadata.getViewDefinition(Mockito.any(), Mockito.anyString(), Mockito.anyString()))
                .thenThrow(new ConnectorTableNotFoundException("db", "v", null));
        Assertions.assertThrows(ConnectorTableNotFoundException.class, view::getViewText);
        Assertions.assertNull(database.getTableNullable(view.getId()));
        Assertions.assertNull(remoteCache.get("v"));
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
    }

    @Test
    void sysTableResolutionRepairsDroppedSource() {
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenSysExternalTable sys = new PluginDrivenSysExternalTable(old, "snapshots");
        remoteTables.remove("a");
        Assertions.assertFalse(sys.resolveConnectorTableHandle(catalog.buildConnectorSession(), metadata).isPresent());
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void sysHandleReadAfterBaseHandleRepairsSourceIdentity() {
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenSysExternalTable sys = new PluginDrivenSysExternalTable(old, "snapshots");
        Mockito.when(metadata.getSysTableHandle(Mockito.any(), Mockito.any(), Mockito.anyString()))
                .thenAnswer(call -> {
                    remoteTables.remove("a");
                    throw new ConnectorTableNotFoundException("db", "a", null);
                });
        Assertions.assertThrows(ConnectorTableNotFoundException.class,
                () -> sys.resolveConnectorTableHandle(catalog.buildConnectorSession(), metadata));
        Assertions.assertNull(database.getTableNullable(old.getId()));
    }

    @Test
    void mvccSnapshotReadAfterHandleRepairsDroppedSource() {
        mvccTables = true;
        PluginDrivenMvccExternalTable old = (PluginDrivenMvccExternalTable) warmTarget();
        Mockito.when(metadata.beginQuerySnapshot(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            remoteTables.remove("a");
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Assertions.assertThrows(ConnectorTableNotFoundException.class, old::loadLatestSnapshotFence);
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void scanColumnsAfterHandleRepairDroppedSource() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(old);
        PluginDrivenScanNode scan = PluginDrivenScanNode.create(new PlanNodeId(0), tuple, false,
                new SessionVariable(), ScanContext.EMPTY, catalog, old);
        Mockito.when(metadata.getColumnHandles(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            remoteTables.remove("a");
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Assertions.assertThrows(RuntimeException.class, () -> Deencapsulation.invoke(scan, "buildColumnHandles"));
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void delayedMvccMissCannotRetireSameNameReplacement() throws Exception {
        mvccTables = true;
        PluginDrivenMvccExternalTable old = (PluginDrivenMvccExternalTable) warmTarget();
        Mockito.when(metadata.beginQuerySnapshot(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Future<?> failure = worker.submit(() -> Assertions.assertThrows(
                ConnectorTableNotFoundException.class, old::loadLatestSnapshotFence));
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
        new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
        PluginDrivenExternalTable replacement = database.getTableNullable("a");
        remoteCache.put("a", "replacement");
        releaseMissing.countDown();
        failure.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
        Assertions.assertEquals("replacement", remoteCache.get("a"));
    }

    @Test
    void metadataRefreshBetweenHandleAndSnapshotReadIsProtected() {
        mvccTables = true;
        PluginDrivenMvccExternalTable old = (PluginDrivenMvccExternalTable) warmTarget();
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.anyString(), Mockito.eq("a")))
                .thenAnswer(call -> {
                    new RefreshManager().refreshTableInternal(database, old, 123L);
                    remoteCache.put("a", "refreshed metadata");
                    return Optional.of(new Handle("a", "old_column"));
                });
        Mockito.when(metadata.beginQuerySnapshot(Mockito.any(), Mockito.any()))
                .thenThrow(new ConnectorTableNotFoundException("db", "a", null));
        Assertions.assertThrows(ConnectorTableNotFoundException.class, old::loadLatestSnapshotFence);
        Assertions.assertSame(old, database.getTableNullable(old.getId()));
        Assertions.assertEquals("refreshed metadata", remoteCache.get("a"));
    }

    @Test
    void metadataRefreshAfterScanHandleProtectsTheNewState() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        tuple.setTable(old);
        PluginDrivenScanNode scan = PluginDrivenScanNode.create(new PlanNodeId(0), tuple, false,
                new SessionVariable(), ScanContext.EMPTY, catalog, old);
        new RefreshManager().refreshTableInternal(database, old, 123L);
        remoteCache.put("a", "refreshed metadata");
        Mockito.when(metadata.getColumnHandles(Mockito.any(), Mockito.any()))
                .thenThrow(new ConnectorTableNotFoundException("db", "a", null));
        Assertions.assertThrows(RuntimeException.class, () -> Deencapsulation.invoke(scan, "buildColumnHandles"));
        Assertions.assertSame(old, database.getTableNullable(old.getId()));
        Assertions.assertEquals("refreshed metadata", remoteCache.get("a"));
    }

    @Test
    void sysSchemaFailureRepairsTheSourceInsteadOfTheSyntheticName() {
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenSysExternalTable sys = new PluginDrivenSysExternalTable(old, "snapshots");
        Mockito.when(metadata.getSysTableHandle(Mockito.any(), Mockito.any(), Mockito.anyString()))
                .thenReturn(Optional.of(new Handle("a$snapshots", "metadata")));
        Mockito.doAnswer(call -> {
            remoteTables.remove("a");
            throw new ConnectorTableNotFoundException("db", "a", null);
        }).when(metadata).getTableSchema(Mockito.any(), Mockito.any());
        Assertions.assertThrows(ConnectorTableNotFoundException.class, sys::initSchema);
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void showCreateStartingDuringRefreshCannotClearTheCompletedRefresh() throws Exception {
        PluginDrivenExternalTable table = warmTarget();
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch finishRefresh = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            refreshStarted.countDown();
            Assertions.assertTrue(finishRefresh.await(10, TimeUnit.SECONDS));
            remoteCache.remove("a");
            return null;
        }).when(connector).invalidateTable(Mockito.anyString(), Mockito.anyString());
        Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenAnswer(call -> {
            remoteTables.remove("a");
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new ConnectorTableNotFoundException("db", "a", null);
        });
        Future<?> refresh = worker.submit(() -> new RefreshManager().refreshTableInternal(database, table, 123L));
        try {
            Assertions.assertTrue(refreshStarted.await(10, TimeUnit.SECONDS));
            Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class,
                    table::getShowCreateTableDdl));
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            remoteTables.put("a", "recreated_column");
            finishRefresh.countDown();
            refresh.get(10, TimeUnit.SECONDS);
            List<Column> freshSchema = table.getFullSchema();
            remoteCache.put("a", "recreated metadata");
            int loads = catalog.nameLoads.get();
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertSame(table, database.getTableNullable(table.getId()));
            Assertions.assertSame(freshSchema, table.getFullSchema());
            Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            Assertions.assertEquals(loads, catalog.nameLoads.get());
        } finally {
            finishRefresh.countDown();
            releaseMissing.countDown();
        }
    }

    @Test
    void overlappingRefreshesRemainUnobservableUntilBothFinish() throws Exception {
        PluginDrivenExternalTable table = warmTarget();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch firstFinish = new CountDownLatch(1);
        CountDownLatch secondFinish = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        Mockito.doAnswer(call -> {
            boolean first = calls.getAndIncrement() == 0;
            (first ? firstStarted : secondStarted).countDown();
            Assertions.assertTrue((first ? firstFinish : secondFinish).await(10, TimeUnit.SECONDS));
            return null;
        }).when(connector).invalidateTable(Mockito.anyString(), Mockito.anyString());
        Future<?> first = worker.submit(() -> new RefreshManager().refreshTableInternal(database, table, 123L));
        try {
            Assertions.assertTrue(firstStarted.await(10, TimeUnit.SECONDS));
            Future<?> second = worker.submit(() -> new RefreshManager().refreshTableInternal(database, table, 124L));
            Assertions.assertTrue(secondStarted.await(10, TimeUnit.SECONDS));
            Assertions.assertFalse(database.observeTableLookup(table, () -> { }).isPresent());
            firstFinish.countDown();
            first.get(10, TimeUnit.SECONDS);
            Assertions.assertFalse(database.observeTableLookup(table, () -> { }).isPresent());
            secondFinish.countDown();
            second.get(10, TimeUnit.SECONDS);
            Assertions.assertTrue(database.observeTableLookup(table, () -> { }).isPresent());
        } finally {
            firstFinish.countDown();
            secondFinish.countDown();
        }
    }

    @Test
    void failedRefreshReleasesTheObservationFence() {
        PluginDrivenExternalTable table = warmTarget();
        failInvalidation = true;
        Assertions.assertThrows(IllegalStateException.class,
                () -> new RefreshManager().refreshTableInternal(database, table, 123L));
        Assertions.assertTrue(database.observeTableLookup(table, () -> { }).isPresent());
        failInvalidation = false;
        remoteTables.remove("a");
        readMissingHandle(table);
        Assertions.assertNull(database.getTableNullable(table.getId()));
    }

    @Test
    void missingTableRepairsNamesObjectsIdsAndConnectorMetadata() {
        PluginDrivenExternalTable old = warmTarget();
        PluginDrivenExternalTable sibling = database.getTableNullable("b");
        List<Column> siblingSchema = sibling.getFullSchema();
        remoteTables.remove("a");
        Assertions.assertThrows(CacheException.class, old::getFullSchema);
        Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
        Assertions.assertNull(database.getTableNullable(old.getId()));
        Assertions.assertNull(remoteCache.get("a"));
        Assertions.assertEquals("sibling", remoteCache.get("b"));
        Assertions.assertSame(sibling, database.getTableNullable("b"));
        Assertions.assertSame(siblingSchema, sibling.getFullSchema());
    }

    @Test
    void missingHandleRepairsNamesBeforeSchemaLoading() {
        PluginDrivenExternalTable table = warmTarget();
        remoteTables.remove("a");
        ConnectorSession session = catalog.buildCrossStatementSession();
        try {
            Assertions.assertFalse(table.resolveConnectorTableHandle(session, metadata).isPresent());
        } finally {
            session.getStatementScope().closeAll();
        }
        Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
        Assertions.assertNull(database.getTableNullable(table.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @Test
    void existingViewWithoutTableHandleKeepsLookupCaches() {
        remoteViews.add("v");
        PluginDrivenExternalTable view = database.getTableNullable("v");
        Assertions.assertNotNull(view);
        remoteCache.put("v", "view metadata");
        ConnectorSession session = catalog.buildCrossStatementSession();
        try {
            Assertions.assertFalse(view.resolveConnectorTableHandle(session, metadata).isPresent());
            Assertions.assertFalse(view.resolveConnectorTableHandle(session, metadata).isPresent());
        } finally {
            session.getStatementScope().closeAll();
        }
        Assertions.assertSame(view, database.getTableNullable("v"));
        Assertions.assertSame(view, database.getTableNullable(view.getId()));
        Assertions.assertTrue(database.getTableNamesWithLock().contains("v"));
        Assertions.assertEquals("view metadata", remoteCache.get("v"));

        remoteViews.remove("v");
        readMissingHandle(view);
        Assertions.assertNull(database.getTableNullable(view.getId()));
        Assertions.assertFalse(database.getTableNamesWithLock().contains("v"));
    }

    @Test
    void guardedResolverPreservesViewClassificationBeforeTableEndpoint() {
        remoteViews.add("v");
        Assertions.assertTrue(database.getTableNamesWithLock().contains("v"));
        Mockito.when(connector.getCapabilities()).thenReturn(java.util.EnumSet.of(
                org.apache.doris.connector.spi.ConnectorCapability.SUPPORTS_VIEW));
        PluginDrivenExternalTable view = database.getTableNullable("v");
        // This fixture skips initialization; retain the classification that normal initialization resolves.
        Deencapsulation.setField(view, "isView", true);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.eq("db"), Mockito.eq("v")))
                .thenThrow(new IllegalStateException("table endpoint rejects views with a non-404 error"));
        remoteCache.put("v", "view metadata");
        readMissingHandle(view);
        Assertions.assertSame(view, database.getTableNullable(view.getId()));
        Assertions.assertEquals("view metadata", remoteCache.get("v"));
        remoteViews.remove("v");
        readMissingHandle(view);
        Assertions.assertNull(database.getTableNullable(view.getId()));
        Assertions.assertNull(remoteCache.get("v"));
        Mockito.verify(metadata, Mockito.never()).getTableHandle(Mockito.any(), Mockito.eq("db"), Mockito.eq("v"));
    }

    @Test
    void delayedMissingDoesNotInvalidateRecreatedTable() throws Exception {
        verifyDelayedMissing(false);
    }

    @Test
    void delayedMissingDoesNotInvalidateExactKeyReplacement() throws Exception {
        verifyDelayedMissing(true);
    }

    @Test
    void delayedMissingDoesNotInvalidateMetadataOnlyRefresh() throws Exception {
        PluginDrivenExternalTable table = warmTarget();
        remoteTables.remove("a");
        blockMissing.set(true);
        Future<?> missing = worker.submit(() -> readMissingHandle(table));
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));

        remoteTables.put("a", "new_column");
        new RefreshManager().refreshTableInternal(database, table, 123L);
        List<Column> refreshedSchema = table.getFullSchema();
        remoteCache.put("a", "refreshed");
        int nameLoads = catalog.nameLoads.get();

        releaseMissing.countDown();
        missing.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(table, database.getTableNullable("a"));
        Assertions.assertSame(table, database.getTableNullable(table.getId()));
        Assertions.assertSame(refreshedSchema, table.getFullSchema());
        Assertions.assertEquals("new_column", refreshedSchema.get(0).getName());
        Assertions.assertEquals("refreshed", remoteCache.get("a"));
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
        Assertions.assertEquals(nameLoads, catalog.nameLoads.get());
    }

    private void verifyDelayedMissing(boolean replaceWithoutScopeInvalidation) throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        remoteTables.remove("a");
        blockMissing.set(true);
        Future<CacheException> result = worker.submit(() -> Assertions.assertThrows(CacheException.class,
                old::getFullSchema));
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
        remoteTables.put("a", "new_column");
        PluginDrivenExternalTable replacement;
        if (replaceWithoutScopeInvalidation) {
            replacement = database.buildTableInternal("a", "a", old.getId(), catalog, database);
            database.addTableForTest(replacement);
            schemas().put(new SchemaCacheKey(replacement.getOrBuildNameMapping()), replacement.initSchema().get());
        } else {
            new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
            replacement = database.getTableNullable("a");
        }
        List<Column> newSchema = replacement.getFullSchema();
        remoteCache.put("a", "new");
        database.getTableNamesWithLock();
        int nameLoads = catalog.nameLoads.get();
        releaseMissing.countDown();
        result.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(replacement, database.getTableNullable("a"));
        Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
        Assertions.assertSame(newSchema, replacement.getFullSchema());
        Assertions.assertTrue(replacement.isObjectCreated());
        Assertions.assertEquals("new_column", newSchema.get(0).getName());
        Assertions.assertEquals("new", remoteCache.get("a"));
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
        Assertions.assertEquals(nameLoads, catalog.nameLoads.get());
    }

    @Test
    void delayedMissingDoesNotInvalidateReplacementDatabase() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        remoteTables.remove("a");
        blockMissing.set(true);
        Future<?> result = worker.submit(() -> readMissingHandle(old));
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
        remoteTables.put("a", "replacement_column");
        database = new TestDatabase();
        database.setInitializedForTest(true);
        catalog.addDatabaseForTest(database);
        PluginDrivenExternalTable replacement = database.getTableNullable("a");
        List<Column> schema = replacement.getFullSchema();
        remoteCache.put("a", "replacement");
        database.getTableNamesWithLock();
        int loads = catalog.nameLoads.get();
        releaseMissing.countDown();
        result.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(replacement, database.getTableNullable("a"));
        Assertions.assertSame(schema, replacement.getFullSchema());
        Assertions.assertEquals("replacement", remoteCache.get("a"));
        Assertions.assertEquals(loads, catalog.nameLoads.get());
    }

    @Test
    void delayedMissingDoesNotInvalidateReplacementCatalog() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        remoteTables.remove("a");
        blockMissing.set(true);
        Future<?> result = worker.submit(() -> readMissingHandle(old));
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
        long catalogId = catalog.getId();
        catalog = new TestCatalog(catalogId);
        CatalogMgr manager = Env.getCurrentEnv().getCatalogMgr();
        manager.getIdToCatalog().put(catalogId, catalog);
        Map<String, CatalogIf<?>> byName = Deencapsulation.getField(manager, "nameToCatalog");
        byName.put(catalog.getName(), catalog);
        remoteTables.put("a", "replacement_column");
        installDatabase();
        PluginDrivenExternalTable replacement = database.getTableNullable("a");
        List<Column> schema = replacement.getFullSchema();
        remoteCache.put("a", "replacement");
        database.getTableNamesWithLock();
        int loads = catalog.nameLoads.get();
        releaseMissing.countDown();
        result.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(replacement, database.getTableNullable("a"));
        Assertions.assertSame(schema, replacement.getFullSchema());
        Assertions.assertEquals("replacement", remoteCache.get("a"));
        Assertions.assertEquals(loads, catalog.nameLoads.get());
    }

    @Test
    void failedConnectorCleanupStillRemovesObservedLookup() {
        PluginDrivenExternalTable old = warmTarget();
        remoteTables.remove("a");
        failInvalidation = true;
        Assertions.assertThrows(IllegalStateException.class, () -> readMissingHandle(old));
        Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
        Assertions.assertNull(database.getTableNullable(old.getId()));
    }

    private void readMissingHandle(PluginDrivenExternalTable table) {
        ConnectorSession session = catalog.buildCrossStatementSession();
        try {
            Assertions.assertFalse(table.resolveConnectorTableHandle(session, metadata).isPresent());
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    @Test
    void changedCanonicalSpellingFencesBothExistingAndNewOldObjectReads() throws Exception {
        catalog.lowerCaseMode = 2;
        try {
            remoteTables.remove("a");
            remoteTables.put("Foo", "old_column");
            PluginDrivenExternalTable old = database.getTableNullable("foo");
            old.getFullSchema();
            schemas().invalidateKey(new SchemaCacheKey(old.getOrBuildNameMapping()));
            remoteTables.remove("Foo");
            blockMissing.set(true);
            Future<CacheException> missing = worker.submit(() -> Assertions.assertThrows(CacheException.class,
                    old::getFullSchema));
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            remoteTables.put("FOO", "new_column");
            FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
            names.invalidateKey("");
            PluginDrivenExternalTable replacement = database.getTableNullable("foo");
            Assertions.assertEquals("FOO", replacement.getName());
            List<Column> schema = replacement.getFullSchema();
            remoteCache.put("FOO", "new");
            int loads = catalog.nameLoads.get();
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertSame(replacement, database.getTableNullable("foo"));
            Assertions.assertSame(schema, replacement.getFullSchema());
            Assertions.assertEquals("new", remoteCache.get("FOO"));
            Assertions.assertEquals(loads, catalog.nameLoads.get());
            // A fresh request holding the old object must not combine it with the new names snapshot.
            ConnectorSession session = catalog.buildCrossStatementSession();
            try {
                Assertions.assertFalse(old.resolveConnectorTableHandle(session, metadata).isPresent());
            } finally {
                session.getStatementScope().closeAll();
            }
            Assertions.assertSame(replacement, database.getTableNullable("foo"));
            Assertions.assertSame(schema, replacement.getFullSchema());
            Assertions.assertEquals("new", remoteCache.get("FOO"));
        } finally {
            catalog.lowerCaseMode = 0;
        }
    }

    @Test
    void lookupFailureDoesNotRepairNamesOrEvictObjects() {
        PluginDrivenExternalTable table = warmTarget();
        remoteTables.remove("a");
        failLookup = true;
        Assertions.assertThrows(IllegalStateException.class, table::getFullSchema);
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
        Assertions.assertSame(table, database.getTableNullable(table.getId()));
        Assertions.assertEquals("old", remoteCache.get("a"));
        Assertions.assertEquals(1, catalog.nameLoads.get());
    }

    @Test
    void numericLookupCapturedBeforeRefreshRepublishesItsIdentity() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        IdNameIndex original = Deencapsulation.getField(database, "tableIdNameIndex");
        IdNameIndex index = Mockito.spy(original);
        Deencapsulation.setField(database, "tableIdNameIndex", index);
        CountDownLatch captured = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        AtomicBoolean pause = new AtomicBoolean(true);
        Mockito.doAnswer(call -> {
            String name = original.getName(old.getId());
            if (pause.compareAndSet(true, false)) {
                captured.countDown();
                Assertions.assertTrue(proceed.await(10, TimeUnit.SECONDS));
            }
            return name;
        }).when(index).getName(old.getId());
        Future<PluginDrivenExternalTable> lookup = worker.submit(() -> database.getTableNullable(old.getId()));
        try {
            Assertions.assertTrue(captured.await(10, TimeUnit.SECONDS));
            remoteTables.put("a", "new_column");
            new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
            Assertions.assertNull(original.getName(old.getId()));
            proceed.countDown();
            PluginDrivenExternalTable replacement = lookup.get(10, TimeUnit.SECONDS);
            Assertions.assertNotSame(old, replacement);
            Assertions.assertEquals("a", index.getName(old.getId()));
            Assertions.assertSame(replacement, database.getTableNullable(old.getId()));
        } finally {
            proceed.countDown();
        }
    }

    @Test
    void foldedNamesRefreshClearsHistoricalRemoteSpellings() throws Exception {
        catalog.lowerCaseMode = 1;
        remoteTables.remove("a");
        remoteTables.put("Foo", "first");
        Assertions.assertNotNull(database.getTableNullable("foo"));
        remoteCache.put("Foo", "first");
        remoteTables.remove("Foo");
        remoteTables.put("FOO", "second");
        FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
        names.invalidateKey("");
        database.evictTableObjectForTest("foo");
        PluginDrivenExternalTable second = database.getTableNullable("foo");
        Assertions.assertEquals("FOO", second.getRemoteName());
        remoteCache.put("FOO", "second");
        remoteTables.remove("FOO");
        remoteTables.put("Foo", "third");
        new RefreshManager().handleRefreshTable(catalog.getName(), "db", "foo");
        Assertions.assertTrue(remoteCache.isEmpty());
        PluginDrivenExternalTable replacement = database.getTableNullable("foo");
        Assertions.assertEquals("Foo", replacement.getRemoteName());
        Assertions.assertEquals("third", replacement.getFullSchema().get(0).getName());
    }

    @Test
    void automaticRepairClearsHistoricalCaseInsensitiveSpellings() {
        verifyAutomaticRepairClearsHistoricalSpellings(2);
    }

    @Test
    void automaticRepairClearsHistoricalFoldedSpellings() {
        verifyAutomaticRepairClearsHistoricalSpellings(1);
    }

    private void verifyAutomaticRepairClearsHistoricalSpellings(int mode) {
        catalog.lowerCaseMode = mode;
        remoteTables.remove("a");
        remoteTables.put("Foo", "first_column");
        PluginDrivenExternalTable first = database.getTableNullable("foo");
        first.getFullSchema();
        remoteCache.put("Foo", "first");
        remoteTables.remove("Foo");
        remoteTables.put("FOO", "second_column");
        FeMetaCacheEntry<String, NameCacheValue> names = Deencapsulation.getField(database, "tableNames");
        names.invalidateKey("");
        if (mode == 1) {
            database.evictTableObjectForTest("foo");
        }
        PluginDrivenExternalTable second = database.getTableNullable("foo");
        second.getFullSchema();
        remoteCache.put("FOO", "second");
        remoteTables.remove("FOO");
        remoteTables.put("Foo", "third_column");
        readMissingHandle(second);
        Assertions.assertTrue(remoteCache.isEmpty());
        PluginDrivenExternalTable third = database.getTableNullable("foo");
        Assertions.assertNotSame(first, third);
        Assertions.assertEquals("Foo", third.getRemoteName());
        Assertions.assertEquals("third_column", third.getFullSchema().get(0).getName());
    }

    @Test
    void numericLookupCannotRefillBetweenObjectAndNamesRetirement() throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        IdNameIndex original = Deencapsulation.getField(database, "tableIdNameIndex");
        IdNameIndex index = Mockito.spy(original);
        Deencapsulation.setField(database, "tableIdNameIndex", index);
        CountDownLatch captured = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch progress = new CountDownLatch(1);
        CountDownLatch finishBuild = new CountDownLatch(1);
        AtomicBoolean capture = new AtomicBoolean(true);
        database.numericBuildProgress = progress;
        database.finishNumericBuild = finishBuild;
        Mockito.doAnswer(call -> {
            String name = original.getName(old.getId());
            if (capture.compareAndSet(true, false)) {
                captured.countDown();
                Assertions.assertTrue(resume.await(10, TimeUnit.SECONDS));
            }
            return name;
        }).when(index).getName(old.getId());
        FeMetaCacheEntry<String, ExternalTable> objects =
                Mockito.spy(Deencapsulation.<FeMetaCacheEntry<String, ExternalTable>>getField(
                        database, "tables"));
        Deencapsulation.setField(database, "tables", objects);
        Mockito.doAnswer(call -> {
            Optional<FeMetaCacheEntry.Observation> observed = (Optional<FeMetaCacheEntry.Observation>) call.callRealMethod();
            FeMetaCacheEntry.Observation observation = Mockito.spy(observed.get());
            org.mockito.stubbing.Answer<Boolean> afterObjectGuard = invocation -> {
                boolean current = (boolean) invocation.callRealMethod();
                if (current) {
                    // Pause the missing repair after its object guard returns but before names retire.
                    resume.countDown();
                    Assertions.assertTrue(progress.await(10, TimeUnit.SECONDS));
                }
                return current;
            };
            Mockito.doAnswer(afterObjectGuard).when(observation).runIfCurrent(Mockito.any(BooleanSupplier.class));
            Mockito.doAnswer(afterObjectGuard).when(observation).invalidateIfCurrent(Mockito.any(BooleanSupplier.class));
            return Optional.of(observation);
        }).when(objects).observe("a", old);
        Future<PluginDrivenExternalTable> numeric = worker.submit(() -> {
            PluginDrivenExternalTable result = database.getTableNullable(old.getId());
            progress.countDown();
            return result;
        });
        try {
            Assertions.assertTrue(captured.await(10, TimeUnit.SECONDS));
            remoteTables.remove("a");
            readMissingHandle(old);
            finishBuild.countDown();
            numeric.get(10, TimeUnit.SECONDS);
            Assertions.assertNull(objects.getIfPresent("a"));
            Assertions.assertNull(original.getName(old.getId()));
            Assertions.assertEquals(Set.of("b"), database.getTableNamesWithLock());
        } finally {
            resume.countDown();
            finishBuild.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"stats", "pinned-stats", "dml", "partition-values", "mvcc", "deferred-mvcc",
            "estimate", "stream-open", "stream-next", "batch-open", "batch-next", "show-partitions",
            "show-partition-stats", "partition-names", "mtmv-mvcc", "mtmv-pin-mvcc",
            "scan-filter", "scan-filter-list", "scan-pin-mvcc", "write-columns", "write-identity", "physical-filter"})
    void remainingProviderReadsRepairConfirmedAbsence(String operation) throws Exception {
        verifyRemainingRead(operation, false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"stats", "pinned-stats", "dml", "partition-values", "mvcc", "deferred-mvcc",
            "estimate", "stream-open", "stream-next", "batch-open", "batch-next", "show-partitions",
            "show-partition-stats", "partition-names", "mtmv-mvcc", "mtmv-pin-mvcc",
            "scan-filter", "scan-filter-list", "scan-pin-mvcc", "write-columns", "write-identity", "physical-filter"})
    void delayedRemainingReadsPreserveRecreatedSource(String operation) throws Exception {
        verifyRemainingRead(operation, true);
    }

    private void verifyRemainingRead(String operation, boolean recreate) throws Exception {
        mvccTables = operation.contains("mvcc");
        partitionedTables = "partition-values".equals(operation) || mvccTables || operation.startsWith("scan-filter");
        PluginDrivenExternalTable table = warmTarget();
        org.mockito.stubbing.Answer<?> absent = call -> {
            remoteTables.remove("a");
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new ConnectorTableNotFoundException("db", "a", null);
        };
        org.junit.jupiter.api.function.Executable read;
        SplitProducer.BatchSource batch = null;
        if ("stats".equals(operation)) {
            Mockito.when(metadata.getTableStatistics(Mockito.any(), Mockito.any())).thenAnswer(absent);
            read = table::fetchRowCount;
        } else if (operation.startsWith("write-")) {
            ConnectorWritePlanProvider provider = Mockito.mock(ConnectorWritePlanProvider.class);
            Mockito.when(connector.getWritePlanProvider(Mockito.any())).thenReturn(provider);
            if ("write-columns".equals(operation)) {
                Mockito.when(provider.getWriteColumns(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
            } else {
                Mockito.when(provider.getWriteColumns(Mockito.any(), Mockito.any(), Mockito.any()))
                        .thenReturn(Optional.of(Collections.emptyList()));
                Mockito.when(provider.getWriteMetadataIdentity(Mockito.any(), Mockito.any())).thenAnswer(absent);
            }
            read = () -> table.resolveWriteColumns(Optional.empty());
        } else if ("physical-filter".equals(operation)) {
            Mockito.when(metadata.applyFilter(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
            PluginDrivenScanNode scan = scanWithPartitionPredicate(table);
            read = () -> Deencapsulation.invoke(scan, "convertPredicate");
        } else if ("pinned-stats".equals(operation)) {
            Mockito.when(metadata.getTableStatistics(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
            read = () -> Deencapsulation.invoke(table, "fetchRowCountAtSnapshot",
                    ConnectorMvccSnapshot.builder().snapshotId(1L).build());
        } else if ("dml".equals(operation)) {
            Mockito.doAnswer(absent).when(metadata).validateRowLevelDmlMode(
                    Mockito.any(), Mockito.any(), Mockito.any());
            read = () -> table.validateConnectorRowLevelDml(Mockito.mock(ConnectorRowLevelDmlRequest.class));
        } else if (operation.startsWith("show-partition") || "partition-names".equals(operation)) {
            if ("show-partition-stats".equals(operation)) {
                Mockito.when(connector.getCapabilities()).thenReturn(java.util.EnumSet.of(
                        org.apache.doris.connector.spi.ConnectorCapability.SUPPORTS_PARTITION_STATS));
                Mockito.when(metadata.listPartitions(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
            } else {
                Mockito.when(metadata.listPartitionNames(Mockito.any(), Mockito.any())).thenAnswer(absent);
            }
            read = () -> readPartitionNames(operation, table);
        } else if (partitionedTables) {
            if (mvccTables) {
                Mockito.when(metadata.beginQuerySnapshot(Mockito.any(), Mockito.any()))
                        .thenReturn(Optional.of(ConnectorMvccSnapshot.builder().snapshotId(1L).build()));
                Mockito.when(metadata.getMvccPartitionView(Mockito.any(), Mockito.any()))
                        .thenReturn(Optional.of(org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView
                                .unpartitioned()));
            }
            Mockito.when(metadata.listPartitions(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
            if ("partition-values".equals(operation)) {
                read = () -> table.getPartitionValues(Optional.empty());
            } else if (operation.startsWith("scan-filter")) {
                ConnectorExpression filter = Mockito.mock(ConnectorExpression.class);
                if ("scan-filter".equals(operation)) {
                    Mockito.when(metadata.applyFilter(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
                } else {
                    Mockito.when(metadata.applyFilter(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(call ->
                            Optional.of(new FilterApplicationResult<>(call.getArgument(1), filter, false)));
                }
                read = () -> table.applyPartitionFilterForScan(Optional.empty(), filter);
            } else if ("scan-pin-mvcc".equals(operation)) {
                Mockito.when(metadata.applySnapshot(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
                PluginDrivenMvccSnapshot pin = PluginDrivenMvccSnapshot.deferred(
                        ConnectorMvccSnapshot.builder().snapshotId(1L).build());
                read = () -> table.getNameToPartitionItemsForScan(Optional.of(pin));
            } else if ("mtmv-mvcc".equals(operation) || "mtmv-pin-mvcc".equals(operation)) {
                Mockito.when(connector.getCapabilities()).thenReturn(java.util.EnumSet.of(
                        org.apache.doris.connector.spi.ConnectorCapability.SUPPORTS_CONNECTOR_PARTITION_PRUNING));
                if ("mtmv-pin-mvcc".equals(operation)) {
                    Mockito.when(metadata.applySnapshot(Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(absent);
                }
                PluginDrivenMvccSnapshot pin = PluginDrivenMvccSnapshot.deferred(
                        ConnectorMvccSnapshot.builder().snapshotId(1L).build());
                read = () -> ((PluginDrivenMvccExternalTable) table).materializePartitionViewForMtmv(pin);
            } else if ("deferred-mvcc".equals(operation)) {
                ConnectContext ctx = ConnectContext.get();
                StatementContext previous = ctx.getStatementContext();
                PluginDrivenMvccSnapshot pin;
                try {
                    ctx.setStatementContext(new StatementContext(ctx, null));
                    Mockito.when(metadata.supportsNativePartitionPlanning(Mockito.any(), Mockito.any()))
                            .thenReturn(true);
                    pin = (PluginDrivenMvccSnapshot) ((PluginDrivenMvccExternalTable) table)
                            .loadSnapshot(Optional.empty(), Optional.empty());
                    Assertions.assertTrue(pin.hasDeferredPartitions());
                } finally {
                    ctx.setStatementContext(previous);
                }
                read = pin::getNameToPartitionItem;
            } else {
                read = () -> ((PluginDrivenMvccExternalTable) table).loadSnapshot(Optional.empty(), Optional.empty());
            }
        } else {
            ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
            PluginDrivenScanNode scan = scanForProperties(table, provider);
            if ("estimate".equals(operation)) {
                TupleDescriptor tuple = Mockito.mock(TupleDescriptor.class);
                Mockito.when(tuple.getTable()).thenReturn(table);
                Mockito.when(tuple.getSlots()).thenReturn(new ArrayList<>(
                        Collections.singletonList(Mockito.mock(SlotDescriptor.class))));
                Deencapsulation.setField(scan, "desc", tuple);
                Mockito.when(provider.streamingSplitEstimate(Mockito.any(), Mockito.any(), Mockito.any(),
                        Mockito.anyBoolean())).thenAnswer(absent);
                read = scan::isBatchMode;
            } else {
                SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
                Mockito.when(assignment.getSplitBatchSize()).thenReturn(2);
                Mockito.when(assignment.needMoreSplit()).thenReturn(true);
                Deencapsulation.setField(scan, "splitAssignment", assignment);
                ConnectorScanRequest request = ConnectorScanRequest.builder(
                        new Handle("a", "old_column"), Collections.emptyList()).build();
                if (operation.endsWith("open")) {
                    Mockito.when(provider.streamSplits(Mockito.any(), Mockito.any())).thenAnswer(absent);
                } else {
                    ConnectorSplitSource source = Mockito.mock(ConnectorSplitSource.class);
                    Mockito.when(source.hasNext()).thenAnswer(absent);
                    Mockito.when(provider.streamSplits(Mockito.any(), Mockito.any())).thenReturn(source);
                }
                if (operation.startsWith("batch")) {
                    List<SplitProducer.BatchSource> sources = Deencapsulation.invoke(scan,
                            "createPartitionBatchSources", provider, request, Collections.singletonList("p=1"), 1, 1);
                    batch = sources.get(0);
                } else {
                    batch = Deencapsulation.invoke(scan, "createStreamingBatchSource", provider, request,
                            org.apache.doris.common.profile.SummaryProfile.class);
                }
                read = batch::getNextBatch;
            }
        }
        Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class, read));
        try {
            if (!missingStarted.await(10, TimeUnit.SECONDS)) {
                missing.get(1, TimeUnit.SECONDS);
                Assertions.fail("provider read did not start: " + operation);
            }
            PluginDrivenExternalTable replacement = null;
            if (recreate) {
                remoteTables.put("a", "recreated_column");
                new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
                replacement = database.getTableNullable("a");
                replacement.getFullSchema();
                remoteCache.put("a", "recreated metadata");
            }
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            if (recreate) {
                Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
                Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            } else {
                Assertions.assertNull(database.getTableNullable(table.getId()));
                Assertions.assertNull(remoteCache.get("a"));
            }
        } finally {
            releaseMissing.countDown();
            if (batch != null) {
                batch.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"command", "replay", "metadata-replay", "rename", "db-replay", "truncate-replay"})
    void coldDatabaseRefreshProtectsPublishedReplacement(String operation) throws Exception {
        warmTarget();
        CountDownLatch refreshing = new CountDownLatch(1);
        CountDownLatch finishRefresh = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            refreshing.countDown();
            Assertions.assertTrue(finishRefresh.await(10, TimeUnit.SECONDS));
            remoteCache.clear();
            return null;
        }).when(connector).invalidateAll();
        if ("command".equals(operation)) {
            catalog.evictAfterLookup = true;
        } else {
            catalog.evictDatabase();
        }
        Future<?> refresh = worker.submit(() -> {
            RefreshManager manager = new RefreshManager();
            if ("command".equals(operation)) {
                manager.handleRefreshTable(catalog.getName(), "db", "a");
            } else if ("db-replay".equals(operation)) {
                manager.replayRefreshDb(ExternalObjectLog.createForRefreshDb(catalog.getId(), "db"));
            } else if ("truncate-replay".equals(operation)) {
                catalog.replayTruncateTable(new TruncateTableInfo(catalog.getName(), "db", "a", null, 123L));
            } else {
                ExternalObjectLog log = "rename".equals(operation)
                        ? ExternalObjectLog.createForRenameTable(catalog.getId(), "db", "a", "renamed")
                        : "metadata-replay".equals(operation)
                                ? ExternalObjectLog.createForRefreshTable(catalog.getId(), "db", "a", 123L)
                                : ExternalObjectLog.createForExplicitRefreshTable(catalog.getId(), "db", "a", 123L);
                manager.replayRefreshTable(log);
            }
            return null;
        });
        try {
            Assertions.assertTrue(refreshing.await(10, TimeUnit.SECONDS));
            database = (TestDatabase) catalog.getDbNullable("db");
            database.getTableNamesWithLock();
            PluginDrivenExternalTable replacement = database.getTableNullable("a");
            Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenAnswer(call -> {
                remoteTables.remove("a");
                missingStarted.countDown();
                Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                throw new ConnectorTableNotFoundException("db", "a", null);
            });
            Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class,
                    replacement::getShowCreateTableDdl));
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            remoteTables.put("a", "recreated_column");
            finishRefresh.countDown();
            refresh.get(10, TimeUnit.SECONDS);
            List<Column> schema = replacement.getFullSchema();
            remoteCache.put("a", "recreated metadata");
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
            Assertions.assertSame(schema, replacement.getFullSchema());
            Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
        } finally {
            finishRefresh.countDown();
            releaseMissing.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"show-partitions", "partition-names", "scan-mvcc", "eager-partitions",
            "file-estimate", "file-sample", "write-columns", "physical-filter"})
    void nativeHivePartitionAbsenceRepairsLookup(String operation) throws Exception {
        verifyNativeHivePartitionAbsence(operation, false);
    }

    @ParameterizedTest
    @ValueSource(strings = {"show-partitions", "partition-names", "scan-mvcc", "eager-partitions",
            "file-estimate", "file-sample", "write-columns", "physical-filter"})
    void delayedNativeHivePartitionAbsencePreservesRecreatedTable(String operation) throws Exception {
        verifyNativeHivePartitionAbsence(operation, true);
    }

    private void verifyNativeHivePartitionAbsence(String operation, boolean recreate) throws Exception {
        partitionedTables = true;
        mvccTables = "scan-mvcc".equals(operation);
        if (mvccTables) {
            Mockito.when(connector.getCapabilities()).thenReturn(java.util.EnumSet.of(
                    org.apache.doris.connector.spi.ConnectorCapability.SUPPORTS_CONNECTOR_PARTITION_PRUNING));
        }
        boolean previousFileEstimate = GlobalVariable.enable_get_row_count_from_file_list;
        PluginDrivenExternalTable old = warmTarget();
        AtomicBoolean freshWriteRead = new AtomicBoolean();
        IMetaStoreClient rpc = Mockito.mock(IMetaStoreClient.class);
        Mockito.when(rpc.getCurrentNotificationEventId()).thenReturn(new CurrentNotificationEventId(1L));
        Mockito.when(rpc.listPartitionsByFilter(Mockito.eq("db"), Mockito.eq("a"),
                Mockito.anyString(), Mockito.anyShort())).thenThrow(new NoSuchObjectException("table a is gone"));
        Mockito.when(rpc.tableExists("db", "a")).thenAnswer(call -> remoteTables.containsKey("a"));
        Mockito.when(rpc.getTable("db", "a")).thenAnswer(call -> {
            if (freshWriteRead.compareAndSet(true, false)) {
                remoteTables.remove("a");
                missingStarted.countDown();
                Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                throw new NoSuchObjectException("table a is gone");
            }
            String column = remoteTables.get("a");
            if (column == null) {
                throw new NoSuchObjectException("table a is gone");
            }
            Table table = new Table();
            table.setDbName("db");
            table.setTableName("a");
            table.setTableType("EXTERNAL_TABLE");
            table.setPartitionKeys(Collections.singletonList(
                    new FieldSchema("p", "int", "")));
            StorageDescriptor sd = new StorageDescriptor();
            sd.setCols(Collections.singletonList(
                    new FieldSchema(column, "int", "")));
            sd.setInputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat");
            sd.setLocation("file:///unused");
            table.setSd(sd);
            return table;
        });
        Mockito.when(rpc.listPartitionNames(Mockito.eq("db"), Mockito.eq("a"), Mockito.anyShort()))
                .thenAnswer(call -> {
                    remoteTables.remove("a");
                    missingStarted.countDown();
                    Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                    throw new NoSuchObjectException("table a is gone");
                });
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged();
                CachingHmsClient cached = new CachingHmsClient(owner,
                        new TestThriftHmsClient(rpc), Collections.emptyMap())) {
            ConnectorContext context = Mockito.mock(ConnectorContext.class);
            Mockito.doAnswer(call -> ((java.util.concurrent.Callable<?>) call.getArgument(0)).call())
                    .when(context).executeAuthenticated(Mockito.any());
            Mockito.when(context.getStorageContext()).thenReturn(Mockito.mock(ConnectorStorageContext.class));
            ConnectorMetadata hive = Mockito.spy(new HiveConnectorMetadata(cached,
                    HiveCatalogProperties.of(
                            Collections.singletonMap("hive.metastore.uris", "thrift://localhost:9083")),
                    context));
            AtomicReference<ConnectorSession> fileReadSession = new AtomicReference<>();
            if ("file-estimate".equals(operation)) {
                GlobalVariable.enable_get_row_count_from_file_list = true;
                Mockito.doAnswer(call -> {
                    fileReadSession.set(call.getArgument(0));
                    return call.callRealMethod();
                }).when(hive).getTableStatistics(Mockito.any(), Mockito.any());
            } else if ("file-sample".equals(operation)) {
                Mockito.doAnswer(call -> {
                    fileReadSession.set(call.getArgument(0));
                    return call.callRealMethod();
                }).when(hive).listFileSizes(Mockito.any(), Mockito.any());
            }
            Mockito.when(connector.getMetadata(Mockito.any())).thenReturn(hive);
            Mockito.when(connector.getWritePlanProvider(Mockito.any())).thenReturn(new HiveWritePlanProvider(cached,
                    HiveCatalogProperties.of(Collections.singletonMap(
                            "hive.metastore.uris", "thrift://localhost:9083")), context));
            ConnectorSession warm = catalog.buildCrossStatementSession();
            try {
                Assertions.assertTrue(hive.getTableHandle(warm, "db", "a").isPresent());
            } finally {
                warm.getStatementScope().closeAll();
            }
            Mockito.doAnswer(call -> {
                owner.invalidateTable("db", "a");
                remoteCache.remove("a");
                return null;
            }).when(connector).invalidateTable("db", "a");
            freshWriteRead.set("write-columns".equals(operation));
            Future<?> missing = worker.submit(() -> {
                if ("write-columns".equals(operation)) {
                    Assertions.assertThrows(DorisConnectorException.class,
                            () -> old.resolveWriteColumns(Optional.empty()));
                } else if ("file-estimate".equals(operation)) {
                    Assertions.assertEquals(-1L, old.fetchRowCount());
                } else {
                    Assertions.assertThrows(HmsClientException.class, () -> readNativeHiveConsumer(operation, old));
                }
            });
            try {
                if (!missingStarted.await(10, TimeUnit.SECONDS)) {
                    missing.get(1, TimeUnit.SECONDS);
                    Assertions.fail("native listing did not start");
                }
                // The table is physically absent, but its hot cached handle still resolves.
                cached.getTable("db", "a");
                Mockito.verify(rpc, Mockito.times("write-columns".equals(operation) ? 2 : 1))
                        .getTable("db", "a");
                PluginDrivenExternalTable replacement = null;
                List<Column> schema = null;
                if (recreate) {
                    remoteTables.put("a", "recreated_column");
                    new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
                    replacement = database.getTableNullable("a");
                    schema = replacement.getFullSchema();
                    remoteCache.put("a", "recreated metadata");
                }
                releaseMissing.countDown();
                missing.get(10, TimeUnit.SECONDS);
                if (operation.startsWith("file-")) {
                    Assertions.assertNotNull(fileReadSession.get());
                    Assertions.assertThrows(CancellationException.class, () -> fileReadSession.get().getStatementScope()
                            .computeIfAbsent("after-file-read", Object::new));
                }
                if (recreate) {
                    Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
                    Assertions.assertSame(schema, replacement.getFullSchema());
                    Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
                    Assertions.assertEquals("recreated_column", cached.getTable("db", "a").getColumns().get(0).getName());
                } else {
                    Assertions.assertNull(database.getTableNullable(old.getId()));
                    Assertions.assertNull(remoteCache.get("a"));
                    Assertions.assertThrows(HmsClientException.class,
                            () -> cached.getTable("db", "a"));
                }
            } finally {
                releaseMissing.countDown();
            }
        } finally {
            GlobalVariable.enable_get_row_count_from_file_list = previousFileEstimate;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nativeIcebergWriteAbsenceRepairsOnlyObservedSource(boolean recreate) throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        AtomicBoolean firstHandle = new AtomicBoolean(true);
        Mockito.when(metadata.getTableHandle(Mockito.any(), Mockito.eq("db"), Mockito.eq("a"))).thenAnswer(call -> {
            if (firstHandle.compareAndSet(true, false)) {
                return Optional.of(new IcebergTableHandle("db", "a"));
            }
            String column = remoteTables.get("a");
            return column == null ? Optional.empty() : Optional.of(new Handle("a", column));
        });
        IcebergCatalogOps ops = Mockito.mock(IcebergCatalogOps.class);
        Mockito.when(ops.loadTable("db", "a")).thenAnswer(call -> {
            remoteTables.remove("a");
            missingStarted.countDown();
            Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
            throw new NoSuchTableException("table db.a is gone");
        });
        ConnectorContext context = Mockito.mock(ConnectorContext.class);
        Mockito.doAnswer(call -> ((java.util.concurrent.Callable<?>) call.getArgument(0)).call())
                .when(context).executeAuthenticated(Mockito.any());
        ConnectorWritePlanProvider provider = new IcebergWritePlanProvider(IcebergCatalogProperties.of(
                Collections.singletonMap("iceberg.catalog.type", "hadoop")), ops, context);
        Mockito.when(connector.getWritePlanProvider(Mockito.any())).thenReturn(provider);
        Future<RuntimeException> missing = worker.submit(() -> Assertions.assertThrows(RuntimeException.class,
                () -> old.resolveWriteColumns(Optional.empty())));
        try {
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            PluginDrivenExternalTable replacement = null;
            List<Column> schema = null;
            if (recreate) {
                remoteTables.put("a", "recreated_column");
                new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
                replacement = database.getTableNullable("a");
                schema = replacement.getFullSchema();
                remoteCache.put("a", "recreated metadata");
            }
            releaseMissing.countDown();
            ConnectorTableNotFoundException failure = Assertions.assertInstanceOf(
                    ConnectorTableNotFoundException.class, missing.get(10, TimeUnit.SECONDS));
            Assertions.assertEquals("db", failure.getDatabaseName());
            Assertions.assertEquals("a", failure.getTableName());
            Assertions.assertTrue(org.apache.commons.lang3.exception.ExceptionUtils.getThrowableList(failure).stream()
                    .anyMatch(NoSuchTableException.class::isInstance));
            if (recreate) {
                Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
                Assertions.assertSame(schema, replacement.getFullSchema());
                Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            } else {
                Assertions.assertNull(database.getTableNullable(old.getId()));
                Assertions.assertNull(remoteCache.get("a"));
            }
            Assertions.assertEquals("sibling", remoteCache.get("b"));
        } finally {
            releaseMissing.countDown();
        }
    }

    private PluginDrivenScanNode scanWithPartitionPredicate(PluginDrivenExternalTable table) throws Exception {
        PluginDrivenScanNode scan = scanForProperties(table, Mockito.mock(ConnectorScanPlanProvider.class));
        SlotRef slot = Mockito.mock(SlotRef.class);
        Mockito.when(slot.getColumnName()).thenReturn("p");
        Mockito.when(slot.getType()).thenReturn(Type.INT);
        Deencapsulation.setField(scan, "conjuncts", new ArrayList<>(Collections.singletonList(
                new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(1L, Type.INT)))));
        return scan;
    }

    private void readNativeHiveConsumer(String operation, PluginDrivenExternalTable table) throws Exception {
        if ("scan-mvcc".equals(operation)) {
            PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) ((PluginDrivenMvccExternalTable) table)
                    .loadSnapshot(Optional.empty(), Optional.empty());
            Assertions.assertTrue(pin.isPartitionViewDeferred());
            table.getNameToPartitionItemsForScan(Optional.of(pin));
        } else if ("physical-filter".equals(operation)) {
            Deencapsulation.invoke(scanWithPartitionPredicate(table), "convertPredicate");
        } else if ("eager-partitions".equals(operation)) {
            table.getNameToPartitionItems(Optional.empty());
        } else if ("file-sample".equals(operation)) {
            table.getChunkSizes();
        } else {
            readPartitionNames(operation, table);
        }
    }

    private void readPartitionNames(String operation, PluginDrivenExternalTable table) throws Exception {
        if ("partition-names".equals(operation)) {
            Deencapsulation.invoke(MetadataGenerator.class, "dealPluginDrivenCatalog", catalog, table);
        } else {
            ShowPartitionsCommand command = new ShowPartitionsCommand(
                    new TableNameInfo(catalog.getName(), "db", "a"), null, null, -1, -1, false);
            Deencapsulation.setField(command, "catalog", catalog);
            Deencapsulation.invoke(command, "handleShowPluginDrivenTablePartitions");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"show-partitions", "partition-names"})
    void partitionNameHandleMissRepairsConfirmedAbsence(String operation) throws Exception {
        PluginDrivenExternalTable table = warmTarget();
        remoteTables.remove("a");
        if ("show-partitions".equals(operation)) {
            Assertions.assertThrows(AnalysisException.class, () -> readPartitionNames(operation, table));
        } else {
            readPartitionNames(operation, table);
        }
        Assertions.assertNull(database.getTableNullable(table.getId()));
        Assertions.assertNull(remoteCache.get("a"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"show-partitions", "partition-names"})
    void delayedPartitionNameHandleMissPreservesRecreatedSource(String operation) throws Exception {
        PluginDrivenExternalTable table = warmTarget();
        remoteTables.remove("a");
        blockMissing.set(true);
        Future<?> missing = worker.submit(() -> {
            if ("show-partitions".equals(operation)) {
                Assertions.assertThrows(AnalysisException.class, () -> readPartitionNames(operation, table));
            } else {
                readPartitionNames(operation, table);
            }
            return null;
        });
        Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
        remoteTables.put("a", "recreated_column");
        new RefreshManager().handleRefreshTable(catalog.getName(), "db", "a");
        PluginDrivenExternalTable replacement = database.getTableNullable("a");
        List<Column> schema = replacement.getFullSchema();
        remoteCache.put("a", "recreated metadata");
        releaseMissing.countDown();
        missing.get(10, TimeUnit.SECONDS);
        Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
        Assertions.assertSame(schema, replacement.getFullSchema());
        Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"mutation", "event", "metadata-replay", "truncate-replay", "cold-truncate-replay"})
    void metadataOnlyRefreshProtectsNormallyEvictedReplacement(String operation) throws Exception {
        PluginDrivenExternalTable old = warmTarget();
        int loads = catalog.nameLoads.get();
        CountDownLatch refreshing = new CountDownLatch(1);
        CountDownLatch finishRefresh = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            refreshing.countDown();
            Assertions.assertTrue(finishRefresh.await(10, TimeUnit.SECONDS));
            remoteCache.remove("a");
            return null;
        }).when(connector).invalidateTable("db", "a");
        if ("cold-truncate-replay".equals(operation)) {
            database.evictTableObjectForTest("a");
            Mockito.doAnswer(call -> {
                refreshing.countDown();
                Assertions.assertTrue(finishRefresh.await(10, TimeUnit.SECONDS));
                remoteCache.clear();
                return null;
            }).when(connector).invalidateDb("db");
        }
        Future<?> refresh = worker.submit(() -> {
            RefreshManager manager = new RefreshManager();
            if ("event".equals(operation)) {
                manager.refreshExternalTableFromEvent(catalog.getName(), "db", "a", 123L);
            } else if ("metadata-replay".equals(operation)) {
                manager.replayRefreshTable(ExternalObjectLog.createForRefreshTable(catalog.getId(), "db", "a", 123L));
            } else if (operation.endsWith("truncate-replay")) {
                catalog.replayTruncateTable(new TruncateTableInfo(catalog.getName(), "db", "a", null, 123L));
            } else {
                manager.refreshTableInternal(database, old, 123L);
            }
            return null;
        });
        try {
            Assertions.assertTrue(refreshing.await(10, TimeUnit.SECONDS));
            database.evictTableObjectForTest("a");
            PluginDrivenExternalTable replacement = database.getTableNullable("a");
            Assertions.assertNotSame(old, replacement);
            Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenAnswer(call -> {
                remoteTables.remove("a");
                missingStarted.countDown();
                Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                throw new ConnectorTableNotFoundException("db", "a", null);
            });
            Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class,
                    replacement::getShowCreateTableDdl));
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            remoteTables.put("a", "recreated_column");
            finishRefresh.countDown();
            refresh.get(10, TimeUnit.SECONDS);
            List<Column> schema = replacement.getFullSchema();
            remoteCache.put("a", "recreated metadata");
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
            Assertions.assertSame(schema, replacement.getFullSchema());
            Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
            Assertions.assertEquals(loads, catalog.nameLoads.get());
        } finally {
            finishRefresh.countDown();
            releaseMissing.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"command", "replay", "metadata-only"})
    void catalogRefreshProtectsPostRetirementReplacement(String operation) throws Exception {
        warmTarget();
        CountDownLatch retired = new CountDownLatch(1);
        CountDownLatch finishRefresh = new CountDownLatch(1);
        FeMetaCacheEntry<String, ExternalDatabase> original =
                Deencapsulation.getField(catalog, "databases");
        FeMetaCacheEntry<String, ExternalDatabase> objects = Mockito.spy(original);
        Deencapsulation.setField(catalog, "databases", objects);
        Mockito.doAnswer(call -> {
            call.callRealMethod();
            retired.countDown();
            Assertions.assertTrue(finishRefresh.await(10, TimeUnit.SECONDS));
            return null;
        }).when(objects).invalidateAll();
        Future<?> refresh = worker.submit(() -> {
            RefreshManager manager = new RefreshManager();
            if (!"replay".equals(operation)) {
                manager.handleRefreshCatalog(catalog.getName(), !"metadata-only".equals(operation));
            } else {
                manager.replayRefreshCatalog(CatalogLog.createForRefreshCatalog(catalog.getId(), true));
            }
            return null;
        });
        try {
            Assertions.assertTrue(retired.await(10, TimeUnit.SECONDS));
            database = (TestDatabase) catalog.getDbNullable("db");
            database.getTableNamesWithLock();
            PluginDrivenExternalTable replacement = database.getTableNullable("a");
            Mockito.when(metadata.renderShowCreateTableDdl(Mockito.any(), Mockito.any())).thenAnswer(call -> {
                remoteTables.remove("a");
                missingStarted.countDown();
                Assertions.assertTrue(releaseMissing.await(10, TimeUnit.SECONDS));
                throw new ConnectorTableNotFoundException("db", "a", null);
            });
            Future<?> missing = worker.submit(() -> Assertions.assertThrows(ConnectorTableNotFoundException.class,
                    replacement::getShowCreateTableDdl));
            Assertions.assertTrue(missingStarted.await(10, TimeUnit.SECONDS));
            remoteTables.put("a", "recreated_column");
            finishRefresh.countDown();
            refresh.get(10, TimeUnit.SECONDS);
            List<Column> schema = replacement.getFullSchema();
            remoteCache.put("a", "recreated metadata");
            releaseMissing.countDown();
            missing.get(10, TimeUnit.SECONDS);
            Assertions.assertSame(database, catalog.getDbNullable("db"));
            Assertions.assertSame(replacement, database.getTableNullable(replacement.getId()));
            Assertions.assertSame(schema, replacement.getFullSchema());
            Assertions.assertEquals("recreated metadata", remoteCache.get("a"));
        } finally {
            finishRefresh.countDown();
            releaseMissing.countDown();
        }
    }

    @Test
    void failedCatalogRefreshReleasesCleanupFence() {
        warmTarget();
        Mockito.doThrow(new IllegalStateException("connector refresh failed")).when(connector).invalidateAll();
        Assertions.assertThrows(IllegalStateException.class, () -> catalog.onRefreshCache(true));
        database = (TestDatabase) catalog.getDbNullable("db");
        database.getTableNamesWithLock();
        PluginDrivenExternalTable table = database.getTableNullable("a");
        remoteTables.remove("a");
        readMissingHandle(table);
        Assertions.assertNull(database.getTableNullable(table.getId()));
    }

    @Test
    void ordinaryWritesDoNotReloadNames() {
        verifyOrdinaryWrite(0);
    }

    @Test
    void foldedNameOrdinaryWritesDoNotReloadNames() {
        verifyOrdinaryWrite(1);
    }

    @Test
    void caseInsensitiveOrdinaryWritesDoNotReloadNames() {
        verifyOrdinaryWrite(2);
    }

    private void verifyOrdinaryWrite(int mode) {
        catalog.lowerCaseMode = mode;
        PluginDrivenExternalTable table = warmTarget();
        int loads = catalog.nameLoads.get();
        ConnectorWritePlanProvider provider = Mockito.mock(ConnectorWritePlanProvider.class);
        Mockito.when(connector.getWritePlanProvider(Mockito.any())).thenReturn(provider);
        Mockito.when(provider.getWriteColumns(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(Collections.emptyList()));
        Mockito.when(provider.getWriteMetadataIdentity(Mockito.any(), Mockito.any())).thenReturn("write-generation");
        Assertions.assertTrue(table.resolveWriteColumns(Optional.empty()).isPresent());
        new RefreshManager().refreshTableInternal(database, table, 123L);
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
        Assertions.assertSame(table, database.getTableNullable("a"));
        Assertions.assertEquals(loads, catalog.nameLoads.get());
    }

    @Test
    void sessionBypassDoesNotInvalidateSharedNames() {
        PluginDrivenExternalTable table = warmTarget();
        remoteTables.remove("a");
        catalog.bypassSchema = true;
        readMissingHandle(table);
        Assertions.assertEquals(Set.of("a", "b"), database.getTableNamesWithLock());
        Assertions.assertSame(table, database.getTableNullable(table.getId()));
        Assertions.assertEquals("old", remoteCache.get("a"));
    }

    private static class Handle implements ConnectorTableHandle {
        private final String name;
        private final String column;

        Handle(String name, String column) {
            this.name = name;
            this.column = column;
        }
    }

    private class TestCatalog extends PluginDrivenExternalCatalog {
        private final AtomicInteger nameLoads = new AtomicInteger();
        private boolean bypassSchema;
        private int lowerCaseMode;
        private boolean evictAfterLookup;

        void evictDatabase() {
            databases.invalidateKey("db");
        }

        @Override
        public ExternalDatabase getDbNullable(String name) {
            ExternalDatabase result = super.getDbNullable(name);
            if (evictAfterLookup) {
                evictAfterLookup = false;
                evictDatabase();
            }
            return result;
        }

        @Override
        protected ExternalDatabase buildDbForInit(String remoteDbName, String localDbName,
                long dbId, org.apache.doris.datasource.log.InitCatalogLog.Type logType, boolean checkExists) {
            TestDatabase result = new TestDatabase();
            result.setInitializedForTest(true);
            return result;
        }


        TestCatalog(long id) {
            super(id, "missing_test_" + id, "", new HashMap<>(), "", connector);
        }

        @Override
        protected void initLocalObjectsImpl() {
            // The fixture injects the connector directly instead of loading a production plugin.
        }

        @Override
        public int getLowerCaseTableNames() {
            return lowerCaseMode;
        }

        @Override
        public Connector getConnector() {
            return connector;
        }

        @Override
        protected List<String> listDatabaseNames() {
            return Collections.singletonList("db");
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext context, String dbName) {
            nameLoads.incrementAndGet();
            List<String> names = new ArrayList<>(remoteTables.keySet());
            names.addAll(remoteViews);
            return names;
        }

        @Override
        public boolean shouldBypassSchemaCache(SessionContext context) {
            return bypassSchema;
        }
    }

    private class TestDatabase extends ExternalDatabase {
        private CountDownLatch lookupRefreshPaused;
        private CountDownLatch finishLookupRefresh;

        @Override
        public void invalidateTableLookup(String tableName) {
            super.invalidateTableLookup(tableName);
            if (lookupRefreshPaused != null) {
                lookupRefreshPaused.countDown();
                try {
                    Assertions.assertTrue(finishLookupRefresh.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
        }

        private CountDownLatch numericBuildProgress;
        private CountDownLatch finishNumericBuild;

        TestDatabase() {
            super(catalog, Util.genIdByName(catalog.getName(), "db"), "db", "db");
        }

        @Override
        public PluginDrivenExternalTable getTableNullable(String name) {
            return (PluginDrivenExternalTable) super.getTableNullable(name);
        }

        @Override
        public PluginDrivenExternalTable getTableNullable(long id) {
            return (PluginDrivenExternalTable) super.getTableNullable(id);
        }

        @Override
        protected PluginDrivenExternalTable buildTableInternal(String remoteName, String localName, long id,
                ExternalCatalog owner, ExternalDatabase db) {
            if (numericBuildProgress != null) {
                numericBuildProgress.countDown();
                try {
                    Assertions.assertTrue(finishNumericBuild.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
            if (mvccTables) {
                return new PluginDrivenMvccExternalTable(id, localName, remoteName, owner, db) {
                    @Override
                    protected synchronized void makeSureInitialized() {
                        objectCreated = true;
                    }
                };
            }
            return new PluginDrivenExternalTable(id, localName, remoteName, owner, db) {
                @Override
                protected synchronized void makeSureInitialized() {
                    // The fixture registers this database explicitly; connector schema loading remains real.
                    objectCreated = true;
                }
            };
        }
    }
}
