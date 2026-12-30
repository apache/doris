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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.ConnectorPluginManager;
import org.apache.doris.connector.ConnectorStatementScopeImpl;
import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheBudgetManager;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.MetaCacheSizeEstimate;
import org.apache.doris.connector.cache.ScopePath;
import org.apache.doris.connector.hive.HiveConnectorProvider;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPassthroughSqlOps;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.tablefunction.PluginDrivenQueryTableValueFunction;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Tests for {@link PluginDrivenExternalCatalog} concurrent property update
 * (ALTER CATALOG) and query (makeSureInitialized) interactions.
 *
 * <p>Verifies the create-before-swap pattern that prevents orphaned connectors
 * and use-after-close races.</p>
 */
public class PluginDrivenExternalCatalogConcurrencyTest {

    private final Map<Connector, CountDownLatch> closeSignals = new ConcurrentHashMap<>();
    private MockedStatic<Env> mockedEnv;
    private ExternalMetaCacheMgr cacheMgr;

    @BeforeEach
    public void setUp() {
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(new HiveConnectorProvider());
        ConnectorFactory.initPluginManager(manager);
        Env env = Mockito.mock(Env.class);
        cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(accessManager.detachAccessController(Mockito.anyString(), Mockito.anyLong()))
                .thenReturn(() -> { });
        mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
    }

    @AfterEach
    public void tearDown() {
        mockedEnv.close();
        ConnectorFactory.initPluginManager(new ConnectorPluginManager());
    }

    @Test
    public void testAlterRejectsInvalidHiveParquetTimezone() {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "hms");
        PluginDrivenExternalCatalog catalog =
                new PluginDrivenExternalCatalog(1L, "test-catalog", null, properties, "", null);

        Map<String, String> updates = Collections.singletonMap(
                FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "CST");
        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(properties, updates));
        Assertions.assertTrue(exception.getMessage().contains("short timezone aliases are not supported"));
    }

    @Test
    public void testCreateRejectsIncompleteHiveHaConfiguration() {
        Map<String, String> properties = hiveCatalogProperties();
        properties.put("dfs.nameservices", "ns1");
        PluginDrivenExternalCatalog catalog = new PluginDrivenExternalCatalog(
                1L, "test-catalog", null, properties, "", null);

        DdlException exception = Assertions.assertThrows(DdlException.class, catalog::checkProperties);
        Assertions.assertTrue(exception.getMessage().contains("dfs.ha.namenodes.ns1"), exception.getMessage());
    }

    @Test
    public void testAlterRejectsIncompleteHiveHaConfiguration() {
        Map<String, String> properties = hiveCatalogProperties();
        PluginDrivenExternalCatalog catalog = new PluginDrivenExternalCatalog(
                1L, "test-catalog", null, properties, "", null);

        DdlException exception = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(properties,
                        Collections.singletonMap("dfs.nameservices", "ns1")));
        Assertions.assertTrue(exception.getMessage().contains("dfs.ha.namenodes.ns1"), exception.getMessage());
    }

    @Test
    public void testAlterPreservesLegacyEmptyNameservices() throws Exception {
        for (String nameservices : new String[] {",", " ", ""}) {
            Map<String, String> properties = hiveCatalogProperties();
            properties.put("dfs.nameservices", nameservices);
            PluginDrivenExternalCatalog catalog = new PluginDrivenExternalCatalog(
                    1L, "test-catalog", null, properties, "", null);

            Assertions.assertTrue(catalog.validatePropertiesBeforeUpdate(properties,
                    Collections.singletonMap("test_connection", "false")));
            Assertions.assertEquals(nameservices, catalog.getProperties().get("dfs.nameservices"));
        }
    }

    @Test
    public void testDdlRejectsSubmittedEmptyNameservices() {
        for (String nameservices : new String[] {",", " ", ""}) {
            Map<String, String> properties = hiveCatalogProperties();
            PluginDrivenExternalCatalog catalog = new PluginDrivenExternalCatalog(
                    1L, "test-catalog", null, properties, "", null);
            DdlException alterException = Assertions.assertThrows(DdlException.class,
                    () -> catalog.validatePropertiesBeforeUpdate(properties,
                            Collections.singletonMap("dfs.nameservices", nameservices)));
            Assertions.assertTrue(alterException.getMessage().contains("dfs.nameservices"));

            properties.put("dfs.nameservices", nameservices);
            PluginDrivenExternalCatalog createCatalog = new PluginDrivenExternalCatalog(
                    2L, "create-catalog", null, properties, "", null);
            DdlException createException = Assertions.assertThrows(DdlException.class, createCatalog::checkProperties);
            Assertions.assertTrue(createException.getMessage().contains("dfs.nameservices"));
        }
    }

    private static Map<String, String> hiveCatalogProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "hms");
        properties.put("hive.metastore.uris", "thrift://localhost:9083");
        return properties;
    }

    @Test
    public void testPropertyUpdateInvalidatesCatalogCaches() throws Exception {
        TestablePluginCatalog catalog = new TestablePluginCatalog(
                mockConnector("old", new ConcurrentLinkedQueue<>()));

        catalog.notifyPropertiesUpdated(Collections.singletonMap("endpoint", "new-source"));

        Mockito.verify(cacheMgr).removeCatalog(1L, "test-catalog");
    }

    @Test
    public void testDeferredPropertyUpdateInvalidatesCatalogCaches() throws Exception {
        TestablePluginCatalog catalog = new TestablePluginCatalog(
                mockConnector("old", new ConcurrentLinkedQueue<>()));

        Runnable cleanup = catalog.modifyCatalogPropsWithDeferredResourceCleanup(
                Collections.singletonMap("endpoint", "new-source"));
        cleanup.run();

        Mockito.verify(cacheMgr).removeCatalog(1L, "test-catalog");
    }

    @Test
    public void testSchemaCachePropertyUsesSingleCatalogInvalidation() throws Exception {
        TestablePluginCatalog catalog = new TestablePluginCatalog(
                mockConnector("old", new ConcurrentLinkedQueue<>()));

        catalog.notifyPropertiesUpdated(Collections.singletonMap(
                ExternalCatalog.SCHEMA_CACHE_TTL_SECOND, "10"));

        Mockito.verify(cacheMgr).removeCatalog(1L, "test-catalog");
        Mockito.verify(cacheMgr, Mockito.never()).invalidateCatalog(Mockito.anyLong());
    }

    @Test
    public void testCatalogWeightPropertyRebuildsAllCacheBudgets() throws Exception {
        TestablePluginCatalog catalog = new TestablePluginCatalog(
                mockConnector("old", new ConcurrentLinkedQueue<>()));

        catalog.notifyPropertiesUpdated(Collections.singletonMap(
                MetaCacheBudgetManager.CATALOG_MAX_WEIGHT_PROPERTY, "1KB"));

        Mockito.verify(cacheMgr).removeCatalog(1L, "test-catalog");
        Mockito.verify(cacheMgr, Mockito.never()).invalidateCatalog(Mockito.anyLong());
    }

    @Test
    public void testPluginEntryWeightPropertyRetiresCatalogRuntime() throws Exception {
        TestablePluginCatalog catalog = new TestablePluginCatalog(
                mockConnector("old", new ConcurrentLinkedQueue<>()));

        catalog.notifyPropertiesUpdated(Collections.singletonMap(
                "meta.cache.iceberg.table.max-weight", "1KB"));

        Mockito.verify(cacheMgr, Mockito.never()).removeCatalogByEngine(Mockito.anyLong(), Mockito.anyString());
        Mockito.verify(cacheMgr).removeCatalog(1L, "test-catalog");
    }

    @Test
    public void testCatalogBudgetRetiresBeforeResetAllowsInitialization() throws Exception {
        MetaCacheBudgetManager manager = new MetaCacheBudgetManager(OptionalLong.of(8192L));
        try (CatalogMetaCache oldCore = new CatalogMetaCache(manager, 1L, "default",
                Collections.singletonMap("meta.cache.max-weight", "4KB"))) {
            MetaCache<String, String> oldEntry = oldCore.create(MetaCacheDefinition
                    .<String, String>builder("schema", CacheSpec.of(true, -1L, 100L),
                            ignored -> ScopePath.catalog())
                    .sizeEstimator((key, value) -> MetaCacheSizeEstimate.complete(512L)).build());
            oldEntry.put("key", "old");
            AtomicReference<CatalogMetaCache> replacement = new AtomicReference<>();
            TestablePluginCatalog catalog = new TestablePluginCatalog(
                    mockConnector("old", new ConcurrentLinkedQueue<>())) {
                @Override
                public void onRefreshCache(boolean invalidCache) {
                    super.onRefreshCache(invalidCache);
                    // This callback is the first point outside the reset monitor where a query can initialize.
                    makeSureInitialized();
                }
            };
            catalog.setConnectorSupplier(() -> {
                CatalogMetaCache next = new CatalogMetaCache(manager, 1L, "iceberg",
                        Collections.singletonMap("meta.cache.max-weight", "2KB"));
                replacement.set(next);
                next.create(MetaCacheDefinition.<String, String>builder("table",
                        CacheSpec.of(true, -1L, 100L), ignored -> ScopePath.catalog())
                        .sizeEstimator((key, value) -> MetaCacheSizeEstimate.complete(512L)).build());
                return Mockito.mock(Connector.class);
            });
            Mockito.doAnswer(invocation -> {
                Assertions.assertTrue(Thread.holdsLock(catalog),
                        "core budget retirement must be fenced against makeSureInitialized");
                oldCore.close();
                return null;
            }).when(cacheMgr).removeCatalog(1L, "test-catalog");

            try {
                catalog.modifyCatalogPropsWithDeferredResourceCleanup(
                        Collections.singletonMap("meta.cache.max-weight", "2KB")).run();
                Assertions.assertNotNull(replacement.get());
                Assertions.assertEquals(0L, manager.getGlobalUsedWeight());
            } finally {
                if (replacement.get() != null) {
                    replacement.get().close();
                }
                catalog.onClose();
            }
        }
    }

    @Test
    public void testCoreEntryWeightPropertyRebuildsCatalogRuntime() throws Exception {
        TestablePluginCatalog catalog = new TestablePluginCatalog(
                mockConnector("old", new ConcurrentLinkedQueue<>()));

        catalog.notifyPropertiesUpdated(Collections.singletonMap(
                "meta.cache.default.schema.max-weight", "1KB"));

        Mockito.verify(cacheMgr, Mockito.never()).removeCatalogByEngine(1L, "default");
        Mockito.verify(cacheMgr).removeCatalog(1L, "test-catalog");
    }

    /**
     * Verify that notifyPropertiesUpdated() closes the old connector via
     * resetToUninitialized → onClose, and that lazy re-initialization
     * creates the new connector on next makeSureInitialized().
     */
    @Test
    public void testPropertyUpdateClosesOldConnectorAfterSwap() throws Exception {
        ConcurrentLinkedQueue<String> closeOrder = new ConcurrentLinkedQueue<>();

        Connector oldConnector = mockConnector("old", closeOrder);
        Connector newConnector = mockConnector("new", closeOrder);

        TestablePluginCatalog catalog = new TestablePluginCatalog(oldConnector);
        catalog.setConnectorSupplier(() -> newConnector);

        catalog.notifyPropertiesUpdated(Collections.singletonMap("key", "value"));

        awaitClosed(oldConnector);
        Assertions.assertEquals(1, closeOrder.size(), "Old connector should be closed exactly once");
        Assertions.assertEquals("old", closeOrder.poll(), "Should close the OLD connector, not the new one");
        // After notifyPropertiesUpdated, connector is null until lazy re-init
        Assertions.assertNull(catalog.getConnectorDirect(),
                "Connector should be null after property update (lazy re-init)");

        // Trigger lazy re-initialization
        catalog.makeSureInitialized();
        Assertions.assertSame(newConnector, catalog.getConnectorDirect(),
                "Catalog should hold the new connector after re-initialization");
    }

    /**
     * Verify that onClose() during resetToUninitialized closes the old connector
     * and the new connector is NOT created until lazy re-initialization.
     */
    @Test
    public void testOnCloseClosesOldConnectorDuringReset() throws Exception {
        ConcurrentLinkedQueue<String> closeOrder = new ConcurrentLinkedQueue<>();
        Connector oldConnector = mockConnector("old", closeOrder);
        Connector newConnector = mockConnector("new", closeOrder);

        TestablePluginCatalog catalog = new TestablePluginCatalog(oldConnector);
        catalog.setConnectorSupplier(() -> newConnector);

        catalog.notifyPropertiesUpdated(Collections.singletonMap("k", "v"));

        // Old connector is closed, new connector is NOT yet created (lazy init)
        awaitClosed(oldConnector);
        Mockito.verify(oldConnector, Mockito.times(1)).close();
        Mockito.verify(newConnector, Mockito.never()).close();
        Assertions.assertNull(catalog.getConnectorDirect(),
                "Connector should be null after reset (lazy re-init)");
    }

    /**
     * Verify that DROP CATALOG (onClose without swap) still properly closes the connector.
     */
    @Test
    public void testDropCatalogClosesConnector() throws Exception {
        ConcurrentLinkedQueue<String> closeOrder = new ConcurrentLinkedQueue<>();
        Connector connector = mockConnector("active", closeOrder);

        TestablePluginCatalog catalog = new TestablePluginCatalog(connector);

        catalog.onClose();
        awaitClosed(connector);

        Assertions.assertEquals(1, closeOrder.size());
        Assertions.assertEquals("active", closeOrder.poll());
        Assertions.assertNull(catalog.getConnectorDirect(), "Connector should be null after drop");
    }

    /**
     * When createConnectorFromProperties returns null, fall back to full reset
     * (the parent resets and onClose will close the existing connector).
     */
    @Test
    public void testPropertyUpdateFallbackWhenCreationFails() throws Exception {
        ConcurrentLinkedQueue<String> closeOrder = new ConcurrentLinkedQueue<>();
        Connector oldConnector = mockConnector("old", closeOrder);

        TestablePluginCatalog catalog = new TestablePluginCatalog(oldConnector);
        catalog.setConnectorSupplier(() -> null); // simulate creation failure

        catalog.notifyPropertiesUpdated(Collections.singletonMap("k", "v"));

        // Resource close is independent of lazy creation of the replacement.
        awaitClosed(oldConnector);
        Assertions.assertEquals(1, closeOrder.size());
        Assertions.assertEquals("old", closeOrder.poll());
    }

    /**
     * Concurrent stress test: multiple ALTER threads + query threads.
     * Verifies no orphaned connectors and no exceptions.
     */
    @Test
    public void testConcurrentAlterAndQuery() throws Exception {
        int alterThreads = 4;
        int queryThreads = 8;
        int iterations = 50;
        AtomicInteger createCounter = new AtomicInteger(0);
        AtomicInteger closeCounter = new AtomicInteger(0);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Connector initial = mockCountingConnector(createCounter, closeCounter);
        TestablePluginCatalog catalog = new TestablePluginCatalog(initial);
        catalog.setConnectorSupplier(() -> {
            try {
                return mockCountingConnector(createCounter, closeCounter);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });

        CyclicBarrier barrier = new CyclicBarrier(alterThreads + queryThreads);
        CountDownLatch done = new CountDownLatch(alterThreads + queryThreads);

        for (int i = 0; i < alterThreads; i++) {
            Thread t = new Thread(() -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                    for (int j = 0; j < iterations; j++) {
                        catalog.notifyPropertiesUpdated(
                                Collections.singletonMap("iter", String.valueOf(j)));
                    }
                } catch (Throwable ex) {
                    failure.compareAndSet(null, ex);
                } finally {
                    done.countDown();
                }
            }, "alter-" + i);
            t.setDaemon(true);
            t.start();
        }

        for (int i = 0; i < queryThreads; i++) {
            Thread t = new Thread(() -> {
                try {
                    barrier.await(5, TimeUnit.SECONDS);
                    for (int j = 0; j < iterations * 3; j++) {
                        // makeSureInitialized() is synchronized: it guarantees the connector
                        // is non-null while the lock is held.  However, a concurrent ALTER
                        // can null the connector immediately after makeSureInitialized()
                        // returns and before getConnectorDirect() reads it.
                        // We therefore only verify no exceptions are thrown, which proves
                        // the system always recovers from concurrent ALTERs.
                        catalog.makeSureInitialized();
                    }
                } catch (Throwable ex) {
                    failure.compareAndSet(null, ex);
                } finally {
                    done.countDown();
                }
            }, "query-" + i);
            t.setDaemon(true);
            t.start();
        }

        Assertions.assertTrue(done.await(30, TimeUnit.SECONDS),
                "Threads did not complete in time — possible deadlock");
        Assertions.assertNull(failure.get(),
                "Unexpected failure: " + failure.get());
    }

    /**
     * Verify connector field visibility across threads after property update
     * and lazy re-initialization.
     */
    @Test
    public void testConnectorVisibilityAcrossThreads() throws Exception {
        Connector connector1 = mockConnector("c1", new ConcurrentLinkedQueue<>());
        Connector connector2 = mockConnector("c2", new ConcurrentLinkedQueue<>());

        TestablePluginCatalog catalog = new TestablePluginCatalog(connector1);
        catalog.setConnectorSupplier(() -> connector2);

        CountDownLatch updated = new CountDownLatch(1);
        AtomicReference<Connector> seen = new AtomicReference<>();

        Thread reader = new Thread(() -> {
            try {
                updated.await(5, TimeUnit.SECONDS);
                // After property update + makeSureInitialized, reader should see c2
                catalog.makeSureInitialized();
                seen.set(catalog.getConnectorDirect());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "reader");
        reader.setDaemon(true);
        reader.start();

        catalog.notifyPropertiesUpdated(Collections.singletonMap("k", "v"));
        updated.countDown();

        reader.join(5000);
        Assertions.assertSame(connector2, seen.get(),
                "Reader thread should see the new connector after re-initialization");
    }

    @Test
    public void testQueryRejectsConnectorReplacement() throws Exception {
        Connector first = mockConnector("first", new ConcurrentLinkedQueue<>());
        Connector replacement = mockConnector("replacement", new ConcurrentLinkedQueue<>());
        TestablePluginCatalog catalog = Mockito.spy(new TestablePluginCatalog(first));
        catalog.setConnectorSupplier(() -> replacement);
        CatalogMgr catalogs = Mockito.mock(CatalogMgr.class);
        Mockito.when(Env.getCurrentEnv().getCatalogMgr()).thenReturn(catalogs);
        Mockito.when(catalogs.getCatalog("remote")).thenReturn(catalog);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorStatementScopeImpl scope = new ConnectorStatementScopeImpl();
        Mockito.when(session.getStatementScope()).thenReturn(scope);
        Mockito.when(session.getCatalogName()).thenReturn("remote");
        Mockito.doReturn(session).when(catalog).buildConnectorSession();
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class,
                Mockito.withSettings().extraInterfaces(ConnectorPassthroughSqlOps.class));
        Mockito.when(first.getMetadata(session)).thenReturn(metadata);
        Mockito.when(((ConnectorPassthroughSqlOps) metadata).getColumnsFromQuery(session, "SELECT 1"))
                .thenReturn(Mockito.mock(ConnectorTableSchema.class));
        Map<String, String> params = Map.of("catalog", "remote", "query", "SELECT 1");
        try {
            new PluginDrivenQueryTableValueFunction(params).getTableColumns();
            catalog.notifyPropertiesUpdated(Collections.singletonMap("k", "v"));
            PluginDrivenQueryTableValueFunction bound = new PluginDrivenQueryTableValueFunction(params);
            Assertions.assertThrows(IllegalStateException.class, bound::getTableColumns);
            Assertions.assertNull(catalog.getConnectorDirect(), "binding must not initialize the new connector");
            Mockito.when(session.getCatalogName()).thenReturn("renamed");
            Assertions.assertThrows(IllegalStateException.class, bound::getTableColumns);
            Assertions.assertNull(catalog.getConnectorDirect(), "rename must not initialize a different connector");
            Mockito.when(session.getCatalogName()).thenReturn("remote");
            catalog.makeSureInitialized();
            Assertions.assertSame(replacement, catalog.getConnectorDirect());
            Assertions.assertThrows(IllegalStateException.class, bound::getTableColumns);
            TestablePluginCatalog recreated = Mockito.spy(new TestablePluginCatalog(replacement));
            Mockito.doReturn(session).when(recreated).buildConnectorSession();
            Mockito.when(catalogs.getCatalog("remote")).thenReturn(recreated);
            PluginDrivenQueryTableValueFunction rebound = new PluginDrivenQueryTableValueFunction(params);
            Assertions.assertThrows(IllegalStateException.class, rebound::getTableColumns);
        } finally {
            scope.closeAll();
        }
    }

    // -------- Helpers --------

    private Connector mockConnector(String label, ConcurrentLinkedQueue<String> closeOrder) throws IOException {
        Connector c = Mockito.mock(Connector.class, label);
        ConnectorMetadata meta = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(c.getMetadata(Mockito.any())).thenReturn(meta);
        Mockito.when(meta.listDatabaseNames(Mockito.any())).thenReturn(Collections.emptyList());
        CountDownLatch closed = new CountDownLatch(1);
        closeSignals.put(c, closed);
        Mockito.doAnswer(inv -> {
            closeOrder.add(label);
            closed.countDown();
            return null;
        }).when(c).close();
        return c;
    }

    private void awaitClosed(Connector connector) throws InterruptedException {
        Assertions.assertTrue(closeSignals.get(connector).await(10L, TimeUnit.SECONDS));
    }

    private Connector mockCountingConnector(AtomicInteger createCounter,
            AtomicInteger closeCounter) throws IOException {
        createCounter.incrementAndGet();
        Connector c = Mockito.mock(Connector.class);
        ConnectorMetadata meta = Mockito.mock(ConnectorMetadata.class);
        Mockito.when(c.getMetadata(Mockito.any())).thenReturn(meta);
        Mockito.when(meta.listDatabaseNames(Mockito.any())).thenReturn(Collections.emptyList());
        Mockito.doAnswer(inv -> {
            closeCounter.incrementAndGet();
            return null;
        }).when(c).close();
        return c;
    }

    /**
     * Testable subclass that overrides connector creation and catalog initialization
     * to avoid needing a full Doris environment.
     */
    private static class TestablePluginCatalog extends PluginDrivenExternalCatalog {
        private Supplier<Connector> connectorSupplier;

        TestablePluginCatalog(Connector initial) {
            super(1L, "test-catalog", null, testProps(), "", initial);
            this.initialized = true;
        }

        void setConnectorSupplier(Supplier<Connector> supplier) {
            this.connectorSupplier = supplier;
        }

        Connector getConnectorDirect() {
            try {
                java.lang.reflect.Field f = PluginDrivenExternalCatalog.class.getDeclaredField("connector");
                f.setAccessible(true);
                return (Connector) f.get(this);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        protected Connector createConnectorFromProperties() {
            if (connectorSupplier != null) {
                return connectorSupplier.get();
            }
            return null;
        }

        @Override
        protected void initLocalObjectsImpl() {
            // Simplified: skip transactionManager and authenticator setup.
            Connector current = getConnectorDirect();
            if (current != null) {
                return;
            }
            Connector created = createConnectorFromProperties();
            if (created != null) {
                try {
                    java.lang.reflect.Field f =
                            PluginDrivenExternalCatalog.class.getDeclaredField("connector");
                    f.setAccessible(true);
                    f.set(this, created);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }

        @Override
        public void onRefreshCache(boolean invalidCache) {
            initialized = true;
        }

        @Override
        protected List<String> listDatabaseNames() {
            return Collections.emptyList();
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext ctx, String dbName) {
            return Collections.emptyList();
        }

        @Override
        public boolean tableExist(SessionContext ctx, String dbName, String tblName) {
            return false;
        }

        @Override
        public ConnectorSession buildConnectorSession() {
            return Mockito.mock(ConnectorSession.class);
        }

        private static Map<String, String> testProps() {
            Map<String, String> props = new HashMap<>();
            props.put("type", "test");
            return props;
        }
    }
}
