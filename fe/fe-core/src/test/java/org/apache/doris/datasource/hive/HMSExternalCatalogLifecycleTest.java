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

package org.apache.doris.datasource.hive;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalMetaCacheMgr;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.hudi.HudiExternalMetaCache;
import org.apache.doris.datasource.metacache.paimon.PaimonTableLoader;
import org.apache.doris.datasource.paimon.PaimonHmsReadOps;
import org.apache.doris.mysql.privilege.AccessControllerManager;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.Table;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

public class HMSExternalCatalogLifecycleTest {

    @Test
    public void testScanRuntimeAndResetUseLifecycleFenceBeforeCatalogMonitor() {
        TestCatalog catalog = new TestCatalog();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAccessManager()).thenReturn(Mockito.mock(AccessControllerManager.class));
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        HudiExternalMetaCache hudiCache = Mockito.mock(HudiExternalMetaCache.class);
        HudiExternalMetaCache.FsViewGeneration fsViewGeneration =
                Mockito.mock(HudiExternalMetaCache.FsViewGeneration.class);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.when(cacheMgr.hudi(catalog.getId())).thenAnswer(invocation -> {
            Assert.assertTrue("Hudi cache lookup must be inside the lifecycle fence",
                    catalog.lifecycleFenceHeld);
            return hudiCache;
        });
        Mockito.when(hudiCache.captureFsViewGeneration(catalog.getId()))
                .thenReturn(fsViewGeneration);
        Mockito.when(cacheMgr.withCatalogLifecycleLock(
                Mockito.eq(catalog.getId()), Mockito.<Supplier<Object>>any()))
                .thenAnswer(invocation -> {
                    Assert.assertFalse("catalog monitor must not be held before lifecycle fence acquisition",
                            Thread.holdsLock(catalog));
                    @SuppressWarnings("unchecked")
                    Supplier<Object> action = invocation.getArgument(1);
                    catalog.lifecycleFenceHeld = true;
                    try {
                        return action.get();
                    } finally {
                        catalog.lifecycleFenceHeld = false;
                    }
                });
        Mockito.doAnswer(invocation -> {
            Assert.assertTrue("cache retirement must be inside the lifecycle fence",
                    catalog.lifecycleFenceHeld);
            Assert.assertTrue("cache retirement must run while the catalog runtime is frozen",
                    Thread.holdsLock(catalog));
            return null;
        }).when(cacheMgr).removeCatalogByEngine(Mockito.eq(catalog.getId()), Mockito.anyString());

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);

            HMSExternalCatalog.HudiScanRuntimeContext runtime = catalog.getHudiScanRuntimeContext();
            Assert.assertSame(catalog.authenticator, runtime.getAuthenticator());
            Assert.assertSame(fsViewGeneration, runtime.getFsViewGeneration());
            catalog.resetToUninitialized(false);
        }
    }

    @Test
    public void testPaimonReaderUsesRemoteNamesAndClosesOnlyTheInitializedClient() throws Exception {
        HMSExternalCatalog catalog = Mockito.spy(new TestCatalog());
        Mockito.doNothing().when(catalog).makeSureInitialized();
        Catalog sdk = Mockito.mock(Catalog.class);
        Mockito.doReturn(new PaimonHmsReadOps(sdk, catalog.getExecutionAuthenticator(), catalog.getProperties()))
                .when(catalog).createPaimonReadOps();
        long catalogId = catalog.getId();
        NameMapping names = new NameMapping(catalogId, "local_db", "local_table", "remote_db", "remote_table");
        Identifier main = Identifier.create("remote_db", "remote_table");
        Identifier branch = new Identifier("remote_db", "remote_table", "audit", null);
        Table mainTable = Mockito.mock(Table.class);
        Table branchTable = Mockito.mock(Table.class);
        Mockito.when(sdk.getTable(main)).thenReturn(mainTable);
        Mockito.when(sdk.getTable(branch)).thenReturn(branchTable);

        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getAccessManager()).thenReturn(Mockito.mock(AccessControllerManager.class));
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(Mockito.mock(ExternalMetaCacheMgr.class));
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            CatalogMgr manager = Mockito.mock(CatalogMgr.class);
            Mockito.when(env.getCatalogMgr()).thenReturn(manager);
            Mockito.doReturn(catalog).when(manager).getCatalogOrException(Mockito.eq(catalogId), Mockito.any());
            new PaimonTableLoader().invalidateCatalog(catalogId);
            Mockito.verify(catalog, Mockito.never()).createPaimonReadOps();
            Assert.assertSame(mainTable, PaimonTableLoader.load(catalog, names, null));
            Assert.assertSame(branchTable, PaimonTableLoader.load(catalog, names, "audit"));
            Mockito.verify(catalog).createPaimonReadOps();
            PaimonHmsReadOps retired = catalog.getPaimonReadOps();
            catalog.onClose();
            Assert.assertThrows(IllegalStateException.class, () -> retired.loadTable(names, null));
            catalog.onClose();
            Mockito.verify(sdk).close();
        }
    }

    @Test
    public void testValidateHmsReaderOptionsOnlyOnNewProperties() throws Exception {
        String batch = "paimon.table-option.read.batch-size";
        Map<String, String> props = new HashMap<>();
        props.put("type", "hms");
        props.put("hive.metastore.uris", "thrift://localhost:9083");
        props.put(batch, "0");
        HMSExternalCatalog catalog = new HMSExternalCatalog(7L, "mixed", null, props, "");
        Assert.assertThrows(IllegalArgumentException.class, catalog::checkProperties);
        Assert.assertThrows(IllegalArgumentException.class, () ->
                catalog.validatePropertiesBeforeUpdate(props, Collections.singletonMap(batch, "0")));
        // An unrelated ALTER must still work on an old image with an invalid legacy option.
        Assert.assertTrue(catalog.validatePropertiesBeforeUpdate(props,
                Collections.singletonMap("file.meta.cache.ttl-second", "30")));
        Assert.assertTrue(catalog.validatePropertiesBeforeUpdate(props, Collections.singletonMap(batch, "1024")));
        Assert.assertEquals("0", catalog.getProperties().get(batch));
    }

    @Test
    public void testRetiringPaimonReaderWaitsForInFlightLookup() throws Exception {
        Catalog sdk = Mockito.mock(Catalog.class);
        Table table = Mockito.mock(Table.class);
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch closing = new CountDownLatch(1);
        Mockito.when(sdk.getTable(Identifier.create("db", "events"))).thenAnswer(call -> {
            loading.countDown();
            Assert.assertTrue(release.await(10, TimeUnit.SECONDS));
            return table;
        });
        PaimonHmsReadOps ops = new PaimonHmsReadOps(sdk, new ExecutionAuthenticator() { }, Collections.emptyMap());
        NameMapping names = new NameMapping(1L, "db", "events", "db", "events");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Table> load = executor.submit(() -> ops.loadTable(names, null));
            Assert.assertTrue(loading.await(10, TimeUnit.SECONDS));
            Future<?> close = executor.submit(() -> {
                closing.countDown();
                ops.close();
                return null;
            });
            Assert.assertTrue(closing.await(10, TimeUnit.SECONDS));
            Assert.assertThrows(TimeoutException.class, () -> close.get(100, TimeUnit.MILLISECONDS));
            Mockito.verify(sdk, Mockito.never()).close();
            release.countDown();
            Assert.assertSame(table, load.get(10, TimeUnit.SECONDS));
            close.get(10, TimeUnit.SECONDS);
            Mockito.verify(sdk).close();
            Assert.assertThrows(IllegalStateException.class, () -> ops.loadTable(names, null));
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private static final class TestCatalog extends HMSExternalCatalog {
        private final ExecutionAuthenticator authenticator = new ExecutionAuthenticator() { };
        private boolean lifecycleFenceHeld;

        private TestCatalog() {
            super(7L, "hms-lifecycle", null, Collections.emptyMap(), "");
            initialized = true;
            executionAuthenticator = authenticator;
        }

        @Override
        protected void initLocalObjectsImpl() {
        }
    }
}
