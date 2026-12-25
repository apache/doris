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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.log.CatalogLog;
import org.apache.doris.datasource.log.InitCatalogLog;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

class CatalogVarbinaryMigrationTest {
    private static final String MARKER = CatalogProperty.ENABLE_MAPPING_VARBINARY;

    @Test
    void testMigrationClosesAuthorizationOutsideTheCatalogLock() throws Exception {
        CatalogMgr manager = new CatalogMgr();
        BinaryCatalog catalog = new BinaryCatalog(49, Collections.singletonMap(MARKER, "false"));
        addCatalog(manager, catalog);
        List<CatalogLog> persisted = new ArrayList<>();
        Env env = journalEnv(persisted);
        Field lockField = CatalogMgr.class.getDeclaredField("lock");
        lockField.setAccessible(true);
        org.apache.doris.common.lock.MonitoredReentrantReadWriteLock lock =
                (org.apache.doris.common.lock.MonitoredReentrantReadWriteLock) lockField.get(manager);
        // FutureTask propagates background assertion failures to the test instead of the reclaimer swallowing them.
        FutureTask<Void> closed = new FutureTask<>(() -> {
            Assertions.assertFalse(lock.isWriteLocked(),
                    "plugin cleanup must not hold the outer migration lock");
            Assertions.assertEquals(1, persisted.size(), "journal must precede cleanup");
            Assertions.assertEquals("true", catalog.getProperties().get(MARKER));
            return null;
        });
        Mockito.when(env.getAccessManager().detachAccessController(Mockito.anyString(), Mockito.anyLong()))
                .thenReturn(closed);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            manager.migrateVarbinaryMappingProperties();
            closed.get(10L, TimeUnit.SECONDS);
        }
    }

    @Test
    void testTimestampMarkerIsJournaledAndCannotBeDisabledByAlter() throws Exception {
        String timestampMarker = CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ;
        CatalogMgr manager = new CatalogMgr();
        Map<String, String> properties = new HashMap<>();
        properties.put(MARKER, "true");
        properties.put(timestampMarker, "false");
        BinaryCatalog catalog = new BinaryCatalog(48, properties);
        catalog.gsonPostProcess();
        Assertions.assertEquals("false", catalog.getProperties().get(timestampMarker));
        addCatalog(manager, catalog);
        List<CatalogLog> persisted = new ArrayList<>();
        Env env = journalEnv(persisted);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            manager.migrateVarbinaryMappingProperties();
            manager.migrateVarbinaryMappingProperties();
            Assertions.assertEquals(1, persisted.size());
            Assertions.assertEquals(Collections.singletonMap(timestampMarker, "true"), persisted.get(0).getNewProps());
            Assertions.assertEquals("true", catalog.getProperties().get(timestampMarker));
            Map<String, String> requested = Collections.singletonMap(timestampMarker, "false");
            manager.alterCatalogProps(catalog.getName(), requested);
            Assertions.assertEquals("false", requested.get(timestampMarker));
            Assertions.assertEquals("true", persisted.get(1).getNewProps().get(timestampMarker));
            Assertions.assertTrue(catalog.getEnableMappingTimestampTz());
        }
    }

    @Test
    void testAlterPersistsNormalizedMarkerWithoutMutatingCaller() throws Exception {
        CatalogMgr manager = new CatalogMgr();
        BinaryCatalog catalog = new BinaryCatalog(41, Collections.singletonMap(MARKER, "true"));
        addCatalog(manager, catalog);
        List<CatalogLog> persisted = new ArrayList<>();
        Env env = journalEnv(persisted);
        Map<String, String> requested = Collections.singletonMap(MARKER, "false");
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            manager.alterCatalogProps(catalog.getName(), requested);
        }
        Assertions.assertEquals("false", requested.get(MARKER));
        Assertions.assertEquals(1, persisted.size());
        Assertions.assertEquals("true", persisted.get(0).getNewProps().get(MARKER));
        Assertions.assertEquals("true", catalog.getProperties().get(MARKER));
        // An older follower applies the serialized map verbatim, without the new getter.
        Map<String, String> legacyFollowerProperties = new HashMap<>(Collections.singletonMap(MARKER, "false"));
        legacyFollowerProperties.putAll(persisted.get(0).getNewProps());
        Assertions.assertTrue(Boolean.parseBoolean(legacyFollowerProperties.get(MARKER)));
    }

    @Test
    void testLoadingLegacyCatalogDoesNotHidePendingMigration() throws Exception {
        BinaryCatalog catalog = new BinaryCatalog(42, Collections.singletonMap(MARKER, "false"));
        catalog.gsonPostProcess();
        Assertions.assertTrue(catalog.getEnableMappingVarbinary());
        Assertions.assertEquals("false", catalog.getProperties().get(MARKER));
        catalog.tryModifyCatalogProps(Collections.singletonMap(MARKER, "false"));
        Assertions.assertEquals("false", catalog.getProperties().get(MARKER));
    }

    @Test
    void testMigrationIsReplicatedAndIdempotentAcrossPromotion() throws Exception {
        CatalogMgr manager = new CatalogMgr();
        Map<Long, Map<String, String>> legacyFollowers = new HashMap<>();
        for (long id = 43; id <= 45; id++) {
            Map<String, String> properties = new HashMap<>();
            properties.put("custom.property", "preserved");
            properties.put(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ, "true");
            if (id != 44) {
                properties.put(MARKER, id == 43 ? "false" : "true");
            }
            legacyFollowers.put(id, new HashMap<>(properties));
            BinaryCatalog catalog = new BinaryCatalog(id, properties);
            catalog.gsonPostProcess();
            addCatalog(manager, catalog);
        }
        List<CatalogLog> persisted = new ArrayList<>();
        Env env = journalEnv(persisted);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            manager.migrateVarbinaryMappingProperties();
            manager.migrateVarbinaryMappingProperties();
            Assertions.assertEquals(2, persisted.size());

            CatalogMgr follower = new CatalogMgr();
            for (Map.Entry<Long, Map<String, String>> entry : legacyFollowers.entrySet()) {
                addCatalog(follower, new BinaryCatalog(entry.getKey(), entry.getValue()));
            }
            for (CatalogLog log : persisted) {
                Assertions.assertEquals(Collections.singletonMap(MARKER, "true"), log.getNewProps());
                // Model the old FE's verbatim property replay, as well as the current replay path.
                legacyFollowers.get(log.getCatalogId()).putAll(log.getNewProps());
                follower.replayAlterCatalogProps(log, null, true);
            }
            for (Map<String, String> properties : legacyFollowers.values()) {
                Assertions.assertTrue(Boolean.parseBoolean(properties.get(MARKER)));
                Assertions.assertEquals("preserved", properties.get("custom.property"));
            }
            follower.migrateVarbinaryMappingProperties();
            Assertions.assertEquals(2, persisted.size());
        }
    }

    @Test
    void testFailedJournalWriteRemainsEligibleForMigration() throws Exception {
        CatalogMgr manager = new CatalogMgr();
        BinaryCatalog catalog = new BinaryCatalog(46, Collections.singletonMap(MARKER, "false"));
        addCatalog(manager, catalog);
        Env env = journalEnv(new ArrayList<>());
        EditLog editLog = env.getEditLog();
        Mockito.doThrow(new IllegalStateException("journal unavailable")).doNothing()
                .when(editLog).logCatalogLog(Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any());
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertThrows(IllegalStateException.class, manager::migrateVarbinaryMappingProperties);
            Assertions.assertEquals("false", catalog.getProperties().get(MARKER));
            manager.migrateVarbinaryMappingProperties();
            Assertions.assertEquals("true", catalog.getProperties().get(MARKER));
            Mockito.verify(env.getEditLog(), Mockito.times(2))
                    .logCatalogLog(Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any());
        }
    }

    @Test
    void testNewCatalogAlreadyIncludesMigrationMarker() {
        BinaryCatalog catalog = new BinaryCatalog(47, Collections.singletonMap(MARKER, "false"));
        catalog.setDefaultPropsIfMissing(false);
        Assertions.assertEquals("true", catalog.getProperties().get(MARKER));
        Assertions.assertEquals("true", catalog.getProperties().get(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ));
    }

    @Test
    void testLegacyHmsAlterRetainsInactiveTopologyAcrossReplay() throws Exception {
        CatalogMgr follower = new CatalogMgr();
        BinaryCatalog catalog = new BinaryCatalog(51, topology("ns1"));
        String checkpoint = GsonUtils.GSON.toJson(catalog.getCatalogProperty());
        catalog.catalogProperty = GsonUtils.GSON.fromJson(checkpoint, CatalogProperty.class);
        addCatalog(follower, catalog);
        catalog.getCatalogProperty().setPluginDerivedStorageDefaultsSupplier(Collections::emptyMap);
        List<CatalogLog> persisted = new ArrayList<>();
        Env env = journalEnv(persisted);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            for (Map<String, String> changes : List.of(topology("ns2"),
                    Map.of("dfs.nameservices", "ns1", "fs.defaultFS", "hdfs://ns1"))) {
                CatalogLog log = new CatalogLog();
                log.setCatalogId(catalog.getId());
                log.setNewProps(changes);
                env.getEditLog().logCatalogLog(OperationType.OP_ALTER_CATALOG_PROPS, log);
                follower.replayAlterCatalogProps(persisted.get(persisted.size() - 1), null, true);
            }
            Assertions.assertEquals("nn,NN", catalog.getProperties().get("dfs.ha.namenodes.ns1"));
            Assertions.assertEquals("nn,NN", catalog.getProperties().get("dfs.ha.namenodes.ns2"));
            Map<String, String> active = catalog.getCatalogProperty().getEffectiveRawStorageProperties();
            Assertions.assertEquals("ns1:8020", active.get("dfs.namenode.rpc-address.ns1.nn"));
            Assertions.assertEquals("ns1:8021", active.get("dfs.namenode.rpc-address.ns1.NN"));
            Assertions.assertFalse(active.containsKey("dfs.namenode.rpc-address.ns2.nn"));
            Assertions.assertDoesNotThrow(() -> catalog.getCatalogProperty().getStorageAdaptersMap());
        }
    }

    @Test
    void testNewHmsAlterReplaysRetiredKeysIdempotently() throws Exception {
        CatalogMgr manager = new CatalogMgr();
        CatalogMgr follower = new CatalogMgr();
        BinaryCatalog leader = new BinaryCatalog(52, topology("ns1"));
        BinaryCatalog replica = new BinaryCatalog(52, topology("ns1"));
        addCatalog(manager, leader);
        addCatalog(follower, replica);
        List<CatalogLog> persisted = new ArrayList<>();
        Env env = journalEnv(persisted);
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Map<String, String> updates = new HashMap<>(topology("ns2"));
            updates.remove("type");
            manager.alterCatalogProps(leader.getName(), updates);
            Assertions.assertEquals(1, persisted.size());
            follower.replayAlterCatalogProps(persisted.get(0), null, true);
            follower.replayAlterCatalogProps(persisted.get(0), null, true);
            Assertions.assertFalse(replica.getProperties().containsKey("dfs.ha.namenodes.ns1"));
            Assertions.assertEquals(leader.getProperties(), replica.getProperties());
        }
    }

    private static Map<String, String> topology(String service) {
        return Map.of("type", "hms", "dfs.nameservices", service, "fs.defaultFS", "hdfs://" + service,
                "dfs.ha.namenodes." + service, "nn,NN",
                "dfs.namenode.rpc-address." + service + ".nn", service + ":8020",
                "dfs.namenode.rpc-address." + service + ".NN", service + ":8021",
                "dfs.client.failover.proxy.provider." + service,
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
    }

    private static Env journalEnv(List<CatalogLog> persisted) throws Exception {
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(accessManager.detachAccessController(Mockito.anyString(), Mockito.anyLong()))
                .thenReturn(() -> { });
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.doAnswer(invocation -> {
            CatalogLog log = invocation.getArgument(1);
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            log.write(new DataOutputStream(bytes));
            persisted.add(CatalogLog.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
            return null;
        }).when(editLog).logCatalogLog(Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any());
        return env;
    }

    @SuppressWarnings("unchecked")
    private static void addCatalog(CatalogMgr manager, ExternalCatalog catalog) throws Exception {
        Field ids = CatalogMgr.class.getDeclaredField("idToCatalog");
        ids.setAccessible(true);
        ((Map<Long, CatalogIf>) ids.get(manager)).put(catalog.getId(), catalog);
        Field names = CatalogMgr.class.getDeclaredField("nameToCatalog");
        names.setAccessible(true);
        ((Map<String, CatalogIf>) names.get(manager)).put(catalog.getName(), catalog);
    }

    private static class BinaryCatalog extends ExternalCatalog {
        BinaryCatalog(long id, Map<String, String> properties) {
            super(id, "binary_catalog_" + id, InitCatalogLog.Type.TEST, "");
            catalogProperty = new CatalogProperty(null, new HashMap<>(properties));
        }

        @Override
        public boolean validatePropertiesBeforeUpdate(Map<String, String> current, Map<String, String> updates) {
            return true;
        }

        @Override
        public void notifyPropertiesUpdated(Map<String, String> updates) {
            // No remote clients are needed to exercise journal persistence and replay.
        }

        @Override
        protected void initLocalObjectsImpl() {
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext context, String database) {
            return Collections.emptyList();
        }

        @Override
        public boolean tableExist(SessionContext context, String database, String table) {
            return false;
        }
    }
}
