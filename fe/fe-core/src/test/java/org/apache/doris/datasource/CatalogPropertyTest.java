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

import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.datasource.storage.StorageTypeId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class CatalogPropertyTest {

    @Test
    public void testStorageAdaptersArePublishedAfterInitialization() throws Exception {
        CountDownLatch initializationStarted = new CountDownLatch(1);
        CountDownLatch allowInitialization = new CountDownLatch(1);
        CatalogProperty catalogProperty = new CatalogProperty(
                null, Collections.singletonMap("fs.defaultFS", "hdfs://test-ns"));
        catalogProperty.setPluginDerivedStorageDefaultsSupplier(() -> {
            initializationStarted.countDown();
            awaitInitialization(allowInitialization);
            return Collections.emptyMap();
        });

        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<Map<StorageTypeId, StorageAdapter>> readerResult = new AtomicReference<>();
        Thread concurrentReader = new Thread(
                () -> readerResult.set(catalogProperty.getStorageAdaptersMap()));
        try {
            Future<Map<StorageTypeId, StorageAdapter>> initializer =
                    executor.submit(catalogProperty::getStorageAdaptersMap);
            Assertions.assertTrue(initializationStarted.await(5, TimeUnit.SECONDS));

            concurrentReader.start();
            Assertions.assertTrue(waitUntilBlockedOrTerminated(concurrentReader, 5, TimeUnit.SECONDS));
            Assertions.assertEquals(Thread.State.BLOCKED, concurrentReader.getState(), "The reader must block until initialization publishes the completed map");

            allowInitialization.countDown();
            Map<StorageTypeId, StorageAdapter> initialized = initializer.get(5, TimeUnit.SECONDS);
            concurrentReader.join(TimeUnit.SECONDS.toMillis(5));
            Assertions.assertFalse(concurrentReader.isAlive());
            Assertions.assertSame(initialized, readerResult.get());
        } finally {
            allowInitialization.countDown();
            concurrentReader.interrupt();
            executor.shutdownNow();
        }
    }

    @Test
    public void testStorageAdaptersCacheIsImmutable() {
        CatalogProperty catalogProperty = new CatalogProperty(
                null, Collections.singletonMap("fs.defaultFS", "hdfs://test-ns"));
        catalogProperty.setPluginDerivedStorageDefaultsSupplier(Collections::emptyMap);

        Map<StorageTypeId, StorageAdapter> storageAdapters = catalogProperty.getStorageAdaptersMap();
        Assertions.assertThrows(UnsupportedOperationException.class, storageAdapters::clear);
    }

    private static boolean waitUntilBlockedOrTerminated(Thread thread, long timeout, TimeUnit timeUnit) {
        long deadline = System.nanoTime() + timeUnit.toNanos(timeout);
        while (thread.isAlive() && thread.getState() != Thread.State.BLOCKED
                && System.nanoTime() < deadline) {
            Thread.yield();
        }
        return !thread.isAlive() || thread.getState() == Thread.State.BLOCKED;
    }

    private static void awaitInitialization(CountDownLatch allowInitialization) {
        try {
            if (!allowInitialization.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting to continue storage adapter initialization");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while initializing storage adapters", e);
        }
    }

    @Test
    public void testTimestampMappingCannotBeDisabled() {
        CatalogProperty properties = new CatalogProperty(null,
                new HashMap<>(Collections.singletonMap(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ, "false")));
        Assertions.assertTrue(properties.getEnableMappingTimestampTz());
        properties.setEnableMappingTimestampTz(false);
        Assertions.assertEquals("true", properties.getProperties().get(CatalogProperty.ENABLE_MAPPING_TIMESTAMP_TZ));
    }

    @Test
    public void testVarbinaryMappingCannotBeDisabled() {
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperty.ENABLE_MAPPING_VARBINARY, "false");
        CatalogProperty catalogProperty = new CatalogProperty(null, properties);

        Assertions.assertTrue(catalogProperty.getEnableMappingVarbinary());
        catalogProperty.setEnableMappingVarbinary(false);
        Assertions.assertEquals("true",
                catalogProperty.getProperties().get(CatalogProperty.ENABLE_MAPPING_VARBINARY));

        catalogProperty.modifyCatalogProps(
                Collections.singletonMap(CatalogProperty.ENABLE_MAPPING_VARBINARY, "false"));
        // Replayed metadata remains detectable for migration; effective mapping stays binary.
        Assertions.assertTrue(catalogProperty.getEnableMappingVarbinary());
        Assertions.assertEquals("false",
                catalogProperty.getProperties().get(CatalogProperty.ENABLE_MAPPING_VARBINARY));
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testCatalogHaUsesCompleteServiceAndNodeIdsFromXml(@TempDir Path dir) throws Exception {
        String archive = "dfs.namenode.rpc-address.prod.archive.nn1";
        String retired = "dfs.namenode.rpc-address.prod.archive.nn0";
        Files.writeString(dir.resolve("site.xml"), "<configuration>"
                + "<property><name>dfs.nameservices</name><value>prod,prod.archive</value></property>"
                + "<property><name>dfs.ha.namenodes.prod.archive</name><value>nn1,nn2</value></property>"
                + "</configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            for (String type : List.of("hms", "iceberg", "paimon")) {
                Map<String, String> inputs = new HashMap<>(Map.of("type", type, "hadoop.config.resources", "site.xml",
                        "dfs.ha.namenodes.prod", "nn1,nn2", archive, "active:8020", retired, "retired:8020"));
                CatalogProperty property = new CatalogProperty(null, inputs);
                property.setPluginDerivedStorageDefaultsSupplier(Collections::emptyMap);
                Map<String, String> active = property.getEffectiveRawStorageProperties();
                Assertions.assertEquals("active:8020", active.get(archive));
                Assertions.assertFalse(active.containsKey(retired));
                Assertions.assertTrue(property.getProperties().containsKey(retired));
                Assertions.assertTrue(property.getStoragePropertiesForBinding(Map.of(retired, "retired:8020"))
                        .containsKey(retired));

                Map<String, String> standalone = Map.of("hadoop.config.resources", "", "fs.defaultFS", "hdfs://nn");
                property.modifyCatalogProps(standalone);
                Map<String, String> migrated = property.getStoragePropertiesForBinding(standalone);
                Assertions.assertFalse(migrated.containsKey(archive));
                Assertions.assertDoesNotThrow(() -> StorageAdapter.ofAll(migrated));
                Assertions.assertTrue(property.getProperties().containsKey(archive));
                Map<String, String> explicit = property.getStoragePropertiesForBinding(Map.of(archive, "active:8020"));
                Assertions.assertThrows(IllegalArgumentException.class, () -> StorageAdapter.ofAll(explicit));
            }
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @Test
    public void testHmsBindingKeepsPersistedTopologyAndValidatesSubmittedAddresses() {
        String nodes = "dfs.ha.namenodes.ns";
        String rpc = "dfs.namenode.rpc-address.ns.";
        Map<String, String> original = Map.of("type", "hms", "dfs.nameservices", "ns", nodes, "a,b",
                rpc + "a", "a:8020", rpc + "b", "b:8020", "dfs.client.failover.proxy.provider.ns",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        CatalogProperty property = new CatalogProperty(null, new HashMap<>(original));
        property.setPluginDerivedStorageDefaultsSupplier(Collections::emptyMap);
        Map<String, String> replace = Map.of(nodes, "a,C", rpc + "C", "c:8020");
        property.modifyCatalogProps(replace);
        Map<String, String> active = property.getEffectiveRawStorageProperties();
        Assertions.assertEquals("b:8020", property.getProperties().get(rpc + "b"));
        Assertions.assertEquals("c:8020", active.get(rpc + "C"));
        Assertions.assertFalse(active.containsKey(rpc + "b"));
        Assertions.assertEquals(active, property.getStoragePropertiesForBinding(replace));
        Assertions.assertDoesNotThrow(() -> StorageAdapter.ofAll(active));
        Map<String, String> explicit = property.getStoragePropertiesForBinding(Map.of(rpc + "b", "b:8020"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> StorageAdapter.ofAll(explicit));

        // The old service can be selected again using only the next journal delta.
        property.modifyCatalogProps(Map.of("dfs.nameservices", "other"));
        Assertions.assertFalse(property.getEffectiveRawStorageProperties().containsKey(nodes));
        property.modifyCatalogProps(Map.of("dfs.nameservices", "ns"));
        Assertions.assertEquals(active, property.getEffectiveRawStorageProperties());
    }
}
