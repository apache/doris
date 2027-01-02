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
import org.apache.doris.fs.FileSystemFactory;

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
import java.util.Set;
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
        String xml = "<configuration>"
                + "<property><name>dfs.nameservices</name><value>prod,prod.archive</value></property>"
                + "<property><name>dfs.ha.namenodes.prod.archive</name><value>nn1,nn2</value></property>"
                + "<property><name>dfs.namenode.rpc-address.prod.nn1</name><value>p1:8020</value></property>"
                + "<property><name>dfs.namenode.rpc-address.prod.nn2</name><value>p2:8020</value></property>"
                + "<property><name>dfs.namenode.rpc-address.prod.archive.nn2</name><value>a2:8020</value></property>"
                + "<property><name>dfs.client.failover.proxy.provider.prod</name><value>site</value></property>"
                + "<property><name>dfs.client.failover.proxy.provider.prod.archive</name><value>site</value></property>"
                + "</configuration>";
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            for (String type : List.of("hms", "iceberg", "paimon")) {
                Files.writeString(dir.resolve("site.xml"), xml);
                Map<String, String> inputs = new HashMap<>(Map.of("type", type, "hadoop.config.resources", "site.xml",
                        "fs.defaultFS", "hdfs://prod", "dfs.ha.namenodes.prod", "nn1,nn2", archive, "active:8020",
                        retired, "retired:8020"));
                CatalogProperty property = new CatalogProperty(null, inputs);
                property.setPluginDerivedStorageDefaultsSupplier(Collections::emptyMap);
                Map<String, String> active = property.getStorageAdaptersMap().get(StorageTypeId.HDFS)
                        .getBackendConfigProperties();
                Assertions.assertEquals("active:8020", active.get(archive));
                Assertions.assertFalse(active.containsKey(retired));
                Assertions.assertTrue(property.getProperties().containsKey(retired));
                Assertions.assertThrows(IllegalArgumentException.class, () -> bind(property, Set.of(retired)));

                // Rotate the XML between the connector's raw map copy and the actual bind.
                Map<String, String> raw = property.getEffectiveRawStorageProperties();
                Files.writeString(dir.resolve("site.xml"), xml.replace("nn1,nn2", "nn0,nn2"));
                Map<String, String> rotated = FileSystemFactory.bindAllStorageProperties(raw).get(0)
                        .toHadoopProperties().get().toHadoopConfigurationMap();
                Assertions.assertEquals("retired:8020", rotated.get(retired));
                Assertions.assertFalse(rotated.containsKey(archive));
                Assertions.assertEquals("active:8020", active.get(archive));

                Map<String, String> standalone = Map.of("hadoop.config.resources", "", "fs.defaultFS", "hdfs://nn");
                property.modifyCatalogProps(standalone);
                Assertions.assertFalse(bind(property, standalone.keySet()).containsKey(archive));
                Assertions.assertTrue(property.getProperties().containsKey(archive));
                Assertions.assertThrows(IllegalArgumentException.class, () -> bind(property, Set.of(archive)));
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
        Map<String, String> active = bind(property, Set.of());
        Assertions.assertEquals("b:8020", property.getProperties().get(rpc + "b"));
        Assertions.assertEquals("c:8020", active.get(rpc + "C"));
        Assertions.assertFalse(active.containsKey(rpc + "b"));
        Assertions.assertEquals(active, bind(property, replace.keySet()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> bind(property, Set.of(rpc + "b")));

        // The old service can be selected again using only the next journal delta.
        property.modifyCatalogProps(Map.of("dfs.nameservices", "other", "dfs.ha.namenodes.other", "a,b",
                "dfs.namenode.rpc-address.other.a", "a:8020", "dfs.namenode.rpc-address.other.b", "b:8020",
                "dfs.client.failover.proxy.provider.other", "org.apache.hadoop.hdfs.server.namenode.ha."
                        + "ConfiguredFailoverProxyProvider"));
        Assertions.assertFalse(bind(property, Set.of()).containsKey(nodes));
        property.modifyCatalogProps(Map.of("dfs.nameservices", "ns"));
        Assertions.assertEquals(active, bind(property, Set.of()));
    }

    private static Map<String, String> bind(CatalogProperty property, Set<String> submitted) {
        return FileSystemFactory.bindAllStorageProperties(property.getProperties(), submitted).get(0)
                .toHadoopProperties().get().toHadoopConfigurationMap();
    }
}
