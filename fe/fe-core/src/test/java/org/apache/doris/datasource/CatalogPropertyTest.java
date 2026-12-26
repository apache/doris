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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class CatalogPropertyTest {

    @Test
    public void testHaReplacementKeepsSharedServicesWhenReplayingUpdates() {
        String provider = "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider";
        Map<String, String> original = Map.of("type", "hms", "dfs.nameservices", "ns1,shared",
                "dfs.ha.namenodes.ns1", "nn1,nn2", "dfs.namenode.rpc-address.ns1.nn1", "a:8020",
                "dfs.namenode.rpc-address.ns1.nn2", "b:8020", "dfs.client.failover.proxy.provider.ns1", provider,
                "dfs.ha.namenodes.shared", "s1,s2", "dfs.namenode.rpc-address.shared.s1", "s1:8020",
                "dfs.namenode.rpc-address.shared.s2", "s2:8020", "dfs.client.failover.proxy.provider.shared", provider);
        Map<String, String> update = Map.of("dfs.nameservices", "shared, ns2",
                "dfs.ha.namenodes.ns2", "nn1,nn2", "dfs.namenode.rpc-address.ns2.nn1", "c:8020",
                "dfs.namenode.rpc-address.ns2.nn2", "d:8020", "dfs.client.failover.proxy.provider.ns2", provider);
        CatalogProperty property = new CatalogProperty(null, new HashMap<>(original));
        property.modifyCatalogProps(update);
        Map<String, String> expected = new HashMap<>(original);
        expected.keySet().removeIf(key -> key.contains(".ns1"));
        expected.putAll(update);
        Assertions.assertEquals(expected, property.getProperties());
        property.modifyCatalogProps(update);
        Assertions.assertEquals(expected, property.getProperties());
        Assertions.assertDoesNotThrow(() -> StorageAdapter.ofAll(property.getProperties()));
    }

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
    public void testHaNodeChangesAreIdempotentAndKeepExplicitAddresses() {
        String nodes = "dfs.ha.namenodes.MyNS";
        String rpc = "dfs.namenode.rpc-address.MyNS.";
        Map<String, String> original = Map.of("type", "hms", "dfs.nameservices", "MyNS", nodes, "A,B",
                rpc + "A", "host1:8020", rpc + "B", "host2:8020", "dfs.client.failover.proxy.provider.MyNS",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        CatalogProperty property = new CatalogProperty(null, new HashMap<>(original));
        Map<String, String> replace = Map.of(nodes, "A, b", rpc + "b", "host3:8020");
        property.modifyCatalogProps(replace);
        Map<String, String> expected = new HashMap<>(original);
        expected.remove(rpc + "B");
        expected.putAll(replace);
        Assertions.assertEquals(expected, property.getProperties());
        property.modifyCatalogProps(replace);
        Assertions.assertEquals(expected, property.getProperties());

        property.modifyCatalogProps(Map.of(nodes, "A,b,C", rpc + "C", "host4:8020"));
        property.modifyCatalogProps(Map.of(rpc + "b", "new-host:8020"));
        Assertions.assertEquals("host1:8020", property.getProperties().get(rpc + "A"));
        property.modifyCatalogProps(Map.of("dfs.nameservices", "MyNS", nodes, "b,C"));
        Assertions.assertFalse(property.getProperties().containsKey(rpc + "A"));
        Assertions.assertEquals("new-host:8020", property.getProperties().get(rpc + "b"));
        Assertions.assertDoesNotThrow(() -> StorageAdapter.ofAll(property.getProperties()));

        property.modifyCatalogProps(Map.of(nodes, "A,C", rpc + "A", "host1:8020", rpc + "b", "old:8020"));
        Assertions.assertEquals("old:8020", property.getProperties().get(rpc + "b"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> StorageAdapter.ofAll(property.getProperties()));
    }
}
