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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * The Hive partition view is the parsed form of the cached partition names, so the names alone decide which
 * partitions a query sees: when they are reloaded in the background, when they are kept until REFRESH (TTL -1), when
 * REFRESH TABLE drops them, and when the table was re-created outside Doris with other partition keys.
 */
public class HiveConnectorPartitionViewRefreshTest {
    private static final String NAMES_TTL = "meta.cache.hive.partition_names.ttl-second";
    private static final String VIEW_TTL = "meta.cache.hive.partition_view.ttl-second";
    private static final List<String> OLD = Arrays.asList("p=1/q=1");
    private static final List<String> WITH_NEW_PARTITION = Arrays.asList("p=1/q=1", "p=2/q=2");

    private final Queue<Runnable> refreshes = new ArrayDeque<>();
    private final PartitionedHmsClient metastore = new PartitionedHmsClient();

    @BeforeEach
    void installAutoRefresh() {
        // Any measurable age is past the interval; refreshes are queued and run by the test.
        MetaCacheGovernance.configureAutoRefresh(Duration.ofNanos(1), refreshes::add);
    }

    @AfterEach
    void removeAutoRefresh() {
        MetaCacheGovernance.configureAutoRefresh(null, null);
    }

    @Test
    public void viewFollowsTheNamesReloadedInTheBackground() throws Exception {
        // MUTATION: serving the cached view without comparing its listing -> the new partition never shows -> red.
        HiveConnector connector = connector();
        HiveConnectorMetadata metadata = metadata(connector);
        Assertions.assertEquals(OLD, names(metadata));
        metastore.names = WITH_NEW_PARTITION;
        Thread.sleep(2);
        Assertions.assertEquals(OLD, names(metadata), "a due read serves the cached partitions meanwhile");
        runRefreshes();
        Assertions.assertEquals(WITH_NEW_PARTITION, names(metadata));

        // The view goes before the names (a shorter view TTL, or evicted alone) and comes back from the same names.
        dropViewOnly(connector);
        Assertions.assertEquals(WITH_NEW_PARTITION, names(metadata));
    }

    @Test
    public void viewWithoutExpirationFollowsTheNamesToo() throws Exception {
        // -1 on the view keeps the parsed form, not the listing: the partitions stay as fresh as the names.
        HiveConnectorMetadata metadata = metadata(connector(VIEW_TTL, "-1"));
        Assertions.assertEquals(OLD, names(metadata));
        metastore.names = WITH_NEW_PARTITION;
        Thread.sleep(2);
        names(metadata);
        runRefreshes();
        Assertions.assertEquals(WITH_NEW_PARTITION, names(metadata));
    }

    @Test
    public void namesWithoutExpirationKeepTheViewUntilRefreshTable() throws Exception {
        // The names are kept until REFRESH (-1) and the view has a positive TTL of its own: nothing may reload the
        // names on the view's behalf, since the materialized-view freshness check reads them too. MUTATION: a view
        // that lists the partitions itself -> the new partition shows before REFRESH -> red.
        HiveConnector connector = connector(NAMES_TTL, "-1", VIEW_TTL, "86400");
        HmsClient client = connector.wrapWithCache(metastore);
        HiveConnectorMetadata metadata = connector.newMetadata(client);
        Assertions.assertEquals(OLD, names(metadata));
        metastore.names = WITH_NEW_PARTITION;
        Thread.sleep(2);
        names(metadata);
        runRefreshes();
        Assertions.assertEquals(OLD, names(metadata));
        Assertions.assertEquals(OLD, client.listPartitionNames("db", "t", -1));

        connector.invalidateTable("db", "t");
        Assertions.assertEquals(WITH_NEW_PARTITION, names(metadata));
    }

    @Test
    public void namesWithOtherPartitionKeysAreRefusedUntilRefreshTable() throws Exception {
        // The table is re-created outside Doris with its partition columns in another order, and the names are
        // reloaded before the cached table. Pairing the cached keys (p, q) with q=20/p=10 would report p=20, q=10.
        // MUTATION: no key check -> no exception -> red.
        HiveConnector connector = connector();
        HiveConnectorMetadata metadata = metadata(connector);
        Assertions.assertEquals(OLD, names(metadata));
        metastore.names = Arrays.asList("q=20/p=10");
        Thread.sleep(2);
        names(metadata);
        runRefreshes();
        assertRefused(metadata, handle("p", "q"));
        dropViewOnly(connector);
        assertRefused(metadata, handle("p", "q"));

        connector.invalidateTable("db", "t");
        ConnectorPartitionInfo partition =
                metadata.listPartitions(null, handle("q", "p"), Optional.empty()).get(0);
        Assertions.assertEquals("10", partition.getPartitionValues().get("p"));
        Assertions.assertEquals("20", partition.getPartitionValues().get("q"));
    }

    @Test
    public void viewIsNotServedToATableWithOtherPartitionKeys() {
        // The same re-creation, with the cached table reloaded before the names: the cached view belongs to the old
        // keys. MUTATION: comparing the listing only -> the old view is served to the new table -> red.
        HiveConnectorMetadata metadata = metadata(connector());
        Assertions.assertEquals(OLD, names(metadata));
        assertRefused(metadata, handle("q", "p"));
    }

    @Test
    public void scanAndSizeEstimateReadTheListingOfTheView() throws Exception {
        // A listing of their own, under another limit, would be reloaded at another time than the view's: a scan could
        // list the partitions of a table that was dropped since. MUTATION: another limit in planScan, in streamSplits
        // or in the size estimate -> the metastore lists the names again -> red.
        HiveConnector connector = connector();
        HmsClient client = connector.wrapWithCache(metastore);
        HiveConnectorMetadata metadata = connector.newMetadata(client);
        HiveScanPlanProvider scan = new HiveScanPlanProvider(client, HiveTestProperties.minimal(),
                new FakeConnectorContext(), new HiveFileListingCache(HiveTestProperties.minimal(),
                        (location, fs) -> Collections.emptyList()));
        ScopeSession session = new ScopeSession(7L, "query", new TestStatementScope());
        HiveTableHandle table = handle("p", "q").toBuilder()
                .inputFormat("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat")
                .serializationLib("org.apache.hadoop.hive.ql.io.orc.OrcSerde").build();
        ConnectorScanRequest request = ConnectorScanRequest.builder(table, Collections.emptyList()).build();
        metastore.names = Collections.emptyList();

        Assertions.assertTrue(names(metadata).isEmpty());
        Assertions.assertTrue(scan.planScan(session, request).isEmpty());
        try (ConnectorSplitSource source = scan.streamSplits(session, request)) {
            Assertions.assertFalse(source.hasNext());
        }
        metadata.estimateDataSize(table, 0, (location, values) -> 1L);
        Assertions.assertEquals(1, metastore.listings);
    }

    @Test
    public void listingHeldAcrossRefreshTableIsNotServedAfterIt() throws Exception {
        // The metastore answers a listing late: it was taken before a partition was added and arrives after REFRESH
        // TABLE completed. The read that asked for it may use it, a read that starts afterwards may not. MUTATION:
        // serving the view that the late read left behind -> the added partition is missing -> red.
        HiveConnector connector = connector();
        HiveConnectorMetadata metadata = metadata(connector);
        CountDownLatch listed = new CountDownLatch(1);
        CountDownLatch answer = new CountDownLatch(1);
        metastore.beforeAnswer = () -> {
            listed.countDown();
            await(answer);
        };
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<List<String>> lateRead = executor.submit(() -> names(metadata));
            await(listed);
            metastore.beforeAnswer = () -> { };
            metastore.names = WITH_NEW_PARTITION;
            connector.invalidateTable("db", "t");
            answer.countDown();
            Assertions.assertEquals(OLD, lateRead.get(30, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
        Assertions.assertEquals(WITH_NEW_PARTITION, names(metadata));
    }

    private static HiveConnector connector(String... properties) {
        Map<String, String> catalogProperties = new HashMap<>();
        catalogProperties.put("hive.metastore.uris", "thrift://host:9083");
        for (int i = 0; i < properties.length; i += 2) {
            catalogProperties.put(properties[i], properties[i + 1]);
        }
        return new HiveConnector(catalogProperties, new FakeConnectorContext());
    }

    /** The metadata of a query, over the caching client the connector builds, here on top of the fake metastore. */
    private HiveConnectorMetadata metadata(HiveConnector connector) {
        return connector.newMetadata(connector.wrapWithCache(metastore));
    }

    private static HiveTableHandle handle(String... partitionKeys) {
        return new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Arrays.asList(partitionKeys))
                .build();
    }

    private static List<String> names(HiveConnectorMetadata metadata) {
        return metadata.listPartitions(null, handle("p", "q"), Optional.empty()).stream()
                .map(ConnectorPartitionInfo::getPartitionName)
                .collect(Collectors.toList());
    }

    private static void assertRefused(HiveConnectorMetadata metadata, HiveTableHandle handle) {
        String message = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.listPartitions(null, handle, Optional.empty())).getMessage();
        Assertions.assertTrue(message.contains("does not match the table's partition keys")
                && message.contains("REFRESH TABLE"), message);
    }

    /** Drops the view's own entry; a table invalidation would drop the names too. */
    @SuppressWarnings("unchecked")
    private static void dropViewOnly(HiveConnector connector) {
        ((MetaCache<ConnectorTableKey, ?>) connector.metaCacheEntryForTest("hive-partition-view"))
                .invalidateKey(new ConnectorTableKey("db", "t", -1L, -1L));
    }

    private void runRefreshes() {
        Runnable refresh;
        while ((refresh = refreshes.poll()) != null) {
            refresh.run();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** A metastore whose partition names the test changes, and whose answers it can hold back. */
    private static final class PartitionedHmsClient implements HmsClient {
        volatile List<String> names = OLD;
        volatile Runnable beforeAnswer = () -> { };
        volatile int listings;

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            listings++;
            List<String> listed = new ArrayList<>(names);
            beforeAnswer.run();
            return listed;
        }

        @Override
        public HmsTableInfo getTable(String dbName, String tableName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName, List<String> partNames) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listDatabases() {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsDatabaseInfo getDatabase(String dbName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listTables(String dbName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean tableExists(String dbName, String tableName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, String> getDefaultColumnValues(String dbName, String tableName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsPartitionInfo getPartition(String dbName, String tableName, List<String> values) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }
}
