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

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.hms.CachingHmsClient;
import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * PERF-06 (S6) tests for the cross-query DERIVED partition-view cache ("cache A", the generic
 * {@link ConnectorMetadataCache}) wired into {@link HiveConnectorMetadata#listPartitions}. Hive does NOT
 * override {@code getMvccPartitionView} for a real hive handle (it returns the SPI default
 * {@code Optional.empty()} — fe-core's generic MTMV model already falls back to {@code listPartitions}), so —
 * like paimon's single typed field — there is exactly ONE enumeration hook to wrap.
 *
 * <p>Uses a {@link CountingHmsClient} double (no Mockito, no docker). {@link HiveConnectorMetadata#listPartitions}
 * reads the partition names on every call, from the names cache of {@link CachingHmsClient} in production, and a
 * view cache HIT skips the per-name {@link HiveWriteUtils#toPartitionValues} parse +
 * {@link ConnectorPartitionInfo} construction: it returns the same list instance. The call count on
 * {@code listPartitionNames} is the enumeration counter — the same seam
 * {@link HiveConnectorMetadataPartitionListTest} already asserts seam-touch on.
 *
 * <p>Hive is snapshot-less (its {@code beginQuerySnapshot} always pins {@code -1}) and its
 * {@link HiveTableHandle} carries no schema version, so cache A's key is always
 * {@code (db, table, -1, -1)} for a given table — unlike iceberg/paimon there is no "distinct snapshot"
 * dimension to re-key on; a view is re-derived when the names it was built from change
 * ({@link HiveConnectorPartitionViewRefreshTest}) or on the explicit invalidation hooks (+ TTL).
 */
public class HiveConnectorMetadataPartitionViewCacheTest {

    private static final List<String> PART_KEYS = Arrays.asList("year", "month");
    private static final List<String> PARTITIONS = Arrays.asList(
            "year=2023/month=12",
            "year=2024/month=01");

    private static HiveConnectorMetadata metadataWithCache(HmsClient client,
            ConnectorMetadataCache<HivePartitionView> cache) {
        return new HiveConnectorMetadata(client, HiveTestProperties.minimal(), new FakeConnectorContext(),
                type -> {
                    throw new UnsupportedOperationException();
                },
                handle -> {
                    throw new UnsupportedOperationException();
                },
                new HiveFileListingCache(HiveTestProperties.minimal()), cache);
    }

    private static ConnectorMetadataCache<HivePartitionView> partitionViewCache() {
        return partitionViewCache(CatalogMetaCache.unmanaged());
    }

    private static ConnectorMetadataCache<HivePartitionView> partitionViewCache(CatalogMetaCache owner) {
        return new ConnectorMetadataCache<>(
                owner, "hive-partition-view", "hive", "partition_view", Collections.emptyMap());
    }

    /** The names cache below the view, in the same owner: a hit of it costs no metastore call. */
    private static HmsClient withNamesCache(CatalogMetaCache owner, HmsClient client) {
        return new CachingHmsClient(owner, client, Collections.emptyMap());
    }

    private static HiveTableHandle handle() {
        return new HiveTableHandle.Builder("db1", "t1", HiveTableType.HIVE)
                .partitionKeyNames(PART_KEYS)
                .partitionKeyTypes(Map.of("year", "STRING", "month", "STRING"))
                .build();
    }

    private static List<String> names(List<ConnectorPartitionInfo> infos) {
        return infos.stream().map(ConnectorPartitionInfo::getPartitionName).collect(Collectors.toList());
    }

    @Test
    public void largePartitionViewCanBeEstimatedWithoutTheReflectiveVisitLimit() {
        List<ConnectorPartitionInfo> partitions = new ArrayList<>();
        for (int index = 0; index < 20_000; index++) {
            String value = Integer.toString(index);
            partitions.add(new ConnectorPartitionInfo("p=" + value,
                    Collections.singletonMap("p", value), Collections.emptyMap(),
                    Collections.singletonList(value), Collections.emptyList()));
        }

        Assertions.assertTrue(HivePartitionViewSizeEstimator.estimateEntry(
                new ConnectorTableKey("db", "table", -1L, -1L), view(partitions)).isComplete());
    }

    private static HivePartitionView view(List<ConnectorPartitionInfo> partitions) {
        return new HivePartitionView(names(partitions), PART_KEYS, partitions);
    }

    @Test
    public void partitionViewWeightIncludesTheListingItWasBuiltFrom() {
        ConnectorTableKey key = new ConnectorTableKey("db1", "t1", -1L, -1L);
        List<ConnectorPartitionInfo> partitions = metadataWithCache(
                new CountingHmsClient(PARTITIONS), null).listPartitions(null, handle(), Optional.empty());
        long bytes = HivePartitionViewSizeEstimator.estimateEntry(key, view(partitions)).getBytes();
        long withoutListing = HivePartitionViewSizeEstimator.estimateEntry(
                key, new HivePartitionView(Collections.emptyList(), PART_KEYS, partitions)).getBytes();
        Assertions.assertEquals(JvmSizeUtils.objectArraySize(PARTITIONS.size()) - JvmSizeUtils.objectArraySize(0),
                bytes - withoutListing, "the listing adds its references; its strings are the partition names");
    }

    @Test
    public void partitionViewWeightIncludesTailAtEveryPosition() {
        List<String> partitionNames = new ArrayList<>(Collections.nCopies(1000, "year=x/month=01"));
        ConnectorTableKey key = new ConnectorTableKey("db1", "t1", -1L, -1L);
        List<ConnectorPartitionInfo> baseline = metadataWithCache(
                new CountingHmsClient(partitionNames), null).listPartitions(null, handle(), Optional.empty());
        long baselineBytes = HivePartitionViewSizeEstimator.estimateEntry(key, view(baseline)).getBytes();
        String large = "x".repeat(1024 * 1024);
        String largeName = "year=" + large + "/month=01";
        long growth = JvmSizeUtils.stringSize(largeName) - JvmSizeUtils.stringSize("year=x/month=01")
                + 2 * (JvmSizeUtils.stringSize(large) - JvmSizeUtils.stringSize("x"));
        for (int position : new int[] {0, 333, 998, 999}) {
            List<String> names = new ArrayList<>(partitionNames);
            names.set(position, largeName);
            List<ConnectorPartitionInfo> partitions = metadataWithCache(
                    new CountingHmsClient(names), null).listPartitions(null, handle(), Optional.empty());
            Assertions.assertEquals(baselineBytes + growth,
                    HivePartitionViewSizeEstimator.estimateEntry(key, view(partitions)).getBytes(),
                    "the tail must neither be missed nor extrapolated at index " + position);
        }
    }

    @Test
    public void listPartitionsCachesDerivedListAcrossQueries() {
        // WHY: cache A must memoize the BUILT List<ConnectorPartitionInfo> keyed by (db, table, -1, -1), so a
        // repeated query on the same table skips the derived rebuild; the names cache below it skips the
        // hmsClient.listPartitionNames round-trip. MUTATION: not consulting the view cache (compute directly every
        // call) -> another list -> red; not reading the names through their cache -> two round-trips -> red.
        CountingHmsClient client = new CountingHmsClient(PARTITIONS);
        CatalogMetaCache owner = CatalogMetaCache.unmanaged();
        HiveConnectorMetadata md = metadataWithCache(withNamesCache(owner, client), partitionViewCache(owner));
        HiveTableHandle h = handle();

        List<ConnectorPartitionInfo> first = md.listPartitions(null, h, Optional.empty());
        List<ConnectorPartitionInfo> second = md.listPartitions(null, h, Optional.empty());

        Assertions.assertEquals(PARTITIONS, names(first));
        Assertions.assertSame(first, second, "the cached list is returned verbatim");
        Assertions.assertEquals(1, client.listPartitionNamesCalls,
                "a cache hit must not re-enumerate (listPartitionNames once)");
        Assertions.assertFalse(client.getPartitionsCalled,
                "an unfiltered listing must never pay the per-partition round-trip");
    }

    @Test
    public void listPartitionsFetchesPerPartitionMetadataOnlyWhenAPredicateResolves() {
        // WHY: the unfiltered listing is the hot partition-pruning path and must stay names-only; only a
        // predicate the connector resolves may fetch the surviving partitions by name. MUTATION: making the
        // unfiltered path call get_partitions_by_names -> the first assertion goes red.
        CountingHmsClient client = new CountingHmsClient(PARTITIONS);
        HiveConnectorMetadata md = metadataWithCache(client, partitionViewCache());
        HiveTableHandle h = handle();

        md.listPartitions(null, h, Optional.empty());
        Assertions.assertFalse(client.getPartitionsCalled,
                "an unfiltered listing must list names only, not get_partitions_by_names");

        ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("year", ConnectorType.of("STRING")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024"));
        md.listPartitions(null, h, Optional.of(filter));
        Assertions.assertTrue(client.getPartitionsCalled,
                "a resolved predicate fetches the surviving partitions by name");
    }

    @Test
    public void listPartitionsInvalidateTableForcesReEnumeration() {
        // WHY: REFRESH TABLE (HiveConnector.invalidateTable -> the catalog's one cache owner) must drop the cached
        // names and the list built from them, so the next query re-enumerates live. MUTATION: invalidateTable not
        // wired -> the second call hits the stale entries -> listPartitionNamesCalls stays 1 -> red.
        CountingHmsClient client = new CountingHmsClient(PARTITIONS);
        CatalogMetaCache owner = CatalogMetaCache.unmanaged();
        ConnectorMetadataCache<HivePartitionView> cache = partitionViewCache(owner);
        HiveConnectorMetadata md = metadataWithCache(withNamesCache(owner, client), cache);
        HiveTableHandle h = handle();

        md.listPartitions(null, h, Optional.empty());
        cache.invalidateTable("db1", "t1");
        md.listPartitions(null, h, Optional.empty());
        Assertions.assertEquals(2, client.listPartitionNamesCalls, "invalidateTable must force a re-enumeration");
    }

    @Test
    public void listPartitionsInvalidateAllForcesReEnumeration() {
        // WHY: REFRESH CATALOG (HiveConnector.invalidateAll -> the catalog's one cache owner) must drop the cached
        // names and the list built from them. MUTATION: invalidateAll not wired -> the second call hits ->
        // listPartitionNamesCalls stays 1 -> red.
        CountingHmsClient client = new CountingHmsClient(PARTITIONS);
        CatalogMetaCache owner = CatalogMetaCache.unmanaged();
        ConnectorMetadataCache<HivePartitionView> cache = partitionViewCache(owner);
        HiveConnectorMetadata md = metadataWithCache(withNamesCache(owner, client), cache);
        HiveTableHandle h = handle();

        md.listPartitions(null, h, Optional.empty());
        cache.invalidateAll();
        md.listPartitions(null, h, Optional.empty());
        Assertions.assertEquals(2, client.listPartitionNamesCalls, "invalidateAll must force a re-enumeration");
    }

    @Test
    public void listPartitionsWithFilterBypassesCache() {
        // WHY: a present filter must BYPASS the cache and compute directly -- and must NOT populate it either: the
        // cache-A key carries no filter dimension, so a cached filtered result would be served to a later
        // empty-filter (pruning) call. Bypassing keeps the two paths independent, mirroring the iceberg/paimon
        // pattern. MUTATION: caching regardless of filter -> the second filtered call returns the cached list ->
        // red, and the following empty-filter call returns the filtered one -> red.
        CountingHmsClient client = new CountingHmsClient(PARTITIONS);
        HiveConnectorMetadata md = metadataWithCache(client, partitionViewCache());
        HiveTableHandle h = handle();

        ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("year", ConnectorType.of("STRING")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024"));
        List<ConnectorPartitionInfo> filtered = md.listPartitions(null, h, Optional.of(filter));
        Assertions.assertEquals(Collections.singletonList("year=2024/month=01"), names(filtered));
        Assertions.assertNotSame(filtered, md.listPartitions(null, h, Optional.of(filter)),
                "a present filter must bypass the cache (compute every call)");
        Assertions.assertEquals(PARTITIONS, names(md.listPartitions(null, h, Optional.empty())),
                "the empty-filter call must not see a filtered result (filtered calls never populate)");
    }

    @Test
    public void listPartitionsNullCacheEnumeratesEveryCall() {
        // The convenience/test-ctor analogue: a null cache means compute directly every call -> the seam runs on
        // every query (no cross-query sharing). MUTATION: defaulting to a shared cache when null was intended ->
        // the same list twice -> red.
        CountingHmsClient client = new CountingHmsClient(PARTITIONS);
        HiveConnectorMetadata md = metadataWithCache(client, null);
        HiveTableHandle h = handle();

        List<ConnectorPartitionInfo> first = md.listPartitions(null, h, Optional.empty());
        Assertions.assertNotSame(first, md.listPartitions(null, h, Optional.empty()),
                "a null (disabled) cache must build the list every call");
        Assertions.assertEquals(2, client.listPartitionNamesCalls, "a null (disabled) cache must re-enumerate every call");
    }

    /**
     * Minimal {@link HmsClient} double: {@code listPartitionNames} returns a fixed list and counts calls;
     * {@code getPartitions} echoes the requested names back and records the call, so an unfiltered listing can
     * assert it never paid that per-partition round-trip while a predicate fallback can assert it did
     * (mirrors {@link HiveConnectorMetadataPartitionListTest}'s FakeHmsClient).
     */
    private static final class CountingHmsClient implements HmsClient {
        private final List<String> partitionNames;
        int listPartitionNamesCalls;
        boolean getPartitionsCalled;

        CountingHmsClient(List<String> partitionNames) {
            this.partitionNames = partitionNames;
        }

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            listPartitionNamesCalls++;
            return partitionNames;
        }

        @Override
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName, List<String> partNames) {
            getPartitionsCalled = true;
            List<HmsPartitionInfo> result = new ArrayList<>();
            for (String name : partNames) {
                result.add(new HmsPartitionInfo(HiveWriteUtils.toPartitionValues(name), name,
                        null, null, null, Collections.emptyMap()));
            }
            return result;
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
        public HmsTableInfo getTable(String dbName, String tableName) {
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
