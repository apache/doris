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

package org.apache.doris.connector.hudi;

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

class HudiFileSystemViewCacheTest {
    private static final String OPTION = "hoodie.filesystem.view.incr.timeline.sync.enable";
    private static final long CATALOG_ID = Long.MIN_VALUE + 759L;
    private static final String LATEST = "20261212180000000";
    private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"t\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"p\",\"type\":\"string\"}]}";

    @TempDir
    Path root;
    private HoodieTableMetaClient meta;
    private HudiTableHandle handle;

    private void init(HoodieTableType type) throws Exception {
        String uri = root.toUri().toString();
        meta = HoodieTableMetaClient.newTableBuilder().setTableType(type).setTableName("t")
                .setPartitionFields("p").setTableCreateSchema(SCHEMA)
                .initTable(new HadoopStorageConfiguration(new Configuration()), uri);
        handle = new HudiTableHandle.Builder("db", "t", uri, type.name())
                .partitionKeyNames(List.of("p")).prunedPartitionPaths(List.of("p=1")).build();
        addFile(LATEST);
    }

    private void addFile(String time) throws Exception {
        // The view reads file names and lengths only. No parquet reader is invoked.
        String id = UUID.randomUUID() + "-0";
        Path dir = Files.createDirectories(root.resolve("p=1"));
        String file = id + "_0-0-0_" + time + ".parquet";
        Files.write(dir.resolve(file), new byte[] {1});
        boolean mor = meta.getTableType() == HoodieTableType.MERGE_ON_READ;
        if (mor) {
            Files.write(dir.resolve("." + id + "_" + time + ".log.1_0-0-0"), new byte[] {2});
        }
        String action = mor ? HoodieTimeline.DELTA_COMMIT_ACTION : HoodieTimeline.COMMIT_ACTION;
        HoodieWriteStat stat = new HoodieWriteStat();
        stat.setPartitionPath("p=1");
        stat.setFileId(id);
        stat.setPath("p=1/" + file);
        stat.setFileSizeInBytes(1L);
        HoodieCommitMetadata commit = new HoodieCommitMetadata();
        commit.setOperationType(WriteOperationType.INSERT);
        commit.addWriteStat("p=1", stat);
        HoodieInstant requested = meta.createNewInstant(HoodieInstant.State.REQUESTED, action, time);
        meta.getActiveTimeline().createNewInstant(requested);
        meta.getActiveTimeline().transitionRequestedToInflight(requested, Option.empty());
        meta.getActiveTimeline().saveAsComplete(false,
                meta.createNewInstant(HoodieInstant.State.INFLIGHT, action, time), Option.of(commit));
        meta.reloadActiveTimeline();
    }

    private Map<String, String> enabled() {
        Map<String, String> properties = HudiTestProperties.minimalMap();
        properties.put(OPTION, "true");
        return properties;
    }

    private HudiConnector connector(Map<String, String> properties) {
        return new HudiConnector(properties, new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "test";
            }

            @Override
            public long getCatalogId() {
                return CATALOG_ID;
            }
        });
    }

    private MetaCache<?, ?> entry() {
        return MetaCacheGovernance.catalogCaches(CATALOG_ID).get(0).entries().get("hudi-fs-view");
    }

    private List<ConnectorScanRange> scan(HudiConnector connector, HudiTableHandle table) {
        // A new provider and no session ensure that statement-scoped scan reuse cannot mask a miss.
        return connector.getScanPlanProvider().planScan(null, ConnectorScanRequest.builder(table, List.of()).build());
    }

    @Test
    void reusesFilesAcrossProvidersAndSeesLateCommitWithSameLatestInstant() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (HudiConnector connector = connector(enabled())) {
            ConnectorScanRange first = scan(connector, handle).get(0);
            ConnectorScanRange second = scan(connector, handle).get(0);
            Assertions.assertNotSame(first, second);
            Assertions.assertEquals(first.getPath(), second.getPath());
            Assertions.assertEquals(1, entry().metrics().getHitCount());
            Assertions.assertEquals(1, entry().loadSuccessCount());

            addFile("20261212175900000");
            Assertions.assertEquals(2, scan(connector, handle).size());
            Assertions.assertEquals(1, entry().loadSuccessCount());
        }
        Assertions.assertTrue(MetaCacheGovernance.catalogCaches(CATALOG_ID).isEmpty());
    }

    @Test
    void overlappingPrunedScansShareOneTableView() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Path dir = Files.createDirectories(root.resolve("p=2"));
        Files.write(dir.resolve(UUID.randomUUID() + "-0_0-0-0_" + LATEST + ".parquet"), new byte[] {2});
        try (HudiConnector connector = connector(enabled())) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            HudiTableHandle both = handle.toBuilder().prunedPartitionPaths(List.of("p=1", "p=2")).build();
            List<ConnectorScanRange> ranges = scan(connector, both);
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertTrue(ranges.stream().anyMatch(r -> r.getPath().orElseThrow().contains("/p=2/")));
            Assertions.assertEquals(1, entry().metrics().getHitCount());
            Assertions.assertEquals(1, entry().loadSuccessCount());
        }
    }

    @Test
    void preservesMorLogsAndHonorsRefresh() throws Exception {
        init(HoodieTableType.MERGE_ON_READ);
        try (HudiConnector connector = connector(enabled())) {
            for (int i = 0; i < 2; i++) {
                HudiScanRange range = (HudiScanRange) scan(connector, handle).get(0);
                Assertions.assertEquals("jni", range.getFileFormat());
            }
            Assertions.assertEquals(1, entry().metrics().getHitCount());
            connector.invalidateTable("db", "other");
            Assertions.assertEquals(1, entry().size());
            connector.invalidateTable("db", "t");
            Assertions.assertEquals(0, entry().size());
            scan(connector, handle);
            connector.invalidateDb("db");
            Assertions.assertEquals(0, entry().size());
            scan(connector, handle);
            connector.invalidateAll();
            Assertions.assertEquals(0, entry().size());
        }
    }

    @Test
    void pendingWritesReuseViewAndTimeTravelUsesPrivateView() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (HudiConnector connector = connector(enabled())) {
            Assertions.assertEquals(1, scan(connector, handle.toBuilder().queryInstant(LATEST).build()).size());
            Assertions.assertEquals(0, entry().size());
            scan(connector, handle);
            meta.getActiveTimeline().createNewInstant(meta.createNewInstant(
                    HoodieInstant.State.REQUESTED, HoodieTimeline.COMMIT_ACTION, "20261212190000000"));
            Assertions.assertEquals(1, scan(connector, handle).size());
            Assertions.assertEquals(1, entry().metrics().getHitCount());
        }
    }

    @Test
    void invalidationRetiresOnlyAfterLastReader() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            HudiFileSystemViewCache.Lease first = HudiFileSystemViewCache.acquire(cache, handle, meta);
            try (HudiFileSystemViewCache.Lease second = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                Assertions.assertSame(first.view, second.view);
                owner.invalidateTable("db", "t");
                first.close();
                first.close();
                Assertions.assertFalse(second.view.isClosed());
                try (HudiFileSystemViewCache.Lease fresh = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                    Assertions.assertNotSame(first.view, fresh.view);
                }
            } finally {
                first.close();
            }
            Assertions.assertTrue(first.view.isClosed());
        }
    }

    @Test
    void incrementalFallbackCannotBorrowTheLatestSnapshotView() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        HudiTableHandle incremental = handle.toBuilder().beginInstant("20261212170000000").endInstant(LATEST).build();
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            try (HudiFileSystemViewCache.Lease snapshot = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                HudiFileSystemViewCache.Lease fallback = HudiFileSystemViewCache.acquire(cache, incremental, meta);
                try (fallback) {
                    Assertions.assertNotSame(snapshot.view, fallback.view);
                }
                Assertions.assertTrue(fallback.view.isClosed());
                Assertions.assertFalse(snapshot.view.isClosed());
            }
        }
    }

    @Test
    void catalogOptInRequiredAndBadValuesRejected() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Map<String, String> settings = HudiTestProperties.minimalMap();
        for (String value : List.of("unset", "false", "true", "false")) {
            if (!value.equals("unset")) {
                settings.put(OPTION, value);
            }
            try (HudiConnector connector = connector(settings)) {
                Assertions.assertEquals(1, scan(connector, handle).size());
                Assertions.assertEquals(Boolean.parseBoolean(value), entry() != null);
            }
        }
        settings.put(OPTION, "typo");
        Assertions.assertThrows(IllegalArgumentException.class, () -> HudiCatalogProperties.of(settings));
    }

    @ParameterizedTest
    @CsvSource({"meta.cache.hudi.fs_view.enable,false", "meta.cache.hudi.fs_view.ttl-second,0",
            "meta.cache.hudi.fs_view.capacity,0", "meta.cache.hudi.fs_view.max-weight,1KB", "meta.cache.max-weight,1MB"})
    void disabledOrByteBoundedCacheUsesScanLocalView(String property, String value) throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Map<String, String> properties = enabled();
        properties.put(property, value);
        try (HudiConnector connector = connector(properties)) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            Assertions.assertTrue(entry() == null || entry().size() == 0L);
        }
    }
}
