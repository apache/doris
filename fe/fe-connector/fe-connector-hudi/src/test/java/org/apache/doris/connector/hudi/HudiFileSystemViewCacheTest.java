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
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hudi.avro.model.HoodieCompactionOperation;
import org.apache.hudi.avro.model.HoodieCompactionPlan;
import org.apache.hudi.avro.model.HoodieMetadataRecord;
import org.apache.hudi.avro.model.HoodieRollbackMetadata;
import org.apache.hudi.avro.model.HoodieRollbackPartitionMetadata;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.log.HoodieLogFormat;
import org.apache.hudi.common.table.log.block.HoodieAvroDataBlock;
import org.apache.hudi.common.table.log.block.HoodieLogBlock.HeaderMetadataType;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.metadata.HoodieMetadataPayload;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

class HudiFileSystemViewCacheTest {
    private static final String OPTION = "hoodie.filesystem.view.incr.timeline.sync.enable";
    private static final long CATALOG_ID = Long.MIN_VALUE + 759L;
    private static final String FIRST = "20261212175800000";
    private static final String LATE = "20261212175900000";
    private static final String LATEST = "20261212180000000";
    private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"t\",\"fields\":["
            + "{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"p\",\"type\":\"string\"}]}";

    @TempDir
    Path root;
    private HoodieTableMetaClient meta;
    private HudiTableHandle handle;

    private void init(HoodieTableType type) throws Exception {
        init(type, 8);
    }

    private String init(HoodieTableType type, int version) throws Exception {
        return init(type, version, LATEST);
    }

    private String init(HoodieTableType type, int version, String initial) throws Exception {
        String uri = root.toUri().toString();
        meta = HoodieTableMetaClient.newTableBuilder().setTableType(type).setTableVersion(version)
                .setTableName("t")
                .setPartitionFields("p").setTableCreateSchema(SCHEMA)
                .initTable(new HadoopStorageConfiguration(new Configuration()), uri);
        handle = new HudiTableHandle.Builder("db", "t", uri, type.name())
                .partitionKeyNames(List.of("p")).prunedPartitionPaths(List.of("p=1")).build();
        return addFile(initial);
    }

    private String addFile(String time) throws Exception {
        HoodieCommitMetadata commit = new HoodieCommitMetadata();
        commit.setOperationType(WriteOperationType.INSERT);
        String action = meta.getTableType() == HoodieTableType.MERGE_ON_READ
                ? HoodieTimeline.DELTA_COMMIT_ACTION : HoodieTimeline.COMMIT_ACTION;
        return addFile(time, action, commit);
    }

    private String addFile(String time, String action, HoodieCommitMetadata commit) throws Exception {
        String id = writeFile(time, commit, "p=1", ".parquet");
        complete(time, action, commit);
        return id;
    }

    private String writeFile(String time, HoodieCommitMetadata commit, String partition, String extension)
            throws Exception {
        // The view reads file names and lengths only. No parquet reader is invoked.
        String id = UUID.randomUUID() + "-0";
        Path dir = Files.createDirectories(root.resolve(partition));
        String file = id + "_0-0-0_" + time + extension;
        Files.write(dir.resolve(file), new byte[] {1});
        boolean mor = meta.getTableType() == HoodieTableType.MERGE_ON_READ;
        if (mor) {
            writeLog(commit, partition, id, time);
        }
        recordWrite(commit, partition, id, file);
        return id;
    }

    private String writeLog(HoodieCommitMetadata commit, String partition, String id, String time) throws IOException {
        String name = "." + id + "_" + time + ".log.1_0-0-0";
        Files.write(root.resolve(partition).resolve(name), new byte[] {2});
        recordWrite(commit, partition, id, name);
        return name;
    }

    private void recordWrite(HoodieCommitMetadata commit, String partition, String id, String file) {
        HoodieWriteStat stat = new HoodieWriteStat();
        stat.setPartitionPath(partition);
        stat.setFileId(id);
        stat.setPath(partition + "/" + file);
        stat.setFileSizeInBytes(1L);
        commit.addWriteStat(partition, stat);
    }

    private void complete(String time, String action, HoodieCommitMetadata commit) {
        complete(meta, time, action, commit);
    }

    private void complete(HoodieTableMetaClient meta, String time, String action, HoodieCommitMetadata commit) {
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
        return connector(properties, CATALOG_ID);
    }

    private HudiConnector connector(Map<String, String> properties, long catalogId) {
        return new HudiConnector(properties, new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "test";
            }

            @Override
            public long getCatalogId() {
                return catalogId;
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

    public static class RecordingFileSystem extends LocalFileSystem {
        private static final AtomicInteger LISTINGS = new AtomicInteger();
        private Runnable beforeTimelineListing;
        private IOException nextTimelineFailure;
        private IOException partitionFailure;
        private String interruptCommit;

        @Override
        public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize) throws IOException {
            if (interruptCommit != null && path.getName().startsWith(interruptCommit)
                    && path.getName().endsWith(".commit")) {
                interruptCommit = null;
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("interrupted reading commit metadata");
            }
            return super.open(path, bufferSize);
        }

        @Override
        public FileStatus[] listStatus(org.apache.hadoop.fs.Path path, PathFilter filter) throws IOException {
            if (beforeTimelineListing != null && path.getName().equals("timeline")) {
                Runnable hook = beforeTimelineListing;
                beforeTimelineListing = null;
                hook.run();
            }
            if (nextTimelineFailure != null && path.getName().equals("timeline")) {
                IOException failure = nextTimelineFailure;
                nextTimelineFailure = null;
                throw failure;
            }
            if (path.getName().startsWith("p=")) {
                if (partitionFailure != null) {
                    throw partitionFailure;
                }
                LISTINGS.incrementAndGet();
            }
            return super.listStatus(path, filter);
        }
    }

    @Test
    void reusesFilesAcrossProvidersAndSeesLateCommitWithSameLatestInstant() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Map<String, String> settings = enabled();
        settings.put("fs.file.impl", RecordingFileSystem.class.getName());
        RecordingFileSystem.LISTINGS.set(0);
        try (HudiConnector connector = connector(settings)) {
            ConnectorScanRange first = scan(connector, handle).get(0);
            Assertions.assertEquals(1, RecordingFileSystem.LISTINGS.get());
            ConnectorScanRange second = scan(connector, handle).get(0);
            Assertions.assertEquals(1, RecordingFileSystem.LISTINGS.get());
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

    private HoodieRecord<HoodieMetadataPayload> fileRecord(String partition, String id, String time, long size) {
        return HoodieMetadataPayload.createPartitionFilesRecord(partition,
                Map.of(id + "_0-0-0_" + time + ".parquet", size), List.of());
    }

    private void indexFiles(HoodieTableMetaClient index, String instant, List<HoodieRecord> records)
            throws Exception {
        StoragePath files = new StoragePath(index.getBasePath(), "files");
        index.getStorage().createDirectory(files);
        Map<HeaderMetadataType, String> header = Map.of(HeaderMetadataType.INSTANT_TIME, instant,
                HeaderMetadataType.SCHEMA, HoodieMetadataRecord.getClassSchema().toString());
        try (HoodieLogFormat.Writer writer = HoodieLogFormat.newWriterBuilder()
                .withStorage(index.getStorage()).onParentPath(files).withFileId("files-0000-0")
                .withFileExtension(".log").withInstantTime(instant).withLogWriteToken("0-0-0").build()) {
            writer.appendBlock(new HoodieAvroDataBlock(records, header, "key"));
        }
        HoodieCommitMetadata delta = new HoodieCommitMetadata();
        delta.setOperationType(WriteOperationType.UPSERT);
        complete(index, instant, HoodieTimeline.DELTA_COMMIT_ACTION, delta);
    }

    private HoodieTableMetaClient createFilesIndex(String first) throws Exception {
        HoodieTableMetaClient index = HoodieTableMetaClient.newTableBuilder()
                .setTableType(HoodieTableType.MERGE_ON_READ).setTableName("t_metadata")
                .setTableVersion(8).setRecordKeyFields("key")
                .setPopulateMetaFields(false).setPayloadClass(HoodieMetadataPayload.class)
                .initTable(meta.getStorageConf(), HoodieTableMetadata.getMetadataTableBasePath(handle.getBasePath()));
        // Distinct indexed lengths make a fallback to the one-byte filesystem fixtures observable.
        indexFiles(index, LATEST, List.of(fileRecord("p=1", first, LATEST, 11L)));
        meta.getTableConfig().setMetadataPartitionState(meta, "files", true);
        return index;
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void retriesAdvertisedFilesIndexAfterTransientFallback(boolean incremental) throws Exception {
        String first = init(HoodieTableType.COPY_ON_WRITE, 8);
        HoodieTableMetaClient index = createFilesIndex(first);
        // Make the index unreadable without changing the data table or waiting for Hudi's missing-file retries.
        Properties props = new Properties();
        props.setProperty(HoodieTableConfig.TYPE.key(), "INVALID");
        HoodieTableConfig.update(index.getStorage(), index.getMetaPath(), props);
        Map<String, String> settings = enabled();
        settings.put(OPTION, Boolean.toString(incremental));
        settings.put("meta.cache.hudi.fs_view.enable", "true");
        try (HudiConnector connector = connector(settings)) {
            Assertions.assertEquals(1L, scan(connector, handle).get(0).getLength());
            Assertions.assertEquals(0, entry().size());
            props.setProperty(HoodieTableConfig.TYPE.key(), HoodieTableType.MERGE_ON_READ.name());
            HoodieTableConfig.update(index.getStorage(), index.getMetaPath(), props);
            Assertions.assertEquals(11L, scan(connector, handle).get(0).getLength());
            Assertions.assertEquals(1, entry().size());
            Assertions.assertEquals(11L, scan(connector, handle).get(0).getLength());
            Assertions.assertEquals(1, entry().metrics().getHitCount());
        }
    }

    @Test
    void retainedFilesIndexServesWarmAndNewPartitions() throws Exception {
        String first = init(HoodieTableType.COPY_ON_WRITE, 8);
        HoodieTableMetaClient index = createFilesIndex(first);
        HudiTableHandle both = handle.toBuilder().prunedPartitionPaths(List.of("p=1", "p=2")).build();
        List<ConnectorScanRange> warm;
        try (HudiConnector connector = connector(enabled())) {
            Assertions.assertEquals(11L, scan(connector, handle).get(0).getLength());
            String time = "20261212190100000";
            HoodieCommitMetadata commit = new HoodieCommitMetadata();
            commit.setOperationType(WriteOperationType.INSERT);
            String added = writeFile(time, commit, "p=1", ".parquet");
            String next = writeFile(time, commit, "p=2", ".parquet");
            indexFiles(index, time, List.of(fileRecord("p=1", added, time, 1L), fileRecord("p=2", next, time, 21L)));
            complete(time, HoodieTimeline.COMMIT_ACTION, commit);
            warm = scan(connector, both);
            Assertions.assertEquals(1, entry().metrics().getHitCount());
            Assertions.assertEquals(List.of(1L, 11L, 21L), warm.stream().map(ConnectorScanRange::getLength)
                    .sorted().toList());
        }
        try (HudiConnector connector = connector(HudiTestProperties.minimalMap())) {
            Assertions.assertEquals(pathsAndLengths(scan(connector, both)), pathsAndLengths(warm));
        }
    }

    private List<String> pathsAndLengths(List<ConnectorScanRange> ranges) {
        return ranges.stream().map(r -> r.getPath().orElseThrow() + "@" + r.getLength()).sorted().toList();
    }

    private void forgetInstant(HoodieInstant completed) {
        HoodieActiveTimeline timeline = meta.getActiveTimeline();
        timeline.deleteInstantFileIfExists(completed);
        for (HoodieInstant.State state : List.of(HoodieInstant.State.INFLIGHT, HoodieInstant.State.REQUESTED)) {
            timeline.deleteInstantFileIfExists(meta.createNewInstant(state, completed.getAction(),
                    completed.requestedTime()));
        }
    }

    private void rollback(HoodieInstant completed, String id, String time) throws IOException {
        HoodieActiveTimeline timeline = meta.getActiveTimeline();
        HoodieInstant requested = meta.createNewInstant(HoodieInstant.State.REQUESTED,
                HoodieTimeline.ROLLBACK_ACTION, time);
        timeline.createNewInstant(requested);
        HoodieInstant inflight = timeline.transitionRollbackRequestedToInflight(requested);
        Path file = root.resolve("p=1").resolve(id + "_0-0-0_" + completed.requestedTime() + ".parquet");
        Files.delete(file);
        forgetInstant(completed);
        HoodieRollbackPartitionMetadata part = new HoodieRollbackPartitionMetadata("p=1",
                List.of(file.toUri().toString()), List.of(), Map.of(), Map.of());
        HoodieRollbackMetadata rollback = new HoodieRollbackMetadata(time, 1L, 1, List.of(completed.requestedTime()),
                Map.of("p=1", part), 1, List.of());
        timeline.transitionRollbackInflightToComplete(false, inflight, rollback);
        meta.reloadActiveTimeline();
    }

    private void assertVisibleFiles(HudiConnector cached, String... ids) throws IOException {
        try (HudiConnector fresh = connector(HudiTestProperties.minimalMap(), CATALOG_ID + 1)) {
            List<String> expected = pathsAndLengths(scan(fresh, handle));
            Assertions.assertEquals(ids.length, expected.size());
            for (String id : ids) {
                Assertions.assertTrue(expected.stream().anyMatch(path -> path.contains(id)));
            }
            Assertions.assertEquals(expected, pathsAndLengths(scan(cached, handle)));
        }
    }

    @Test
    void rollingBackReplaceRestoresTheOriginalGroup() throws Exception {
        String original = init(HoodieTableType.COPY_ON_WRITE, 8, FIRST);
        HoodieReplaceCommitMetadata replace = new HoodieReplaceCommitMetadata();
        replace.setOperationType(WriteOperationType.CLUSTER);
        replace.getPartitionToReplaceFileIds().put("p=1", List.of(original));
        String replacement = addFile(LATE, HoodieTimeline.REPLACE_COMMIT_ACTION, replace);
        try (HudiConnector cached = connector(enabled())) {
            assertVisibleFiles(cached, replacement);
            rollback(meta.getActiveTimeline().lastInstant().get(), replacement, LATEST);
            String later = addFile(meta.createNewInstantTime(false));
            assertVisibleFiles(cached, original, later);
        }
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void reissuedCommitWithNewCompletionTimeReplacesOldFiles(boolean archiveRollback) throws Exception {
        String first = init(HoodieTableType.COPY_ON_WRITE, 8, FIRST);
        String old = addFile(LATE);
        HoodieInstant prior = meta.getActiveTimeline().lastInstant().get();
        try (HudiConnector cached = connector(enabled())) {
            assertVisibleFiles(cached, first, old);
            rollback(prior, old, LATEST);
            if (archiveRollback) {
                forgetInstant(meta.getActiveTimeline().lastInstant().get());
                meta.reloadActiveTimeline();
            }
            String current = addFile(LATE);
            HoodieInstant reissued = meta.getCommitsTimeline().lastInstant().get();
            Assertions.assertEquals(prior, reissued);
            Assertions.assertNotEquals(prior.getCompletionTime(), reissued.getCompletionTime());
            assertVisibleFiles(cached, first, current);
        }
    }

    @Test
    void oldRollbackDoesNotHideArchivedBaseFileOnNextDelta() throws Exception {
        String original = init(HoodieTableType.COPY_ON_WRITE, 7, "20261212170000000");
        rollback(meta.getActiveTimeline().lastInstant().get(), original, FIRST);
        String archived = addFile(LATE);
        HoodieInstant toArchive = meta.getActiveTimeline().lastInstant().get();
        String active = addFile(LATEST);
        // Timeline v1 can retain an earlier rollback after the write has left the active timeline.
        forgetInstant(toArchive);
        meta.reloadActiveTimeline();
        try (HudiConnector cached = connector(enabled())) {
            assertVisibleFiles(cached, archived, active);
            String later = addFile(meta.createNewInstantTime(false));
            assertVisibleFiles(cached, archived, active, later);
        }
    }

    @Test
    void partitionRefreshRelistsRestoredFilesWithoutANewCommit() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        String id = addFile(FIRST);
        Path hidden = root.resolve("p=1").resolve(id + "_0-0-0_" + FIRST + ".parquet");
        byte[] contents = Files.readAllBytes(hidden);
        Files.delete(hidden);
        try (HudiConnector connector = connector(enabled())) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            Files.write(hidden, contents);
            Assertions.assertEquals(1, scan(connector, handle).size());
            connector.invalidatePartition("db", "other", List.of("p=1"));
            Assertions.assertEquals(1, entry().size());
            connector.invalidatePartition("db", "t", List.of("p=1"));
            Assertions.assertEquals(0, entry().size());
            Assertions.assertEquals(2, scan(connector, handle).size());
        }
    }

    @Test
    void observerIgnoresFailureBetweenObtainingStageAndReadingIt() {
        for (RuntimeException failure : List.of(new CancellationException(), new IllegalStateException())) {
            CompletableFuture<String> owner = new CompletableFuture<>();
            CompletableFuture<String> observer = owner.minimalCompletionStage().toCompletableFuture();
            owner.completeExceptionally(failure);
            Assertions.assertNull(HudiFileSystemViewCache.completedValue(observer));
            Assertions.assertTrue(owner.isCompletedExceptionally());
        }
    }

    @Test
    void concurrentReaderBypassesColdLoadEvenBeforeRefresh() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged();
                RecordingFileSystem fs = new RecordingFileSystem()) {
            fs.initialize(root.toUri(), new Configuration());
            HoodieTableMetaClient first = HoodieTableMetaClient.builder().setStorage(new HoodieHadoopStorage(fs))
                    .setBasePath(handle.getBasePath()).build();
            first.getActiveTimeline();
            HoodieTableMetaClient second = HoodieTableMetaClient.reload(meta);
            second.getActiveTimeline();
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            CountDownLatch loading = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            fs.beforeTimelineListing = () -> {
                loading.countDown();
                try {
                    Assertions.assertTrue(resume.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            };
            var pool = Executors.newFixedThreadPool(2);
            try {
                var elected = pool.submit(() -> countFiles(cache, first));
                Assertions.assertTrue(loading.await(10, TimeUnit.SECONDS));
                var other = pool.submit(() -> countFiles(cache, second));
                Assertions.assertEquals(1L, other.get(5, TimeUnit.SECONDS));
                owner.invalidateTable("db", "t");
                Assertions.assertEquals(1L, countFiles(cache, meta));
                Assertions.assertFalse(elected.isDone());
                resume.countDown();
                Assertions.assertEquals(1L, elected.get(10, TimeUnit.SECONDS));
                Assertions.assertEquals(1, owner.entries().get("hudi-fs-view").size());
            } finally {
                resume.countDown();
                pool.shutdownNow();
                Assertions.assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    private long countFiles(HudiFileSystemViewCache cache, HoodieTableMetaClient client) {
        try (HudiFileSystemViewCache.Lease lease = HudiFileSystemViewCache.acquire(cache, handle, client)) {
            return lease.view.getLatestBaseFiles("p=1").count();
        }
    }

    @Test
    void interruptDuringNativeCommitReplayStopsTheScan() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE, 8, FIRST);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged();
                RecordingFileSystem fs = new RecordingFileSystem()) {
            fs.initialize(root.toUri(), new Configuration());
            HoodieTableMetaClient seed = HoodieTableMetaClient.builder().setStorage(new HoodieHadoopStorage(fs))
                    .setBasePath(handle.getBasePath()).build();
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            Assertions.assertEquals(1L, countFiles(cache, seed));
            addFile(LATE);
            fs.interruptCommit = LATE;
            try {
                Assertions.assertThrows(CancellationException.class, () -> countFiles(cache, meta));
                Assertions.assertNull(fs.interruptCommit);
                Assertions.assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            Assertions.assertEquals(2L, countFiles(cache, meta));
        }
    }

    @ParameterizedTest
    @CsvSource({"false,io", "false,interrupt", "false,cancel", "false,read",
            "true,io", "true,interrupt", "true,cancel", "true,read"})
    void onlyRecoverableCacheFailuresUseTheFrozenClient(boolean cold, String fault) throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged();
                RecordingFileSystem fs = new RecordingFileSystem()) {
            fs.initialize(root.toUri(), new Configuration());
            HoodieTableMetaClient seed = HoodieTableMetaClient.builder().setStorage(new HoodieHadoopStorage(fs))
                    .setBasePath(handle.getBasePath()).build();
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            if (!cold) {
                Assertions.assertEquals(1L, countFiles(cache, seed));
                // Force a real sync even when unchanged snapshots skip the reload.
                addFile("20261212190100000");
                seed.reloadActiveTimeline();
            }
            HoodieTableMetaClient frozen = cold || fault.equals("read") ? seed : HoodieTableMetaClient.reload(meta);
            frozen.getActiveTimeline();
            fs.nextTimelineFailure = switch (fault) {
                case "interrupt" -> new InterruptedIOException("interrupted");
                case "cancel" -> new IOException("cancelled", new CancellationException());
                default -> new IOException("cache timeline");
            };
            if (fault.equals("interrupt") || fault.equals("cancel")) {
                Throwable cause = ExceptionUtils.getRootCause(fs.nextTimelineFailure);
                RuntimeException error = Assertions.assertThrows(RuntimeException.class, () ->
                        HudiFileSystemViewCache.acquire(cache, handle, frozen));
                Assertions.assertSame(cause, ExceptionUtils.getRootCause(error));
            } else if (fault.equals("read")) {
                fs.partitionFailure = new IOException("statement listing");
                try (HudiFileSystemViewCache.Lease fallback = HudiFileSystemViewCache.acquire(cache, handle, frozen)) {
                    RuntimeException error = Assertions.assertThrows(RuntimeException.class, () ->
                            fallback.view.getLatestBaseFiles("p=1").count());
                    Assertions.assertSame(fs.partitionFailure, ExceptionUtils.getRootCause(error));
                }
            } else {
                try (HudiFileSystemViewCache.Lease fallback = HudiFileSystemViewCache.acquire(cache, handle, frozen);
                        HudiFileSystemViewCache.Lease expected =
                                HudiFileSystemViewCache.acquire(null, handle, frozen)) {
                    Assertions.assertEquals(expected.view.getLatestBaseFiles("p=1")
                                    .map(HoodieBaseFile::getPath).toList(),
                            fallback.view.getLatestBaseFiles("p=1").map(HoodieBaseFile::getPath).toList());
                }
            }
            Assertions.assertNull(fs.nextTimelineFailure);
            Assertions.assertEquals(0, owner.entries().get("hudi-fs-view").size());
        }
    }

    private List<String> serializedLogs(HudiScanRange range) {
        TTableFormatFileDesc format = new TTableFormatFileDesc();
        range.populateRangeParams(format, new TFileRangeDesc());
        return format.getHudiParams().getDeltaLogs();
    }

    @Test
    void logOnlyDeltaReachesTheJniReaderOnAWarmScan() throws Exception {
        String id = init(HoodieTableType.MERGE_ON_READ, 8);
        HudiScanRange warm;
        String later = "20261212190100000";
        try (HudiConnector connector = connector(enabled())) {
            HudiScanRange first = (HudiScanRange) scan(connector, handle).get(0);
            Assertions.assertEquals(1, serializedLogs(first).size());
            HoodieCommitMetadata commit = new HoodieCommitMetadata();
            commit.setOperationType(WriteOperationType.UPSERT);
            String log = writeLog(commit, "p=1", id, later);
            complete(later, HoodieTimeline.DELTA_COMMIT_ACTION, commit);
            warm = (HudiScanRange) scan(connector, handle).get(0);
            Assertions.assertEquals(1, entry().metrics().getHitCount());
            Assertions.assertEquals(first.getPath(), warm.getPath());
            Assertions.assertEquals("jni", warm.getFileFormat());
            Assertions.assertEquals(2, serializedLogs(warm).size());
            Assertions.assertTrue(serializedLogs(warm).stream().anyMatch(path -> path.endsWith(log)));
        }
        try (HudiConnector connector = connector(HudiTestProperties.minimalMap())) {
            HudiScanRange fresh = (HudiScanRange) scan(connector, handle).get(0);
            Assertions.assertEquals(fresh.getPath(), warm.getPath());
            Assertions.assertEquals(fresh.getFileFormat(), warm.getFileFormat());
            Assertions.assertEquals(serializedLogs(fresh), serializedLogs(warm));
        }
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void retainedMorScanMatchesPrivateScanAcrossCompaction(boolean incremental) throws Exception {
        // The compaction and later delta use Hudi's clock and must follow the initial commit.
        String initial = "20200101120000000";
        String id = init(HoodieTableType.MERGE_ON_READ, 8, initial);
        String base = id + "_0-0-0_" + initial + ".parquet";
        String log = "." + id + "_" + initial + ".log.1_0-0-0";
        Map<String, String> settings = HudiTestProperties.minimalMap();
        settings.put(OPTION, Boolean.toString(incremental));
        settings.put("meta.cache.hudi.fs_view.enable", "true");
        settings.put("fs.file.impl", RecordingFileSystem.class.getName());
        RecordingFileSystem.LISTINGS.set(0);
        try (HudiConnector cached = connector(settings);
                HudiConnector fresh = connector(HudiTestProperties.minimalMap(), CATALOG_ID + 1)) {
            Assertions.assertEquals(1, scan(cached, handle).size());
            HoodieActiveTimeline timeline = meta.getActiveTimeline();
            String compaction = meta.createNewInstantTime(false);
            HoodieCompactionOperation op = HoodieCompactionOperation.newBuilder().setBaseInstantTime(initial)
                    .setPartitionPath("p=1").setFileId(id).setDataFilePath(base)
                    .setDeltaFilePaths(List.of(log)).build();
            HoodieInstant requested = meta.createNewInstant(
                    HoodieInstant.State.REQUESTED, HoodieTimeline.COMPACTION_ACTION, compaction);
            timeline.saveToCompactionRequested(requested,
                    HoodieCompactionPlan.newBuilder().setOperations(List.of(op)).setVersion(2).build());
            Assertions.assertEquals(1, scan(cached, handle).size());

            String later = meta.createNewInstantTime(false);
            HoodieCommitMetadata delta = new HoodieCommitMetadata();
            delta.setOperationType(WriteOperationType.UPSERT);
            String laterLog = writeLog(delta, "p=1", id, later);
            complete(later, HoodieTimeline.DELTA_COMMIT_ACTION, delta);
            assertMorScan(cached, fresh, base, List.of(laterLog, log));
            Assertions.assertEquals(List.of("p=1"),
                    HudiScanPlanProvider.listPartitionPathsAsOf(meta, List.of("p=1"), later));

            HoodieInstant inflight = timeline.transitionCompactionRequestedToInflight(requested);
            HoodieCommitMetadata compacted = new HoodieCommitMetadata();
            compacted.setOperationType(WriteOperationType.COMPACT);
            String next = id + "_0-0-0_" + compaction + ".parquet";
            Files.write(root.resolve("p=1").resolve(next), new byte[] {3});
            recordWrite(compacted, "p=1", id, next);
            timeline.transitionCompactionInflightToComplete(false, inflight, compacted);
            assertMorScan(cached, fresh, next, List.of(laterLog));
            Assertions.assertEquals(3, entry().metrics().getHitCount());
            Assertions.assertEquals(1, entry().loadSuccessCount());
            Assertions.assertEquals(incremental ? 1 : 4, RecordingFileSystem.LISTINGS.get());
        }
    }

    private void assertMorScan(HudiConnector cached, HudiConnector fresh, String base, List<String> logs) {
        List<ConnectorScanRange> actual = scan(cached, handle);
        List<ConnectorScanRange> expected = scan(fresh, handle);
        Assertions.assertEquals(1, actual.size());
        Assertions.assertEquals(1, expected.size());
        HudiScanRange warm = (HudiScanRange) actual.get(0);
        HudiScanRange reference = (HudiScanRange) expected.get(0);
        Assertions.assertTrue(warm.getPath().orElseThrow().endsWith(base));
        Assertions.assertEquals(reference.getPath(), warm.getPath());
        Assertions.assertEquals("jni", warm.getFileFormat());
        Assertions.assertEquals(reference.getFileFormat(), warm.getFileFormat());
        Assertions.assertEquals(serializedLogs(reference), serializedLogs(warm));
        Assertions.assertEquals(logs, serializedLogs(warm).stream().map(p -> p.substring(p.lastIndexOf('/') + 1))
                .toList());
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

    @ParameterizedTest
    @CsvSource({"COPY_ON_WRITE", "MERGE_ON_READ"})
    void lateCompletionBetweenStatementResolutionAndPlanningUsesPrivateSnapshot(HoodieTableType type)
            throws Exception {
        init(type);
        addFile(FIRST);
        try (HudiConnector connector = connector(enabled())) {
            HudiScanPlanProvider provider = (HudiScanPlanProvider) connector.getScanPlanProvider();
            HudiScanPlanProvider.HudiStatementTable before = provider.resolveHudiTable(null, handle);
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of()).build();
            List<ConnectorScanRange> expected = provider.doPlanScan(null, request, before);
            Assertions.assertEquals(2, expected.size());
            addFile(LATE);
            Assertions.assertEquals(3, scan(connector, handle).size());
            Assertions.assertEquals(1, scan(connector, handle.toBuilder().queryInstant(FIRST).build()).size());
            // Both statements have the same latest requested time. Only one saw LATE complete.
            Assertions.assertEquals(expected.stream().map(r -> r.getPath().orElseThrow()).sorted().toList(),
                    provider.doPlanScan(null, request, before).stream().map(r -> r.getPath().orElseThrow())
                            .sorted().toList());
        }
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void lazyStreamKeepsOldGroupsDuringConcurrentReplace(String incremental) throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        String original = addFile(FIRST);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            Map<String, String> settings = enabled();
            settings.put(OPTION, incremental);
            settings.put("meta.cache.hudi.fs_view.enable", "true");
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(settings));
            HoodieTableMetaClient before = HoodieTableMetaClient.reload(meta);
            try (HudiFileSystemViewCache.Lease reader = HudiFileSystemViewCache.acquire(cache, handle, before);
                    Stream<HoodieBaseFile> pending = reader.view.getLatestBaseFilesBeforeOrOn("p=1", LATEST)) {
                var executor = Executors.newSingleThreadExecutor();
                try {
                    String newId = executor.submit(() -> {
                        HoodieReplaceCommitMetadata replace = new HoodieReplaceCommitMetadata();
                        replace.setOperationType(WriteOperationType.CLUSTER);
                        replace.getPartitionToReplaceFileIds().put("p=1", List.of(original));
                        String replacement = addFile(LATE, HoodieTimeline.REPLACE_COMMIT_ACTION, replace);
                        try (HudiFileSystemViewCache.Lease fresh =
                                HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                            List<String> now = fresh.view.getLatestBaseFilesBeforeOrOn("p=1", LATEST)
                                    .map(HoodieBaseFile::getFileId).toList();
                            Assertions.assertTrue(now.contains(replacement));
                            Assertions.assertFalse(now.contains(original));
                        }
                        return replacement;
                    }).get(30, TimeUnit.SECONDS);
                    List<String> old = pending.map(HoodieBaseFile::getFileId).toList();
                    Assertions.assertTrue(old.contains(original));
                    Assertions.assertFalse(old.contains(newId));
                    Assertions.assertEquals(2, old.size());
                } finally {
                    executor.shutdownNow();
                }
            }
            try (HudiFileSystemViewCache.Lease next = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                List<String> ids = next.view.getLatestBaseFilesBeforeOrOn("p=1", LATEST)
                        .map(HoodieBaseFile::getFileId).toList();
                Assertions.assertFalse(ids.contains(original));
                Assertions.assertEquals(2, ids.size());
            }
        }
    }

    @Test
    void retryAfterListingCannotReuseTheDeletedAttempt() throws Exception {
        String id = init(HoodieTableType.COPY_ON_WRITE, 8, FIRST);
        Map<String, String> settings = enabled();
        settings.put("fs.file.impl", RecordingFileSystem.class.getName());
        RecordingFileSystem.LISTINGS.set(0);
        try (HudiConnector connector = connector(settings)) {
            // The first listing sees the unfinished attempt, but only FIRST is visible.
            HoodieInstant requested = meta.createNewInstant(HoodieInstant.State.REQUESTED,
                    HoodieTimeline.COMMIT_ACTION, LATE);
            meta.getActiveTimeline().createNewInstant(requested);
            meta.getActiveTimeline().transitionRequestedToInflight(requested, Option.empty());
            Path partition = root.resolve("p=1");
            Path failed = Files.write(partition.resolve(id + "_0-2-3_" + LATE + ".parquet"), new byte[] {2});
            Assertions.assertTrue(scan(connector, handle).get(0).getPath().orElseThrow().contains(FIRST));
            int listings = RecordingFileSystem.LISTINGS.get();

            String winner = id + "_0-2-4_" + LATE + ".parquet";
            Files.write(partition.resolve(winner), new byte[] {3});
            Files.delete(failed);
            HoodieCommitMetadata replacement = new HoodieCommitMetadata();
            replacement.setOperationType(WriteOperationType.UPSERT);
            recordWrite(replacement, "p=1", id, winner);
            meta.getActiveTimeline().saveAsComplete(false, meta.createNewInstant(
                    HoodieInstant.State.INFLIGHT, HoodieTimeline.COMMIT_ACTION, LATE), Option.of(replacement));
            List<ConnectorScanRange> ranges = scan(connector, handle);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertTrue(ranges.get(0).getPath().orElseThrow().endsWith(winner));
            // Even if the native hash order happens to choose the winner, the stale group must be discarded.
            Assertions.assertEquals(listings + 1, RecordingFileSystem.LISTINGS.get());
            scan(connector, handle);
            Assertions.assertEquals(listings + 1, RecordingFileSystem.LISTINGS.get());
        }
    }

    @Test
    void unchangedScansOfDifferentPartitionsShareOneTimeline() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE, 8, FIRST);
        HoodieCommitMetadata commit = new HoodieCommitMetadata();
        commit.setOperationType(WriteOperationType.INSERT);
        writeFile(LATE, commit, "p=2", ".parquet");
        complete(LATE, HoodieTimeline.COMMIT_ACTION, commit);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            HoodieTimeline first;
            try (HudiFileSystemViewCache.Lease lease = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                first = lease.view.getAllFileGroups("p=1").findFirst().orElseThrow().getTimeline();
            }
            HoodieTableMetaClient next = HoodieTableMetaClient.reload(meta);
            try (HudiFileSystemViewCache.Lease lease = HudiFileSystemViewCache.acquire(cache, handle, next)) {
                HoodieTimeline second = lease.view.getAllFileGroups("p=2").findFirst().orElseThrow().getTimeline();
                Assertions.assertSame(first, second);
            }
        }
    }

    @Test
    void archiveRetiresReplacementIdsForUnscannedPartitions() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE, 8, FIRST);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            Assertions.assertEquals(1, countFiles(cache, meta));
            HoodieReplaceCommitMetadata replace = new HoodieReplaceCommitMetadata();
            replace.setOperationType(WriteOperationType.INSERT_OVERWRITE);
            replace.getPartitionToReplaceFileIds().put("p=2", List.of("retired"));
            writeFile(LATE, replace, "p=2", ".parquet");
            complete(LATE, HoodieTimeline.REPLACE_COMMIT_ACTION, replace);
            HoodieInstant replaced = meta.getActiveTimeline().lastInstant().get();
            addFile(LATEST);
            try (HudiFileSystemViewCache.Lease lease = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                Assertions.assertEquals(1, replacementCount(lease));
            }
            // Keep an overlapping write so the native diff still takes its incremental path.
            forgetInstant(meta.getActiveTimeline().firstInstant().get());
            forgetInstant(replaced);
            meta.reloadActiveTimeline();
            try (HudiFileSystemViewCache.Lease lease = HudiFileSystemViewCache.acquire(cache, handle, meta)) {
                Assertions.assertEquals(0, replacementCount(lease));
                Assertions.assertEquals(2, lease.view.getLatestBaseFiles("p=1").count());
            }
        }
    }

    private int replacementCount(HudiFileSystemViewCache.Lease lease) throws IllegalAccessException {
        // The public replaced-group API loads the partition, masking retention of IDs for unvisited partitions.
        return ((Map<?, ?>) FieldUtils.readField(lease.view, "fgIdToReplaceInstants", true)).size();
    }

    @Test
    void warmDeltaSharesTimelineAcrossPartitions() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Files.createDirectories(root.resolve("p=2"));
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged();
                RecordingFileSystem fs = new RecordingFileSystem()) {
            fs.initialize(root.toUri(), new Configuration());
            RecordingFileSystem.LISTINGS.set(0);
            HoodieTableMetaClient reader = HoodieTableMetaClient.builder().setStorage(new HoodieHadoopStorage(fs))
                    .setBasePath(handle.getBasePath()).build();
            HudiFileSystemViewCache cache = new HudiFileSystemViewCache(owner, HudiCatalogProperties.of(enabled()));
            try (HudiFileSystemViewCache.Lease warm = HudiFileSystemViewCache.acquire(cache, handle, reader)) {
                Assertions.assertEquals(1, warm.view.getLatestBaseFiles("p=1").count());
                Assertions.assertEquals(0, warm.view.getLatestBaseFiles("p=2").count());
            }
            Assertions.assertEquals(2, RecordingFileSystem.LISTINGS.get());
            String time = "20261212190100000";
            HoodieCommitMetadata commit = new HoodieCommitMetadata();
            commit.setOperationType(WriteOperationType.INSERT);
            writeFile(time, commit, "p=1", ".parquet");
            writeFile(time, commit, "p=2", ".parquet");
            complete(time, HoodieTimeline.COMMIT_ACTION, commit);
            reader.reloadActiveTimeline();
            try (HudiFileSystemViewCache.Lease next = HudiFileSystemViewCache.acquire(cache, handle, reader)) {
                HoodieTimeline timeline = next.view.getAllFileGroups("p=2").findFirst().orElseThrow().getTimeline();
                Assertions.assertEquals(time, timeline.lastInstant().get().requestedTime());
                Assertions.assertEquals(2, next.view.getLatestBaseFiles("p=1").count());
                next.view.getAllFileGroups("p=1")
                        .forEach(group -> Assertions.assertSame(timeline, group.getTimeline()));
                Assertions.assertEquals(2, RecordingFileSystem.LISTINGS.get(), "full sync would relist both");
            }
        }
    }

    @Test
    void formatChangeReopensViewForPreviouslyUnvisitedPartition() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (HudiConnector connector = connector(enabled())) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            Properties props = new Properties();
            props.setProperty(HoodieTableConfig.MULTIPLE_BASE_FILE_FORMATS_ENABLE.key(), "true");
            HoodieTableConfig.update(meta.getStorage(), meta.getMetaPath(), props);
            meta = HoodieTableMetaClient.reload(meta);
            HoodieCommitMetadata commit = new HoodieCommitMetadata();
            commit.setOperationType(WriteOperationType.INSERT);
            writeFile("20261212190100000", commit, "p=2", ".orc");
            complete("20261212190100000", HoodieTimeline.COMMIT_ACTION, commit);
            HudiTableHandle both = handle.toBuilder().prunedPartitionPaths(List.of("p=1", "p=2")).build();
            List<ConnectorScanRange> ranges = scan(connector, both);
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertTrue(ranges.stream().anyMatch(r -> r.getPath().orElseThrow().endsWith(".orc")));
            Assertions.assertEquals(2, entry().loadSuccessCount());
        }
    }

    private void upgradeLayout() throws Exception {
        Properties props = new Properties();
        props.setProperty(HoodieTableConfig.VERSION.key(), "8");
        props.setProperty(HoodieTableConfig.TIMELINE_LAYOUT_VERSION.key(), "2");
        props.setProperty(HoodieTableConfig.TIMELINE_PATH.key(), "timeline");
        HoodieTableConfig.update(meta.getStorage(), meta.getMetaPath(), props);
        Files.createDirectories(root.resolve(".hoodie/timeline"));
        meta = HoodieTableMetaClient.builder().setConf(meta.getStorageConf())
                .setBasePath(handle.getBasePath()).build();
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void frozenStatementSurvivesCacheRetirementOrLayoutUpgrade(boolean retire) throws Exception {
        init(HoodieTableType.COPY_ON_WRITE, 7);
        try (HudiConnector connector = connector(enabled())) {
            HudiScanPlanProvider provider = (HudiScanPlanProvider) connector.getScanPlanProvider();
            HudiScanPlanProvider.HudiStatementTable frozen = provider.resolveHudiTable(null, handle);
            if (retire) {
                MetaCacheGovernance.catalogCaches(CATALOG_ID).get(0).close();
            } else {
                upgradeLayout();
            }
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, List.of()).build();
            List<ConnectorScanRange> ranges = provider.doPlanScan(null, request, frozen);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertTrue(ranges.get(0).getPath().orElseThrow().contains(LATEST));
        }
    }

    @Test
    void timelineLayoutUpgradeDoesNotReuseOldClient() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE, 7);
        try (HudiConnector connector = connector(enabled())) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            upgradeLayout();
            Assertions.assertEquals(2, meta.getTimelineLayoutVersion().getVersion());
            addFile("20261212190100000");
            Assertions.assertTrue(scan(connector, handle).stream()
                    .anyMatch(r -> r.getPath().orElseThrow().contains("20261212190100000")));
            Assertions.assertEquals(2, entry().loadSuccessCount());
        }
    }

    @ParameterizedTest
    @CsvSource({",,false", "false,,false", "true,,true", "false,true,true", "true,false,false",
            "true,true,true", "typo,,false"})
    void cacheOverrideAndSyncAreIndependent(String sync, String retain, boolean retained) throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Map<String, String> settings = HudiTestProperties.minimalMap();
        if (sync != null) {
            settings.put(OPTION, sync);
        }
        if (retain != null) {
            settings.put("meta.cache.hudi.fs_view.enable", retain);
        }
        Assertions.assertEquals(Boolean.parseBoolean(sync),
                HudiCatalogProperties.of(settings).getViewConfig().isIncrementalTimelineSyncEnabled());
        try (HudiConnector connector = connector(settings)) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            Assertions.assertEquals(retained, entry() != null);
            addFile(LATE);
            Assertions.assertEquals(2, scan(connector, handle).size());
        }
    }

    @Test
    void invalidPersistedCapacityDegradesToPrivateScans() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        Map<String, String> properties = enabled();
        properties.put("meta.cache.hudi.fs_view.capacity", "-1");
        try (HudiConnector connector = connector(properties)) {
            Assertions.assertEquals(1, scan(connector, handle).size());
            Assertions.assertNull(entry());
        }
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
            Assertions.assertNull(entry(), "a bypassed cache must not be advertised as enabled");
        }
    }
}
