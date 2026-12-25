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

package org.apache.doris.datasource.hudi;

import org.apache.doris.common.DdlException;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.hive.HMSExternalCatalog;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.avro.model.HoodieCompactionOperation;
import org.apache.hudi.avro.model.HoodieCompactionPlan;
import org.apache.hudi.avro.model.HoodieRollbackMetadata;
import org.apache.hudi.avro.model.HoodieRollbackPartitionMetadata;
import org.apache.hudi.common.model.FileSlice;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieReplaceCommitMetadata;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.HoodieWriteStat;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathFilter;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

public class HudiIncrementalFsViewTest {
    private static final String PARTITION = "p=1";
    private static final String FIRST = "20260101120000000";
    private static final String SECOND = "20260101120100000";

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final String fileId = UUID.randomUUID() + "-0";
    private HoodieTableMetaClient client;
    private Path root;
    private String baseFile;

    private void init(HoodieTableType type) throws Exception {
        root = folder.newFolder().toPath();
        client = HoodieTableMetaClient.newTableBuilder().setTableType(type).setTableName("test")
                .initTable(new HadoopStorageConfiguration(new Configuration()), root.toUri().toString());
        Files.createDirectories(root.resolve(PARTITION));
        baseFile = fileId + "_0-0-0_" + FIRST + ".parquet";
        HoodieCommitMetadata metadata = new HoodieCommitMetadata();
        metadata.setOperationType(WriteOperationType.INSERT);
        addFile(metadata, fileId, baseFile);
        commit(type == HoodieTableType.COPY_ON_WRITE ? HoodieTimeline.COMMIT_ACTION
                : HoodieTimeline.DELTA_COMMIT_ACTION, FIRST, metadata);
    }

    // Write real timeline metadata. The view only needs file names and lengths, not Parquet contents.
    private void addFile(HoodieCommitMetadata metadata, String id, String name) throws Exception {
        addFile(metadata, PARTITION, id, name);
    }

    private void addFile(HoodieCommitMetadata metadata, String partition, String id, String name) throws Exception {
        Files.createDirectories(root.resolve(partition));
        String path = partition + "/" + name;
        Files.write(root.resolve(path), new byte[] {1});
        HoodieWriteStat stat = new HoodieWriteStat();
        stat.setPath(path);
        stat.setPartitionPath(partition);
        stat.setFileId(id);
        stat.setFileSizeInBytes(1L);
        metadata.addWriteStat(partition, stat);
    }

    private void commit(String action, String time, HoodieCommitMetadata metadata) {
        HoodieActiveTimeline timeline = client.getActiveTimeline();
        HoodieInstant requested = client.createNewInstant(HoodieInstant.State.REQUESTED, action, time);
        timeline.createNewInstant(requested);
        timeline.transitionRequestedToInflight(requested, Option.empty());
        timeline.saveAsComplete(false, client.createNewInstant(HoodieInstant.State.INFLIGHT, action, time),
                Option.of(metadata));
        client.reloadActiveTimeline();
    }

    private Set<String> files(HoodieTableFileSystemView view, String time) {
        return view.getLatestBaseFilesBeforeOrOn(PARTITION, time)
                .map(file -> file.getFileName()).collect(Collectors.toSet());
    }

    @Test
    public void testLegacySyncFlagDoesNotBlockUnrelatedAlter() throws Exception {
        String flag = HudiExternalMetaCache.INCREMENTAL_SYNC;
        Map<String, String> stored = ImmutableMap.of("type", "hms", "hive.metastore.uris", "thrift://hms:9083",
                flag, "yes");
        HMSExternalCatalog catalog = new HMSExternalCatalog(1L, "legacy", null, stored, "");
        Assert.assertThrows(DdlException.class, catalog::checkProperties);
        // Replay builds the catalog without CREATE validation.
        Assert.assertTrue(catalog.validatePropertiesBeforeUpdate(stored,
                ImmutableMap.of("metadata_refresh_interval_sec", "600")));
        Assert.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(stored,
                ImmutableMap.of(flag, "yes")));
        Assert.assertTrue(catalog.validatePropertiesBeforeUpdate(stored, ImmutableMap.of(flag, "true")));
    }

    @Test
    public void testCatalogSettingAfterCacheReset() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        CatalogIf<?> catalog = Mockito.mock(CatalogIf.class);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        HudiExternalMetaCache cache = new HudiExternalMetaCache(executor) {
            @Override
            protected CatalogIf<?> getCatalog(long id) {
                return catalog;
            }
        };
        NameMapping name = new NameMapping(1L, "db", "t", "db", "t");
        try {
            for (String setting : new String[] {null, "true", "false", "yes"}) {
                Map<String, String> properties = setting == null ? ImmutableMap.of()
                        : ImmutableMap.of("hoodie.filesystem.view.incr.timeline.sync.enable", setting);
                Mockito.when(catalog.getProperties()).thenReturn(properties);
                cache.initCatalog(1L, properties);
                HoodieStorage storage = Mockito.spy(client.getStorage());
                HoodieTableMetaClient reader = Mockito.spy(client);
                Mockito.doReturn(storage).when(reader).getStorage();
                cache.entry(1L, HudiExternalMetaCache.ENTRY_META_CLIENT,
                        HudiMetaClientCacheKey.class, HoodieTableMetaClient.class)
                        .put(HudiMetaClientCacheKey.of(name), reader);
                HudiExternalMetaCache.FsViewGeneration generation = cache.captureFsViewGeneration(1L);
                for (int i = 0; i < 2; i++) {
                    try (HudiFsViewCacheValue.Lease lease = generation.getFsView(name,
                            new ExecutionAuthenticator() { })) {
                        Assert.assertEquals(ImmutableSet.of(baseFile), files(lease.get(), FIRST));
                    }
                }
                Mockito.verify(storage, Mockito.times(Boolean.parseBoolean(setting) ? 1 : 2)).listDirectEntries(
                        Mockito.argThat((StoragePath path) -> PARTITION.equals(path.getName())),
                        Mockito.any(StoragePathFilter.class));
                cache.invalidateCatalog(1L);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testHotPartitionAndLateCommitDoNotRelist() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        HoodieStorage storage = Mockito.spy(client.getStorage());
        HoodieTableMetaClient reader = Mockito.spy(client);
        Mockito.doReturn(storage).when(reader).getStorage();
        try (HoodieTableFileSystemView view = HudiExternalMetaCache.createFileSystemView(reader, true)) {
            view.sync();
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));
            view.sync();
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));

            String earlier = "20260101115900000";
            String id = UUID.randomUUID() + "-0";
            String late = id + "_0-0-0_" + earlier + ".parquet";
            HoodieCommitMetadata metadata = new HoodieCommitMetadata();
            metadata.setOperationType(WriteOperationType.INSERT);
            addFile(metadata, id, late);
            commit(HoodieTimeline.COMMIT_ACTION, earlier, metadata);
            view.sync();
            Assert.assertEquals(ImmutableSet.of(baseFile, late), files(view, FIRST));
            Mockito.verify(storage, Mockito.times(1)).listDirectEntries(
                    Mockito.argThat((StoragePath path) -> PARTITION.equals(path.getName())),
                    Mockito.any(StoragePathFilter.class));
        }
    }

    @Test
    public void testDeltaSharesOneTimelineAcrossLoadedPartitions() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        HoodieStorage storage = Mockito.spy(client.getStorage());
        HoodieTableMetaClient reader = Mockito.spy(client);
        Mockito.doReturn(storage).when(reader).getStorage();
        List<String> partitions = ImmutableList.of(PARTITION, "p=2", "p=3");
        try (HoodieTableFileSystemView view = HudiExternalMetaCache.createFileSystemView(reader, true)) {
            view.sync();
            for (String partition : partitions) {
                Files.createDirectories(root.resolve(partition));
                view.getLatestBaseFiles(partition).count();
            }
            for (String time : ImmutableList.of(SECOND, "20260101120200000")) {
                HoodieCommitMetadata metadata = new HoodieCommitMetadata();
                metadata.setOperationType(WriteOperationType.INSERT);
                for (String partition : partitions) {
                    String id = UUID.randomUUID() + "-0";
                    addFile(metadata, partition, id, id + "_0-0-0_" + time + ".parquet");
                }
                commit(HoodieTimeline.COMMIT_ACTION, time, metadata);
                view.sync();
                HoodieTimeline shared = view.getAllFileGroups(PARTITION).findFirst().get().getTimeline();
                Assert.assertEquals(time, shared.lastInstant().get().requestedTime());
                for (String partition : partitions) {
                    Assert.assertTrue(view.getLatestBaseFiles(partition).anyMatch(f -> time.equals(f.getCommitTime())));
                    view.getAllFileGroups(partition).forEach(group -> Assert.assertSame(shared, group.getTimeline()));
                    Mockito.verify(storage, Mockito.times(1)).listDirectEntries(
                            Mockito.argThat((StoragePath path) -> partition.equals(path.getName())),
                            Mockito.any(StoragePathFilter.class));
                }
            }
        }
    }

    @Test
    public void testClusteringReplacesFileGroup() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (HoodieTableFileSystemView view = HudiExternalMetaCache.createFileSystemView(client, true)) {
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));
            String id = UUID.randomUUID() + "-0";
            String replacement = id + "_0-0-0_" + SECOND + ".parquet";
            HoodieReplaceCommitMetadata metadata = new HoodieReplaceCommitMetadata();
            metadata.setOperationType(WriteOperationType.CLUSTER);
            metadata.setPartitionToReplaceFileIds(
                    ImmutableMap.of(PARTITION, ImmutableList.of(fileId)));
            addFile(metadata, id, replacement);
            commit(HoodieTimeline.REPLACE_COMMIT_ACTION, SECOND, metadata);
            view.sync();
            Assert.assertEquals(ImmutableSet.of(replacement), files(view, SECOND));
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));
        }
    }

    private void removeCommit(HoodieInstant completed) {
        HoodieActiveTimeline timeline = client.getActiveTimeline();
        timeline.deleteInstantFileIfExists(completed);
        timeline.deleteInstantFileIfExists(client.createNewInstant(
                HoodieInstant.State.INFLIGHT, completed.getAction(), completed.requestedTime()));
        timeline.deleteInstantFileIfExists(client.createNewInstant(
                HoodieInstant.State.REQUESTED, completed.getAction(), completed.requestedTime()));
    }

    @Test
    public void testTimelineGapRebuildsLoadedPartition() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (HoodieTableFileSystemView view = HudiExternalMetaCache.createFileSystemView(client, true)) {
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));
            // Simulate an archive/clean cycle that leaves no overlap with the cached timeline.
            HoodieInstant first = client.getActiveTimeline().lastInstant().get();
            String next = fileId + "_0-0-0_" + SECOND + ".parquet";
            HoodieCommitMetadata update = new HoodieCommitMetadata();
            update.setOperationType(WriteOperationType.UPSERT);
            addFile(update, fileId, next);
            commit(HoodieTimeline.COMMIT_ACTION, SECOND, update);
            removeCommit(first);
            Files.delete(root.resolve(PARTITION).resolve(baseFile));
            view.sync();
            Assert.assertEquals(ImmutableSet.of(next), files(view, SECOND));
            Assert.assertTrue(files(view, FIRST).isEmpty());
        }
    }

    @Test
    public void testRollbackRemovesNewFile() throws Exception {
        init(HoodieTableType.COPY_ON_WRITE);
        try (HoodieTableFileSystemView view = HudiExternalMetaCache.createFileSystemView(client, true)) {
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));
            String id = UUID.randomUUID() + "-0";
            String added = id + "_0-0-0_" + SECOND + ".parquet";
            HoodieCommitMetadata insert = new HoodieCommitMetadata();
            insert.setOperationType(WriteOperationType.INSERT);
            addFile(insert, id, added);
            commit(HoodieTimeline.COMMIT_ACTION, SECOND, insert);
            view.sync();
            Assert.assertEquals(ImmutableSet.of(baseFile, added), files(view, SECOND));

            HoodieActiveTimeline timeline = client.getActiveTimeline();
            HoodieInstant toRollback = timeline.lastInstant().get();
            String time = client.createNewInstantTime(false);
            HoodieInstant requested = client.createNewInstant(
                    HoodieInstant.State.REQUESTED, HoodieTimeline.ROLLBACK_ACTION, time);
            timeline.createNewInstant(requested);
            HoodieInstant inflight = timeline.transitionRollbackRequestedToInflight(requested);
            Path deleted = root.resolve(PARTITION).resolve(added);
            Files.delete(deleted);
            removeCommit(toRollback);
            HoodieRollbackPartitionMetadata partition = new HoodieRollbackPartitionMetadata(
                    PARTITION, ImmutableList.of(deleted.toUri().toString()), ImmutableList.of(),
                    ImmutableMap.of(), ImmutableMap.of());
            HoodieRollbackMetadata rollback = new HoodieRollbackMetadata(time, 1L, 1, ImmutableList.of(SECOND),
                    ImmutableMap.of(PARTITION, partition), 1, ImmutableList.of());
            timeline.transitionRollbackInflightToComplete(false, inflight, rollback);
            view.sync();
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, SECOND));
        }
    }

    @Test
    public void testDeltaLogAndCompaction() throws Exception {
        init(HoodieTableType.MERGE_ON_READ);
        HoodieStorage storage = Mockito.spy(client.getStorage());
        HoodieTableMetaClient reader = Mockito.spy(client);
        Mockito.doReturn(storage).when(reader).getStorage();
        try (HoodieTableFileSystemView view = HudiExternalMetaCache.createFileSystemView(reader, true)) {
            Assert.assertEquals(ImmutableSet.of(baseFile), files(view, FIRST));
            String log = "." + fileId + "_" + SECOND + ".log.1_0-0-0";
            HoodieCommitMetadata delta = new HoodieCommitMetadata();
            delta.setOperationType(WriteOperationType.UPSERT);
            addFile(delta, fileId, log);
            commit(HoodieTimeline.DELTA_COMMIT_ACTION, SECOND, delta);
            view.sync();
            assertSlice(view, SECOND, baseFile, ImmutableSet.of(log));

            HoodieActiveTimeline timeline = client.getActiveTimeline();
            // Hudi assigns logs to slices by completion time. Schedule after the delta completes.
            String compaction = client.createNewInstantTime(false);
            HoodieCompactionOperation op = HoodieCompactionOperation.newBuilder().setBaseInstantTime(FIRST)
                    .setPartitionPath(PARTITION).setFileId(fileId).setDataFilePath(baseFile)
                    .setDeltaFilePaths(ImmutableList.of(log)).build();
            HoodieInstant requested = client.createNewInstant(
                    HoodieInstant.State.REQUESTED, HoodieTimeline.COMPACTION_ACTION, compaction);
            timeline.saveToCompactionRequested(requested,
                    HoodieCompactionPlan.newBuilder().setOperations(ImmutableList.of(op)).setVersion(2).build());
            view.sync();
            String later = client.createNewInstantTime(false);
            String newLog = "." + fileId + "_" + later + ".log.1_0-0-0";
            HoodieCommitMetadata pendingDelta = new HoodieCommitMetadata();
            pendingDelta.setOperationType(WriteOperationType.UPSERT);
            addFile(pendingDelta, fileId, newLog);
            commit(HoodieTimeline.DELTA_COMMIT_ACTION, later, pendingDelta);
            view.sync();
            assertWarmAndFreshSlices(view, later, baseFile, ImmutableSet.of(log, newLog));

            HoodieInstant inflight = timeline.transitionCompactionRequestedToInflight(requested);
            HoodieCommitMetadata compacted = new HoodieCommitMetadata();
            compacted.setOperationType(WriteOperationType.COMPACT);
            String next = fileId + "_0-0-0_" + compaction + ".parquet";
            addFile(compacted, fileId, next);
            timeline.transitionCompactionInflightToComplete(false, inflight, compacted);
            view.sync();
            assertWarmAndFreshSlices(view, later, next, ImmutableSet.of(newLog));
            Mockito.verify(storage, Mockito.times(1)).listDirectEntries(
                    Mockito.argThat((StoragePath path) -> PARTITION.equals(path.getName())),
                    Mockito.any(StoragePathFilter.class));
        }
    }

    private void assertWarmAndFreshSlices(HoodieTableFileSystemView view, String time, String base, Set<String> logs) {
        assertSlice(view, time, base, logs);
        try (HoodieTableFileSystemView fresh = HudiExternalMetaCache.createFileSystemView(
                HoodieTableMetaClient.reload(client), false)) {
            fresh.sync();
            assertSlice(fresh, time, base, logs);
        }
    }

    private void assertSlice(HoodieTableFileSystemView view, String time, String base, Set<String> logs) {
        List<FileSlice> slices = view.getLatestMergedFileSlicesBeforeOrOn(PARTITION, time)
                .collect(Collectors.toList());
        Assert.assertEquals(1, slices.size());
        Assert.assertEquals(base, slices.get(0).getBaseFile().get().getFileName());
        Assert.assertEquals(logs, slices.get(0).getLogFiles().map(log -> log.getPath().getName())
                .collect(Collectors.toSet()));
    }
}
