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

package org.apache.doris.job.offset.jdbc;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.split.BinlogSplit;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.common.JobStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.offset.SourceOffsetProvider;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonObject;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class JdbcSourceOffsetProviderOffsetTest {

    @Test
    public void testRestoreCommittedMetadataPreservesLiveSnapshotProgress() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.setTableSchemas("[{\"i\":\"public.retained\",\"c\":{}}]");
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added"), ImmutableList.of("added"));
        provider.committedSplitProgress = new JdbcSourceOffsetProvider.SplitProgress();
        SnapshotSplit first = new SnapshotSplit("public.added:0", "public.added", ImmutableList.of("id"),
                null, new Object[] {10}, ImmutableMap.of("lsn", "110"));
        SnapshotSplit second = new SnapshotSplit("public.added:1", "public.added", ImmutableList.of("id"),
                new Object[] {10}, new Object[] {20}, null);
        provider.remainingSplits.addAll(ImmutableList.of(first, second));
        provider.updateOffset(new JdbcOffset(ImmutableList.of(first)));
        provider.resumeCdcSplitProgressFromSplits();
        JdbcOffset currentOffset = provider.currentOffset;
        JdbcSourceOffsetProvider.SplitProgress liveProgress = provider.cdcSplitProgress;
        String persistInfo = provider.getPersistInfo();

        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            provider.restoreFromPersistInfo(persistInfo);
            provider.validateAlterIncludeTables(ImmutableList.of("retained", "added", "next"));
            provider.applyIncludeTablesChange(ImmutableList.of("retained", "added", "next"), ImmutableList.of("next"));

            utilities.verifyNoInteractions();
            Assert.assertSame(currentOffset, provider.currentOffset);
            Assert.assertSame(liveProgress, provider.cdcSplitProgress);
            Assert.assertArrayEquals(new Object[] {20}, provider.cdcSplitProgress.getNextSplitStart());
            Assert.assertArrayEquals(new Object[] {10L}, provider.committedSplitProgress.getNextSplitStart());
            Assert.assertEquals(ImmutableList.of(first), provider.finishedSplits);
            Assert.assertEquals(ImmutableList.of(second), provider.remainingSplits);
            Assert.assertEquals(ImmutableList.of("added", "next"), provider.getAddedTables());
            Assert.assertEquals(ImmutableMap.of("lsn", "110"),
                    provider.chunkHighWatermarkMap.get("public.added").get("public.added:0"));
        }
    }

    @Test
    public void testRestoreCommittedMetadataLoadsLatestStateWithoutSplits() throws Exception {
        JdbcSourceOffsetProvider source = provider(DataSourceType.POSTGRES);
        source.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        source.applyIncludeTablesChange(ImmutableList.of("retained", "added"), ImmutableList.of("added"));
        JdbcSourceOffsetProvider restored = provider(DataSourceType.POSTGRES);

        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            restored.restoreFromPersistInfo(source.getPersistInfo());
            Assert.assertEquals("100", restored.getBinlogOffsetPersist().get("lsn"));
            Assert.assertEquals(ImmutableList.of("added"), restored.getAddedTables());
            Assert.assertThrows(JobException.class,
                    () -> restored.validateAlterIncludeTables(ImmutableList.of("retained")));

            source.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "200")))));
            source.setTableSchemas("[{\"i\":\"public.retained\",\"c\":{}}]");
            restored.restoreFromPersistInfo(source.getPersistInfo());
            Assert.assertEquals("200", restored.getBinlogOffsetPersist().get("lsn"));
            Assert.assertEquals(source.getTableSchemas(), restored.getTableSchemas());
            Assert.assertFalse(restored.hasPendingIncludeTablesChange());
            restored.validateAlterIncludeTables(ImmutableList.of("retained"));
            Assert.assertNull(restored.currentOffset);
            Assert.assertTrue(restored.remainingSplits.isEmpty());
            utilities.verifyNoInteractions();
        }
    }

    @Test
    public void testTableChangeReplayDiscardsSavedChunksWithoutCommittedWatermarks() throws Exception {
        JdbcSourceOffsetProvider source = provider(DataSourceType.POSTGRES);
        source.updateOffset(new JdbcOffset(Collections.singletonList(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        String retainedSchema = "[{\"i\":\"public.retained\",\"c\":{}}]";
        source.setTableSchemas(retainedSchema);
        source.applyIncludeTablesChange(ImmutableList.of("retained", "added"), Collections.singletonList("added"));
        SnapshotSplit chunk = new SnapshotSplit("public.added:0", "public.added",
                Collections.singletonList("id"), null, new Object[] {10}, null);
        StreamingInsertJob job = mockJobWithPersistInfo(source.getPersistInfo());
        Deencapsulation.setField(job, "syncTables", ImmutableList.of("retained", "added"));
        job.setJobStatus(JobStatus.PENDING);
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            Map<String, List<SnapshotSplit>> saved = new HashMap<>();
            saved.put("added", new ArrayList<>(Collections.singletonList(chunk)));
            saved.put("removed", new ArrayList<>(Collections.singletonList(
                    new SnapshotSplit("public.removed:0", "public.removed", Collections.singletonList("id"),
                            null, null, null))));
            utilities.when(() -> StreamingJobUtils.restoreSplitsToJob(job.getJobId())).thenReturn(saved);
            JdbcSourceOffsetProvider restored = new JdbcSourceOffsetProvider() {
                @Override
                protected List<SnapshotSplit> rpcFetchSplitsBatch(
                        String table, Object[] start, Integer splitId) {
                    throw new AssertionError("Replay must not fetch splits to recover schemas");
                }
            };
            restored.setSourceType(DataSourceType.POSTGRES);
            restored.replayIfNeed(job);
            Assert.assertEquals(0, restored.pendingSplitCount());
            Assert.assertNull(restored.currentOffset);
            Assert.assertNull(restored.cdcSplitProgress.getCurrentSplittingTable());
            Assert.assertEquals("100", restored.getBinlogOffsetPersist().get("lsn"));
            Assert.assertFalse(restored.noMoreSplits());
            Assert.assertEquals(retainedSchema, restored.getTableSchemas());
            Assert.assertFalse(restored.isTableSchemasDirty());
        }
    }

    @Test
    public void testLatestTableChangeSnapshotsOnlyAddedTablesAndKeepsCommittedOffset() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.MYSQL);
        provider.getSourceProperties().put(DataSourceConfigKeys.OFFSET, DataSourceConfigKeys.OFFSET_LATEST);
        provider.updateOffset(new JdbcOffset(Collections.singletonList(
                new BinlogSplit(ImmutableMap.of("file", "mysql-bin.000001", "pos", "100")))));
        provider.setTableSchemas("[{\"i\":\"db.old_table\",\"c\":{}}]");
        provider.applyIncludeTablesChange(Arrays.asList("old_table", "added_table"),
                Collections.singletonList("added_table"));
        Assert.assertTrue(provider.hasPendingIncludeTablesChange());
        Assert.assertTrue(provider.isSnapshotPhase());
        Assert.assertFalse(provider.noMoreSplits());
        Assert.assertEquals("100", provider.getBinlogOffsetPersist().get("pos"));
        Assert.assertEquals(Collections.singletonList("added_table"), provider.getAddedTables());
        Assert.assertEquals("100", provider.getLagReferenceOffset().get("pos"));
        Assert.assertThrows(JobException.class,
                () -> provider.validateAlterIncludeTables(ImmutableList.of("old_table")));
    }

    @Test
    public void testAddedSnapshotWaitsForRealSplitsBeforeResumingIncrementalOffset() throws Exception {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider() {
            @Override
            protected int compareOffset(Map<String, String> first, Map<String, String> second) {
                throw new AssertionError("Pending table changes must not compare incremental offsets");
            }
        };
        provider.setSourceType(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.endBinlogOffset = ImmutableMap.of("lsn", "200");
        provider.applyIncludeTablesChange(ImmutableList.of("added"), ImmutableList.of("added"));
        Assert.assertFalse(provider.currentOffset.snapshotSplit());
        Assert.assertEquals("100", ((BinlogSplit) provider.currentOffset.getSplits().get(0))
                .getStartingOffset().get("lsn"));
        Assert.assertFalse(provider.hasMoreDataToConsume());

        SnapshotSplit first = new SnapshotSplit("public.added:0", "public.added", ImmutableList.of("id"),
                null, new Object[] {10}, ImmutableMap.of("lsn", "110"));
        provider.remainingSplits.add(first);
        provider.cdcSplitProgress.setCurrentSplittingTable("added");
        provider.hasMoreData = false;
        Assert.assertTrue(provider.hasMoreDataToConsume());
        Assert.assertEquals(ImmutableList.of(first), ((JdbcOffset) provider.getNextOffset(null,
                Collections.emptyMap())).getSplits());
        provider.updateOffset(new JdbcOffset(ImmutableList.of(first)));
        Assert.assertFalse(provider.hasMoreDataToConsume());

        SnapshotSplit last = new SnapshotSplit("public.added:1", "public.added", ImmutableList.of("id"),
                new Object[] {10}, null, ImmutableMap.of("lsn", "120"));
        provider.remainingSplits.add(last);
        provider.cdcSplitProgress.setCurrentSplittingTable(null);
        Assert.assertTrue(provider.hasMoreDataToConsume());
        provider.updateOffset(new JdbcOffset(ImmutableList.of(last)));
        Assert.assertTrue(provider.hasMoreDataToConsume());
        BinlogSplit next = (BinlogSplit) ((JdbcOffset) provider.getNextOffset(null,
                Collections.emptyMap())).getSplits().get(0);
        Assert.assertEquals("100", next.getStartingOffset().get("lsn"));
    }

    @Test
    public void testAlterTablesRequiresFirstIncrementalCommit() throws Exception {
        for (String mode : ImmutableList.of(DataSourceConfigKeys.OFFSET_INITIAL, DataSourceConfigKeys.OFFSET_SNAPSHOT,
                DataSourceConfigKeys.OFFSET_LATEST)) {
            JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
            provider.getSourceProperties().put(DataSourceConfigKeys.OFFSET, mode);
            Assert.assertThrows(JobException.class,
                    () -> provider.validateAlterIncludeTables(ImmutableList.of("retained")));
        }
        JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
        provider.getSourceProperties().put(DataSourceConfigKeys.OFFSET, DataSourceConfigKeys.OFFSET_INITIAL);
        provider.cachedSyncTables = ImmutableList.of("retained");
        SnapshotSplit finished = new SnapshotSplit("public.retained:0", "public.retained", ImmutableList.of("id"),
                null, null, ImmutableMap.of("lsn", "100"));
        provider.remainingSplits.add(finished);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(finished)));
        Assert.assertFalse(provider.isSnapshotPhase());
        Assert.assertThrows(JobException.class,
                () -> provider.validateAlterIncludeTables(ImmutableList.of("retained")));
        BinlogSplit next = (BinlogSplit) ((JdbcOffset) provider.getNextOffset(null,
                Collections.emptyMap())).getSplits().get(0);
        Assert.assertNull(next.getStartingOffset());
        Assert.assertEquals(ImmutableList.of(finished), next.getFinishedSplits());
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "110")))));
        provider.validateAlterIncludeTables(ImmutableList.of("retained", "added"));
    }

    @Test
    public void testRemovingAddedTableWaitsForIncrementalCommitAfterReplay() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added"), ImmutableList.of("added"));
        Assert.assertThrows(JobException.class,
                () -> provider.validateAlterIncludeTables(ImmutableList.of("retained")));
        SnapshotSplit chunk = new SnapshotSplit("public.added:0", "public.added", ImmutableList.of("id"),
                null, null, null);
        StreamingInsertJob job = mockJobWithPersistInfo(provider.getPersistInfo());
        Deencapsulation.setField(job, "syncTables", ImmutableList.of("retained", "added"));
        job.setJobStatus(JobStatus.PAUSED);
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            utilities.when(() -> StreamingJobUtils.restoreSplitsToJob(job.getJobId())).thenReturn(new HashMap<>());
            JdbcSourceOffsetProvider restored = provider(DataSourceType.POSTGRES);
            restored.replayIfNeed(job);
            Assert.assertNull(restored.currentOffset);
            Assert.assertFalse(restored.hasMoreDataToConsume());
            utilities.when(() -> StreamingJobUtils.restoreSplitsToJob(job.getJobId())).thenAnswer(invocation ->
                    new HashMap<>(ImmutableMap.of("added", new ArrayList<>(ImmutableList.of(chunk)))));
            restored.replayIfNeed(job);
            Assert.assertNull(restored.currentOffset);
            Assert.assertFalse(restored.hasMoreDataToConsume());
            Assert.assertThrows(JobException.class,
                    () -> restored.validateAlterIncludeTables(ImmutableList.of("retained")));
            // A fresh splitting batch replaces the saved definitions before its first commit.
            restored.remainingSplits.add(chunk);
            SnapshotSplit committed = new SnapshotSplit("public.added:0", "public.added", ImmutableList.of("id"),
                    null, null, ImmutableMap.of("lsn", "120"));
            restored.updateOffset(new JdbcOffset(ImmutableList.of(committed)));
            Assert.assertFalse(restored.isSnapshotPhase());
            Assert.assertTrue(restored.hasMoreDataToConsume());
            job.setOffsetProviderPersist(restored.getPersistInfo());
            restored.replayIfNeed(job);
            Assert.assertNull(restored.currentOffset);
            Assert.assertEquals(1, restored.finishedSplits.size());
            Assert.assertTrue(restored.hasMoreDataToConsume());
            Assert.assertThrows(JobException.class,
                    () -> restored.validateAlterIncludeTables(ImmutableList.of("retained")));
            BinlogSplit next = (BinlogSplit) ((JdbcOffset) restored.getNextOffset(null,
                    Collections.emptyMap())).getSplits().get(0);
            Assert.assertEquals("100", next.getStartingOffset().get("lsn"));
            restored.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "130")))));
            Assert.assertFalse(restored.hasPendingIncludeTablesChange());
            restored.validateAlterIncludeTables(ImmutableList.of("retained"));
        }
    }

    @Test
    public void testAppendTablesBeforeSnapshotStarts() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added"), ImmutableList.of("added"));

        provider.validateAlterIncludeTables(ImmutableList.of("retained", "added", "next"));
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added", "next"), ImmutableList.of("next"));

        Assert.assertEquals(ImmutableList.of("added", "next"), provider.getAddedTables());
        Assert.assertEquals(ImmutableList.of("retained", "added", "next"), provider.cachedSyncTables);
        Assert.assertFalse(provider.noMoreSplits());
        Assert.assertFalse(provider.hasMoreDataToConsume());
        Assert.assertEquals("100", provider.getBinlogOffsetPersist().get("lsn"));
        Assert.assertThrows(JobException.class,
                () -> provider.validateAlterIncludeTables(ImmutableList.of("retained", "added")));
        Assert.assertThrows(JobException.class,
                () -> provider.validateAlterIncludeTables(ImmutableList.of("retained", "next")));
    }

    @Test
    public void testAppendAndRemoveRetainedTablePreservesSnapshotProgressAfterReplay() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.setTableSchemas("[{\"i\":\"public.retained\",\"c\":{}},{\"i\":\"public.added\",\"c\":{}}]");
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added"), ImmutableList.of("added"));
        provider.committedSplitProgress = new JdbcSourceOffsetProvider.SplitProgress();
        SnapshotSplit first = new SnapshotSplit("public.added:0", "public.added", ImmutableList.of("id"),
                null, new Object[] {10}, ImmutableMap.of("lsn", "110"));
        SnapshotSplit second = new SnapshotSplit("public.added:1", "public.added", ImmutableList.of("id"),
                new Object[] {10}, new Object[] {20}, null);
        provider.remainingSplits.addAll(ImmutableList.of(first, second));
        provider.updateOffset(new JdbcOffset(ImmutableList.of(first)));
        provider.resumeCdcSplitProgressFromSplits();

        // Remove the original table and append another table while the first added table is mid-snapshot.
        provider.validateAlterIncludeTables(ImmutableList.of("added", "next"));
        provider.applyIncludeTablesChange(ImmutableList.of("added", "next"), ImmutableList.of("next"));
        Assert.assertEquals(ImmutableList.of("added", "next"), provider.getAddedTables());
        Assert.assertEquals(ImmutableList.of(first), provider.finishedSplits);
        Assert.assertEquals(ImmutableList.of(second), provider.remainingSplits);
        Assert.assertEquals("added", provider.cdcSplitProgress.getCurrentSplittingTable());
        Assert.assertArrayEquals(new Object[] {20}, provider.cdcSplitProgress.getNextSplitStart());
        Assert.assertEquals(Integer.valueOf(2), provider.cdcSplitProgress.getNextSplitId());
        Assert.assertArrayEquals(new Object[] {10}, provider.committedSplitProgress.getNextSplitStart());
        Assert.assertFalse(provider.getTableSchemas().contains("public.retained"));
        Assert.assertTrue(provider.getTableSchemas().contains("public.added"));

        StreamingInsertJob job = mockJobWithPersistInfo(provider.getPersistInfo());
        Deencapsulation.setField(job, "syncTables", ImmutableList.of("added", "next"));
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            utilities.when(() -> StreamingJobUtils.restoreSplitsToJob(job.getJobId())).thenAnswer(invocation ->
                    new HashMap<>(ImmutableMap.of("added", new ArrayList<>(ImmutableList.of(first, second)),
                            "next", new ArrayList<>(ImmutableList.of(new SnapshotSplit("public.next:0", "public.next",
                                    ImmutableList.of("old_key"), null, null, null))))));
            JdbcSourceOffsetProvider restored = provider(DataSourceType.POSTGRES);
            restored.replayIfNeed(job);
            Assert.assertEquals(ImmutableList.of("added", "next"), restored.getAddedTables());
            Assert.assertEquals(ImmutableList.of(first), restored.finishedSplits);
            Assert.assertEquals(ImmutableList.of(second), restored.remainingSplits);
            Assert.assertEquals(ImmutableList.of(second), restored.currentOffset.getSplits());
            Assert.assertArrayEquals(new Object[] {20}, restored.cdcSplitProgress.getNextSplitStart());
            Assert.assertEquals(Integer.valueOf(2), restored.cdcSplitProgress.getNextSplitId());
            Assert.assertEquals(ImmutableMap.of("lsn", "110"),
                    restored.chunkHighWatermarkMap.get("public.added").get("public.added:0"));
            Assert.assertEquals("100", restored.getBinlogOffsetPersist().get("lsn"));
            Assert.assertEquals(ImmutableList.of(second), ((JdbcOffset) restored.getNextOffset(null,
                    Collections.emptyMap())).getSplits());
        }
    }

    @Test
    public void testAppendAfterSnapshotCompletionSchedulesNewTable() throws Exception {
        SnapshotSplit next = new SnapshotSplit("public.next:0", "public.next", ImmutableList.of("id"),
                null, null, null);
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider() {
            @Override
            protected List<SnapshotSplit> rpcFetchSplitsBatch(
                    String table, Object[] start, Integer splitId) {
                Assert.assertEquals("next", table);
                Assert.assertNull(start);
                Assert.assertNull(splitId);
                return ImmutableList.of(next);
            }
        };
        provider.setSourceType(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added"), ImmutableList.of("added"));
        SnapshotSplit finished = new SnapshotSplit("public.added:0", "public.added", ImmutableList.of("id"),
                null, null, ImmutableMap.of("lsn", "110"));
        provider.remainingSplits.add(finished);
        provider.updateOffset(new JdbcOffset(ImmutableList.of(finished)));
        Assert.assertTrue(provider.noMoreSplits());

        // The completed table remains in this round until an incremental offset is committed.
        provider.validateAlterIncludeTables(ImmutableList.of("retained", "added", "next"));
        provider.applyIncludeTablesChange(ImmutableList.of("retained", "added", "next"), ImmutableList.of("next"));
        Assert.assertFalse(provider.noMoreSplits());
        Assert.assertFalse(provider.hasMoreDataToConsume());
        Assert.assertThrows(JobException.class,
                () -> provider.validateAlterIncludeTables(ImmutableList.of("retained", "next")));
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            provider.advanceSplits();
            Assert.assertEquals(ImmutableList.of(finished), provider.finishedSplits);
            Assert.assertEquals(ImmutableList.of(next), ((JdbcOffset) provider.getNextOffset(null,
                    Collections.emptyMap())).getSplits());
            Assert.assertTrue(provider.noMoreSplits());
        }
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new SnapshotSplit("public.next:0", "public.next",
                ImmutableList.of("id"), null, null, ImmutableMap.of("lsn", "120")))));
        BinlogSplit incremental = (BinlogSplit) ((JdbcOffset) provider.getNextOffset(null,
                Collections.emptyMap())).getSplits().get(0);
        Assert.assertEquals("100", incremental.getStartingOffset().get("lsn"));
        provider.updateOffset(new JdbcOffset(ImmutableList.of(new BinlogSplit(ImmutableMap.of("lsn", "130")))));
        Assert.assertFalse(provider.hasPendingIncludeTablesChange());
        provider.validateAlterIncludeTables(ImmutableList.of("retained"));
    }

    @Test
    public void testTableChangeUsesFreshBinlogSplitAndClearsRoundOnIncrementalCommit() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.MYSQL);
        BinlogSplit old = new BinlogSplit(ImmutableMap.of("file", "mysql-bin.000001", "pos", "100"));
        old.setEndingOffset(ImmutableMap.of("file", "mysql-bin.000001", "pos", "150"));
        JdbcOffset committedOffset = new JdbcOffset(Collections.singletonList(old));
        provider.updateOffset(committedOffset);
        provider.applyIncludeTablesChange(Collections.singletonList("added_table"),
                Collections.singletonList("added_table"));
        Assert.assertSame(committedOffset, provider.currentOffset);
        SnapshotSplit completed = new SnapshotSplit("db.added_table:0", "db.added_table",
                Collections.singletonList("id"), null, null, ImmutableMap.of("pos", "200"));
        provider.finishedSplits.add(completed);
        BinlogSplit next = (BinlogSplit) ((JdbcOffset) provider.getNextOffset(null, Collections.emptyMap()))
                .getSplits().get(0);
        Assert.assertEquals("100", next.getStartingOffset().get("pos"));
        Assert.assertNull(next.getEndingOffset());
        Assert.assertTrue(next.getFinishedSplits() == null || next.getFinishedSplits().isEmpty());
        provider.updateOffset(new JdbcOffset(Collections.singletonList(
                new BinlogSplit(ImmutableMap.of("file", "mysql-bin.000001", "pos", "250")))));
        Assert.assertFalse(provider.hasPendingIncludeTablesChange());
        Assert.assertTrue(provider.shouldPersistOffset(1, 2));
        Assert.assertEquals("250", provider.getBinlogOffsetPersist().get("pos"));
    }

    @Test
    public void testRemoveOnlyTableChangeKeepsPendingWithoutSnapshot() throws Exception {
        JdbcSourceOffsetProvider provider = provider(DataSourceType.POSTGRES);
        provider.updateOffset(new JdbcOffset(Collections.singletonList(new BinlogSplit(ImmutableMap.of("lsn", "100")))));
        provider.applyIncludeTablesChange(Collections.singletonList("retained"), Collections.emptyList());
        Assert.assertTrue(provider.hasPendingIncludeTablesChange());
        Assert.assertFalse(provider.isSnapshotPhase());
        Assert.assertTrue(provider.hasMoreDataToConsume());
        Assert.assertEquals("100", ((BinlogSplit) ((JdbcOffset) provider.getNextOffset(null,
                Collections.emptyMap())).getSplits().get(0)).getStartingOffset().get("lsn"));
        JdbcSourceOffsetProvider restored = GsonUtils.GSON.fromJson(provider.getPersistInfo(),
                JdbcSourceOffsetProvider.class);
        Assert.assertNotNull(restored.getAddedTables());
        Assert.assertTrue(restored.getAddedTables().isEmpty());
        StreamingInsertJob job = mockJobWithPersistInfo(provider.getPersistInfo());
        Deencapsulation.setField(job, "syncTables", ImmutableList.of("retained"));
        try (MockedStatic<StreamingJobUtils> utilities = Mockito.mockStatic(StreamingJobUtils.class)) {
            utilities.when(() -> StreamingJobUtils.restoreSplitsToJob(job.getJobId())).thenReturn(new HashMap<>());
            restored.replayIfNeed(job);
            Assert.assertNull(restored.currentOffset);
            Assert.assertTrue(restored.hasMoreDataToConsume());
            JdbcOffset nextTaskOffset = (JdbcOffset) restored.getNextOffset(null, Collections.emptyMap());
            Assert.assertFalse(nextTaskOffset.snapshotSplit());
            Assert.assertEquals("100", ((BinlogSplit) nextTaskOffset.getSplits().get(0))
                    .getStartingOffset().get("lsn"));
        }
    }

    @Test
    public void testValidateAlterOffsetAcceptsSourceSpecificPositions() throws Exception {
        JdbcSourceOffsetProvider postgres = provider(DataSourceType.POSTGRES);
        postgres.validateAlterOffset("{\"lsn\":12345678,\"txId\":\"7\"}");
        postgres.validateAlterOffset("{\"lsn\":\"12345678\"}");

        JdbcSourceOffsetProvider mysql = provider(DataSourceType.MYSQL);
        mysql.validateAlterOffset("{\"file\":\"mysql-bin.000001\",\"pos\":154,\"kind\":\"SPECIFIC\"}");
        mysql.validateAlterOffset("{\"file\":\"mysql-bin.000001\",\"pos\":\"154\"}");
        mysql.validateAlterOffset("{\"gtids\":\"24bc7850-2c16-11ef-a0c9-0242ac120002:1-9\"}");
        mysql.validateAlterOffset(
                "{\"gtids\":\"24bc7850-2c16-11ef-a0c9-0242ac120002:1-9\",\"kind\":\"SPECIFIC\"}");

        JdbcSourceOffsetProvider oceanBase = provider(DataSourceType.OCEANBASE);
        oceanBase.validateAlterOffset("{\"file\":\"mysql-bin.000001\",\"pos\":\"154\"}");
        oceanBase.validateAlterOffset("{\"gtids\":\"24bc7850-2c16-11ef-a0c9-0242ac120002:1-9\"}");
    }

    @Test
    public void testValidateAlterOffsetRejectsInvalidSourceSpecificPositions() {
        assertInvalidAlterOffsets(provider(DataSourceType.POSTGRES),
                "{}",
                "{\"file\":\"mysql-bin.000001\",\"pos\":\"154\"}",
                "{\"lsn\":null}",
                "{\"lsn\":\"abc\"}",
                "{\"lsn\":\"-1\"}",
                "{\"lsn\":\"9223372036854775808\"}");

        assertInvalidAlterOffsets(provider(DataSourceType.MYSQL),
                "{}",
                "{\"lsn\":\"12345678\"}",
                "{\"file\":\"mysql-bin.000001\"}",
                "{\"file\":\"\",\"pos\":\"154\"}",
                "{\"file\":\"mysql-bin.000001\",\"pos\":null}",
                "{\"file\":\"mysql-bin.000001\",\"pos\":\"abc\"}",
                "{\"file\":\"mysql-bin.000001\",\"pos\":\"-1\"}",
                "{\"file\":\"mysql-bin.000001\",\"pos\":\"9223372036854775808\"}",
                "{\"gtids\":\"\"}",
                "{\"gtids\":123}",
                "{\"gtids\":\"uuid:1-10\",\"file\":\"mysql-bin.000001\",\"pos\":\"abc\"}");
    }

    @Test
    public void testValidateAlterOffsetRejectsNonSpecificKind() {
        for (DataSourceType type : new DataSourceType[] {DataSourceType.MYSQL, DataSourceType.OCEANBASE}) {
            assertInvalidAlterOffsets(provider(type),
                    "{\"file\":\"mysql-bin.000001\",\"pos\":154,\"kind\":\"LATEST\"}",
                    "{\"file\":\"mysql-bin.000001\",\"pos\":154,\"kind\":\"EARLIEST\"}",
                    "{\"file\":\"mysql-bin.000001\",\"pos\":154,\"kind\":\"TIMESTAMP\"}",
                    "{\"gtids\":\"uuid:1-10\",\"kind\":\"BOGUS\"}",
                    "{\"gtids\":\"uuid:1-10\",\"kind\":null}");
        }
    }

    @Test
    public void testTaskParallelismKeepsUncommittedSplitsForNextTask() {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.snapshotParallelism = 10000;
        provider.remainingSplits.addAll(Arrays.asList(
                snapshotSplit("source_table:0"), snapshotSplit("source_table:1"), snapshotSplit("source_table:2")));
        Map<String, String> taskProperties = Collections.singletonMap(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "2");

        JdbcOffset first = (JdbcOffset) provider.getNextOffset(null, taskProperties);
        Assert.assertEquals(2, first.getSplits().size());
        Assert.assertEquals(3, provider.pendingSplitCount());
        Assert.assertEquals(10000, provider.snapshotParallelism);
        // The next task must receive the same uncommitted splits.
        JdbcOffset nextTask = (JdbcOffset) provider.getNextOffset(null, taskProperties);
        Assert.assertEquals(first.getSplits(), nextTask.getSplits());

        provider.updateOffset(first);
        JdbcOffset second = (JdbcOffset) provider.getNextOffset(null, taskProperties);
        Assert.assertEquals(1, second.getSplits().size());
        Assert.assertEquals("source_table:2", second.getSplits().get(0).getSplitId());
        Assert.assertEquals(1, provider.pendingSplitCount());

        provider.updateOffset(second);
        Assert.assertEquals(0, provider.pendingSplitCount());
        JdbcOffset binlog = (JdbcOffset) provider.getNextOffset(null, taskProperties);
        Assert.assertFalse(binlog.snapshotSplit());
        Assert.assertEquals(3, ((BinlogSplit) binlog.getSplits().get(0)).getFinishedSplits().size());
    }

    @Test
    public void testSnapshotOffsetUsesConfiguredPersistInterval() {
        int oldInterval = Config.streaming_job_snapshot_offset_persist_interval_sec;
        try {
            Config.streaming_job_snapshot_offset_persist_interval_sec = 123;
            JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
            provider.currentOffset = new JdbcOffset(
                    Collections.singletonList(snapshotSplit("source_table:0")));

            Assert.assertTrue(provider.shouldPersistOffset(0L, 1_000L));
            Assert.assertFalse(provider.shouldPersistOffset(1_000L, 123_999L));
            Assert.assertTrue(provider.shouldPersistOffset(1_000L, 124_000L));
        } finally {
            Config.streaming_job_snapshot_offset_persist_interval_sec = oldInterval;
        }
    }

    @Test
    public void testBinlogOffsetPersistsImmediately() {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.currentOffset = new JdbcOffset(Collections.singletonList(
                new BinlogSplit(Collections.singletonMap("lsn", "100"))));

        Assert.assertTrue(provider.shouldPersistOffset(1_000L, 1_001L));
    }

    @Test
    public void testSchemaRemainsPendingUntilJournalAcknowledgement() {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.setTableSchemas("schema-A");
        Assert.assertEquals("schema-A", GsonUtils.GSON.fromJson(
                provider.getPersistInfo(), JdbcSourceOffsetProvider.class).getTableSchemas());
        // Preparing a record, or receiving the same schema again, must not acknowledge it.
        provider.setTableSchemas("schema-A");
        Assert.assertEquals("schema-A", GsonUtils.GSON.fromJson(
                provider.getPersistInfo(), JdbcSourceOffsetProvider.class).getTableSchemas());
        Assert.assertTrue(provider.isTableSchemasDirty());

        provider.markTableSchemasPersisted(provider.getTableSchemas());
        JsonObject delta = GsonUtils.GSON.fromJson(provider.getPersistInfoWithoutTableSchemas(), JsonObject.class);
        Assert.assertFalse(delta.has("ts"));
        Assert.assertFalse(provider.isTableSchemasDirty());
        Assert.assertEquals("schema-A", provider.getTableSchemas());

        provider.setTableSchemas("schema-A");
        Assert.assertTrue(provider.isTableSchemasDirty());
        provider.setTableSchemas("schema-B");
        Assert.assertEquals("schema-B", GsonUtils.GSON.fromJson(
                provider.getPersistInfo(), JdbcSourceOffsetProvider.class).getTableSchemas());
        // A journal acknowledgement for the old schema must not clear a newer schema's dirty flag.
        provider.markTableSchemasPersisted("schema-A");
        Assert.assertTrue(provider.isTableSchemasDirty());
        provider.markTableSchemasPersisted("schema-B");
        Assert.assertFalse(provider.isTableSchemasDirty());
    }

    @Test
    public void testSchemaFreePersistInfoRetainsOffsetAndSplitProgress() {
        JdbcSourceOffsetProvider provider = GsonUtils.GSON.fromJson(
                "{\"chw\":{\"db.table\":{\"db.table:0\":{\"lsn\":\"90\"}}},"
                        + "\"bop\":{\"lsn\":\"100\"},\"ts\":\"schema-A\",\"csp\":{\"ni\":2}}",
                JdbcSourceOffsetProvider.class);
        String fullState = provider.getPersistInfo();

        JsonObject persisted = GsonUtils.GSON.fromJson(provider.getPersistInfoWithoutTableSchemas(), JsonObject.class);

        Assert.assertFalse(persisted.has("ts"));
        Assert.assertEquals("100", persisted.getAsJsonObject("bop").get("lsn").getAsString());
        Assert.assertEquals("90", persisted.getAsJsonObject("chw").getAsJsonObject("db.table")
                .getAsJsonObject("db.table:0").get("lsn").getAsString());
        Assert.assertEquals(2, persisted.getAsJsonObject("csp").get("ni").getAsInt());
        Assert.assertEquals(fullState, provider.getPersistInfo());
    }

    @Test
    public void testPersistedStateMergesWithoutRuntimeInitialization() {
        SourceOffsetProvider merger = new JdbcSourceOffsetProvider();
        String previous = "{\"bop\":{\"lsn\":\"100\"},\"ts\":\"schema-A\"}";
        String merged = merger.mergePersistInfo(previous, "{\"bop\":{\"lsn\":\"200\"}}");
        JdbcSourceOffsetProvider provider = GsonUtils.GSON.fromJson(merged, JdbcSourceOffsetProvider.class);
        Assert.assertEquals("schema-A", provider.getTableSchemas());
        Assert.assertEquals("200", provider.getBinlogOffsetPersist().get("lsn"));
        Assert.assertNull(provider.getCurrentOffset());

        String explicitNull = merger.mergePersistInfo(merged,
                "{\"bop\":{\"lsn\":\"300\"},\"ts\":null}");
        JdbcSourceOffsetProvider recovered = GsonUtils.GSON.fromJson(explicitNull, JdbcSourceOffsetProvider.class);
        Assert.assertEquals("schema-A", recovered.getTableSchemas());
        Assert.assertEquals("300", recovered.getBinlogOffsetPersist().get("lsn"));
        String updated = "{\"bop\":{\"lsn\":\"400\"},\"ts\":\"schema-B\"}";
        Assert.assertEquals(updated, merger.mergePersistInfo(explicitNull, updated));
        Assert.assertEquals(updated, merger.mergePersistInfo(null, updated));
    }

    @Test
    public void testTvfPersistedStateWithoutSchemaReplacesPreviousSchema() {
        SourceOffsetProvider provider = new JdbcTvfSourceOffsetProvider();
        String previous = "{\"bop\":{\"lsn\":\"100\"},\"ts\":\"schema-A\"}";
        for (String incoming : new String[] {
                "{\"bop\":{\"lsn\":\"200\"}}", "{\"bop\":{\"lsn\":\"200\"},\"ts\":null}"}) {
            JdbcSourceOffsetProvider recovered = GsonUtils.GSON.fromJson(
                    provider.mergePersistInfo(previous, incoming), JdbcSourceOffsetProvider.class);
            Assert.assertNull(recovered.getTableSchemas());
            Assert.assertEquals("200", recovered.getBinlogOffsetPersist().get("lsn"));
        }
    }

    @Test
    public void testEndOffsetAdvancesWhenCurrentOffsetIsAhead() {
        assertEndOffsetAdvancesWhenCurrentOffsetIsAhead(new TestJdbcSourceOffsetProvider(-1));
    }

    @Test
    public void testTvfEndOffsetAdvancesWhenCurrentOffsetIsAhead() {
        assertEndOffsetAdvancesWhenCurrentOffsetIsAhead(new TestJdbcTvfSourceOffsetProvider(-1));
    }

    @Test
    public void testEndOffsetRemainsWhenItIsAheadOfCurrentOffset() {
        JdbcSourceOffsetProvider provider = new TestJdbcSourceOffsetProvider(1);
        Map<String, String> currentOffset = Collections.singletonMap("lsn", "100");
        Map<String, String> endOffset = Collections.singletonMap("lsn", "200");
        provider.setEndBinlogOffset(endOffset);
        provider.setHasMoreData(false);
        provider.updateOffset(new JdbcOffset(
                Collections.singletonList(new BinlogSplit(currentOffset))));

        Assert.assertTrue(provider.hasMoreDataToConsume());
        Assert.assertEquals(endOffset, provider.getEndBinlogOffset());
    }

    @Test
    public void testStaleCompareDoesNotOverwriteRefreshedEndOffset() {
        JdbcSourceOffsetProvider provider = new RefreshingEndOffsetProvider();
        provider.setEndBinlogOffset(Collections.singletonMap("lsn", "100"));
        provider.updateOffset(new JdbcOffset(
                Collections.singletonList(new BinlogSplit(Collections.singletonMap("lsn", "200")))));

        Assert.assertTrue(provider.hasMoreDataToConsume());
        Assert.assertTrue(provider.hasMoreData);
        Assert.assertEquals(Collections.singletonMap("lsn", "300"), provider.getEndBinlogOffset());
    }

    @Test
    public void testStaleCompareDoesNotOverwriteAlteredCurrentOffsetState() {
        JdbcSourceOffsetProvider provider = new AlteringCurrentOffsetProvider();
        provider.setEndBinlogOffset(Collections.singletonMap("lsn", "200"));
        provider.updateOffset(new JdbcOffset(
                Collections.singletonList(new BinlogSplit(Collections.singletonMap("lsn", "200")))));

        Assert.assertTrue(provider.hasMoreDataToConsume());
        Assert.assertTrue(provider.hasMoreData);
        Assert.assertEquals(Collections.singletonMap("lsn", "100"),
                ((BinlogSplit) provider.currentOffset.getSplits().get(0)).getStartingOffset());
    }

    @Test
    public void testValidBinlogOffsetClearsSnapshotState() {
        assertValidBinlogOffsetClearsSnapshotState(new TestJdbcSourceOffsetProvider(-1));
    }

    @Test
    public void testTvfValidBinlogOffsetClearsSnapshotState() {
        assertValidBinlogOffsetClearsSnapshotState(new TestJdbcTvfSourceOffsetProvider(-1));
    }

    @Test
    public void testEmptyBinlogOffsetKeepsPreviousState() {
        assertEmptyBinlogOffsetKeepsPreviousState(new TestJdbcSourceOffsetProvider(-1));
    }

    @Test
    public void testTvfEmptyBinlogOffsetKeepsPreviousState() {
        assertEmptyBinlogOffsetKeepsPreviousState(new TestJdbcTvfSourceOffsetProvider(-1));
    }

    @Test
    public void testRepeatedValidBinlogOffsetCleanupIsIdempotent() {
        assertRepeatedValidBinlogOffsetCleanupIsIdempotent(new TestJdbcSourceOffsetProvider(-1));
    }

    @Test
    public void testTvfRepeatedValidBinlogOffsetCleanupIsIdempotent() {
        assertRepeatedValidBinlogOffsetCleanupIsIdempotent(new TestJdbcTvfSourceOffsetProvider(-1));
    }

    @Test
    public void testBinlogOffsetRestoredFromPersistInfo() throws Exception {
        JdbcSourceOffsetProvider source = new TestJdbcSourceOffsetProvider(-1);
        source.updateOffset(new JdbcOffset(Collections.singletonList(
                new BinlogSplit(Collections.singletonMap("lsn", "200")))));
        StreamingInsertJob job = mockJobWithPersistInfo(source.getPersistInfo());
        JdbcSourceOffsetProvider restored = new JdbcSourceOffsetProvider();

        restored.replayIfNeed(job);

        Assert.assertNotNull(restored.currentOffset);
        Assert.assertFalse(restored.currentOffset.snapshotSplit());
        Assert.assertEquals("200", ((BinlogSplit) restored.currentOffset.getSplits().get(0))
                .getStartingOffset().get("lsn"));
        Assert.assertTrue(restored.chunkHighWatermarkMap.isEmpty());
    }

    @Test
    public void testTvfBinlogOffsetRestoredFromPersistInfo() throws Exception {
        JdbcSourceOffsetProvider source = new TestJdbcTvfSourceOffsetProvider(-1);
        source.updateOffset(new JdbcOffset(Collections.singletonList(
                new BinlogSplit(Collections.singletonMap("lsn", "200")))));
        StreamingInsertJob job = mockJobWithPersistInfo(source.getPersistInfo());
        JdbcTvfSourceOffsetProvider restored = new JdbcTvfSourceOffsetProvider();
        restored.updateOffset(new JdbcOffset(Collections.singletonList(
                new BinlogSplit(Collections.singletonMap("lsn", "100")))));

        restored.restoreFromPersistInfo(source.getPersistInfo());
        restored.replayIfNeed(job);

        Assert.assertNotNull(restored.currentOffset);
        Assert.assertFalse(restored.currentOffset.snapshotSplit());
        Assert.assertEquals("200", ((BinlogSplit) restored.currentOffset.getSplits().get(0))
                .getStartingOffset().get("lsn"));
        Assert.assertTrue(restored.chunkHighWatermarkMap.isEmpty());
    }

    private static void assertEndOffsetAdvancesWhenCurrentOffsetIsAhead(JdbcSourceOffsetProvider provider) {
        Map<String, String> staleEndOffset = Collections.singletonMap("lsn", "100");
        Map<String, String> committedOffset = Collections.singletonMap("lsn", "200");
        provider.setEndBinlogOffset(staleEndOffset);
        provider.setHasMoreData(false);

        provider.updateOffset(new JdbcOffset(
                Collections.singletonList(new BinlogSplit(committedOffset))));

        Assert.assertEquals(staleEndOffset, provider.getEndBinlogOffset());
        Assert.assertFalse(provider.hasMoreDataToConsume());
        Assert.assertEquals(committedOffset, provider.getEndBinlogOffset());
        Assert.assertEquals("{\"lsn\":\"200\"}", provider.getShowMaxOffset());
    }

    private static void assertValidBinlogOffsetClearsSnapshotState(JdbcSourceOffsetProvider provider) {
        seedSnapshotState(provider);
        Map<String, String> binlogOffset = Collections.singletonMap("lsn", "200");

        provider.updateOffset(new JdbcOffset(
                Collections.singletonList(new BinlogSplit(binlogOffset))));

        Assert.assertTrue(provider.chunkHighWatermarkMap.isEmpty());
        Assert.assertTrue(provider.remainingSplits.isEmpty());
        Assert.assertTrue(provider.finishedSplits.isEmpty());
        assertProgressCleared(provider.committedSplitProgress);
        assertProgressCleared(provider.cdcSplitProgress);
        Assert.assertEquals("table-schemas", provider.tableSchemas);
        Map<String, String> expectedPersist = new HashMap<>(binlogOffset);
        expectedPersist.put(JdbcSourceOffsetProvider.SPLIT_ID, BinlogSplit.BINLOG_SPLIT_ID);
        Assert.assertEquals(expectedPersist, provider.binlogOffsetPersist);
        String persistInfo = provider.getPersistInfo();
        Assert.assertFalse(persistInfo.contains("source_table:0"));
        Assert.assertFalse(persistInfo.contains("source_table:1"));
        Assert.assertTrue(persistInfo.contains("table-schemas"));
    }

    private static void assertEmptyBinlogOffsetKeepsPreviousState(JdbcSourceOffsetProvider provider) {
        seedSnapshotState(provider);
        JdbcOffset previousOffset = new JdbcOffset(
                Collections.singletonList(snapshotSplit("source_table:0")));
        provider.currentOffset = previousOffset;
        provider.hasMoreData = false;

        provider.updateOffset(new JdbcOffset(
                Collections.singletonList(new BinlogSplit(Collections.emptyMap()))));

        Assert.assertSame(previousOffset, provider.currentOffset);
        Assert.assertFalse(provider.hasMoreData);
        Assert.assertFalse(provider.chunkHighWatermarkMap.isEmpty());
        Assert.assertFalse(provider.remainingSplits.isEmpty());
        Assert.assertFalse(provider.finishedSplits.isEmpty());
        Assert.assertEquals("source_table", provider.committedSplitProgress.getCurrentSplittingTable());
        Assert.assertEquals("source_table", provider.cdcSplitProgress.getCurrentSplittingTable());
        Assert.assertNull(provider.binlogOffsetPersist);
    }

    private static void assertRepeatedValidBinlogOffsetCleanupIsIdempotent(
            JdbcSourceOffsetProvider provider) {
        seedSnapshotState(provider);
        JdbcOffset binlogOffset = new JdbcOffset(Collections.singletonList(
                new BinlogSplit(Collections.singletonMap("lsn", "200"))));

        provider.updateOffset(binlogOffset);
        String firstPersistInfo = provider.getPersistInfo();
        Map<String, Map<String, Map<String, String>>> clearedHighWatermarkMap =
                provider.chunkHighWatermarkMap;
        provider.updateOffset(binlogOffset);

        Assert.assertEquals(firstPersistInfo, provider.getPersistInfo());
        Assert.assertSame(clearedHighWatermarkMap, provider.chunkHighWatermarkMap);
        Assert.assertTrue(provider.chunkHighWatermarkMap.isEmpty());
        Assert.assertTrue(provider.remainingSplits.isEmpty());
        Assert.assertTrue(provider.finishedSplits.isEmpty());
        assertProgressCleared(provider.committedSplitProgress);
        assertProgressCleared(provider.cdcSplitProgress);
    }

    private static StreamingInsertJob mockJobWithPersistInfo(String persistInfo) {
        StreamingInsertJob job = new ReplayStreamingInsertJob();
        Deencapsulation.setField(job, "jobId", 9001L);
        Deencapsulation.setField(job, "syncTables", Collections.emptyList());
        job.setOffsetProviderPersist(persistInfo);
        return job;
    }

    private static void seedSnapshotState(JdbcSourceOffsetProvider provider) {
        SnapshotSplit remaining = snapshotSplit("source_table:1");
        SnapshotSplit finished = snapshotSplit("source_table:0");
        provider.remainingSplits.add(remaining);
        provider.finishedSplits.add(finished);
        provider.chunkHighWatermarkMap
                .computeIfAbsent("source_db.source_table", key -> new HashMap<>())
                .put(finished.getSplitId(), finished.getHighWatermark());
        provider.committedSplitProgress = splitProgress();
        provider.cdcSplitProgress = splitProgress();
        provider.tableSchemas = "table-schemas";
    }

    private static SnapshotSplit snapshotSplit(String splitId) {
        return new SnapshotSplit(
                splitId,
                "source_db.source_table",
                Collections.singletonList("id"),
                new Object[]{1L},
                new Object[]{2L},
                Collections.singletonMap("lsn", "100"));
    }

    private static JdbcSourceOffsetProvider.SplitProgress splitProgress() {
        JdbcSourceOffsetProvider.SplitProgress progress = new JdbcSourceOffsetProvider.SplitProgress();
        progress.setCurrentSplittingTable("source_table");
        progress.setNextSplitStart(new Object[]{2L});
        progress.setNextSplitId(2);
        return progress;
    }

    private static void assertProgressCleared(JdbcSourceOffsetProvider.SplitProgress progress) {
        Assert.assertNotNull(progress);
        Assert.assertNull(progress.getCurrentSplittingTable());
        Assert.assertNull(progress.getNextSplitStart());
        Assert.assertNull(progress.getNextSplitId());
    }

    private static JdbcSourceOffsetProvider provider(DataSourceType sourceType) {
        JdbcSourceOffsetProvider provider = new JdbcSourceOffsetProvider();
        provider.setSourceType(sourceType);
        return provider;
    }

    private static void assertInvalidAlterOffsets(JdbcSourceOffsetProvider provider, String... offsets) {
        for (String offset : offsets) {
            Assert.assertThrows(offset, AnalysisException.class,
                    () -> provider.validateAlterOffset(offset));
        }
    }

    private static class TestJdbcSourceOffsetProvider extends JdbcSourceOffsetProvider {
        private final int compareResult;

        TestJdbcSourceOffsetProvider(int compareResult) {
            this.compareResult = compareResult;
        }

        @Override
        protected int compareOffset(Map<String, String> offsetFirst, Map<String, String> offsetSecond) {
            return compareResult;
        }
    }

    private static class ReplayStreamingInsertJob extends StreamingInsertJob {
        ReplayStreamingInsertJob() {
            super();
        }
    }

    private static class TestJdbcTvfSourceOffsetProvider extends JdbcTvfSourceOffsetProvider {
        private final int compareResult;

        TestJdbcTvfSourceOffsetProvider(int compareResult) {
            this.compareResult = compareResult;
        }

        @Override
        protected int compareOffset(Map<String, String> offsetFirst, Map<String, String> offsetSecond) {
            return compareResult;
        }
    }

    private static class RefreshingEndOffsetProvider extends JdbcSourceOffsetProvider {
        @Override
        protected int compareOffset(Map<String, String> offsetFirst, Map<String, String> offsetSecond) {
            synchronized (splitsLock) {
                endBinlogOffset = Collections.singletonMap("lsn", "300");
                hasMoreData = false;
            }
            return -1;
        }
    }

    private static class AlteringCurrentOffsetProvider extends JdbcSourceOffsetProvider {
        @Override
        protected int compareOffset(Map<String, String> offsetFirst, Map<String, String> offsetSecond) {
            updateOffset(new JdbcOffset(
                    Collections.singletonList(new BinlogSplit(Collections.singletonMap("lsn", "100")))));
            return 0;
        }
    }
}
