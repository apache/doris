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

package org.apache.doris.catalog;

import org.apache.doris.binlog.BinlogTestUtils;
import org.apache.doris.catalog.OlapTableWrapper.PartitionScanState;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

public class OlapTableWrapperTest {

    private static OlapTable newTestTable(ChangelogConfig changelogConfig) {
        return newTestTable(changelogConfig, KeysType.PRIMARY_KEYS);
    }

    private static OlapTable newTestTable(ChangelogConfig changelogConfig, KeysType keysType) {
        long baseIndexId = 1L;
        Column key = new Column("k1", PrimitiveType.INT);
        key.setIsKey(true);
        Column value = new Column("v1", PrimitiveType.INT);
        value.setIsKey(false);
        List<Column> baseSchema = Lists.newArrayList(key, value);

        // Use non-null partition/distribution info so wrapper delegation can be asserted meaningfully.
        OlapTable table = new OlapTable(1L, "tbl", baseSchema, keysType,
                new SinglePartitionInfo(), new RandomDistributionInfo(32));
        table.setBaseIndexId(baseIndexId);
        MaterializedIndexMeta baseIndexMeta = new MaterializedIndexMeta(baseIndexId, baseSchema, 1, 1, (short) 1,
                TStorageType.COLUMN, keysType, null);
        table.addIndexIdToMetaForUnitTest(baseIndexId, baseIndexMeta);
        table.addIndexNameToIdForUnitTest("base", baseIndexId);

        if (changelogConfig.isEnable()) {
            table.setChangelogConfig(changelogConfig);
            long changelogIndexId = 2L;
            List<Column> changelogSchema = table.generateTableChangelogSchema();
            MaterializedIndexMeta changelogIndexMeta = new MaterializedIndexMeta(changelogIndexId, changelogSchema, 1, 1,
                    (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS, null, null, null, null);
            changelogIndexMeta.initSchemaColumnUniqueId();
            table.setChangelogIndexMeta(changelogIndexMeta, "changelog");
        }
        return table;
    }

    @Test
    public void testUniqueKeyMowWrapperPreservesMergeOnWrite() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false), KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);

        Assertions.assertTrue(new OlapTableWrapper(table).getEnableUniqueKeyMergeOnWrite());
    }

    @Test
    public void testUniqueKeyMorWrapperDoesNotEnableMergeOnWrite() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false), KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(false);

        Assertions.assertFalse(new OlapTableWrapper(table).getEnableUniqueKeyMergeOnWrite());
    }

    @Test
    public void testChangelogWrapperOfMowTableDoesNotEnableMergeOnWrite() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(true, false), KeysType.UNIQUE_KEYS);
        table.setEnableUniqueKeyMergeOnWrite(true);
        OlapChangelogTableWrapper wrapper = new OlapChangelogTableWrapper(table);

        Assertions.assertTrue(table.getEnableUniqueKeyMergeOnWrite());
        Assertions.assertEquals(KeysType.DUP_KEYS, wrapper.getKeysType());
        Assertions.assertFalse(wrapper.getEnableUniqueKeyMergeOnWrite());
    }

    @Test
    public void testOlapTableWrapper() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false));
        OlapTableWrapper wrapper = new OlapTableWrapper(table);

        Assertions.assertEquals(table, wrapper.getOriginTable());

        // base index id & schema delegation
        Assertions.assertEquals(table.getBaseIndexId(), wrapper.getBaseIndexId());
        Assertions.assertEquals(table.getIndexNameById(table.getBaseIndexId()), wrapper.getIndexNameById(table.getBaseIndexId()));
        Assertions.assertEquals(table.getIndexMetaByIndexId(table.getBaseIndexId()),
                wrapper.getIndexMetaByIndexId(table.getBaseIndexId()));
        Assertions.assertEquals(table.getSchemaByIndexId(table.getBaseIndexId()), wrapper.getSchemaByIndexId(table.getBaseIndexId()));
        Assertions.assertEquals(table.getIndexSchemaVersion(table.getBaseIndexId()),
                wrapper.getIndexSchemaVersion(table.getBaseIndexId()));

        // lock delegation should not throw
        wrapper.readLock();
        try {
            Assertions.assertNotNull(table.getPartitionInfo());
            Assertions.assertEquals(table.getPartitionInfo(), wrapper.getPartitionInfo());
        } finally {
            wrapper.readUnlock();
        }

        // tryReadLock delegation should not throw
        boolean locked = wrapper.tryReadLock(1, TimeUnit.SECONDS);
        if (locked) {
            wrapper.readUnlock();
        }
    }

    @Test
    public void testChangelogTableWrapper() {
        ChangelogConfig changelogConfig = BinlogTestUtils.newTestChangelogConfig(true, true);
        changelogConfig.setTtlSeconds(10);
        OlapTable table = newTestTable(changelogConfig);
        Assertions.assertTrue(table.hasChangelog());
        MaterializedIndexMeta changelogIndexMeta = table.getChangelogIndexMeta();
        Assertions.assertNotNull(changelogIndexMeta);

        OlapChangelogTableWrapper wrapper = new OlapChangelogTableWrapper(table);

        // test getOriginTable
        Assertions.assertEquals(table, wrapper.getOriginTable());

        // test wrapped baseIndexId
        Assertions.assertEquals(changelogIndexMeta.getIndexId(), wrapper.getBaseIndexId());

        // test index name & id delegations
        Assertions.assertEquals(table.getIndexNameById(table.getBaseIndexId()), wrapper.getIndexNameById(table.getBaseIndexId()));
        Assertions.assertEquals(table.getIndexMetaByIndexId(table.getBaseIndexId()), wrapper.getIndexMetaByIndexId(table.getBaseIndexId()));

        // changelog index meta should also be reachable through delegation
        Assertions.assertEquals(table.getIndexMetaByIndexId(changelogIndexMeta.getIndexId()),
                wrapper.getIndexMetaByIndexId(changelogIndexMeta.getIndexId()));

        // test schema delegation
        Assertions.assertEquals(table.getSchemaByIndexId(table.getBaseIndexId()), wrapper.getSchemaByIndexId(table.getBaseIndexId()));
        Assertions.assertEquals(table.getIndexSchemaVersion(table.getBaseIndexId()), wrapper.getIndexSchemaVersion(table.getBaseIndexId()));
    }

    @Test
    public void testCloudChangelogWrapperRefreshesCachedEmptyPartitions() {
        long stalePartitionId = 100L;
        long cachedNonEmptyPartitionId = 101L;
        List<Long> partitionIds = ImmutableList.of(stalePartitionId, cachedNonEmptyPartitionId);

        CloudPartition stalePartition = Mockito.mock(CloudPartition.class);
        Mockito.when(stalePartition.getId()).thenReturn(stalePartitionId);
        // Simulate another query refreshing the shared cache after the first cached-state check.
        Mockito.when(stalePartition.hasDataCached()).thenReturn(false, true);
        CloudPartition cachedNonEmptyPartition = Mockito.mock(CloudPartition.class);
        Mockito.when(cachedNonEmptyPartition.getId()).thenReturn(cachedNonEmptyPartitionId);
        Mockito.when(cachedNonEmptyPartition.hasDataCached()).thenReturn(true);

        OlapTable table = Mockito.spy(newTestTable(BinlogTestUtils.newTestChangelogConfig(true, true)));
        Mockito.doReturn(stalePartition).when(table).getPartition(stalePartitionId);
        Mockito.doReturn(cachedNonEmptyPartition).when(table).getPartition(cachedNonEmptyPartitionId);
        OlapChangelogTableWrapper wrapper = new OlapChangelogTableWrapper(table);

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> mockedPartition = Mockito.mockStatic(
                        CloudPartition.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);
            mockedPartition.when(() -> CloudPartition.getSnapshotVisibleVersionFromMs(
                    ImmutableList.of(stalePartition), false)).thenReturn(ImmutableList.of(2L));
            mockedPartition.clearInvocations();

            Assertions.assertEquals(ImmutableList.of(cachedNonEmptyPartitionId, stalePartitionId),
                    wrapper.selectNonEmptyPartitionIds(partitionIds, Optional.empty()));
            mockedPartition.verify(() -> CloudPartition.getSnapshotVisibleVersionFromMs(
                    ImmutableList.of(stalePartition), false));
            Mockito.verify(stalePartition).hasDataCached();
            Mockito.verify(cachedNonEmptyPartition).hasDataCached();
        }
    }

    @Test
    public void testCloudWrappersWithFixedVisibleVersionsUsePinnedVersionsOverStaleLocalCache() {
        long emptyPartitionId = 100L;
        long staleNonEmptyPartitionId = 101L;
        List<Long> partitionIds = ImmutableList.of(emptyPartitionId, staleNonEmptyPartitionId);

        OlapTable table = Mockito.spy(newTestTable(BinlogTestUtils.newTestChangelogConfig(true, true)));
        // Simulate stale local CloudPartition cache where originTable considers both partitions empty.
        Mockito.doReturn(ImmutableList.of()).when(table)
                .selectNonEmptyPartitionIds(Mockito.any(), Mockito.any());
        Map<Long, PartitionScanState> pinnedStates = Map.of(
                emptyPartitionId, new PartitionScanState(null, Partition.PARTITION_INIT_VERSION, null),
                staleNonEmptyPartitionId, new PartitionScanState(null, 2L, null));
        OlapTableWrapper baseWrapper = new OlapTableWrapper(table, pinnedStates);
        OlapChangelogTableWrapper changelogWrapper = new OlapChangelogTableWrapper(table, pinnedStates);

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> mockedPartition = Mockito.mockStatic(CloudPartition.class)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);

            Assertions.assertEquals(ImmutableList.of(staleNonEmptyPartitionId),
                    baseWrapper.selectNonEmptyPartitionIds(partitionIds, Optional.empty()));
            Assertions.assertEquals(ImmutableList.of(staleNonEmptyPartitionId),
                    changelogWrapper.selectNonEmptyPartitionIds(partitionIds, Optional.empty()));
            Mockito.verify(table, Mockito.never()).selectNonEmptyPartitionIds(Mockito.any(), Mockito.any());
            mockedPartition.verifyNoInteractions();
        }
    }

    @Test
    public void testRowCountIsDelegatedToTheWrappedTable() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false));
        long partitionId = 200L;
        long rowCount = 42L;
        MaterializedIndex baseIndex = new MaterializedIndex(table.getBaseIndexId(), null);
        baseIndex.setRowCount(rowCount);
        baseIndex.setRowCountReported(true);
        table.addPartition(new Partition(partitionId, "p1", baseIndex, new RandomDistributionInfo(32)));

        OlapTableWrapper wrapper = new OlapTableWrapper(table);

        // The wrapper owns no partitions, so the inherited implementations would answer 0 and the
        // statistics calculator would raise that to one row.
        Assertions.assertEquals(rowCount, wrapper.getRowCount());
        Assertions.assertEquals(rowCount, wrapper.getRowCountForIndex(table.getBaseIndexId(), true));
        Assertions.assertEquals(rowCount,
                wrapper.getRowCountForPartitionIndex(partitionId, table.getBaseIndexId(), true));
        Assertions.assertEquals(table.getPartitionNum(), wrapper.getPartitionNum());
    }

    @Test
    public void testPartitionItemLookupIsDelegatedToTheWrappedTable() throws Exception {
        OlapTable table = Mockito.spy(newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false)));
        PartitionItem item = Mockito.mock(PartitionItem.class);
        Mockito.doReturn(item).when(table).getPartitionItemOrAnalysisException("p1");

        OlapTableWrapper wrapper = new OlapTableWrapper(table);

        // The inherited implementation reads the wrapper's own partition name map, which is empty,
        // and answers "partition not found" for every name.
        Assertions.assertSame(item, wrapper.getPartitionItemOrAnalysisException("p1"));
    }

    @Test
    public void testChangelogWrapperWithoutAnEstimateFallsBackToTheChangelogRows() {
        ChangelogConfig changelogConfig = BinlogTestUtils.newTestChangelogConfig(true, true);
        changelogConfig.setTtlSeconds(10);
        OlapTable table = newTestTable(changelogConfig);
        long partitionId = 300L;
        MaterializedIndex baseIndex = new MaterializedIndex(table.getBaseIndexId(), null);
        baseIndex.setRowCount(42L);
        baseIndex.setRowCountReported(true);
        MaterializedIndex changelogIndex = new MaterializedIndex(table.getChangelogIndexMeta().getIndexId(), null);
        changelogIndex.setRowCount(7L);
        changelogIndex.setRowCountReported(true);
        Partition partition = new Partition(partitionId, "p1", baseIndex, new RandomDistributionInfo(32));
        partition.createRollupIndex(changelogIndex);
        table.addPartition(partition);

        OlapChangelogTableWrapper wrapper = new OlapChangelogTableWrapper(table);

        // A stream read hands the changer rows of its range to the wrapper. Without one -- a
        // changelog read which is not a stream read, or a stream partition without a record -- the
        // row count of the changelog index answers: the whole changelog over-estimates a delta, but
        // a value of the right order of magnitude keeps the read from looking like an empty one.
        Assertions.assertEquals(7L, wrapper.getRowCount());
        Assertions.assertEquals(7L, wrapper.getRowCountForIndex(wrapper.getBaseIndexId(), true));
        Assertions.assertEquals(7L, wrapper.getRowCountForPartitionIndex(partitionId, wrapper.getBaseIndexId(), true));
    }

    @Test
    public void testScanEstimateOverridesOnlyTheMatchingPartitionAndIndex() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false));
        long partitionId = 200L;
        long otherPartitionId = 201L;
        MaterializedIndex baseIndex = new MaterializedIndex(table.getBaseIndexId(), null);
        baseIndex.setRowCount(42L);
        baseIndex.setRowCountReported(true);
        table.addPartition(new Partition(partitionId, "p1", baseIndex, new RandomDistributionInfo(32)));
        MaterializedIndex otherIndex = new MaterializedIndex(table.getBaseIndexId(), null);
        otherIndex.setRowCount(42L);
        otherIndex.setRowCountReported(true);
        table.addPartition(new Partition(otherPartitionId, "p2", otherIndex, new RandomDistributionInfo(32)));

        OlapTableWrapper wrapper = new OlapTableWrapper(table,
                Map.of(partitionId, new PartitionScanState(null, null, 3L)));

        Assertions.assertEquals(84L, wrapper.getRowCount());
        Assertions.assertEquals(84L, wrapper.getRowCountForIndex(table.getBaseIndexId(), true));
        Assertions.assertTrue(wrapper.hasRowCountEstimates(table.getBaseIndexId()));
        Assertions.assertEquals(3L, wrapper.getRowCountForPartitionIndex(partitionId, table.getBaseIndexId(), true));
        // A partition the caller did not estimate answers with the rows of the wrapped table.
        Assertions.assertEquals(42L,
                wrapper.getRowCountForPartitionIndex(otherPartitionId, table.getBaseIndexId(), true));
        // An estimate for the base index must not be applied to another selected index.
        MaterializedIndex rollup = new MaterializedIndex(99L, null);
        rollup.setRowCount(5L);
        rollup.setRowCountReported(true);
        table.getPartition(partitionId).createRollupIndex(rollup);
        Assertions.assertFalse(wrapper.hasRowCountEstimates(99L));
        Assertions.assertEquals(5L, wrapper.getRowCountForPartitionIndex(partitionId, 99L, true));
    }

    @Test
    public void testIndependentPartitionFieldsAndEstimateFreeIdentity() {
        OlapTable table = newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false));
        for (long id = 1; id <= 3; id++) {
            MaterializedIndex index = new MaterializedIndex(table.getBaseIndexId(), null);
            index.setRowCount(42L);
            index.setRowCountReported(true);
            table.addPartition(new Partition(id, "p" + id, index, new RandomDistributionInfo(1)));
        }
        Pair<Long, Long> offsets = Pair.of(100L, 200L);
        Map<Long, PartitionScanState> states = Map.of(
                1L, new PartitionScanState(offsets, null, null),
                2L, new PartitionScanState(null, 3L, null),
                3L, new PartitionScanState(null, null, 7L));
        OlapTableWrapper wrapper = new OlapTableWrapper(table, states);
        Assertions.assertEquals(offsets, wrapper.getPartitionOffset(1L));
        Assertions.assertNull(wrapper.getPartitionOffset(2L));
        Assertions.assertNull(wrapper.getPartitionOffset(3L));
        Assertions.assertTrue(wrapper.hasFixedVisibleVersions());
        Assertions.assertEquals(Map.of(2L, 3L), wrapper.getPartitionVisibleVersionMap());
        Assertions.assertEquals(42L, wrapper.getRowCountForPartitionIndex(1L, table.getBaseIndexId(), true));
        Assertions.assertEquals(42L, wrapper.getRowCountForPartitionIndex(2L, table.getBaseIndexId(), true));
        Assertions.assertEquals(7L, wrapper.getRowCountForPartitionIndex(3L, table.getBaseIndexId(), true));
        OlapTableWrapper otherEstimates = new OlapTableWrapper(table, Map.of(
                1L, states.get(1L),
                2L, new PartitionScanState(null, 3L, 9L),
                3L, new PartitionScanState(null, null, 10L)));
        Assertions.assertEquals(wrapper, otherEstimates);
        Assertions.assertEquals(wrapper.hashCode(), otherEstimates.hashCode());
        OlapTableWrapper estimateOnly = new OlapTableWrapper(table,
                Map.of(3L, new PartitionScanState(null, null, -1L)));
        Assertions.assertEquals(new OlapTableWrapper(table), estimateOnly);
        Assertions.assertEquals(new OlapTableWrapper(table).hashCode(), estimateOnly.hashCode());
        Assertions.assertFalse(estimateOnly.hasFixedVisibleVersions());
        Assertions.assertTrue(estimateOnly.hasRowCountEstimates(table.getBaseIndexId()));
        Assertions.assertEquals(-1L, estimateOnly.getRowCountForPartitionIndex(3L, table.getBaseIndexId(), true));
        Assertions.assertNotEquals(wrapper, new OlapTableWrapper(table, Map.of(
                1L, states.get(1L), 2L, new PartitionScanState(null, 4L, null), 3L, states.get(3L))));
        Assertions.assertNotEquals(wrapper, new OlapTableWrapper(table, Map.of(
                1L, new PartitionScanState(Pair.of(100L, 201L), null, null),
                2L, states.get(2L), 3L, states.get(3L))));
    }

    @Test
    public void testSelectNonEmptyPartitionIdsHandlesMixedPinnedAndUnpinnedPartitions() {
        long pinnedEmpty = 100L;
        long pinnedNonEmpty = 101L;
        long unpinnedNonEmpty = 102L;
        long unpinnedEmpty = 103L;
        List<Long> partitionIds = ImmutableList.of(pinnedEmpty, pinnedNonEmpty, unpinnedNonEmpty, unpinnedEmpty);

        OlapTable table = Mockito.spy(newTestTable(BinlogTestUtils.newTestChangelogConfig(false, false)));
        Mockito.doReturn(ImmutableList.of(unpinnedNonEmpty)).when(table)
                .selectNonEmptyPartitionIds(ImmutableList.of(unpinnedNonEmpty, unpinnedEmpty), Optional.empty());

        OlapTableWrapper wrapper = new OlapTableWrapper(table, Map.of(
                pinnedEmpty, new PartitionScanState(null, Partition.PARTITION_INIT_VERSION, null),
                pinnedNonEmpty, new PartitionScanState(null, 3L, null)));

        Assertions.assertEquals(ImmutableList.of(pinnedNonEmpty, unpinnedNonEmpty),
                wrapper.selectNonEmptyPartitionIds(partitionIds, Optional.empty()));
        Mockito.verify(table).selectNonEmptyPartitionIds(
                ImmutableList.of(unpinnedNonEmpty, unpinnedEmpty), Optional.empty());
    }

}
