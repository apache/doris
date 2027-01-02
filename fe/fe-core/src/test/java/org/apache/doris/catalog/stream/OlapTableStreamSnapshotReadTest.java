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

package org.apache.doris.catalog.stream;

import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Which partitions a snapshot read answers with the table as of the stream offset, rather than with the table
 * as it is now.
 *
 * <p>The read is built differently per key type -- a merge-on-write table splits its partitions into those
 * read directly and those rebuilt from the changelog into the image at the offset, a duplicate-key one reads all
 * of them bounded by the offset -- so the two are pinned separately. What the refresh that asks this may not
 * do is record such a partition as holding the table's current state.
 */
public class OlapTableStreamSnapshotReadTest {

    @Test
    public void testAMergeOnWritePartitionBehindItsOffsetIsReadAsAnOlderImage() {
        // The offset of the first partition has not reached its end, so a read of it answers with the image at
        // that offset; the second is read directly.
        Fixture fixture = fixture(KeysType.UNIQUE_KEYS, Map.of(1L, 200L, 2L, 200L),
                partition(1L, 200L, true), partition(2L, 200L, true));

        Assertions.assertTrue(fixture.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));

        // One whose offset has not reached the end is read as of that offset, which is the table as it was.
        Fixture behind = fixture(KeysType.UNIQUE_KEYS, Map.of(1L, 100L, 2L, 200L),
                partition(1L, 200L, true), partition(2L, 200L, true));
        Assertions.assertFalse(behind.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));
        Assertions.assertTrue(behind.wrapper.answersWithTheCurrentTable(Lists.newArrayList(2L)));
    }

    @Test
    public void testAPartitionTheReadDropsIsCurrentOnlyWhenItHoldsNoRows() {
        // A partition with no consumption baseline is not read at all: there is no offset to read it from.
        // Rows it holds by now are rows the answer does not have, so the answer is not the table as it is --
        // recording such a partition as caught up leaves it clean while the rows it should have joined in are
        // missing. One that holds nothing contributes nothing, and dropping it changes nothing.
        Fixture withRows = fixture(KeysType.UNIQUE_KEYS, Map.of(2L, 200L),
                partition(1L, 200L, true), partition(2L, 200L, true));
        Assertions.assertFalse(withRows.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));

        Fixture withoutRows = fixture(KeysType.UNIQUE_KEYS, Map.of(2L, 200L),
                partition(1L, 200L, false), partition(2L, 200L, true));
        Assertions.assertTrue(withoutRows.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));
    }

    @Test
    public void testADuplicateKeyPartitionBehindItsOffsetIsReadAsAnOlderImage() {
        Fixture fixture = fixture(KeysType.DUP_KEYS, Map.of(1L, 100L, 2L, 200L),
                partition(1L, 200L, true), partition(2L, 200L, true));

        Assertions.assertFalse(fixture.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));
        Assertions.assertTrue(fixture.wrapper.answersWithTheCurrentTable(Lists.newArrayList(2L)));

        // A partition with no consumption baseline is dropped by the read, and one that holds rows is the
        // same answer for either key type: not the table as it is.
        Fixture baselineLess = fixture(KeysType.DUP_KEYS, Map.of(2L, 200L),
                partition(1L, 200L, true), partition(2L, 200L, true));
        Assertions.assertFalse(baselineLess.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));

        // One that has been consumed up to its end is read as the table is.
        Fixture consumed = fixture(KeysType.DUP_KEYS, Map.of(1L, 200L, 2L, 200L),
                partition(1L, 200L, true), partition(2L, 200L, true));
        Assertions.assertTrue(consumed.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));
    }

    @Test
    public void testEmptyAndUnknownPartitionsKeepDistinctReadMembership() {
        Fixture fixture = fixture(KeysType.DUP_KEYS, Map.of(1L, 100L),
                partition(1L, 100L, false), partition(2L, 200L, true));
        // A local empty partition can have a baseline but no scan range. A nonempty newly
        // added partition can have a scan range and no baseline.
        Assertions.assertNull(fixture.wrapper.getOutputUpdate(1L));
        Assertions.assertNull(fixture.wrapper.getOutputUpdate(2L).first);
        Assertions.assertEquals(Set.of(2L), fixture.wrapper.getOutputUpdateMap().keySet());
        Assertions.assertTrue(fixture.wrapper.getCloudReadStates().isEmpty());
        Cloud.TableStreamPartitionReadStatePB empty = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L).setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(-1L).setEndTso(100L).setVisibleVersion(Partition.PARTITION_INIT_VERSION).build();
        Cloud.TableStreamPartitionReadStatePB unknown = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(2L).setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                .setEndTso(200L).setVisibleVersion(2L).build();
        Map<Long, Cloud.TableStreamPartitionReadStatePB> states = Map.of(1L, empty, 2L, unknown);
        fixture.wrapper.installCloudReadStates(states);
        Assertions.assertEquals(Set.of(1L, 2L), fixture.wrapper.getCloudReadStates().keySet());
        Assertions.assertEquals(Set.of(2L), fixture.wrapper.getOutputUpdateMap().keySet());
        Assertions.assertNull(fixture.wrapper.getOutputUpdate(1L));
        Assertions.assertNull(fixture.wrapper.getOutputUpdate(2L).first);
        Assertions.assertEquals(Map.of(1L, Partition.PARTITION_INIT_VERSION, 2L, 2L),
                fixture.wrapper.getCloudVisibleVersions(List.of(1L, 2L)));
        Assertions.assertEquals(List.of(2L), fixture.wrapper.filterIncrementalPartitionIds(fixture.wrapper.selectNonEmptyPartitionIds(
                        List.of(1L, 2L), Optional.of(StreamReadMode.INCREMENTAL))));
        fixture.wrapper.installCloudReadStates(states);
        Assertions.assertThrows(IllegalStateException.class, () -> fixture.wrapper.installCloudReadStates(Map.of()));
        Fixture noRead = fixture(KeysType.DUP_KEYS, Map.of(1L, 100L), partition(1L, 100L, true));
        noRead.wrapper.installCloudReadStates(Map.of());
        Assertions.assertTrue(noRead.wrapper.getOutputUpdateMap().isEmpty());
        Assertions.assertTrue(noRead.wrapper.getCloudReadStates().isEmpty());
    }

    @Test
    public void testAnswersWithTheCurrentTableUsesInstalledCloudReadStateOverStaleLocalPartition() {
        // Local partition 1 cache is stale at v=1 (hasData() == false), while MetaService already
        // reports visibleVersion=2 with no consumption baseline (UNKNOWN).
        Fixture unknownWithData = fixture(KeysType.UNIQUE_KEYS, Map.of(),
                partition(1L, 0L, false), partition(2L, 200L, true));
        Cloud.TableStreamPartitionReadStatePB p1UnknownV2 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                .setEndTso(2000L)
                .setVisibleVersion(2L)
                .build();
        Cloud.TableStreamPartitionReadStatePB p2CaughtUp = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(2L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(2000L)
                .setEndTso(2000L)
                .setVisibleVersion(2L)
                .build();
        unknownWithData.wrapper.installCloudReadStates(Map.of(1L, p1UnknownV2, 2L, p2CaughtUp));
        Assertions.assertFalse(unknownWithData.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));
        Assertions.assertTrue(unknownWithData.wrapper.answersWithTheCurrentTable(Lists.newArrayList(2L)));

        // Sentinel consumed offset (-1) when partition was empty at stream creation, now at v=2 in MetaService.
        Fixture sentinelWithData = fixture(KeysType.DUP_KEYS, Map.of(), partition(1L, 0L, false));
        Cloud.TableStreamPartitionReadStatePB p1SentinelV2 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(-1L)
                .setEndTso(2000L)
                .setVisibleVersion(2L)
                .build();
        sentinelWithData.wrapper.installCloudReadStates(Map.of(1L, p1SentinelV2));
        Assertions.assertFalse(sentinelWithData.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L)));

        // INITIAL_SNAPSHOT_PENDING with visibleVersion=2 in MetaService is not consumed yet.
        Fixture initialPendingWithData = fixture(KeysType.UNIQUE_KEYS, Map.of(), partition(1L, 0L, false));
        Cloud.TableStreamPartitionReadStatePB p1InitialPendingV2 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING)
                .setOffsetTso(1000L)
                .setEndTso(2000L)
                .setVisibleVersion(2L)
                .build();
        initialPendingWithData.wrapper.installCloudReadStates(Map.of(1L, p1InitialPendingV2));
        Assertions.assertFalse(initialPendingWithData.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L)));

        // Control: partition genuinely empty in MetaService (visibleVersion == PARTITION_INIT_VERSION,
        // MetaService sentinel endTso == -1L for both UNKNOWN and CONSUMED(-1)).
        Fixture emptyInMs = fixture(KeysType.UNIQUE_KEYS, Map.of(),
                partition(1L, 0L, false), partition(2L, 200L, true));
        Cloud.TableStreamPartitionReadStatePB p1EmptyV1 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                .setEndTso(-1L)
                .setVisibleVersion(Partition.PARTITION_INIT_VERSION)
                .build();
        emptyInMs.wrapper.installCloudReadStates(Map.of(1L, p1EmptyV1, 2L, p2CaughtUp));
        Assertions.assertTrue(emptyInMs.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L, 2L)));

        Fixture sentinelEmptyV1 = fixture(KeysType.DUP_KEYS, Map.of(), partition(1L, 0L, false));
        Cloud.TableStreamPartitionReadStatePB p1SentinelEmptyV1 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(-1L)
                .setEndTso(-1L)
                .setVisibleVersion(Partition.PARTITION_INIT_VERSION)
                .build();
        sentinelEmptyV1.wrapper.installCloudReadStates(Map.of(1L, p1SentinelEmptyV1));
        Assertions.assertTrue(sentinelEmptyV1.wrapper.answersWithTheCurrentTable(Lists.newArrayList(1L)));

        // Missing cloud read state reports partition id explicitly via requireCloudReadState.
        NullPointerException missingStateEx = Assertions.assertThrows(NullPointerException.class,
                () -> sentinelEmptyV1.wrapper.answersWithTheCurrentTable(Lists.newArrayList(99L)));
        Assertions.assertTrue(missingStateEx.getMessage().contains("partition 99"));
    }

    @Test
    public void testCloudConstructorSkipsLocalPartitionHasData() {
        Partition stalePartition = partition(1L, 0L, false);
        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);
            Fixture cloudFixture = fixture(KeysType.UNIQUE_KEYS, Map.of(), stalePartition);
            Mockito.verify(stalePartition, Mockito.never()).hasData();
            Assertions.assertTrue(cloudFixture.wrapper.getOutputUpdateMap().isEmpty());
        }
    }

    @Test
    public void testCloudFilterIncrementalPartitionIdsSkipsInitVersionWithoutPrune() {
        Fixture fixture = fixture(KeysType.UNIQUE_KEYS, Map.of(),
                partition(1L, 0L, false), partition(2L, 0L, false));
        Cloud.TableStreamPartitionReadStatePB emptyUnknownV1 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                .setEndTso(-1L)
                .setVisibleVersion(Partition.PARTITION_INIT_VERSION)
                .build();
        Cloud.TableStreamPartitionReadStatePB pendingUnknownV2 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(2L)
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                .setEndTso(2000L)
                .setVisibleVersion(2L)
                .build();
        fixture.wrapper.installCloudReadStates(Map.of(1L, emptyUnknownV1, 2L, pendingUnknownV2));
        // Even when called directly without PruneEmptyPartition / selectNonEmptyPartitionIds first,
        // v=1 UNKNOWN partitions must not be classified as incremental.
        Assertions.assertEquals(List.of(2L), fixture.wrapper.filterIncrementalPartitionIds(List.of(1L, 2L)));
    }

    private static Partition partition(long id, long tso, boolean hasData) {
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getId()).thenReturn(id);
        Mockito.when(partition.getTso()).thenReturn(tso);
        Mockito.when(partition.hasData()).thenReturn(hasData);
        return partition;
    }

    private static class Fixture {
        private final OlapTableStream stream;
        private final OlapTableStreamWrapper wrapper;

        private Fixture(OlapTableStream stream, OlapTableStreamWrapper wrapper) {
            this.stream = stream;
            this.wrapper = wrapper;
        }
    }

    private static Fixture fixture(KeysType keysType, Map<Long, Long> offsets, Partition... partitions) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getKeysType()).thenReturn(keysType);
        Mockito.when(table.getQualifiedDbName()).thenReturn("db1");
        Map<Long, Partition> byId = new HashMap<>();
        for (Partition partition : partitions) {
            byId.put(partition.getId(), partition);
        }
        Mockito.when(table.getPartition(Mockito.anyLong()))
                .thenAnswer(invocation -> byId.get(invocation.getArgument(0)));
        OlapTableStream stream = Mockito.spy(new OlapTableStream());
        Mockito.doReturn(table).when(stream).getBaseTableNullable();
        // The offsets have to be in place before the wrapper is built: it reads them into the map the read of
        // a snapshot is built from.
        Map<Long, PartitionStreamState> partitionStates = new HashMap<>();
        offsets.forEach((pid, offset) -> partitionStates.put(pid, PartitionStreamState.restored(
                offset, -1, null, -1L, -1L)));
        Deencapsulation.setField(stream, "partitionStates", partitionStates);
        return new Fixture(stream, new OlapTableStreamWrapper(stream, table,
                Lists.newArrayList(byId.keySet())));
    }
}
