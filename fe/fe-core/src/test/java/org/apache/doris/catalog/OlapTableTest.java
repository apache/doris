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

import org.apache.doris.analysis.IndexDef;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.backup.Status;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.cloud.common.util.CloudPropertyAnalyzer;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.FastByteArrayOutputStream;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.UnitTestUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.resource.Tag;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TFetchOption;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import mockit.Mock;
import mockit.MockUp;
import org.junit.Assert;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class OlapTableTest {

    @Test
    public void testMatchIndexPrefersTokenizedIndex() {
        Index raw = invertedIndex(1, ImmutableMap.of("parser", "none"));
        Index english = invertedIndex(2, ImmutableMap.of("parser", "english"));
        Index custom = invertedIndex(3, ImmutableMap.of("analyzer", "my_analyzer"));
        Index normalized = invertedIndex(4, ImmutableMap.of("normalizer", "lowercase"));
        Index plain = invertedIndex(5, ImmutableMap.of());
        Column column = new Column("s", Type.STRING);
        for (Index tokenized : ImmutableList.of(english, custom, normalized)) {
            for (List<Index> indexes : ImmutableList.of(
                    ImmutableList.of(raw, tokenized), ImmutableList.of(tokenized, raw))) {
                OlapTable table = new OlapTable();
                table.setIndexes(indexes);
                Assertions.assertSame(tokenized, table.getMatchIndex(column, ImmutableList.of(), null));
                // Other callers keep the first index with a parser or an analyzer.
                Assertions.assertSame(indexes.get(0), table.getInvertedIndex(column, ImmutableList.of()));
            }
        }

        OlapTable table = new OlapTable();
        table.setIndexes(ImmutableList.of(raw, english));
        Assertions.assertSame(raw, table.getMatchIndex(column, ImmutableList.of(), "none"));
        table.setIndexes(ImmutableList.of(plain, raw));
        Assertions.assertSame(raw, table.getMatchIndex(column, ImmutableList.of(), null));
        table.setIndexes(ImmutableList.of(raw));
        Assertions.assertSame(raw, table.getMatchIndex(column, ImmutableList.of(), null));

        // The backend takes the lowest ID, but an index that is already tokenized stays the choice.
        table.setIndexes(ImmutableList.of(raw, custom, english));
        Assertions.assertSame(english, table.getMatchIndex(column, ImmutableList.of(), null));
        table.setIndexes(ImmutableList.of(custom, raw, english));
        Assertions.assertSame(custom, table.getMatchIndex(column, ImmutableList.of(), null));

        // One column can be written in different case.
        Index upper = new Index(6, "idx_6", ImmutableList.of("S"), IndexDef.IndexType.INVERTED,
                english.getProperties(), "");
        table.setIndexes(ImmutableList.of(raw, upper));
        Assertions.assertSame(upper, table.getMatchIndex(column, ImmutableList.of(), null));
    }

    @Test
    public void testMatchIndexOfVariantKeepsTheFirstIndex() {
        Index raw = invertedIndex(1, ImmutableMap.of("parser", "none"));
        Index english = invertedIndex(2, ImmutableMap.of("parser", "english"));
        Column column = new Column("s", Type.VARIANT);
        OlapTable table = new OlapTable();
        table.setIndexes(ImmutableList.of(raw, english));
        Assertions.assertSame(raw, table.getMatchIndex(column, ImmutableList.of(), null));
        Assertions.assertSame(raw, table.getMatchIndex(column, ImmutableList.of("a"), null));
    }

    private static Index invertedIndex(long id, Map<String, String> properties) {
        return new Index(id, "idx_" + id, ImmutableList.of("s"), IndexDef.IndexType.INVERTED, properties, "");
    }

    @Test
    public void testGetTableStatusStatsUsesSinglePassSemantics() {
        OlapTable olapTable = new OlapTable();
        MaterializedIndex index = new MaterializedIndex(10, MaterializedIndex.IndexState.NORMAL);
        index.setRowCount(20);

        List<Replica> replicas = Lists.newArrayList(
                mockReplica(Replica.ReplicaState.NORMAL, 10, 100, 1, 20, 2),
                mockReplica(Replica.ReplicaState.DECOMMISSION, 30, 300, 3, 40, 4),
                mockReplica(Replica.ReplicaState.NORMAL, 50, 500, 5, 60, 6));
        Tablet tablet = Mockito.mock(Tablet.class);
        Mockito.when(tablet.getReplicas()).thenReturn(replicas);
        index.appendTablets(Lists.newArrayList(tablet));

        Partition partition = new Partition(11, "p1", index, null);
        olapTable.addPartition(partition);

        TableIf.TableStatusStats stats = olapTable.getTableStatusStats();
        Assert.assertEquals(20L, stats.getRows());
        Assert.assertEquals(909L, stats.getDataLength());
        Assert.assertEquals(3L, stats.getAvgRowLength());
        Assert.assertEquals(132L, stats.getIndexLength());
    }

    @Test
    public void testPartitionNameMapToleratesConcurrentAdd() {
        OlapTable olapTable = new OlapTable();
        for (int i = 0; i < 3; i++) {
            long partitionId = 10 + i;
            MaterializedIndex index = new MaterializedIndex(partitionId, MaterializedIndex.IndexState.NORMAL);
            olapTable.addPartition(new Partition(partitionId, "p" + i, index, new RandomDistributionInfo(1)));
        }

        // getPartitionNames() copies nameToPartition's keys without holding any lock, while a writer
        // holding the table write lock may add a partition at the same time, so the iteration must be
        // weakly consistent instead of fail fast.
        Iterator<String> iterator = olapTable.getNameToPartition().keySet().iterator();
        Assert.assertTrue(iterator.hasNext());
        iterator.next();
        MaterializedIndex newIndex = new MaterializedIndex(20, MaterializedIndex.IndexState.NORMAL);
        olapTable.addPartition(new Partition(20, "p10", newIndex, new RandomDistributionInfo(1)));
        while (iterator.hasNext()) {
            iterator.next();
        }
        Assert.assertEquals(4, olapTable.getPartitionNames().size());
    }

    private Replica mockReplica(Replica.ReplicaState state, long dataSize, long localSegmentSize,
            long remoteSegmentSize, long localIndexSize, long remoteIndexSize) {
        Replica replica = Mockito.mock(Replica.class);
        Mockito.when(replica.getState()).thenReturn(state);
        Mockito.when(replica.getDataSize()).thenReturn(dataSize);
        Mockito.when(replica.getLocalSegmentSize()).thenReturn(localSegmentSize);
        Mockito.when(replica.getRemoteSegmentSize()).thenReturn(remoteSegmentSize);
        Mockito.when(replica.getLocalInvertedIndexSize()).thenReturn(localIndexSize);
        Mockito.when(replica.getRemoteInvertedIndexSize()).thenReturn(remoteIndexSize);
        return replica;
    }

    @Test
    public void test() throws IOException {

        new MockUp<Env>() {
            @Mock
            int getCurrentEnvJournalVersion() {
                return FeConstants.meta_version;
            }
        };

        Database db = UnitTestUtil.createDb(1, 2, 3, 4, 5, 6, 7);
        List<Table> tables = db.getTables();

        for (Table table : tables) {
            if (table.getType() != TableType.OLAP) {
                continue;
            }
            OlapTable tbl = (OlapTable) table;
            tbl.setIndexes(Lists.newArrayList(new Index(0, "index", Lists.newArrayList("col"),
                    IndexDef.IndexType.BITMAP, null, "xxxxxx")));
            System.out.println("orig table id: " + tbl.getId());

            FastByteArrayOutputStream byteArrayOutputStream = new FastByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(byteArrayOutputStream);
            tbl.write(out);

            out.flush();
            out.close();

            DataInputStream in = new DataInputStream(byteArrayOutputStream.getInputStream());
            Table copiedTbl = OlapTable.read(in);
            System.out.println("copied table id: " + copiedTbl.getId());
            in.close();
        }

    }

    @Test
    public void testResetPropertiesForRestore() {
        // restore with other key
        String otherKey = "other_key";
        String otherValue = "other_value";

        Map<String, String> properties = Maps.newHashMap();
        properties.put(otherKey, otherValue);
        TableProperty tableProperty = new TableProperty(properties);

        OlapTable olapTable = new OlapTable();
        olapTable.setTableProperty(tableProperty);
        olapTable.setColocateGroup("test_group");
        Assert.assertTrue(olapTable.isColocateTable());
        Assert.assertTrue(olapTable.getDefaultReplicaAllocation() == ReplicaAllocation.DEFAULT_ALLOCATION);

        ReplicaAllocation replicaAlloc = new ReplicaAllocation((short) 4);
        olapTable.resetPropertiesForRestore(false, false, replicaAlloc, false);
        Assert.assertEquals(tableProperty.getProperties(), olapTable.getTableProperty().getProperties());
        Assert.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assert.assertTrue(olapTable.isColocateTable());
        Assert.assertEquals((short) 4, olapTable.getDefaultReplicaAllocation().getTotalReplicaNum());

        // restore with dynamic partition keys
        properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.ENABLE, "true");
        properties.put(DynamicPartitionProperty.TIME_UNIT, "HOUR");
        properties.put(DynamicPartitionProperty.TIME_ZONE, "Asia/Shanghai");
        properties.put(DynamicPartitionProperty.START, "-2147483648");
        properties.put(DynamicPartitionProperty.END, "3");
        properties.put(DynamicPartitionProperty.PREFIX, "dynamic");
        properties.put(DynamicPartitionProperty.BUCKETS, "10");
        properties.put(DynamicPartitionProperty.REPLICATION_NUM, "3");
        properties.put(DynamicPartitionProperty.CREATE_HISTORY_PARTITION, "false");

        tableProperty = new TableProperty(properties);
        olapTable.setTableProperty(tableProperty);
        olapTable.resetPropertiesForRestore(false, false, ReplicaAllocation.DEFAULT_ALLOCATION, false);

        Map<String, String> expectedProperties = Maps.newHashMap(properties);
        expectedProperties.put(DynamicPartitionProperty.ENABLE, "false");
        Assert.assertEquals(expectedProperties, olapTable.getTableProperty().getProperties());
        Assert.assertTrue(olapTable.getTableProperty().getDynamicPartitionProperty().isExist());
        Assert.assertFalse(olapTable.getTableProperty().getDynamicPartitionProperty().getEnable());
        Assert.assertEquals((short) 3, olapTable.getDefaultReplicaAllocation().getTotalReplicaNum());
    }

    @Test
    public void testResetPropertiesForRestoreInCloudMode() {
        // simulate a restoring table with properties that are unsupported in cloud mode
        Map<String, String> properties = Maps.newHashMap();
        properties.put(DynamicPartitionProperty.ENABLE, "true");
        properties.put(DynamicPartitionProperty.TIME_UNIT, "DAY");
        properties.put(DynamicPartitionProperty.TIME_ZONE, "Asia/Shanghai");
        properties.put(DynamicPartitionProperty.START, "-3");
        properties.put(DynamicPartitionProperty.END, "3");
        properties.put(DynamicPartitionProperty.PREFIX, "p");
        properties.put(DynamicPartitionProperty.BUCKETS, "10");
        properties.put(DynamicPartitionProperty.REPLICATION_NUM, "3");
        properties.put(DynamicPartitionProperty.REPLICATION_ALLOCATION, "tag.location.default:3");
        properties.put(DynamicPartitionProperty.STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_INMEMORY, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM, "SSD");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY, "s3_policy");
        properties.put(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME, "2025-01-01 00:00:00");
        properties.put(PropertyAnalyzer.PROPERTIES_MIN_LOAD_REPLICA_NUM, "2");
        properties.put(PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, "3");
        properties.put(PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION, "tag.location.default:3");
        properties.put("default." + PropertyAnalyzer.PROPERTIES_REPLICATION_NUM, "3");
        properties.put("default." + PropertyAnalyzer.PROPERTIES_REPLICATION_ALLOCATION, "tag.location.default:3");

        TableProperty tableProperty = new TableProperty(properties);
        OlapTable olapTable = new OlapTable();
        olapTable.setTableProperty(tableProperty);

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS);
                    MockedStatic<PropertyAnalyzer> mockedPA =
                            Mockito.mockStatic(PropertyAnalyzer.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);
            mockedConfig.when(Config::isNotCloudMode).thenReturn(false);
            mockedPA.when(PropertyAnalyzer::getInstance).thenReturn(new CloudPropertyAnalyzer());

            ReplicaAllocation cloudReplicaAlloc = new ReplicaAllocation((short) 1);
            // reserveDynamicPartitionEnable=true, reserveReplica=false (forced in cloud mode)
            olapTable.resetPropertiesForRestore(true, false, cloudReplicaAlloc, false);

            Map<String, String> resultProps = olapTable.getTableProperty().getProperties();
            Assert.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_INMEMORY));
            Assert.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM));
            Assert.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY));
            Assert.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME));
            Assert.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_MIN_LOAD_REPLICA_NUM));
            Assert.assertEquals((short) 1, olapTable.getDefaultReplicaAllocation().getTotalReplicaNum());
            Assert.assertFalse(olapTable.getTableProperty().isInMemory());
            Assert.assertNull(olapTable.getTableProperty().getStorageMedium());
            Assert.assertEquals("", olapTable.getTableProperty().getStoragePolicy());
            Assert.assertTrue(olapTable.getTableProperty().getDynamicPartitionProperty().getEnable());
            Assert.assertTrue(resultProps.containsKey(DynamicPartitionProperty.REPLICATION_NUM));
            Assert.assertTrue(resultProps.containsKey(DynamicPartitionProperty.REPLICATION_ALLOCATION));
            Assert.assertFalse(resultProps.containsKey(DynamicPartitionProperty.STORAGE_MEDIUM));
        }
    }

    @Test
    public void testResetPartitionIdForRestore() {
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        long origPartId = 1000L;
        DataProperty origDataProperty = new DataProperty(TStorageMedium.SSD, 1735689600000L, "s3_policy");
        ReplicaAllocation origReplicaAlloc = new ReplicaAllocation((short) 3);
        partitionInfo.addPartition(origPartId, origDataProperty, origReplicaAlloc, true, true);

        Map<Long, Long> partitionIdMap = Maps.newHashMap();
        long newPartId = 2000L;
        partitionIdMap.put(newPartId, origPartId);

        ReplicaAllocation restoreReplicaAlloc = new ReplicaAllocation((short) 2);

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(false);
            mockedConfig.when(Config::isNotCloudMode).thenReturn(true);

            partitionInfo.resetPartitionIdForRestore(partitionIdMap, restoreReplicaAlloc, false);
            Assert.assertEquals((short) 2,
                    partitionInfo.getReplicaAllocation(newPartId).getTotalReplicaNum());
            DataProperty newDataProperty = partitionInfo.getDataProperty(newPartId);
            Assert.assertEquals(TStorageMedium.SSD, newDataProperty.getStorageMedium());
            Assert.assertEquals(1735689600000L, newDataProperty.getCooldownTimeMs());
            Assert.assertEquals("s3_policy", newDataProperty.getStoragePolicy());
            Assert.assertTrue(partitionInfo.getIsInMemory(newPartId));
        }
    }

    @Test
    public void testResetPartitionIdForRestoreInCloudMode() {
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        long origPartId = 1000L;
        DataProperty origDataProperty = new DataProperty(TStorageMedium.SSD, 1735689600000L, "s3_policy");
        ReplicaAllocation origReplicaAlloc = new ReplicaAllocation((short) 3);
        partitionInfo.addPartition(origPartId, origDataProperty, origReplicaAlloc, true, true);

        Map<Long, Long> partitionIdMap = Maps.newHashMap();
        long newPartId = 2000L;
        partitionIdMap.put(newPartId, origPartId);

        ReplicaAllocation cloudReplicaAlloc = new ReplicaAllocation((short) 1);

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS);
                    MockedStatic<PropertyAnalyzer> mockedPA =
                            Mockito.mockStatic(PropertyAnalyzer.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(true);
            mockedConfig.when(Config::isNotCloudMode).thenReturn(false);
            mockedPA.when(PropertyAnalyzer::getInstance).thenReturn(new CloudPropertyAnalyzer());

            partitionInfo.resetPartitionIdForRestore(partitionIdMap, cloudReplicaAlloc, false);
            Assert.assertEquals((short) 1,
                    partitionInfo.getReplicaAllocation(newPartId).getTotalReplicaNum());
            DataProperty newDataProperty = partitionInfo.getDataProperty(newPartId);
            Assert.assertEquals(DataProperty.DEFAULT_STORAGE_MEDIUM, newDataProperty.getStorageMedium());
            Assert.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, newDataProperty.getCooldownTimeMs());
            Assert.assertEquals("", newDataProperty.getStoragePolicy());
            Assert.assertTrue(newDataProperty.isMutable());
            Assert.assertFalse(partitionInfo.getIsInMemory(newPartId));
        }
    }

    @Test
    public void testBuildVariantEnableFlattenNestedWithLegacyPropertyKey() throws IOException {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.LEGACY_PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED, "true");

        TableProperty tableProperty = new TableProperty(properties);
        tableProperty.gsonPostProcess();

        Assert.assertTrue(tableProperty.variantEnableFlattenNested());
        Assert.assertEquals("true",
                tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED));
        Assert.assertFalse(
                tableProperty.getProperties().containsKey(PropertyAnalyzer.LEGACY_PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED));
    }

    @Test
    public void testGetPartitionRowCount() {
        OlapTable olapTable = new OlapTable();
        // Partition is null.
        long row = olapTable.getRowCountForPartitionIndex(0, 0, true);
        Assert.assertEquals(-1, row);

        // Index is null.
        MaterializedIndex index = new MaterializedIndex(10, MaterializedIndex.IndexState.NORMAL);
        Partition partition = new Partition(11, "p1", index, null);
        olapTable.addPartition(partition);
        row = olapTable.getRowCountForPartitionIndex(11, 0, true);
        Assert.assertEquals(-1, row);

        // Strict is true and index is not reported.
        index.setRowCountReported(false);
        index.setRowCount(100);
        row = olapTable.getRowCountForPartitionIndex(11, 10, true);
        Assert.assertEquals(-1, row);

        // Strict is true and index is reported.
        index.setRowCountReported(true);
        index.setRowCount(101);
        row = olapTable.getRowCountForPartitionIndex(11, 10, true);
        Assert.assertEquals(101, row);

        // Strict is false and index is not reported.
        index.setRowCountReported(false);
        index.setRowCount(102);
        row = olapTable.getRowCountForPartitionIndex(11, 10, false);
        Assert.assertEquals(102, row);

        // Reported row is -1, we should return 0
        index.setRowCountReported(true);
        index.setRowCount(-1);
        row = olapTable.getRowCountForPartitionIndex(11, 10, false);
        Assert.assertEquals(0, row);

        // Return reported row.
        index.setRowCountReported(true);
        index.setRowCount(103);
        row = olapTable.getRowCountForPartitionIndex(11, 10, false);
        Assert.assertEquals(103, row);

        olapTable.getRowCountForPartitionIndex(11, 10, true);
    }

    @Test
    public void testGetSchemaAllIndexes() {
        OlapTable table = new OlapTable();
        List<Column> schema1 = Lists.newArrayList();
        Column col1 = new Column("col1", PrimitiveType.INT);
        Column col2 = new Column("col2", PrimitiveType.INT);
        Column col3 = new Column("col3", PrimitiveType.INT);
        Column col4 = new Column("col4", PrimitiveType.INT);
        schema1.add(col1);
        schema1.add(col2);
        MaterializedIndexMeta meta1 = new MaterializedIndexMeta(1L, schema1, 1, 1, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS, null);
        table.addIndexIdToMetaForUnitTest(1, meta1);
        table.addIndexNameToIdForUnitTest("index1", 1L);

        List<Column> schema2 = Lists.newArrayList();
        schema2.add(col3);
        schema2.add(col4);
        MaterializedIndexMeta meta2 = new MaterializedIndexMeta(2L, schema2, 1, 1, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS, null);
        table.addIndexIdToMetaForUnitTest(1, meta1);
        table.addIndexIdToMetaForUnitTest(2, meta2);
        table.addIndexNameToIdForUnitTest("index2", 2L);

        MaterializedIndex index1 = new MaterializedIndex(1, MaterializedIndex.IndexState.NORMAL);
        new MockUp<OlapTable>() {
            @Mock
            public List<MaterializedIndex> getVisibleIndex() {
                return Lists.newArrayList(index1);
            }
        };

        Set<Column> schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assert.assertEquals(2, schemaAllIndexes.size());
        Assert.assertFalse(schemaAllIndexes.contains(col3));
        Assert.assertFalse(schemaAllIndexes.contains(col4));
        Assert.assertTrue(schemaAllIndexes.contains(col1));
        Assert.assertTrue(schemaAllIndexes.contains(col2));

        MaterializedIndex index2 = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        new MockUp<OlapTable>() {
            @Mock
            public List<MaterializedIndex> getVisibleIndex() {
                return Lists.newArrayList(index2);
            }
        };
        schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assert.assertEquals(2, schemaAllIndexes.size());
        Assert.assertTrue(schemaAllIndexes.contains(col3));
        Assert.assertTrue(schemaAllIndexes.contains(col4));
        Assert.assertFalse(schemaAllIndexes.contains(col1));
        Assert.assertFalse(schemaAllIndexes.contains(col2));

        new MockUp<OlapTable>() {
            @Mock
            public List<MaterializedIndex> getVisibleIndex() {
                return Lists.newArrayList(index1, index2);
            }
        };
        schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assert.assertEquals(4, schemaAllIndexes.size());
        Assert.assertTrue(schemaAllIndexes.contains(col3));
        Assert.assertTrue(schemaAllIndexes.contains(col4));
        Assert.assertTrue(schemaAllIndexes.contains(col1));
        Assert.assertTrue(schemaAllIndexes.contains(col2));

        col1.setIsVisible(false);
        schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assert.assertEquals(3, schemaAllIndexes.size());
        Assert.assertTrue(schemaAllIndexes.contains(col3));
        Assert.assertTrue(schemaAllIndexes.contains(col4));
        Assert.assertFalse(schemaAllIndexes.contains(col1));
        Assert.assertTrue(schemaAllIndexes.contains(col2));
    }

    @Test
    public void testTopNPushDownWithTag() throws Exception {
        FeConstants.runningUnitTest = true;

        Tag taga = Tag.create(Tag.TYPE_LOCATION, "taga");
        Backend be1 = new Backend(10001, "192.168.1.1", 9050);
        be1.setTagMap(taga.toMap());
        be1.setAlive(true);

        Tag tagb = Tag.create(Tag.TYPE_LOCATION, "tagb");
        Backend be2 = new Backend(10002, "192.168.1.2", 9050);
        be2.setAlive(true);
        be2.setTagMap(tagb.toMap());

        Env.getCurrentSystemInfo().addBackend(be1);
        Env.getCurrentSystemInfo().addBackend(be2);

        ConnectContext connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setCurrentUserIdentity(UserIdentity.ROOT);
        OlapTable tab = new OlapTable();
        TFetchOption tfetchOption = tab.generateTwoPhaseReadOption(-1);
        Assert.assertTrue(tfetchOption.nodes_info.nodes.size() == 2);

        connectContext.setComputeGroup(new ComputeGroup("taga", "taga", Env.getCurrentSystemInfo()));

        TFetchOption tfetchOption2 = tab.generateTwoPhaseReadOption(-1);
        Assert.assertTrue(tfetchOption2.nodes_info.nodes.size() == 1);
        ConnectContext.remove();

    }

    @Test
    public void testTableVersionCacheWithRpc() throws Exception {
        // Mock cloud mode
        new MockUp<Config>() {
            @Mock
            public boolean isNotCloudMode() {
                return false;
            }
        };

        // Create table and database
        final Database db = new Database(1L, "test_db");

        // Create a custom OlapTable that overrides getDatabase()
        OlapTable table = new OlapTable() {
            @Override
            public Database getDatabase() {
                return db;
            }
        };
        table.id = 1000L;

        // Mock VersionHelper.getVersionFromMeta()
        final long[] versions = {100L, 200L, 300L};
        final int[] callCount = {0};

        new MockUp<VersionHelper>() {
            @Mock
            public Cloud.GetVersionResponse getVersionFromMeta(Cloud.GetVersionRequest req) {
                Cloud.GetVersionResponse.Builder builder = Cloud.GetVersionResponse.newBuilder();
                builder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                        .setCode(Cloud.MetaServiceCode.OK).build());
                builder.setVersion(versions[callCount[0]]);
                callCount[0]++;
                return builder.build();
            }
        };

        // Create ConnectContext with SessionVariable
        ConnectContext ctx = new ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();

        try {
            // Test 1: Initial state with TTL set, should still call RPC for first time
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 100000; // Set long TTL
            Assert.assertEquals(-1, table.getCachedTableVersion()); // Initial state
            Assert.assertTrue(table.isCachedTableVersionExpired()); // Should be expired due to -1

            long ver0 = table.getVisibleVersion();
            Assert.assertEquals(100, ver0); // Should get from MS
            Assert.assertEquals(1, callCount[0]); // First RPC call
            Assert.assertEquals(100, table.getCachedTableVersion()); // Cache updated

            // Second call should use cache
            long ver0Again = table.getVisibleVersion();
            Assert.assertEquals(100, ver0Again); // Should use cached version
            Assert.assertEquals(1, callCount[0]); // No new RPC call

            // Test 2: Disable cache (TTL = 0), should always call RPC
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 0;
            long ver1 = table.getVisibleVersion();
            Assert.assertEquals(200, ver1);
            Assert.assertEquals(2, callCount[0]); // Second RPC call

            long ver2 = table.getVisibleVersion();
            Assert.assertEquals(300, ver2);
            Assert.assertEquals(3, callCount[0]); // Third RPC call
            Assert.assertEquals(300, table.getCachedTableVersion()); // Cache updated to 300

            // Test 3: Enable cache with long TTL, should use cached version
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 100000; // 100 seconds
            table.setCachedTableVersion(350); // Set cache to a larger version
            long ver3 = table.getVisibleVersion();
            Assert.assertEquals(350, ver3); // Should return cached version (350)
            Assert.assertEquals(3, callCount[0]); // No new RPC call

            // Test 4: Test setCachedTableVersion only updates when version is greater
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 500; // 500ms TTL

            // At this point, cache is 350 from Test 3
            // Set a larger version to 400
            table.setCachedTableVersion(400);
            Assert.assertEquals(400, table.getCachedTableVersion());
            Assert.assertFalse(table.isCachedTableVersionExpired()); // Not expired yet

            Thread.sleep(300); // Sleep 300ms

            // Try to set a smaller version (380), should NOT update version or timestamp
            table.setCachedTableVersion(380);
            Assert.assertEquals(400, table.getCachedTableVersion()); // Version should remain 400

            Thread.sleep(300); // Total 600ms since setCachedTableVersion(400)
            // Cache should be expired (600ms > 500ms TTL)
            // If timestamp was incorrectly reset by setCachedTableVersion(380), cache would not be expired
            Assert.assertTrue(table.isCachedTableVersionExpired());

            // Test 5: Setting a greater version should update both version and timestamp
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 500; // 500ms TTL
            table.setCachedTableVersion(500); // Set to 500
            Assert.assertEquals(500, table.getCachedTableVersion());
            Assert.assertFalse(table.isCachedTableVersionExpired()); // Not expired

            Thread.sleep(300); // Sleep 300ms

            // Set a greater version (550), should update both version and timestamp
            table.setCachedTableVersion(550);
            Assert.assertEquals(550, table.getCachedTableVersion()); // Version updated to 550
            Assert.assertFalse(table.isCachedTableVersionExpired()); // Timestamp reset, not expired yet

            Thread.sleep(300); // Sleep another 300ms (total 600ms from first setCachedTableVersion(500), but only 300ms from setCachedTableVersion(550))
            Assert.assertFalse(table.isCachedTableVersionExpired()); // Still not expired (300ms < 500ms TTL)

        } finally {
            ConnectContext.remove();
        }
    }

    private OlapTable createCloudOlapTable(long tableId, Database db) {
        OlapTable table = new OlapTable() {
            private ReadWriteLock versionLock = new ReentrantReadWriteLock();

            @Override
            public Database getDatabase() {
                return db;
            }

            @Override
            public void versionReadLock() {
                versionLock.readLock().lock();
            }

            @Override
            public void versionReadUnlock() {
                versionLock.readLock().unlock();
            }
        };
        table.id = tableId;
        return table;
    }

    @Test
    public void testGetVisibleVersionInBatchCached() throws Exception {
        new MockUp<Config>() {
            @Mock
            public boolean isNotCloudMode() {
                return false;
            }

            @Mock
            public boolean isCloudMode() {
                return true;
            }
        };

        final Database db = new Database(1L, "test_db");
        List<OlapTable> tables = new ArrayList<>();
        for (long i = 0; i < 3; i++) {
            tables.add(createCloudOlapTable(100 + i, db));
        }

        final ArrayList<ArrayList<Long>> batchVersions = new ArrayList<>(Arrays.asList(
                new ArrayList<>(Arrays.asList(10L, 20L, 30L)),
                new ArrayList<>(Arrays.asList(11L, 21L, 31L)),
                new ArrayList<>(Arrays.asList(22L, 32L)),
                new ArrayList<>(Arrays.asList(13L, 23L, 33L))
        ));
        final int[] callCount = {0};

        new MockUp<VersionHelper>() {
            @Mock
            public Cloud.GetVersionResponse getVersionFromMeta(Cloud.GetVersionRequest req, int maxAttempts) {
                Cloud.GetVersionResponse.Builder builder = Cloud.GetVersionResponse.newBuilder();
                builder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                        .setCode(Cloud.MetaServiceCode.OK).build());
                builder.addAllVersions(batchVersions.get(callCount[0]));
                callCount[0]++;
                return builder.build();
            }
        };

        ConnectContext ctx = new ConnectContext();
        ctx.setSessionVariable(new SessionVariable());
        ctx.setThreadLocalInfo();

        // CHECKSTYLE OFF
        try {
            // Test 1: cache disabled (TTL = -1), all fetched from MS
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = -1;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assert.assertEquals(1, callCount[0]);
                Assert.assertEquals(Arrays.asList(10L, 20L, 30L), versions);
            }

            // Test 2: cache enabled with long TTL, all should hit cache
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 100000;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assert.assertEquals(1, callCount[0]);
                Assert.assertEquals(Arrays.asList(10L, 20L, 30L), versions);
            }

            // Test 3: cache disabled (TTL = 0), all fetched from MS again
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 0;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assert.assertEquals(2, callCount[0]);
                Assert.assertEquals(Arrays.asList(11L, 21L, 31L), versions);
            }

            // Test 4: short TTL, wait for expiration, then partially refresh
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 500;
            Thread.sleep(550);

            // refresh one table's cache so it stays hot
            OlapTable hotTable = tables.get(0);
            hotTable.setCachedTableVersion(hotTable.getCachedTableVersion());
            Assert.assertFalse(hotTable.isCachedTableVersionExpired());
            Assert.assertTrue(tables.get(1).isCachedTableVersionExpired());
            Assert.assertTrue(tables.get(2).isCachedTableVersionExpired());
            {
                // batchVersions[2] = [22, 32] for the 2 expired tables
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assert.assertEquals(3, callCount[0]);
                Assert.assertEquals(3, versions.size());
                // hot table keeps its cached version
                Assert.assertEquals(11L, versions.get(0).longValue());
                // expired tables get new versions from MS
                Assert.assertEquals(22L, versions.get(1).longValue());
                Assert.assertEquals(32L, versions.get(2).longValue());
            }

            // Test 5: all expired again, full batch fetch
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 0;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assert.assertEquals(4, callCount[0]);
                Assert.assertEquals(Arrays.asList(13L, 23L, 33L), versions);
            }
        } finally {
            ConnectContext.remove();
        }
        // CHECKSTYLE ONca
    }

    @Test
    public void testResetIdsForRestorePreservesSecondaryIndexIds() throws Exception {
        boolean origResetConfig = Config.restore_reset_index_id;
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isCloudMode).thenReturn(false);
            mockedConfig.when(Config::isNotCloudMode).thenReturn(true);
            Config.restore_reset_index_id = true;

            Database db = UnitTestUtil.createDb(10L, 20L, 30L, 40L, 50L, 60L, 1L);
            OlapTable olapTable = (OlapTable) db.getTables().get(0);

            Index inv1 = new Index(7001L, "idx_icu", Lists.newArrayList("v"), IndexDef.IndexType.INVERTED,
                    ImmutableMap.of("analyzer", "icu"), "");
            Index inv2 = new Index(7002L, "idx_bigram", Lists.newArrayList("v"), IndexDef.IndexType.INVERTED,
                    ImmutableMap.of("analyzer", "bigram"), "");
            Index ngramBf = new Index(7003L, "idx_ngram", Lists.newArrayList("v"), IndexDef.IndexType.NGRAM_BF,
                    ImmutableMap.of("bf_size", "256", "gram_size", "3"), "");
            olapTable.setIndexes(Lists.newArrayList(inv1, inv2, ngramBf));

            AtomicLong idGenerator = new AtomicLong(90000L);
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getNextId()).thenAnswer(inv -> idGenerator.incrementAndGet());
            ColocateTableIndex colocateTableIndex = new ColocateTableIndex();
            mockedEnv.when(Env::getCurrentColocateIndex).thenReturn(colocateTableIndex);

            SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
            Mockito.when(systemInfo.selectBackendIdsForReplicaCreation(
                    Mockito.any(), Mockito.anyMap(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean()))
                    .thenReturn(Pair.of(ImmutableMap.of(Tag.DEFAULT_BACKEND_TAG, ImmutableList.of(60L, 61L, 62L)),
                            TStorageMedium.HDD));
            mockedEnv.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);

            Status status = olapTable.resetIdsForRestore(
                    env, db, new ReplicaAllocation((short) 3), true, false, Lists.newArrayList(), "src_db");
            Assertions.assertTrue(status.ok(), status.getErrMsg());

            // Global catalog/storage object IDs must be reallocated for the target cluster.
            Assertions.assertNotEquals(20L, olapTable.getId());
            Assertions.assertNotEquals(40L, olapTable.getBaseIndexId());
            Partition restoredPart = olapTable.getPartitions().iterator().next();
            Assertions.assertNotEquals(30L, restoredPart.getId());
            Assertions.assertNotEquals(50L, restoredPart.getBaseIndex().getTablets().get(0).getId());

            // Secondary table index IDs are table-scoped and embedded in .idx files, so they must stay unchanged.
            Assertions.assertEquals(
                    ImmutableList.of(7001L, 7002L, 7003L),
                    olapTable.getIndexes().stream().map(Index::getIndexId).collect(Collectors.toList()));
            Assertions.assertEquals(
                    ImmutableList.of(7001L, 7002L, 7003L),
                    olapTable.getIndexMetaByIndexId(olapTable.getBaseIndexId()).getIndexes().stream()
                            .map(Index::getIndexId).collect(Collectors.toList()));
        } finally {
            Config.restore_reset_index_id = origResetConfig;
        }
    }

    @Test
    public void testHasSameStorageSchema() {
        OlapTable local = createStorageSchemaRestoreTable();
        Assertions.assertTrue(local.hasSameStorageSchema(createStorageSchemaRestoreTable()));

        // Comments never reach the storage layer.
        OlapTable remote = createStorageSchemaRestoreTable();
        remote.getBaseSchema(true).get(2).setComment("another comment");
        remote.getIndexes().get(0).setComment("another comment");
        Assertions.assertTrue(local.hasSameStorageSchema(remote));

        remote = createStorageSchemaRestoreTable();
        remote.getBaseSchema(true).get(2).setUniqueId(5);
        Assertions.assertFalse(local.hasSameStorageSchema(remote));

        remote = createStorageSchemaRestoreTable();
        remote.getBaseSchema(true).get(2).setType(ScalarType.createType(PrimitiveType.FLOAT));
        Assertions.assertFalse(local.hasSameStorageSchema(remote));

        remote = createStorageSchemaRestoreTable();
        remote.getIndexes().get(0).setIndexId(7002L);
        Assertions.assertFalse(local.hasSameStorageSchema(remote));

        remote = createStorageSchemaRestoreTable();
        remote.getIndexes().get(0).setProperties(Maps.newHashMap(ImmutableMap.of("parser", "unicode")));
        Assertions.assertFalse(local.hasSameStorageSchema(remote));

        remote = createStorageSchemaRestoreTable();
        remote.setIndexes(Lists.newArrayList());
        Assertions.assertFalse(local.hasSameStorageSchema(remote));

        remote = createStorageSchemaRestoreTable();
        remote.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V3);
        Assertions.assertFalse(local.hasSameStorageSchema(remote));

        // Index-free tables do not write inverted or ANN index files, so differing formats remain compatible.
        OlapTable localNoIdx = createStorageSchemaRestoreTable();
        localNoIdx.setIndexes(Lists.newArrayList());
        localNoIdx.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V2);
        OlapTable remoteNoIdx = createStorageSchemaRestoreTable();
        remoteNoIdx.setIndexes(Lists.newArrayList());
        remoteNoIdx.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V3);
        Assertions.assertTrue(localNoIdx.hasSameStorageSchema(remoteNoIdx));

        // Tables with ANN indexes still require matching inverted index storage format.
        OlapTable localAnn = createStorageSchemaRestoreTable();
        localAnn.setIndexes(Lists.newArrayList(new Index(7003L, "idx_ann", Lists.newArrayList("v"),
                IndexDef.IndexType.ANN, Maps.newHashMap(), "")));
        localAnn.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V2);
        OlapTable remoteAnn = createStorageSchemaRestoreTable();
        remoteAnn.setIndexes(Lists.newArrayList(new Index(7003L, "idx_ann", Lists.newArrayList("v"),
                IndexDef.IndexType.ANN, Maps.newHashMap(), "")));
        remoteAnn.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V3);
        Assertions.assertFalse(localAnn.hasSameStorageSchema(remoteAnn));

        // Materialized indexes with different keys types must be rejected even when columns match.
        remote = createStorageSchemaRestoreTable();
        remote.getIndexMetaByIndexId(remote.getBaseIndexId()).setKeysType(KeysType.DUP_KEYS);
        Assertions.assertFalse(local.hasSameStorageSchema(remote));
    }

    private static OlapTable createStorageSchemaRestoreTable() {
        Database db = UnitTestUtil.createDb(10L, 20L, 30L, 40L, 50L, 60L, 1L);
        OlapTable table = (OlapTable) db.getTables().get(0);
        List<Column> columns = table.getBaseSchema(true);
        for (int i = 0; i < columns.size(); i++) {
            columns.get(i).setUniqueId(i);
        }
        table.setIndexes(Lists.newArrayList(new Index(7001L, "idx_v", Lists.newArrayList("v"),
                IndexDef.IndexType.INVERTED, Maps.newHashMap(ImmutableMap.of("parser", "english")), "")));
        return table;
    }
}
