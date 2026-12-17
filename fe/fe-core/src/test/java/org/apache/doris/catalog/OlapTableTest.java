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
import org.apache.doris.backup.Status;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.cloud.common.util.CloudPropertyAnalyzer;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;
import org.apache.doris.common.ConfigException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.io.FastByteArrayOutputStream;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.UnitTestUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TPatternType;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;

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
import java.nio.file.Files;
import java.nio.file.Path;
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
    public void testVariantValuesIndexExecutionRequiresV2() {
        Index values = new Index(1, "values_idx", ImmutableList.of("v"), IndexDef.IndexType.INVERTED,
                ImmutableMap.of("variant_index_scope", "values", "parser", "english"), "");
        Index path = new Index(2, "path_idx", ImmutableList.of("v"), IndexDef.IndexType.INVERTED,
                ImmutableMap.of("parser", "english"), "");
        OlapTable table = new OlapTable();
        boolean originalV2 = Config.enable_variant_v2;
        try {
            Config.enable_variant_v2 = false;
            table.setIndexes(ImmutableList.of(path));
            Assertions.assertFalse(table.isVariantValuesIndexExecutionDisabled());
            table.setIndexes(ImmutableList.of(values, path));
            Assertions.assertTrue(table.isVariantValuesIndexExecutionDisabled());
            Config.enable_variant_v2 = true;
            Assertions.assertFalse(table.isVariantValuesIndexExecutionDisabled());
        } finally {
            Config.enable_variant_v2 = originalV2;
        }
    }

    @Test
    public void testInvertedIndexLookupIgnoresColumnNameCase() {
        Index values = new Index(1, "values_idx", ImmutableList.of("v"), IndexDef.IndexType.INVERTED,
                ImmutableMap.of("variant_index_scope", "values", "parser", "english"), "");
        Index path = new Index(2, "path_idx", ImmutableList.of("v"), IndexDef.IndexType.INVERTED,
                ImmutableMap.of("parser", "english"), "");
        Index string = new Index(3, "str_idx", ImmutableList.of("s"), IndexDef.IndexType.INVERTED,
                ImmutableMap.of("parser", "english"), "");
        OlapTable table = new OlapTable();
        table.setIndexes(ImmutableList.of(values, path, string));
        for (String name : ImmutableList.of("V", "v")) {
            Column column = new Column(name, Type.VARIANT);
            Assertions.assertTrue(table.hasVariantValuesIndex(column));
            Assertions.assertSame(values, table.getVariantValuesIndex(column, "english"));
            Assertions.assertSame(path, table.getInvertedIndex(column, ImmutableList.of()));
        }
        for (String name : ImmutableList.of("S", "s")) {
            Assertions.assertSame(string, table.getInvertedIndex(new Column(name, Type.STRING), ImmutableList.of()));
        }
    }

    @Test
    public void testVariantInvertedIndexLookupEncodesLogicalKeys() {
        List<List<String>> paths = ImmutableList.of(ImmutableList.of("a.b"), ImmutableList.of("a", "b"),
                ImmutableList.of("a%2Eb"), ImmutableList.of("50%"));
        List<String> storagePaths = ImmutableList.of("a%2Eb", "a.b", "a%252Eb", "50%25");
        ArrayList<VariantField> fields = new ArrayList<>();
        List<Index> indexes = new ArrayList<>();
        for (int i = 0; i < storagePaths.size(); ++i) {
            fields.add(new VariantField(storagePaths.get(i), Type.STRING, "", TPatternType.MATCH_NAME));
            indexes.add(new Index(i + 1, "idx_" + i, ImmutableList.of("v"), IndexDef.IndexType.INVERTED,
                    ImmutableMap.of("field_pattern", storagePaths.get(i), "parser", "english"), ""));
        }
        Column column = new Column("v", new VariantType(fields));
        OlapTable table = new OlapTable();
        Index values = new Index(100, "values_idx", ImmutableList.of("v"), IndexDef.IndexType.INVERTED,
                ImmutableMap.of("variant_index_scope", "values", "parser", "english"), "");
        List<Index> allIndexes = new ArrayList<>(indexes);
        allIndexes.add(0, values);
        table.setIndexes(allIndexes);
        table.setVariantEscapeDotsInKeys(true);
        Assertions.assertSame(values, table.getVariantValuesIndex(column, "english"));
        for (int i = 0; i < paths.size(); ++i) {
            Assertions.assertSame(indexes.get(i), table.getInvertedIndex(column, paths.get(i)));
            Assertions.assertSame(indexes.get(i), table.getInvertedIndex(column, paths.get(i), "english"));
            Assertions.assertSame(indexes.get(i), table.getInvertedIndexByStoragePath(
                    column, table.toVariantStoragePath(paths.get(i)), "english"));
        }

        table = new OlapTable();
        table.setIndexes(indexes);
        Column legacy = new Column("v", new VariantType(fields));
        Assertions.assertSame(indexes.get(1), table.getInvertedIndex(legacy, ImmutableList.of("a", "b")));
        Assertions.assertSame(indexes.get(1), table.getInvertedIndex(legacy, ImmutableList.of("a.b")));
        Assertions.assertSame(indexes.get(0), table.getInvertedIndex(legacy, ImmutableList.of("a%2Eb")));
    }

    @Test
    public void testPartitionFormatChangeDoesNotChangeLogicalSchemaVersion() {
        List<Column> schema = Lists.newArrayList(new Column("k1", PrimitiveType.INT));
        OlapTable table = new OlapTable(1L, "tbl", schema, KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setBaseIndexId(10L);
        table.setIndexMeta(10L, "tbl", schema, 7, 1, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);

        table.setPartitionInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.SNII);

        Assert.assertEquals(7, table.getBaseSchemaVersion());
    }

    @Test
    public void testGetInvertedIndexFileStorageFormatForPartition() {
        PartitionInfo partitionInfo = new PartitionInfo(PartitionType.RANGE);
        OlapTable table = new OlapTable(1L, "tbl", Lists.newArrayList(), KeysType.DUP_KEYS, partitionInfo, null);
        table.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V2);
        table.setPartitionInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.SNII);

        partitionInfo.setInvertedIndexFileStorageFormat(10L, TInvertedIndexFileStorageFormat.SNII);
        boolean original = Config.enable_partition_inverted_index_storage_format_rollout;
        try {
            Config.enable_partition_inverted_index_storage_format_rollout = true;
            Assert.assertEquals(TInvertedIndexFileStorageFormat.SNII,
                    table.getInvertedIndexFileStorageFormatForPartition(10L));

            Assert.assertEquals(TInvertedIndexFileStorageFormat.V2,
                    table.getInvertedIndexFileStorageFormatForPartition(11L));
        } finally {
            Config.enable_partition_inverted_index_storage_format_rollout = original;
        }
    }

    @Test
    public void testPartitionInvertedIndexStorageFormatRolloutSwitch() {
        OlapTable table = new OlapTable(1L, "tbl", Lists.newArrayList(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V2);
        table.setPartitionInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.SNII);
        table.getPartitionInfo().setInvertedIndexFileStorageFormat(10L, TInvertedIndexFileStorageFormat.SNII);

        boolean original = Config.enable_partition_inverted_index_storage_format_rollout;
        try {
            Config.enable_partition_inverted_index_storage_format_rollout = false;
            Assert.assertEquals(TInvertedIndexFileStorageFormat.V2,
                    table.getPartitionInvertedIndexFileStorageFormat());
            Assert.assertEquals(TInvertedIndexFileStorageFormat.V2,
                    table.getInvertedIndexFileStorageFormatForPartition(10L));

            Config.enable_partition_inverted_index_storage_format_rollout = true;
            Assert.assertEquals(TInvertedIndexFileStorageFormat.SNII,
                    table.getPartitionInvertedIndexFileStorageFormat());
            Assert.assertEquals(TInvertedIndexFileStorageFormat.SNII,
                    table.getInvertedIndexFileStorageFormatForPartition(10L));
        } finally {
            Config.enable_partition_inverted_index_storage_format_rollout = original;
        }
    }

    @Test
    public void testPartitionInvertedIndexStorageFormatRolloutCannotBeDisabled() throws Exception {
        boolean original = Config.enable_partition_inverted_index_storage_format_rollout;
        Path configFile = Files.createTempFile("doris-fe-config", ".conf");
        try {
            new Config().init(configFile.toString());
            Config.enable_partition_inverted_index_storage_format_rollout = false;
            ConfigBase.setMutableConfig("enable_partition_inverted_index_storage_format_rollout", " false ");
            Assert.assertFalse(Config.enable_partition_inverted_index_storage_format_rollout);

            ConfigBase.setMutableConfig("enable_partition_inverted_index_storage_format_rollout", "true");
            Assert.assertTrue(Config.enable_partition_inverted_index_storage_format_rollout);

            try {
                ConfigBase.setMutableConfig("enable_partition_inverted_index_storage_format_rollout", "false");
                Assert.fail("enabled rollout switch must not be disabled");
            } catch (ConfigException e) {
                Assert.assertTrue(e.getMessage().contains("can only be enabled and cannot be disabled"));
            }
        } finally {
            Config.enable_partition_inverted_index_storage_format_rollout = original;
            Files.deleteIfExists(configFile);
        }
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
    public void testPartitionTopologyVersionChangesWithPartitionIdSet() {
        OlapTable olapTable = new OlapTable();
        olapTable.setPartitionInfo(new SinglePartitionInfo());

        long version = olapTable.getPartitionTopologyVersion();
        addPartitionForTopologyVersionTest(olapTable, 1L, "p1");
        Assert.assertEquals(version + 1, olapTable.getPartitionTopologyVersion());

        version = olapTable.getPartitionTopologyVersion();
        olapTable.replacePartition(newPartitionForTopologyVersionTest(2L, "p1"), new RecyclePartitionParam());
        Assert.assertEquals(version + 1, olapTable.getPartitionTopologyVersion());

        version = olapTable.getPartitionTopologyVersion();
        olapTable.dropPartitionAndReserveTablet("p1");
        Assert.assertEquals(version + 1, olapTable.getPartitionTopologyVersion());
    }

    @Test
    public void testPartitionNameMapToleratesConcurrentAdd() {
        OlapTable olapTable = new OlapTable();
        for (int i = 0; i < 3; i++) {
            olapTable.addPartition(newPartitionForTopologyVersionTest(10 + i, "p" + i));
        }

        // getPartitionNames() copies nameToPartition's keys without holding any lock, while a writer
        // holding the table write lock may add a partition at the same time, so the iteration must be
        // weakly consistent instead of fail fast.
        Iterator<String> iterator = olapTable.getNameToPartition().keySet().iterator();
        Assert.assertTrue(iterator.hasNext());
        iterator.next();
        olapTable.addPartition(newPartitionForTopologyVersionTest(20, "p10"));
        while (iterator.hasNext()) {
            iterator.next();
        }
        Assert.assertEquals(4, olapTable.getPartitionNames().size());
    }

    private void addPartitionForTopologyVersionTest(OlapTable olapTable, long partitionId, String partitionName) {
        olapTable.getPartitionInfo().addPartition(partitionId, new DataProperty(TStorageMedium.HDD),
                new ReplicaAllocation((short) 1), false, true);
        olapTable.addPartition(newPartitionForTopologyVersionTest(partitionId, partitionName));
    }

    private Partition newPartitionForTopologyVersionTest(long partitionId, String partitionName) {
        MaterializedIndex index = new MaterializedIndex(partitionId, MaterializedIndex.IndexState.NORMAL);
        return new Partition(partitionId, partitionName, index, new RandomDistributionInfo(1));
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
