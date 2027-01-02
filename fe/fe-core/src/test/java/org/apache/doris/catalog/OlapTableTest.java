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

import org.apache.doris.backup.Status;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.cloud.common.util.CloudPropertyAnalyzer;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;
import org.apache.doris.common.ConfigException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.FastByteArrayOutputStream;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.UnitTestUtil;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TInvertedIndexFileStorageFormat;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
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

public class OlapTableTest {

    @Test
    public void testInvertedIndexLookupIgnoresColumnNameCase() {
        Index values = new Index(1, "values_idx", List.of("v"), IndexType.INVERTED,
                Map.of("variant_index_scope", "values", "parser", "english"), "");
        Index path = new Index(2, "path_idx", List.of("v"), IndexType.INVERTED,
                Map.of("parser", "english"), "");
        Index string = new Index(3, "str_idx", List.of("s"), IndexType.INVERTED,
                Map.of("parser", "english"), "");
        OlapTable table = new OlapTable();
        table.setIndexes(List.of(values, path, string));
        for (String name : List.of("V", "v")) {
            Column column = new Column(name, Type.VARIANT);
            Assertions.assertTrue(table.hasVariantValuesIndex(column));
            Assertions.assertSame(values, table.getVariantValuesIndex(column, "english"));
            Assertions.assertSame(path, table.getInvertedIndex(column, List.of()));
        }
        for (String name : List.of("S", "s")) {
            Assertions.assertSame(string, table.getInvertedIndex(new Column(name, Type.STRING), List.of()));
        }
    }

    @Test
    public void testMatchIndexPrefersTokenizedIndex() {
        Index raw = invertedIndex(1, Map.of("parser", "none"));
        Index english = invertedIndex(2, Map.of("parser", "english"));
        Index custom = invertedIndex(3, Map.of("analyzer", "my_analyzer"));
        Index normalized = invertedIndex(4, Map.of("normalizer", "lowercase"));
        Index plain = invertedIndex(5, Map.of());
        Column column = new Column("s", Type.STRING);
        for (Index tokenized : List.of(english, custom, normalized)) {
            for (List<Index> indexes : List.of(List.of(raw, tokenized), List.of(tokenized, raw))) {
                OlapTable table = new OlapTable();
                table.setIndexes(indexes);
                Assertions.assertSame(tokenized, table.getMatchIndex(column, List.of(), null));
                // Other callers keep the first index with a parser or an analyzer.
                Assertions.assertSame(indexes.get(0), table.getInvertedIndex(column, List.of()));
            }
        }

        OlapTable table = new OlapTable();
        table.setIndexes(List.of(raw, english));
        Assertions.assertSame(raw, table.getMatchIndex(column, List.of(), "none"));
        table.setIndexes(List.of(plain, raw));
        Assertions.assertSame(raw, table.getMatchIndex(column, List.of(), null));
        table.setIndexes(List.of(raw));
        Assertions.assertSame(raw, table.getMatchIndex(column, List.of(), null));

        // The backend takes the lowest ID, but an index that is already tokenized stays the choice.
        table.setIndexes(List.of(raw, custom, english));
        Assertions.assertSame(english, table.getMatchIndex(column, List.of(), null));
        table.setIndexes(List.of(custom, raw, english));
        Assertions.assertSame(custom, table.getMatchIndex(column, List.of(), null));

        // One column can be written in different case.
        Index upper = new Index(6, "idx_6", List.of("S"), IndexType.INVERTED, english.getProperties(), "");
        table.setIndexes(List.of(raw, upper));
        Assertions.assertSame(upper, table.getMatchIndex(column, List.of(), null));
    }

    @Test
    public void testMatchIndexOfVariantKeepsTheFirstIndex() {
        Index raw = invertedIndex(1, Map.of("parser", "none"));
        Index english = invertedIndex(2, Map.of("parser", "english"));
        Column column = new Column("s", Type.VARIANT);
        OlapTable table = new OlapTable();
        table.setIndexes(List.of(raw, english));
        Assertions.assertSame(raw, table.getMatchIndex(column, List.of(), null));
        Assertions.assertSame(raw, table.getMatchIndex(column, List.of("a"), null));
    }

    private static Index invertedIndex(long id, Map<String, String> properties) {
        return new Index(id, "idx_" + id, List.of("s"), IndexType.INVERTED, properties, "");
    }

    @Test
    public void testVariantInvertedIndexLookupEncodesLogicalKeys() {
        List<List<String>> paths = List.of(List.of("a.b"), List.of("a", "b"),
                List.of("a%2Eb"), List.of("50%"));
        List<String> storagePaths = List.of("a%2Eb", "a.b", "a%252Eb", "50%25");
        ArrayList<VariantField> fields = new ArrayList<>();
        List<Index> indexes = new ArrayList<>();
        for (int i = 0; i < storagePaths.size(); ++i) {
            fields.add(new VariantField(storagePaths.get(i), Type.STRING, "", PatternType.MATCH_NAME));
            indexes.add(new Index(i + 1, "idx_" + i, List.of("v"), IndexType.INVERTED,
                    Map.of("field_pattern", storagePaths.get(i), "parser", "english"), ""));
        }
        Column column = new Column("v", new VariantType(fields));
        OlapTable table = new OlapTable();
        Index values = new Index(100, "values_idx", List.of("v"), IndexType.INVERTED,
                Map.of("variant_index_scope", "values", "parser", "english"), "");
        List<Index> allIndexes = new ArrayList<>(indexes);
        allIndexes.add(0, values);
        table.setIndexes(allIndexes);
        table.setVariantEscapeDotsInKeys(true);
        Assertions.assertSame(values, table.getVariantValuesIndex(column, "english"));
        for (int i = 0; i < paths.size(); ++i) {
            Assertions.assertSame(indexes.get(i), table.getInvertedIndex(column, paths.get(i)));
            Assertions.assertSame(indexes.get(i), table.getMatchIndex(column, paths.get(i), null));
            Assertions.assertSame(indexes.get(i), table.getInvertedIndex(column, paths.get(i), "english"));
            Assertions.assertSame(indexes.get(i), table.getInvertedIndexByStoragePath(
                    column, table.toVariantStoragePath(paths.get(i)), "english"));
        }

        table = new OlapTable();
        table.setIndexes(indexes);
        Column legacy = new Column("v", new VariantType(fields));
        Assertions.assertSame(indexes.get(1), table.getInvertedIndex(legacy, List.of("a", "b")));
        Assertions.assertSame(indexes.get(1), table.getInvertedIndex(legacy, List.of("a.b")));
        Assertions.assertSame(indexes.get(0), table.getInvertedIndex(legacy, List.of("a%2Eb")));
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

        Assertions.assertEquals(7, table.getBaseSchemaVersion());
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
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.SNII,
                    table.getInvertedIndexFileStorageFormatForPartition(10L));

            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V2,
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
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V2,
                    table.getPartitionInvertedIndexFileStorageFormat());
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.V2,
                    table.getInvertedIndexFileStorageFormatForPartition(10L));

            Config.enable_partition_inverted_index_storage_format_rollout = true;
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.SNII,
                    table.getPartitionInvertedIndexFileStorageFormat());
            Assertions.assertEquals(TInvertedIndexFileStorageFormat.SNII,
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
            Assertions.assertFalse(Config.enable_partition_inverted_index_storage_format_rollout);

            ConfigBase.setMutableConfig("enable_partition_inverted_index_storage_format_rollout", "true");
            Assertions.assertTrue(Config.enable_partition_inverted_index_storage_format_rollout);

            try {
                ConfigBase.setMutableConfig("enable_partition_inverted_index_storage_format_rollout", "false");
                Assertions.fail("enabled rollout switch must not be disabled");
            } catch (ConfigException e) {
                Assertions.assertTrue(e.getMessage().contains("can only be enabled and cannot be disabled"));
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
        Assertions.assertEquals(20L, stats.getRows());
        Assertions.assertEquals(909L, stats.getDataLength());
        Assertions.assertEquals(3L, stats.getAvgRowLength());
        Assertions.assertEquals(132L, stats.getIndexLength());
    }

    @Test
    public void testPartitionTopologyVersionChangesWithPartitionIdSet() {
        OlapTable olapTable = new OlapTable();
        olapTable.setPartitionInfo(new SinglePartitionInfo());

        long version = olapTable.getPartitionTopologyVersion();
        addPartitionForTopologyVersionTest(olapTable, 1L, "p1");
        Assertions.assertEquals(version + 1, olapTable.getPartitionTopologyVersion());

        version = olapTable.getPartitionTopologyVersion();
        olapTable.replacePartition(newPartitionForTopologyVersionTest(2L, "p1"), new RecyclePartitionParam());
        Assertions.assertEquals(version + 1, olapTable.getPartitionTopologyVersion());

        version = olapTable.getPartitionTopologyVersion();
        olapTable.dropPartitionAndReserveTablet("p1");
        Assertions.assertEquals(version + 1, olapTable.getPartitionTopologyVersion());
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
        Assertions.assertTrue(iterator.hasNext());
        iterator.next();
        olapTable.addPartition(newPartitionForTopologyVersionTest(20, "p10"));
        while (iterator.hasNext()) {
            iterator.next();
        }
        Assertions.assertEquals(4, olapTable.getPartitionNames().size());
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
    public void testValidateForFlexiblePartialUpdateRejectsIndexWithoutSkipBitmap() throws UserException {
        OlapTable table = Mockito.spy(new OlapTable());
        Mockito.doReturn(true).when(table).getEnableUniqueKeyMergeOnWrite();
        Mockito.doReturn(true).when(table).hasSkipBitmapColumn();
        Mockito.doReturn(true).when(table).getEnableLightSchemaChange();
        Mockito.doReturn(false).when(table).hasVariantColumns();

        Mockito.doReturn(Lists.newArrayList()).when(table).getIndexIdListExceptBaseIndex();
        table.validateForFlexiblePartialUpdate();

        Column skipBitmapColumn = Mockito.mock(Column.class);
        Mockito.doReturn(true).when(skipBitmapColumn).isSkipBitmapColumn();
        Mockito.doReturn(Lists.newArrayList(2L)).when(table).getIndexIdListExceptBaseIndex();
        Mockito.doReturn(Lists.newArrayList(skipBitmapColumn))
                .when(table).getSchemaByIndexId(2L, true);
        table.validateForFlexiblePartialUpdate();

        Column valueColumn = Mockito.mock(Column.class);
        Mockito.doReturn(false).when(valueColumn).isSkipBitmapColumn();
        Mockito.doReturn(Lists.newArrayList(valueColumn)).when(table).getSchemaByIndexId(2L, true);
        UserException exception =
                Assertions.assertThrows(UserException.class, table::validateForFlexiblePartialUpdate);
        Assertions.assertEquals(
                "Flexible partial update requires every materialized index"
                        + " to contain the skip bitmap hidden column.",
                exception.getDetailMessage());
    }

    @Test
    public void test() throws IOException {

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mockedEnv.when(Env::getCurrentEnvJournalVersion).thenReturn(FeConstants.meta_version);

            Database db = UnitTestUtil.createDb(1, 2, 3, 4, 5, 6, 7);
            List<Table> tables = db.getTables();

            for (Table table : tables) {
                if (table.getType() != TableType.OLAP) {
                    continue;
                }
                OlapTable tbl = (OlapTable) table;
                tbl.setIndexes(Lists.newArrayList(new Index(0, "index", Lists.newArrayList("col"),
                        IndexType.BITMAP, null, "xxxxxx")));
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
        Assertions.assertTrue(olapTable.isColocateTable());
        Assertions.assertTrue(olapTable.getDefaultReplicaAllocation() == ReplicaAllocation.DEFAULT_ALLOCATION);

        ReplicaAllocation replicaAlloc = new ReplicaAllocation((short) 4);
        olapTable.resetPropertiesForRestore(false, false, replicaAlloc, false);
        Assertions.assertEquals(tableProperty.getProperties(), olapTable.getTableProperty().getProperties());
        Assertions.assertFalse(tableProperty.getDynamicPartitionProperty().isExist());
        Assertions.assertTrue(olapTable.isColocateTable());
        Assertions.assertEquals((short) 4, olapTable.getDefaultReplicaAllocation().getTotalReplicaNum());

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
        Assertions.assertEquals(expectedProperties, olapTable.getTableProperty().getProperties());
        Assertions.assertTrue(olapTable.getTableProperty().getDynamicPartitionProperty().isExist());
        Assertions.assertFalse(olapTable.getTableProperty().getDynamicPartitionProperty().getEnable());
        Assertions.assertEquals((short) 3, olapTable.getDefaultReplicaAllocation().getTotalReplicaNum());
    }

    @Test
    public void testBfIndexTableLevelFppDoesNotAffectSignature() throws IOException {
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mockedEnv.when(Env::getCurrentEnvJournalVersion).thenReturn(FeConstants.meta_version);

            Database db = UnitTestUtil.createDb(11, 12, 13, 14, 15, 16, 17);
            OlapTable olapTable = null;
            for (Table table : db.getTables()) {
                if (table.getType() == TableType.OLAP) {
                    olapTable = (OlapTable) table;
                    break;
                }
            }
            Assertions.assertNotNull(olapTable);

            olapTable.setIndexes(Lists.newArrayList(new Index(1L, "bf_v1", Lists.newArrayList("v1"),
                    IndexType.BLOOMFILTER, null, "")));

            List<String> partNames = Lists.newArrayList(olapTable.getPartitionNames());
            olapTable.setBloomFilterInfo(null, 0.01);
            String signatureWithFpp001 = olapTable.getSignature(1, partNames);

            olapTable.setBloomFilterInfo(null, 0.02);
            String signatureWithFpp002 = olapTable.getSignature(1, Lists.newArrayList(olapTable.getPartitionNames()));

            Assertions.assertEquals(signatureWithFpp001, signatureWithFpp002);
        }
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
            Assertions.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_INMEMORY));
            Assertions.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM));
            Assertions.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_POLICY));
            Assertions.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_STORAGE_COOLDOWN_TIME));
            Assertions.assertFalse(resultProps.containsKey(PropertyAnalyzer.PROPERTIES_MIN_LOAD_REPLICA_NUM));
            Assertions.assertEquals((short) 1, olapTable.getDefaultReplicaAllocation().getTotalReplicaNum());
            Assertions.assertFalse(olapTable.getTableProperty().isInMemory());
            Assertions.assertNull(olapTable.getTableProperty().getStorageMedium());
            Assertions.assertEquals("", olapTable.getTableProperty().getStoragePolicy());
            Assertions.assertTrue(olapTable.getTableProperty().getDynamicPartitionProperty().getEnable());
            Assertions.assertTrue(resultProps.containsKey(DynamicPartitionProperty.REPLICATION_NUM));
            Assertions.assertTrue(resultProps.containsKey(DynamicPartitionProperty.REPLICATION_ALLOCATION));
            Assertions.assertFalse(resultProps.containsKey(DynamicPartitionProperty.STORAGE_MEDIUM));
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
            Assertions.assertEquals((short) 2,
                    partitionInfo.getReplicaAllocation(newPartId).getTotalReplicaNum());
            DataProperty newDataProperty = partitionInfo.getDataProperty(newPartId);
            Assertions.assertEquals(TStorageMedium.SSD, newDataProperty.getStorageMedium());
            Assertions.assertEquals(1735689600000L, newDataProperty.getCooldownTimeMs());
            Assertions.assertEquals("s3_policy", newDataProperty.getStoragePolicy());
            Assertions.assertTrue(partitionInfo.getIsInMemory(newPartId));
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
            Assertions.assertEquals((short) 1,
                    partitionInfo.getReplicaAllocation(newPartId).getTotalReplicaNum());
            DataProperty newDataProperty = partitionInfo.getDataProperty(newPartId);
            Assertions.assertEquals(DataProperty.DEFAULT_STORAGE_MEDIUM, newDataProperty.getStorageMedium());
            Assertions.assertEquals(DataProperty.MAX_COOLDOWN_TIME_MS, newDataProperty.getCooldownTimeMs());
            Assertions.assertEquals("", newDataProperty.getStoragePolicy());
            Assertions.assertTrue(newDataProperty.isMutable());
            Assertions.assertFalse(partitionInfo.getIsInMemory(newPartId));
        }
    }

    @Test
    public void testBuildVariantEnableFlattenNestedWithLegacyPropertyKey() throws IOException {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.LEGACY_PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED, "true");

        TableProperty tableProperty = new TableProperty(properties);
        tableProperty.gsonPostProcess();

        Assertions.assertTrue(tableProperty.variantEnableFlattenNested());
        Assertions.assertEquals("true",
                tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED));
        Assertions.assertFalse(
                tableProperty.getProperties().containsKey(PropertyAnalyzer.LEGACY_PROPERTIES_VARIANT_ENABLE_FLATTEN_NESTED));
    }

    @Test
    public void testGetPartitionRowCount() {
        OlapTable olapTable = new OlapTable();
        // Partition is null.
        long row = olapTable.getRowCountForPartitionIndex(0, 0, true);
        Assertions.assertEquals(-1, row);

        // Index is null.
        MaterializedIndex index = new MaterializedIndex(10, MaterializedIndex.IndexState.NORMAL);
        Partition partition = new Partition(11, "p1", index, null);
        olapTable.addPartition(partition);
        row = olapTable.getRowCountForPartitionIndex(11, 0, true);
        Assertions.assertEquals(-1, row);

        // Strict is true and index is not reported.
        index.setRowCountReported(false);
        index.setRowCount(100);
        row = olapTable.getRowCountForPartitionIndex(11, 10, true);
        Assertions.assertEquals(-1, row);

        // Strict is true and index is reported.
        index.setRowCountReported(true);
        index.setRowCount(101);
        row = olapTable.getRowCountForPartitionIndex(11, 10, true);
        Assertions.assertEquals(101, row);

        // Strict is false and index is not reported.
        index.setRowCountReported(false);
        index.setRowCount(102);
        row = olapTable.getRowCountForPartitionIndex(11, 10, false);
        Assertions.assertEquals(102, row);

        // Reported row is -1, we should return 0
        index.setRowCountReported(true);
        index.setRowCount(-1);
        row = olapTable.getRowCountForPartitionIndex(11, 10, false);
        Assertions.assertEquals(0, row);

        // Return reported row.
        index.setRowCountReported(true);
        index.setRowCount(103);
        row = olapTable.getRowCountForPartitionIndex(11, 10, false);
        Assertions.assertEquals(103, row);

        olapTable.getRowCountForPartitionIndex(11, 10, true);
    }

    @Test
    public void testGetSchemaAllIndexes() {
        OlapTable table = Mockito.spy(new OlapTable());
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
        Mockito.doReturn(Lists.newArrayList(index1)).when(table).getVisibleIndex();

        Set<Column> schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assertions.assertEquals(2, schemaAllIndexes.size());
        Assertions.assertFalse(schemaAllIndexes.contains(col3));
        Assertions.assertFalse(schemaAllIndexes.contains(col4));
        Assertions.assertTrue(schemaAllIndexes.contains(col1));
        Assertions.assertTrue(schemaAllIndexes.contains(col2));

        MaterializedIndex index2 = new MaterializedIndex(2, MaterializedIndex.IndexState.NORMAL);
        Mockito.doReturn(Lists.newArrayList(index2)).when(table).getVisibleIndex();
        schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assertions.assertEquals(2, schemaAllIndexes.size());
        Assertions.assertTrue(schemaAllIndexes.contains(col3));
        Assertions.assertTrue(schemaAllIndexes.contains(col4));
        Assertions.assertFalse(schemaAllIndexes.contains(col1));
        Assertions.assertFalse(schemaAllIndexes.contains(col2));

        Mockito.doReturn(Lists.newArrayList(index1, index2)).when(table).getVisibleIndex();
        schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assertions.assertEquals(4, schemaAllIndexes.size());
        Assertions.assertTrue(schemaAllIndexes.contains(col3));
        Assertions.assertTrue(schemaAllIndexes.contains(col4));
        Assertions.assertTrue(schemaAllIndexes.contains(col1));
        Assertions.assertTrue(schemaAllIndexes.contains(col2));

        col1.setIsVisible(false);
        schemaAllIndexes = table.getSchemaAllIndexes(false);
        Assertions.assertEquals(3, schemaAllIndexes.size());
        Assertions.assertTrue(schemaAllIndexes.contains(col3));
        Assertions.assertTrue(schemaAllIndexes.contains(col4));
        Assertions.assertFalse(schemaAllIndexes.contains(col1));
        Assertions.assertTrue(schemaAllIndexes.contains(col2));
    }

    @Test
    public void testTableVersionCacheWithRpc() throws Exception {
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

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<VersionHelper> mockedVH = Mockito.mockStatic(VersionHelper.class, Mockito.CALLS_REAL_METHODS)) {
            // Mock cloud mode
            mockedConfig.when(Config::isNotCloudMode).thenReturn(false);

            mockedVH.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenAnswer(invocation -> {
                Cloud.GetVersionResponse.Builder builder = Cloud.GetVersionResponse.newBuilder();
                builder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                        .setCode(Cloud.MetaServiceCode.OK).build());
                builder.setVersion(versions[callCount[0]]);
                callCount[0]++;
                return builder.build();
            });

            // Create ConnectContext with SessionVariable
            ConnectContext ctx = new ConnectContext();
            ctx.setSessionVariable(new SessionVariable());
            ctx.setThreadLocalInfo();

            try {
                // Test 1: Initial state with TTL set, should still call RPC for first time
                ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 100000; // Set long TTL
                Assertions.assertEquals(-1, table.getCachedTableVersion()); // Initial state
                Assertions.assertTrue(table.isCachedTableVersionExpired()); // Should be expired due to -1

                long ver0 = table.getVisibleVersion();
                Assertions.assertEquals(100, ver0); // Should get from MS
                Assertions.assertEquals(1, callCount[0]); // First RPC call
                Assertions.assertEquals(100, table.getCachedTableVersion()); // Cache updated

                // Second call should use cache
                long ver0Again = table.getVisibleVersion();
                Assertions.assertEquals(100, ver0Again); // Should use cached version
                Assertions.assertEquals(1, callCount[0]); // No new RPC call

                // Test 2: Disable cache (TTL = 0), should always call RPC
                ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 0;
                long ver1 = table.getVisibleVersion();
                Assertions.assertEquals(200, ver1);
                Assertions.assertEquals(2, callCount[0]); // Second RPC call

                long ver2 = table.getVisibleVersion();
                Assertions.assertEquals(300, ver2);
                Assertions.assertEquals(3, callCount[0]); // Third RPC call
                Assertions.assertEquals(300, table.getCachedTableVersion()); // Cache updated to 300

                // Test 3: Enable cache with long TTL, should use cached version
                ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 100000; // 100 seconds
                table.setCachedTableVersion(350); // Set cache to a larger version
                long ver3 = table.getVisibleVersion();
                Assertions.assertEquals(350, ver3); // Should return cached version (350)
                Assertions.assertEquals(3, callCount[0]); // No new RPC call

                // Test 4: Test setCachedTableVersion only updates when version is greater
                ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 500; // 500ms TTL

                // At this point, cache is 350 from Test 3
                // Set a larger version to 400
                table.setCachedTableVersion(400);
                Assertions.assertEquals(400, table.getCachedTableVersion());
                Assertions.assertFalse(table.isCachedTableVersionExpired()); // Not expired yet

                Thread.sleep(300); // Sleep 300ms

                // Try to set a smaller version (380), should NOT update version or timestamp
                table.setCachedTableVersion(380);
                Assertions.assertEquals(400, table.getCachedTableVersion()); // Version should remain 400

                Thread.sleep(300); // Total 600ms since setCachedTableVersion(400)
                // Cache should be expired (600ms > 500ms TTL)
                // If timestamp was incorrectly reset by setCachedTableVersion(380), cache would not be expired
                Assertions.assertTrue(table.isCachedTableVersionExpired());

                // Test 5: Setting a greater version should update both version and timestamp
                ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 500; // 500ms TTL
                table.setCachedTableVersion(500); // Set to 500
                Assertions.assertEquals(500, table.getCachedTableVersion());
                Assertions.assertFalse(table.isCachedTableVersionExpired()); // Not expired

                Thread.sleep(300); // Sleep 300ms

                // Set a greater version (550), should update both version and timestamp
                table.setCachedTableVersion(550);
                Assertions.assertEquals(550, table.getCachedTableVersion()); // Version updated to 550
                Assertions.assertFalse(table.isCachedTableVersionExpired()); // Timestamp reset, not expired yet

                Thread.sleep(300); // Sleep another 300ms (total 600ms from first setCachedTableVersion(500), but only 300ms from setCachedTableVersion(550))
                Assertions.assertFalse(table.isCachedTableVersionExpired()); // Still not expired (300ms < 500ms TTL)

            } finally {
                ConnectContext.remove();
            }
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

        try (MockedStatic<Config> mockedConfig = Mockito.mockStatic(Config.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<VersionHelper> mockedVH = Mockito.mockStatic(VersionHelper.class, Mockito.CALLS_REAL_METHODS)) {
            mockedConfig.when(Config::isNotCloudMode).thenReturn(false);
            mockedConfig.when(Config::isCloudMode).thenReturn(true);

            mockedVH.when(() -> VersionHelper.getVersionFromMeta(
                    Mockito.any(Cloud.GetVersionRequest.class), Mockito.anyInt()))
                    .thenAnswer(invocation -> {
                        Cloud.GetVersionResponse.Builder builder = Cloud.GetVersionResponse.newBuilder();
                        builder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK).build());
                        builder.addAllVersions(batchVersions.get(callCount[0]));
                        callCount[0]++;
                        return builder.build();
                    });

            ConnectContext ctx = new ConnectContext();
            ctx.setSessionVariable(new SessionVariable());
            ctx.setThreadLocalInfo();

        // CHECKSTYLE OFF
        try {
            // Test 1: cache disabled (TTL = -1), all fetched from MS
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = -1;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assertions.assertEquals(1, callCount[0]);
                Assertions.assertEquals(Arrays.asList(10L, 20L, 30L), versions);
            }

            // Test 2: cache enabled with long TTL, all should hit cache
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 100000;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assertions.assertEquals(1, callCount[0]);
                Assertions.assertEquals(Arrays.asList(10L, 20L, 30L), versions);
            }

            // Test 3: cache disabled (TTL = 0), all fetched from MS again
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 0;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assertions.assertEquals(2, callCount[0]);
                Assertions.assertEquals(Arrays.asList(11L, 21L, 31L), versions);
            }

            // Test 4: short TTL, wait for expiration, then partially refresh
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 500;
            Thread.sleep(550);

            // refresh one table's cache so it stays hot
            OlapTable hotTable = tables.get(0);
            hotTable.setCachedTableVersion(hotTable.getCachedTableVersion());
            Assertions.assertFalse(hotTable.isCachedTableVersionExpired());
            Assertions.assertTrue(tables.get(1).isCachedTableVersionExpired());
            Assertions.assertTrue(tables.get(2).isCachedTableVersionExpired());
            {
                // batchVersions[2] = [22, 32] for the 2 expired tables
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assertions.assertEquals(3, callCount[0]);
                Assertions.assertEquals(3, versions.size());
                // hot table keeps its cached version
                Assertions.assertEquals(11L, versions.get(0).longValue());
                // expired tables get new versions from MS
                Assertions.assertEquals(22L, versions.get(1).longValue());
                Assertions.assertEquals(32L, versions.get(2).longValue());
            }

            // Test 5: all expired again, full batch fetch
            ctx.getSessionVariable().cloudTableVersionCacheTtlMs = 0;
            {
                List<Long> versions = OlapTable.getVisibleVersionInBatch(tables);
                Assertions.assertEquals(4, callCount[0]);
                Assertions.assertEquals(Arrays.asList(13L, 23L, 33L), versions);
            }
        } finally {
            ConnectContext.remove();
        }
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

            Index inv1 = new Index(7001L, "idx_icu", Lists.newArrayList("v"), IndexType.INVERTED,
                    Map.of("analyzer", "icu"), "");
            Index inv2 = new Index(7002L, "idx_bigram", Lists.newArrayList("v"), IndexType.INVERTED,
                    Map.of("analyzer", "bigram"), "");
            Index ngramBf = new Index(7003L, "idx_ngram", Lists.newArrayList("v"), IndexType.NGRAM_BF,
                    Map.of("bf_size", "256", "gram_size", "3"), "");
            olapTable.setIndexes(Lists.newArrayList(inv1, inv2, ngramBf));

            AtomicLong idGenerator = new AtomicLong(90000L);
            Env env = Mockito.mock(Env.class);
            Mockito.when(env.getNextId()).thenAnswer(inv -> idGenerator.incrementAndGet());
            ColocateTableIndex colocateTableIndex = new ColocateTableIndex();
            mockedEnv.when(Env::getCurrentColocateIndex).thenReturn(colocateTableIndex);

            SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
            Mockito.when(systemInfo.selectBackendIdsForReplicaCreation(
                    Mockito.any(), Mockito.anyMap(), Mockito.any(), Mockito.anyBoolean(), Mockito.anyBoolean()))
                    .thenReturn(Pair.of(Map.of(Tag.DEFAULT_BACKEND_TAG, List.of(60L, 61L, 62L)), TStorageMedium.HDD));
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
                    List.of(7001L, 7002L, 7003L),
                    olapTable.getIndexes().stream().map(Index::getIndexId).toList());
            Assertions.assertEquals(
                    List.of(7001L, 7002L, 7003L),
                    olapTable.getBaseIndexMeta().getIndexes().stream().map(Index::getIndexId).toList());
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
        remote.getIndexes().get(0).setProperties(Maps.newHashMap(Map.of("parser", "unicode")));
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
        localAnn.setIndexes(Lists.newArrayList(new Index(7003L, "idx_ann", Lists.newArrayList("v"), IndexType.ANN,
                Maps.newHashMap(), "")));
        localAnn.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V2);
        OlapTable remoteAnn = createStorageSchemaRestoreTable();
        remoteAnn.setIndexes(Lists.newArrayList(new Index(7003L, "idx_ann", Lists.newArrayList("v"), IndexType.ANN,
                Maps.newHashMap(), "")));
        remoteAnn.setInvertedIndexFileStorageFormat(TInvertedIndexFileStorageFormat.V3);
        Assertions.assertFalse(localAnn.hasSameStorageSchema(remoteAnn));

        // Materialized indexes with different keys types must be rejected even when columns match.
        remote = createStorageSchemaRestoreTable();
        remote.getBaseIndexMeta().setKeysType(KeysType.DUP_KEYS);
        Assertions.assertFalse(local.hasSameStorageSchema(remote));
    }

    private static OlapTable createStorageSchemaRestoreTable() {
        Database db = UnitTestUtil.createDb(10L, 20L, 30L, 40L, 50L, 60L, 1L);
        OlapTable table = (OlapTable) db.getTables().get(0);
        List<Column> columns = table.getBaseSchema(true);
        for (int i = 0; i < columns.size(); i++) {
            columns.get(i).setUniqueId(i);
        }
        table.setIndexes(Lists.newArrayList(new Index(7001L, "idx_v", Lists.newArrayList("v"), IndexType.INVERTED,
                Maps.newHashMap(Map.of("parser", "english")), "")));
        return table;
    }
}
