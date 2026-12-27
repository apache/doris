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

package org.apache.doris.mtmv;

import org.apache.doris.analysis.DistributionDesc;
import org.apache.doris.analysis.PartitionKeyDesc;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshContext.PreparedPartitionSnapshots;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class MTMVPartitionUtilTest {
    private MTMV mtmv = Mockito.mock(MTMV.class);
    private Partition p1 = Mockito.mock(Partition.class);
    private MTMVRelation relation = Mockito.mock(MTMVRelation.class);
    private BaseTableInfo baseTableInfo = Mockito.mock(BaseTableInfo.class);
    private MTMVPartitionInfo mtmvPartitionInfo = Mockito.mock(MTMVPartitionInfo.class);
    private OlapTable baseOlapTable = Mockito.mock(OlapTable.class);
    private DatabaseIf databaseIf = Mockito.mock(DatabaseIf.class);
    private CatalogIf catalogIf = Mockito.mock(CatalogIf.class);
    private MTMVSnapshotIf baseSnapshotIf = Mockito.mock(MTMVSnapshotIf.class);
    private MTMVRefreshSnapshot refreshSnapshot = Mockito.mock(MTMVRefreshSnapshot.class);
    private MockedStatic<MTMVUtil> mtmvUtilStatic;
    private MockedStatic<MTMVRefreshContext> refreshContextStatic;
    private MTMVRefreshContext context = Mockito.mock(MTMVRefreshContext.class);
    private PreparedPartitionSnapshots partitionSnapshots = Mockito.mock(PreparedPartitionSnapshots.class);
    private MTMVBaseVersions versions = Mockito.mock(MTMVBaseVersions.class);

    private Set<BaseTableInfo> baseTables = Sets.newHashSet();

    @BeforeEach
    public void setUp() throws NoSuchMethodException, SecurityException, AnalysisException {
        baseTables.add(baseTableInfo);

        mtmvUtilStatic = Mockito.mockStatic(MTMVUtil.class);
        refreshContextStatic = Mockito.mockStatic(MTMVRefreshContext.class);
        refreshContextStatic.when(() -> MTMVRefreshContext.buildContext(Mockito.any(MTMV.class), Mockito.anyMap()))
                .thenReturn(context);

        Mockito.when(mtmv.getRelation()).thenReturn(relation);

        Mockito.when(context.getMtmv()).thenReturn(mtmv);

        Mockito.when(context.getPartitionMappings()).thenReturn(Maps.newHashMap());

        Mockito.when(context.getBaseVersions()).thenReturn(versions);

        Mockito.when(context.getBaseTableSnapshotCache()).thenReturn(Maps.newHashMap());
        Mockito.when(context.prepareComparablePartitionSnapshots(Mockito.anySet())).thenReturn(partitionSnapshots);

        Mockito.when(mtmv.getPartitions()).thenReturn(Lists.newArrayList(p1));

        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet("name1"));

        Mockito.when(p1.getName()).thenReturn("name1");

        Mockito.when(mtmv.getMvPartitionInfo()).thenReturn(mtmvPartitionInfo);

        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.SELF_MANAGE);

        mtmvUtilStatic.when(() -> MTMVUtil.getTable(Mockito.any(BaseTableInfo.class)))
                .thenReturn(baseOlapTable);

        Mockito.when(baseOlapTable.needAutoRefresh()).thenReturn(true);

        Mockito.when(baseOlapTable.getTableSnapshot(Mockito.any(MTMVRefreshContext.class), Mockito.any(Optional.class)))
                .thenReturn(baseSnapshotIf);

        Mockito.when(mtmv.getRefreshSnapshot()).thenReturn(refreshSnapshot);

        Mockito.when(refreshSnapshot.equalsWithBaseTable(Mockito.anyString(), Mockito.any(BaseTableInfo.class), Mockito.any(MTMVSnapshotIf.class)))
                .thenReturn(true);

        Mockito.when(relation.getBaseTablesOneLevelAndFromView()).thenReturn(baseTables);

        Mockito.when(baseOlapTable.getPartitionSnapshot(Mockito.anyString(), Mockito.any(MTMVRefreshContext.class), Mockito.any(Optional.class)))
                .thenReturn(baseSnapshotIf);

        Mockito.when(partitionSnapshots.get(baseOlapTable, "name2"))
                .thenReturn(baseSnapshotIf);

        Mockito.when(refreshSnapshot.equalsWithPct(Mockito.anyString(), Mockito.anyString(), Mockito.any(MTMVSnapshotIf.class),
                Mockito.any(BaseTableInfo.class)))
                .thenReturn(true);

        Mockito.when(refreshSnapshot.getPctSnapshots(Mockito.anyString(), Mockito.any(BaseTableInfo.class)))
                .thenReturn(Sets.newHashSet("name2"));

        Mockito.when(baseOlapTable.getName()).thenReturn("t1");

        Mockito.when(baseOlapTable.getDatabase()).thenReturn(databaseIf);

        Mockito.when(databaseIf.getFullName()).thenReturn("db1");

        Mockito.when(databaseIf.getCatalog()).thenReturn(catalogIf);

        Mockito.when(catalogIf.getName()).thenReturn("ctl1");
    }

    @AfterEach
    public void tearDown() {
        mtmvUtilStatic.close();
        refreshContextStatic.close();
    }

    @Test
    public void partitionAlignmentUsesTheSourceColumnOfTheRefreshSnapshot() throws AnalysisException {
        MvccSnapshot pin = Mockito.mock(MvccSnapshot.class);
        Column oldColumn = new Column("old_time", ScalarType.createDatetimeV2Type(6));
        Column newColumn = new Column("new_time", ScalarType.createDatetimeV2Type(6));
        Mockito.when(baseOlapTable.getPartitionColumns(Optional.empty())).thenReturn(List.of(oldColumn));
        Mockito.when(baseOlapTable.getPartitionColumns(Optional.of(pin))).thenReturn(List.of(newColumn));
        MTMVPartitionInfo info = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE);
        info.setPctInfos(List.of(new BaseColInfo(oldColumn.getName(), new BaseTableInfo(baseOlapTable))));
        RelatedPartitionDescResult result =
                new RelatedPartitionDescResult(Map.of(new MvccTableInfo(baseOlapTable), pin));
        result.setItems(Map.of(baseOlapTable, Map.of()));
        Map<String, String> properties = Map.of(PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT, "1");
        for (MTMVRelatedPartitionDescGeneratorService generator : List.of(
                new MTMVRelatedPartitionDescSyncLimitGenerator(),
                new MTMVRelatedPartitionDescOnePartitionColGenerator())) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> generator.apply(info, properties, result, List.of(oldColumn), Map.of()));
            Assertions.assertTrue(error.getMessage().contains("old_time"));
        }
    }

    @Test
    public void testIsMTMVSyncNormal() {
        boolean mtmvSync = MTMVPartitionUtil.isMTMVSync(mtmv);
        Assertions.assertTrue(mtmvSync);
    }

    @Test
    public void testIsMTMVSyncNotSync() {
        Mockito.when(refreshSnapshot.equalsWithBaseTable(Mockito.anyString(), Mockito.any(BaseTableInfo.class), Mockito.any(MTMVSnapshotIf.class)))
                .thenReturn(false);
        boolean mtmvSync = MTMVPartitionUtil.isMTMVSync(mtmv);
        Assertions.assertFalse(mtmvSync);
    }

    @Test
    public void testIsMTMVSyncReturnsFalseWhenCatalogIsDroppedConcurrently() throws AnalysisException {
        Mockito.when(baseOlapTable.getTableSnapshot(
                        Mockito.any(MTMVRefreshContext.class), Mockito.any(Optional.class)))
                .thenThrow(new IllegalStateException("Scoped meta cache 'hive-table' is closed"));

        Assertions.assertFalse(MTMVPartitionUtil.isMTMVSync(mtmv));
    }

    @Test
    public void testIsSyncWithPartition() throws AnalysisException {
        boolean isSyncWithPartition = MTMVPartitionUtil.isSyncWithPartitions(
                context, partitionSnapshots, "name1", Sets.newHashSet("name2"), baseOlapTable);
        Assertions.assertTrue(isSyncWithPartition);
    }

    @Test
    public void testIsSyncWithPartitionNotEqual() throws AnalysisException {
        Mockito.when(refreshSnapshot.getPctSnapshots(Mockito.anyString(), Mockito.any(BaseTableInfo.class)))
                .thenReturn(Sets.newHashSet("name2", "name3"));
        boolean isSyncWithPartition = MTMVPartitionUtil.isSyncWithPartitions(
                context, partitionSnapshots, "name1", Sets.newHashSet("name2"), baseOlapTable);
        Assertions.assertFalse(isSyncWithPartition);
    }

    @Test
    public void testIsSyncWithPartitionNotSync() throws AnalysisException {
        Mockito.when(refreshSnapshot.equalsWithPct(Mockito.anyString(), Mockito.anyString(), Mockito.any(MTMVSnapshotIf.class),
                Mockito.any(BaseTableInfo.class)))
                .thenReturn(false);
        boolean isSyncWithPartition = MTMVPartitionUtil.isSyncWithPartitions(
                context, partitionSnapshots, "name1", Sets.newHashSet("name2"), baseOlapTable);
        Assertions.assertFalse(isSyncWithPartition);
    }

    @Test
    public void testIsMTMVPartitionSyncWithImmutableExcludedTriggerTables() throws AnalysisException {
        Map<MTMVRelatedTableIf, Set<String>> partitionMappings = Maps.newHashMap();
        partitionMappings.put(baseOlapTable, Sets.newHashSet("name2"));
        Mockito.when(context.getByPartitionName("name1")).thenReturn(partitionMappings);
        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);
        Mockito.when(mtmvPartitionInfo.getPctTables()).thenReturn(Sets.newHashSet(baseOlapTable));

        Set<TableNameInfo> excludedTriggerTables = ImmutableSet.of();
        boolean isMTMVPartitionSync = MTMVPartitionUtil.isMTMVPartitionSync(
                context, partitionSnapshots, "name1", baseTables, excludedTriggerTables);

        Assertions.assertTrue(isMTMVPartitionSync);
        Assertions.assertTrue(excludedTriggerTables.isEmpty());
    }

    @Test
    public void testGeneratePartitionName() {
        List<List<PartitionValue>> inValues = Lists.newArrayList();
        inValues.add(Lists.newArrayList(new PartitionValue("20201010 01:01:01"), new PartitionValue("value12")));
        inValues.add(Lists.newArrayList(new PartitionValue("value21"), new PartitionValue("value22")));
        PartitionKeyDesc inDesc = PartitionKeyDesc.createIn(inValues);
        String inName = MTMVPartitionUtil.generatePartitionName(inDesc);
        Assertions.assertEquals("p_20201010010101_value12_value21_value22", inName);

        PartitionKeyDesc rangeDesc = PartitionKeyDesc.createFixed(
                Lists.newArrayList(new PartitionValue(1L)),
                Lists.newArrayList(new PartitionValue(2L))
        );
        String rangeName = MTMVPartitionUtil.generatePartitionName(rangeDesc);
        Assertions.assertEquals("p_1_2", rangeName);
    }

    @Test
    public void testGeneratePartitionNameFromDateTimeV2Range() throws AnalysisException {
        List<Column> columns = Lists.newArrayList(
                new Column("ts", ScalarType.createDatetimeV2Type(6)));
        PartitionKey lower = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue("2024-10-26 00:00:00")), columns);
        PartitionKey upper = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue("2024-10-27 00:00:00")), columns);
        PartitionKeyDesc rangeDesc = new RangePartitionItem(Range.closedOpen(lower, upper)).toPartitionKeyDesc();

        Assertions.assertEquals(0, ((ScalarType) lower.getKeys().get(0).getType()).getScalarScale());
        Assertions.assertEquals(PartitionKeyDesc.createFixed(
                        Lists.newArrayList(new PartitionValue("2024-10-26 00:00:00")),
                        Lists.newArrayList(new PartitionValue("2024-10-27 00:00:00"))),
                rangeDesc);
        Assertions.assertEquals("p_20241026000000_20241027000000",
                MTMVPartitionUtil.generatePartitionName(rangeDesc));

        lower = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue("2024-10-26 00:00:00.123000")), columns);
        upper = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue("2024-10-27 00:00:00.654000")), columns);
        rangeDesc = new RangePartitionItem(Range.closedOpen(lower, upper)).toPartitionKeyDesc();

        Assertions.assertEquals(3, ((ScalarType) lower.getKeys().get(0).getType()).getScalarScale());
        Assertions.assertEquals("p_20241026000000123_20241027000000654",
                MTMVPartitionUtil.generatePartitionName(rangeDesc));

        columns = Lists.newArrayList(new Column("ts", ScalarType.createTimeStampNsType()));
        lower = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue("2024-10-26 00:00:00.000000000")), columns);
        upper = PartitionKey.createPartitionKey(
                Lists.newArrayList(new PartitionValue("2024-10-27 00:00:00.000000000")), columns);
        rangeDesc = new RangePartitionItem(Range.closedOpen(lower, upper)).toPartitionKeyDesc();

        Assertions.assertEquals("p_20241026000000000000000_20241027000000000000000",
                MTMVPartitionUtil.generatePartitionName(rangeDesc));
    }

    @Test
    public void testGeneratePartitionNameAvoidsUnicodeAndPunctuationCollisions() {
        PartitionKeyDesc beijing = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("北京"))));
        PartitionKeyDesc shanghai = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("上海"))));
        PartitionKeyDesc emptyStr = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue(""))));
        PartitionKeyDesc dash = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("a-b"))));
        PartitionKeyDesc slash = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("a/b"))));
        PartitionKeyDesc underscore = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("a_b"))));
        PartitionKeyDesc plain = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("ab"))));

        Set<String> names = Sets.newHashSet(
                MTMVPartitionUtil.generatePartitionName(beijing),
                MTMVPartitionUtil.generatePartitionName(shanghai),
                MTMVPartitionUtil.generatePartitionName(emptyStr),
                MTMVPartitionUtil.generatePartitionName(dash),
                MTMVPartitionUtil.generatePartitionName(slash),
                MTMVPartitionUtil.generatePartitionName(underscore),
                MTMVPartitionUtil.generatePartitionName(plain));
        Assertions.assertEquals(7, names.size(), "all distinct list partition values must produce unique names");
        for (String name : names) {
            Assertions.assertTrue(name.length() <= 50, "partition name exceeds max length: " + name);
            Assertions.assertTrue(name.matches("p_[a-zA-Z0-9_]+"), "invalid partition name: " + name);
        }
        // Deterministic across repeated calls
        Assertions.assertEquals(
                MTMVPartitionUtil.generatePartitionName(beijing),
                MTMVPartitionUtil.generatePartitionName(beijing));

        // Unique name fallback when two distinct values share the same readable name
        PartitionKeyDesc spaced = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("20201010 01:01:01"))));
        PartitionKeyDesc compact = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("20201010010101"))));
        Set<String> used = Sets.newHashSet();
        String first = MTMVPartitionUtil.generateUniquePartitionName(spaced, used);
        used.add(first);
        String second = MTMVPartitionUtil.generateUniquePartitionName(compact, used);
        Assertions.assertNotEquals(first, second);
        Assertions.assertTrue(second.length() <= 50);

        // ISO DATE and DATETIME LIST partitions preserve existing readable names without hashing
        PartitionKeyDesc dateList = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("2024-01-01"))));
        PartitionKeyDesc dtList = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("2024-01-01 00:00:00"))));
        Assertions.assertEquals("p_20240101", MTMVPartitionUtil.generatePartitionName(dateList));
        Assertions.assertEquals("p_20240101000000", MTMVPartitionUtil.generatePartitionName(dtList));

        // Over-50-char truncation with trailing underscore (baseName length > 38 && endsWith("_"))
        String longAscii = "a".repeat(38);
        PartitionKeyDesc longWithUnicode = PartitionKeyDesc.createIn(Arrays.asList(
                Collections.singletonList(new PartitionValue(longAscii)),
                Collections.singletonList(new PartitionValue("北京"))));
        String truncatedName = MTMVPartitionUtil.generatePartitionName(longWithUnicode);
        Assertions.assertTrue(truncatedName.length() <= 50,
                "truncated name exceeds 50 chars: " + truncatedName + " (" + truncatedName.length() + ")");

        // Length-only hashing trigger: 49 ASCII letters produce a 51-char base ("p_" + 49) without
        // needing disambiguation for punctuation or Unicode.
        PartitionKeyDesc longAsciiOnly = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("a".repeat(49)))));
        String longAsciiName = MTMVPartitionUtil.generatePartitionName(longAsciiOnly);
        Assertions.assertEquals(50, longAsciiName.length(),
                "expected 50-char hashed name for 49-letter ASCII value: " + longAsciiName);
        Assertions.assertTrue(longAsciiName.matches("p_a+__[0-9a-f]{12}"),
                "expected length-triggered hash suffix: " + longAsciiName);

        // Hashed Unicode-only name uses p__<hash>, so an ASCII key equal to <hash> generates p_<hash> and never collides
        String beijingName = MTMVPartitionUtil.generatePartitionName(beijing);
        Assertions.assertTrue(beijingName.matches("p__[0-9a-f]{12}"),
                "expected p__<hash> for Unicode-only value: " + beijingName);
        String hashOnlyAscii = beijingName.substring("p__".length());
        PartitionKeyDesc asciiEqualToHash = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue(hashOnlyAscii))));
        Assertions.assertEquals("p_" + hashOnlyAscii, MTMVPartitionUtil.generatePartitionName(asciiEqualToHash));
        Assertions.assertNotEquals(beijingName, MTMVPartitionUtil.generatePartitionName(asciiEqualToHash));

        // Numeric suffix fallback on a 50-char candidate must truncate before appending "_1" / "_2"
        Set<String> crowdedLong = Sets.newHashSet(longAsciiName);
        String longSuffix1 = MTMVPartitionUtil.generateUniquePartitionName(longAsciiOnly, crowdedLong);
        Assertions.assertTrue(longSuffix1.endsWith("_1"), "expected _1 suffix: " + longSuffix1);
        Assertions.assertEquals(50, longSuffix1.length(),
                "expected 50-char truncated name with _1 suffix: " + longSuffix1);
        crowdedLong.add(longSuffix1);
        String longSuffix2 = MTMVPartitionUtil.generateUniquePartitionName(longAsciiOnly, crowdedLong);
        Assertions.assertTrue(longSuffix2.endsWith("_2"), "expected _2 suffix: " + longSuffix2);
        Assertions.assertEquals(50, longSuffix2.length(),
                "expected 50-char truncated name with _2 suffix: " + longSuffix2);

        // Numeric suffix fallback (_1, _2) when both candidate and hashed name already exist
        Set<String> crowded = Sets.newHashSet();
        String baseCand = MTMVPartitionUtil.generatePartitionName(plain);
        crowded.add(baseCand);
        String hashedCand = MTMVPartitionUtil.generateUniquePartitionName(plain, crowded);
        crowded.add(hashedCand);
        String suffix1 = MTMVPartitionUtil.generateUniquePartitionName(plain, crowded);
        Assertions.assertTrue(suffix1.endsWith("_1"), "expected _1 suffix: " + suffix1);
        Assertions.assertTrue(suffix1.length() <= 50);
        crowded.add(suffix1);
        String suffix2 = MTMVPartitionUtil.generateUniquePartitionName(plain, crowded);
        Assertions.assertTrue(suffix2.endsWith("_2"), "expected _2 suffix: " + suffix2);
        Assertions.assertTrue(suffix2.length() <= 50);
    }

    @Test
    public void testGetShouldExistPartitionNamesPreservesStoredNames() throws AnalysisException {
        PartitionKeyDesc legacyDash = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("a-b"))));
        PartitionKeyDesc compactDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("20261101"))));
        PartitionKeyDesc dashedDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("2026-11-01"))));
        PartitionKeyDesc droppedDesc = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("old"))));

        // Stored MV keeps pre-upgrade name "p_ab" for ('a-b') and "p_20261101" for ('20261101'),
        // plus "p_old" which has been dropped from the base table.
        Map<String, PartitionKeyDesc> liveDescs = Maps.newHashMap();
        liveDescs.put("p_ab", legacyDash);
        liveDescs.put("p_20261101", compactDate);
        liveDescs.put("p_old", droppedDesc);

        MTMV mockMv = Mockito.mock(MTMV.class);
        MTMVPartitionInfo mvPartInfo = Mockito.mock(MTMVPartitionInfo.class);
        Mockito.when(mockMv.generateMvPartitionDescs()).thenReturn(liveDescs);
        Mockito.when(mockMv.getMvPartitionInfo()).thenReturn(mvPartInfo);
        Mockito.when(mockMv.getMvProperties()).thenReturn(Maps.newHashMap());
        Mockito.when(mockMv.getPartitionColumns()).thenReturn(Lists.newArrayList());

        Map<PartitionKeyDesc, Map<MTMVRelatedTableIf, Set<String>>> relatedDescs = Maps.newHashMap();
        relatedDescs.put(legacyDash, Maps.newHashMap());
        relatedDescs.put(compactDate, Maps.newHashMap());
        relatedDescs.put(dashedDate, Maps.newHashMap());

        try (MockedStatic<MTMVPartitionUtil> utilStatic = Mockito.mockStatic(
                MTMVPartitionUtil.class, Mockito.CALLS_REAL_METHODS)) {
            utilStatic.when(() -> MTMVPartitionUtil.generateRelatedPartitionDescs(
                    Mockito.eq(mvPartInfo), Mockito.anyMap(), Mockito.anyList(), Mockito.anyMap()))
                    .thenReturn(relatedDescs);

            Set<String> shouldExist = MTMVPartitionUtil.getShouldExistPartitionNames(mockMv);
            Assertions.assertEquals(3, shouldExist.size());
            Assertions.assertTrue(shouldExist.contains("p_ab"),
                    "surviving legacy partition name must be preserved: " + shouldExist);
            Assertions.assertTrue(shouldExist.contains("p_20261101"),
                    "surviving partition name must be preserved: " + shouldExist);
            Assertions.assertFalse(shouldExist.contains("p_old"),
                    "dropped partition name must be excluded: " + shouldExist);
            String expectedNewName = MTMVPartitionUtil.generateUniquePartitionName(
                    dashedDate, Sets.newHashSet("p_ab", "p_20261101"));
            Assertions.assertTrue(shouldExist.contains(expectedNewName),
                    "missing colliding descriptor must reserve fallback name " + expectedNewName + ": " + shouldExist);
        }
    }

    @Test
    public void testResolvePartitionNameForAddIdempotentAndCollisionFallback() {
        PartitionKeyDesc dashedDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("2026-11-01"))));
        PartitionKeyDesc compactDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("20261101"))));

        MTMV mockMv = Mockito.mock(MTMV.class);
        PartitionInfo partInfo = Mockito.mock(PartitionInfo.class);
        Mockito.when(mockMv.getPartitionInfo()).thenReturn(partInfo);

        // 1. Free candidate: returns primary name without copying all partition names
        Mockito.when(mockMv.checkPartitionNameExist("p_20261101")).thenReturn(false);
        Assertions.assertEquals("p_20261101", MTMVPartitionUtil.resolvePartitionNameForAdd(mockMv, dashedDate));
        Mockito.verify(mockMv, Mockito.never()).getPartitionNames();

        // 2. Occupied by the SAME descriptor: idempotent null
        Partition existingPart = Mockito.mock(Partition.class);
        PartitionItem existingItem = Mockito.mock(PartitionItem.class);
        Mockito.when(existingPart.getId()).thenReturn(100L);
        Mockito.when(existingItem.toPartitionKeyDesc()).thenReturn(dashedDate);
        Mockito.when(mockMv.checkPartitionNameExist("p_20261101")).thenReturn(true);
        Mockito.when(mockMv.getPartition("p_20261101", false)).thenReturn(existingPart);
        Map<Long, PartitionItem> idToItem = Maps.newHashMap();
        idToItem.put(100L, existingItem);
        Mockito.when(partInfo.getIdToItem(false)).thenReturn(idToItem);
        Assertions.assertNull(MTMVPartitionUtil.resolvePartitionNameForAdd(mockMv, dashedDate));

        // 3. Occupied by a DIFFERENT descriptor: allocates fallback hashed name
        String expectedFallback = MTMVPartitionUtil.generateUniquePartitionName(
                compactDate, Sets.newHashSet("p_20261101"));
        Mockito.when(mockMv.checkPartitionNameExist(expectedFallback)).thenReturn(false);
        Assertions.assertEquals(expectedFallback, MTMVPartitionUtil.resolvePartitionNameForAdd(mockMv, compactDate));

        // 4. Fallback name also occupied by the SAME descriptor: idempotent null
        Partition fallbackPart = Mockito.mock(Partition.class);
        PartitionItem fallbackItem = Mockito.mock(PartitionItem.class);
        Mockito.when(fallbackPart.getId()).thenReturn(200L);
        Mockito.when(fallbackItem.toPartitionKeyDesc()).thenReturn(compactDate);
        Mockito.when(mockMv.checkPartitionNameExist(expectedFallback)).thenReturn(true);
        Mockito.when(mockMv.getPartition(expectedFallback, false)).thenReturn(fallbackPart);
        idToItem.put(200L, fallbackItem);
        Assertions.assertNull(MTMVPartitionUtil.resolvePartitionNameForAdd(mockMv, compactDate));
    }

    @Test
    public void testAddPartitionRetriesOnConcurrentNameConflict() throws DdlException {
        PartitionKeyDesc dashedDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("2026-11-01"))));
        PartitionKeyDesc compactDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("20261101"))));
        String expectedFallback = MTMVPartitionUtil.generateUniquePartitionName(
                compactDate, Sets.newHashSet("p_20261101"));

        MTMV mockMv = Mockito.mock(MTMV.class);
        Database mockDb = Mockito.mock(Database.class);
        PartitionInfo partInfo = Mockito.mock(PartitionInfo.class);
        DistributionInfo distInfo = Mockito.mock(DistributionInfo.class);
        DistributionDesc distDesc = Mockito.mock(DistributionDesc.class);
        DistributionDescriptor distDescriptor = Mockito.mock(DistributionDescriptor.class);
        Mockito.when(mockMv.getDatabase()).thenReturn(mockDb);
        Mockito.when(mockMv.getName()).thenReturn("mv_test");
        Mockito.when(mockDb.getTableNullable("mv_test")).thenReturn(mockMv);
        Mockito.when(mockMv.getPartitionInfo()).thenReturn(partInfo);
        Mockito.when(mockMv.getDefaultDistributionInfo()).thenReturn(distInfo);
        Mockito.when(distInfo.toDistributionDesc()).thenReturn(distDesc);
        Mockito.when(distDesc.toDistributionDescriptor()).thenReturn(distDescriptor);

        // First read sees p_20261101 free; before catalog add publishes, another worker claims
        // p_20261101 for a DIFFERENT key ('2026-11-01'). Retry must allocate expectedFallback.
        Partition otherPart = Mockito.mock(Partition.class);
        PartitionItem otherItem = Mockito.mock(PartitionItem.class);
        Mockito.when(otherPart.getId()).thenReturn(101L);
        Mockito.when(otherItem.toPartitionKeyDesc()).thenReturn(dashedDate);
        Mockito.when(mockMv.checkPartitionNameExist("p_20261101")).thenReturn(false, true);
        Mockito.when(mockMv.checkPartitionNameExist(expectedFallback)).thenReturn(false);
        Mockito.when(mockMv.getPartition("p_20261101", false)).thenReturn(otherPart);
        Mockito.when(partInfo.getIdToItem(false)).thenReturn(Collections.singletonMap(101L, otherItem));

        Env mockEnv = Mockito.mock(Env.class);
        List<String> attemptedNames = Lists.newArrayList();
        Mockito.doAnswer(inv -> {
            AddPartitionOp op = inv.getArgument(2);
            Assertions.assertFalse(op.getSingeRangePartitionDesc().isSetIfNotExists());
            String name = op.getSingeRangePartitionDesc().getPartitionName();
            attemptedNames.add(name);
            if ("p_20261101".equals(name)) {
                throw new DdlException("Duplicate partition name p_20261101", ErrorCode.ERR_SAME_NAME_PARTITION);
            }
            return null;
        }).when(mockEnv).addPartition(Mockito.eq(mockDb), Mockito.eq("mv_test"), Mockito.any(AddPartitionOp.class),
                Mockito.eq(false), Mockito.eq(0L), Mockito.eq(true), Mockito.isNull());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);
            MTMVPartitionUtil.addPartition(mockMv, compactDate);
        }
        Assertions.assertEquals(Arrays.asList("p_20261101", expectedFallback), attemptedNames);
    }

    @Test
    public void testAddPartitionExitsWhenMtmvReplaced() throws DdlException {
        PartitionKeyDesc compactDate = PartitionKeyDesc.createIn(
                Collections.singletonList(Collections.singletonList(new PartitionValue("20261101"))));

        MTMV staleMv = Mockito.mock(MTMV.class);
        MTMV replacementMv = Mockito.mock(MTMV.class);
        Database mockDb = Mockito.mock(Database.class);
        DistributionInfo distInfo = Mockito.mock(DistributionInfo.class);
        DistributionDesc distDesc = Mockito.mock(DistributionDesc.class);
        DistributionDescriptor distDescriptor = Mockito.mock(DistributionDescriptor.class);
        Mockito.when(staleMv.getDatabase()).thenReturn(mockDb);
        Mockito.when(staleMv.getName()).thenReturn("mv_test");
        Mockito.when(staleMv.checkPartitionNameExist("p_20261101")).thenReturn(false);
        Mockito.when(staleMv.getDefaultDistributionInfo()).thenReturn(distInfo);
        Mockito.when(distInfo.toDistributionDesc()).thenReturn(distDesc);
        Mockito.when(distDesc.toDistributionDescriptor()).thenReturn(distDescriptor);

        // Before Env.addPartition, staleMv is still registered; by the time ERR_SAME_NAME_PARTITION is caught,
        // mv_test has been replaced by replacementMv. addPartition must exit instead of retrying infinitely.
        Mockito.when(mockDb.getTableNullable("mv_test")).thenReturn(staleMv, replacementMv);

        Env mockEnv = Mockito.mock(Env.class);
        Mockito.doThrow(new DdlException("Duplicate partition name p_20261101", ErrorCode.ERR_SAME_NAME_PARTITION))
                .when(mockEnv).addPartition(Mockito.eq(mockDb), Mockito.eq("mv_test"), Mockito.any(AddPartitionOp.class),
                        Mockito.eq(false), Mockito.eq(0L), Mockito.eq(true), Mockito.isNull());

        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);
            Assertions.assertThrows(DdlException.class,
                    () -> MTMVPartitionUtil.addPartition(staleMv, compactDate));
        }
        Mockito.verify(mockEnv, Mockito.times(1)).addPartition(
                Mockito.eq(mockDb), Mockito.eq("mv_test"), Mockito.any(AddPartitionOp.class),
                Mockito.eq(false), Mockito.eq(0L), Mockito.eq(true), Mockito.isNull());
    }

    @Test
    public void testIsTableExcluded() {
        Set<TableNameInfo> excludedTriggerTables = Sets.newHashSet(new TableNameInfo("table1"));
        Assertions.assertTrue(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db1", "table1")));
        Assertions.assertTrue(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db2", "table1")));
        Assertions.assertTrue(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl2", "db1", "table1")));
        Assertions.assertFalse(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db1", "table2")));

        excludedTriggerTables = Sets.newHashSet(new TableNameInfo("db1.table1"));
        Assertions.assertTrue(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db1", "table1")));
        Assertions.assertFalse(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db2", "table1")));
        Assertions.assertTrue(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl2", "db1", "table1")));
        Assertions.assertFalse(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db1", "table2")));

        excludedTriggerTables = Sets.newHashSet(new TableNameInfo("ctl1.db1.table1"));
        Assertions.assertTrue(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db1", "table1")));
        Assertions.assertFalse(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db2", "table1")));
        Assertions.assertFalse(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl2", "db1", "table1")));
        Assertions.assertFalse(
                MTMVPartitionUtil.isTableExcluded(excludedTriggerTables, new TableNameInfo("ctl1", "db1", "table2")));
    }

    @Test
    public void testIsTableNamelike() {
        TableNameInfo tableNameToCheck = new TableNameInfo("ctl1", "db1", "table1");
        Assertions.assertTrue(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("table1"), tableNameToCheck));
        Assertions.assertTrue(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("db1.table1"), tableNameToCheck));
        Assertions.assertTrue(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("ctl1.db1.table1"), tableNameToCheck));
        Assertions.assertFalse(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("ctl1.table1"), tableNameToCheck));
        Assertions.assertFalse(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("ctl1.db2.table1"), tableNameToCheck));
        Assertions.assertFalse(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("ctl1.db1.table2"), tableNameToCheck));
        Assertions.assertFalse(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("ctl2.db1.table1"), tableNameToCheck));
        Assertions.assertFalse(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("db1"), tableNameToCheck));
        Assertions.assertFalse(MTMVPartitionUtil.isTableNamelike(new TableNameInfo("ctl1"), tableNameToCheck));
    }

    @Test
    public void testGenerateRelatedBasePartitionIdsWithoutSyncLimit() throws AnalysisException {
        // Without partition_sync_limit the MV mirrors every base partition, so the incremental
        // delta has nothing to restrict and must be left alone.
        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);
        Mockito.when(mtmv.getMvProperties()).thenReturn(Maps.newHashMap());
        Assertions.assertFalse(MTMVPartitionUtil.generateRelatedBasePartitionIds(mtmv).isPresent());
    }

    @Test
    public void testGenerateRelatedBasePartitionIdsOnSelfManageMv() throws AnalysisException {
        // setUp leaves the mocked MV on SELF_MANAGE: it decides its own partitions, so there is no
        // base partition mapping to restrict the delta to.
        Assertions.assertFalse(MTMVPartitionUtil.generateRelatedBasePartitionIds(mtmv).isPresent());
    }

    @Test
    public void testGenerateRelatedBasePartitionIdsWithoutMvPartitionInfo() throws AnalysisException {
        MTMV mvWithoutPartitionInfo = Mockito.mock(MTMV.class);
        Assertions.assertFalse(
                MTMVPartitionUtil.generateRelatedBasePartitionIds(mvWithoutPartitionInfo).isPresent());
    }

    @Test
    public void testGetBaseVersionsUsesMappedPartitions() throws AnalysisException {
        Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings = Maps.newHashMap();
        partitionMappings.put("mv1", pctMapping("p1"));

        assertFetchedPartitionNames(partitionMappings, Sets.newHashSet("p1", "p2", "p3"),
                Sets.newHashSet("p1"));
    }

    @Test
    public void testGetBaseVersionsDeduplicatesMappedPartitions() throws AnalysisException {
        Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings = Maps.newHashMap();
        partitionMappings.put("mv1", pctMapping("p1", "p2"));
        partitionMappings.put("mv2", pctMapping("p2", "p3"));

        assertFetchedPartitionNames(partitionMappings, Sets.newHashSet("p1", "p2", "p3", "p4"),
                Sets.newHashSet("p1", "p2", "p3"));
    }

    @Test
    public void testGetBaseVersionsUsesAllFullyMappedPartitions() throws AnalysisException {
        Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings = Maps.newHashMap();
        partitionMappings.put("mv1", pctMapping("p1", "p2", "p3"));

        assertFetchedPartitionNames(partitionMappings, Sets.newHashSet("p1", "p2", "p3"),
                Sets.newHashSet("p1", "p2", "p3"));
    }

    @Test
    public void testGetTableSnapshotFromContext() throws AnalysisException {
        Map<BaseTableInfo, MTMVSnapshotIf> cache = Maps.newHashMap();
        Mockito.when(context.getBaseTableSnapshotCache()).thenReturn(cache);
        Assertions.assertTrue(cache.isEmpty());
        MTMVPartitionUtil.getTableSnapshotFromContext(baseOlapTable, context);
        Assertions.assertEquals(1, cache.size());
        Assertions.assertEquals(baseSnapshotIf, cache.values().iterator().next());
    }

    private Map<MTMVRelatedTableIf, Set<String>> pctMapping(String... partitionNames) {
        Map<MTMVRelatedTableIf, Set<String>> mapping = Maps.newHashMap();
        mapping.put(baseOlapTable, Sets.newHashSet(partitionNames));
        return mapping;
    }

    private void assertFetchedPartitionNames(
            Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMappings,
            Set<String> allPartitionNames, Set<String> expectedPartitionNames) throws AnalysisException {
        Mockito.when(mtmv.getRelation()).thenReturn(null);
        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);
        Mockito.when(mtmvPartitionInfo.getPctTables()).thenReturn(Sets.newHashSet(baseOlapTable));

        Map<String, Partition> partitions = Maps.newHashMap();
        long visibleVersion = 1;
        for (String partitionName : allPartitionNames) {
            Partition partition = Mockito.mock(Partition.class);
            Mockito.when(partition.getName()).thenReturn(partitionName);
            Mockito.when(partition.getVisibleVersion()).thenReturn(visibleVersion++);
            Mockito.when(baseOlapTable.getPartitionOrAnalysisException(partitionName)).thenReturn(partition);
            partitions.put(partitionName, partition);
        }
        Mockito.when(baseOlapTable.getPartitions()).thenReturn(partitions.values());

        List<Set<String>> versionRequests = Lists.newArrayList();
        try (MockedStatic<Partition> partitionStatic = Mockito.mockStatic(Partition.class, Mockito.CALLS_REAL_METHODS)) {
            partitionStatic.when(() -> Partition.getVisibleVersions(Mockito.anyList())).thenAnswer(invocation -> {
                List<? extends Partition> requestedPartitions = invocation.getArgument(0);
                Set<String> requestedPartitionNames = Sets.newHashSet();
                List<Long> visibleVersions = Lists.newArrayList();
                for (Partition partition : requestedPartitions) {
                    requestedPartitionNames.add(partition.getName());
                    visibleVersions.add(partition.getVisibleVersion());
                }
                versionRequests.add(requestedPartitionNames);
                return visibleVersions;
            });

            Assertions.assertEquals(expectedPartitionNames,
                    MTMVPartitionUtil.getBaseVersions(mtmv, partitionMappings)
                            .getPartitionVersions(baseOlapTable).keySet());
        }
        Assertions.assertEquals(1, versionRequests.size());
        Assertions.assertEquals(expectedPartitionNames, versionRequests.get(0));
        Mockito.verify(baseOlapTable, Mockito.never()).getPartitions();
    }
}
