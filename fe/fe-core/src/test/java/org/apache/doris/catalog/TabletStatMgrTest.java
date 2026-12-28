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

import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudFEVersionSynchronizer;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.catalog.CloudReplica;
import org.apache.doris.cloud.catalog.CloudTablet;
import org.apache.doris.cloud.proto.Cloud.CommitTxnResponse;
import org.apache.doris.cloud.proto.Cloud.GetTabletStatsRequest;
import org.apache.doris.cloud.proto.Cloud.GetTabletStatsResponse;
import org.apache.doris.cloud.proto.Cloud.MetaServiceCode;
import org.apache.doris.cloud.proto.Cloud.MetaServiceResponseStatus;
import org.apache.doris.cloud.proto.Cloud.TabletIndexPB;
import org.apache.doris.cloud.proto.Cloud.TabletStatsPB;
import org.apache.doris.cloud.proto.Cloud.TxnInfoPB;
import org.apache.doris.cloud.transaction.CloudGlobalTransactionMgr;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TCloudVersionInfo;
import org.apache.doris.thrift.TFrontendSyncCloudVersionRequest;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class TabletStatMgrTest {
    @Test
    public void testLocalChangelogReportsPreserveUnknownAndReplaceRetainedCount() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        MaterializedIndex changelog = createTable(catalog);
        OlapTable table = (OlapTable) catalog.getDbNullable(10L).getTableNullable(20L);
        MaterializedIndex base = table.getPartition(30L).getBaseIndex();
        LocalReplica baseReplica = localReplica(100L, 10L, true);
        LocalTablet baseTablet = new LocalTablet(100L);
        baseTablet.addReplica(baseReplica, true);
        base.addTablet(baseTablet, null, true);
        LocalReplica reportedReplica = localReplica(200L, 8L, false);
        LocalReplica defaultReplica = localReplica(201L, 0L, false);
        LocalReplica otherTabletReplica = localReplica(300L, 0L, false);
        LocalTablet first = new LocalTablet(200L);
        first.addReplica(reportedReplica, true);
        first.addReplica(defaultReplica, true);
        LocalTablet second = new LocalTablet(300L);
        second.addReplica(otherTabletReplica, true);
        changelog.addTablet(first, null, true);
        changelog.addTablet(second, null, true);
        changelog.setRowCount(12L);
        SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
        Mockito.when(systemInfo.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of());
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            env.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);
            TabletStatMgr manager = new TabletStatMgr();
            manager.runAfterCatalogReady();
            Assertions.assertEquals(12L, changelog.getRowCount());
            Assertions.assertFalse(changelog.getRowCountReported());

            reportedReplica.updateRowCountReport(8L, 2L);
            manager.runAfterCatalogReady();
            Assertions.assertEquals(8L, changelog.getRowCount());
            Assertions.assertFalse(changelog.getRowCountReported());
            Assertions.assertEquals(10L, base.getRowCount());

            // Pick one reported replica per tablet, preserving the existing minimum-row policy.
            defaultReplica.updateRowCountReport(3L, 2L);
            otherTabletReplica.updateRowCountReport(4L, 2L);
            manager.runAfterCatalogReady();
            Assertions.assertEquals(7L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());
            defaultReplica.setRowCount(0L);
            manager.runAfterCatalogReady();
            Assertions.assertEquals(7L, changelog.getRowCount());

            // Replica current versions advance at publish, independently of the row-count report.
            table.getPartition(30L).setVisibleVersionAndTime(3L, 200L);
            reportedReplica.updateVersion(3L);
            defaultReplica.updateVersion(3L);
            otherTabletReplica.updateVersion(3L);
            changelog.addChangelogRowsFromPublish(3L, 10L);
            Assertions.assertEquals(17L, changelog.getRowCount());
            manager.runAfterCatalogReady();
            Assertions.assertEquals(7L, changelog.getRowCount());
            reportedReplica.updateRowCountReport(8L, 3L);
            manager.runAfterCatalogReady();
            // Select the freshest report for the first tablet. Its version-3 rows already
            // include part of the publish, so the mixed aggregate cannot add that delta again.
            Assertions.assertEquals(12L, changelog.getRowCount());

            // A later retained count can decrease after TTL, including a known empty index.
            reportedReplica.updateRowCountReport(0L, 3L);
            defaultReplica.updateRowCountReport(0L, 3L);
            otherTabletReplica.updateRowCountReport(0L, 3L);
            manager.runAfterCatalogReady();
            Assertions.assertEquals(0L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());

            // No replica currently qualifies after the partition version advances.
            table.getPartition(30L).setVisibleVersionAndTime(4L, 300L);
            manager.runAfterCatalogReady();
            Assertions.assertEquals(0L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());
        }
    }

    @Test
    public void testCloudChangelogNeedsValidRowsAndAllowsPartialAndEmptyReports() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        MaterializedIndex changelog = createTable(catalog);
        CloudReplica firstReplica = cloudReplica(200L);
        CloudReplica secondReplica = cloudReplica(300L);
        CloudTablet first = new CloudTablet(200L);
        first.addReplica(firstReplica, true);
        CloudTablet second = new CloudTablet(300L);
        second.addReplica(secondReplica, true);
        changelog.addTablet(first, null, true);
        changelog.addTablet(second, null, true);
        changelog.setRowCount(12L);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        Mockito.when(invertedIndex.getReplicasByTabletId(200L)).thenReturn(Collections.singletonList(firstReplica));
        Mockito.when(invertedIndex.getReplicasByTabletId(300L)).thenReturn(Collections.singletonList(secondReplica));
        Method aggregate = CloudTabletStatMgr.class.getDeclaredMethod("updateStatInfo", List.class);
        aggregate.setAccessible(true);
        Method update = CloudTabletStatMgr.class.getDeclaredMethod("updateTabletStat",
                GetTabletStatsResponse.class, boolean.class);
        update.setAccessible(true);
        int oldStatsVersion = Config.cloud_get_tablet_stats_version;
        Config.cloud_get_tablet_stats_version = 1;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            env.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);
            CloudTabletStatMgr manager = new CloudTabletStatMgr();
            changelog.setRowCount(-1L);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(-1L, changelog.getRowCount());
            Assertions.assertFalse(changelog.getRowCountReported());
            changelog.setRowCount(12L);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(12L, changelog.getRowCount());
            Assertions.assertFalse(changelog.getRowCountReported());

            // An older response without num_rows conveys no row-count information.
            update.invoke(manager, GetTabletStatsResponse.newBuilder().addTabletStats(
                    TabletStatsPB.newBuilder().setIdx(TabletIndexPB.newBuilder().setTabletId(200L))).build(), false);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertFalse(firstReplica.isRowCountReported());
            Assertions.assertEquals(12L, changelog.getRowCount());
            Assertions.assertFalse(changelog.getRowCountReported());

            update.invoke(manager, cloudRows(200L, 8L), true);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(8L, changelog.getRowCount());
            Assertions.assertFalse(changelog.getRowCountReported());

            update.invoke(manager, cloudRows(300L, 4L), false);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(12L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());

            changelog.addChangelogRows(4L, 10L);
            Assertions.assertEquals(22L, changelog.getRowCount());
            update.invoke(manager, cloudRows(200L, 0L, 3L), false);
            update.invoke(manager, cloudRows(300L, 0L, 3L), false);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(0L, changelog.getRowCount());
            update.invoke(manager, cloudRows(200L, 0L, 4L), false);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(0L, changelog.getRowCount());
            update.invoke(manager, cloudRows(300L, 0L, 4L), false);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertEquals(0L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());
            Assertions.assertEquals(0L, manager.getCloudTableStats().get(0).getRowCount());
        } finally {
            Config.cloud_get_tablet_stats_version = oldStatsVersion;
        }
    }

    @Test
    public void testCloudCountsReplicasOnce() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        MaterializedIndex changelog = createTable(catalog);
        CloudReplica firstReplica = cloudReplica(200L);
        CloudReplica secondReplica = cloudReplica(201L);
        firstReplica.updateRowCountReport(8L, 2L);
        secondReplica.updateRowCountReport(9L, 2L);
        Tablet tablet = Mockito.mock(Tablet.class);
        Mockito.when(tablet.getId()).thenReturn(200L);
        Mockito.when(tablet.getReplicas()).thenReturn(Arrays.asList(firstReplica, secondReplica));
        changelog.addTablet(tablet, null, true);
        Method aggregate = CloudTabletStatMgr.class.getDeclaredMethod("updateStatInfo", List.class);
        aggregate.setAccessible(true);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            aggregate.invoke(new CloudTabletStatMgr(), Collections.singletonList(10L));
            Assertions.assertEquals(9L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());
        }
    }

    @Test
    public void testCloudReplicaRecoveryDoesNotManufactureReportCompleteness() {
        CloudReplica replica = cloudReplica(200L);
        replica.updateRowCountReport(8L, 2L);
        CloudReplica restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(replica), CloudReplica.class);
        Assertions.assertEquals(8L, restored.getRowCount());
        Assertions.assertFalse(restored.isRowCountReported());
    }

    @Test
    public void testCloudModeTwoBypassesPollingBackoffForRestoredRowsAndNewWrites() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        MaterializedIndex changelog = createTable(catalog);
        OlapTable table = (OlapTable) catalog.getDbNullable(10L).getTableNullable(20L);
        MaterializedIndex base = table.getPartition(30L).getBaseIndex();
        CloudReplica baseReplica = new CloudReplica(100L, -1L, Replica.ReplicaState.NORMAL,
                2L, 0, 10L, 20L, 30L, 40L, -1L);
        CloudReplica changelogReplica = cloudReplica(200L);
        baseReplica.setRowCount(8L);
        changelogReplica.setRowCount(13L);
        baseReplica.setStatsIntervalIndex(8); // Stable tablets can persist an infinite interval.
        changelogReplica.setStatsIntervalIndex(7); // Also cover an unexpired finite interval.
        for (CloudReplica replica : Arrays.asList(baseReplica, changelogReplica)) {
            replica.setLastGetTabletStatsTime(System.currentTimeMillis());
            replica.updateRowCountReport(replica.getRowCount(), 2L);
        }
        CloudReplica restoredBase = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(baseReplica), CloudReplica.class);
        CloudReplica restoredChangelog = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(changelogReplica), CloudReplica.class);
        CloudTablet baseTablet = new CloudTablet(100L);
        baseTablet.addReplica(restoredBase, true);
        base.addTablet(baseTablet, null, true);
        CloudTablet changelogTablet = new CloudTablet(200L);
        changelogTablet.addReplica(restoredChangelog, true);
        changelog.addTablet(changelogTablet, null, true);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        Mockito.when(invertedIndex.getReplicas(100L)).thenReturn(Collections.singletonList(restoredBase));
        Mockito.when(invertedIndex.getReplicas(200L)).thenReturn(Collections.singletonList(restoredChangelog));
        Mockito.when(invertedIndex.getReplicasByTabletId(100L)).thenReturn(Collections.singletonList(restoredBase));
        Mockito.when(invertedIndex.getReplicasByTabletId(200L)).thenReturn(Collections.singletonList(restoredChangelog));
        List<GetTabletStatsRequest> requests = new ArrayList<>();
        Method update = CloudTabletStatMgr.class.getDeclaredMethod("updateTabletStat",
                GetTabletStatsResponse.class, boolean.class);
        update.setAccessible(true);
        int oldStatsVersion = Config.cloud_get_tablet_stats_version;
        Config.cloud_get_tablet_stats_version = 2;
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedStatic<FrontendOptions> frontend = Mockito.mockStatic(FrontendOptions.class)) {
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            env.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);
            frontend.when(FrontendOptions::getLocalHostAddressCached).thenReturn("127.0.0.1");
            CloudTabletStatMgr manager = Mockito.spy(new CloudTabletStatMgr());
            // Replace only transport/executor submission. Exercise the actual mode-2 selection,
            // request construction, successful report handling and index aggregation.
            Mockito.doAnswer(invocation -> {
                GetTabletStatsRequest request = invocation.getArgument(0);
                requests.add(request);
                if (requests.size() == 2) {
                    update.invoke(manager, GetTabletStatsResponse.newBuilder()
                            .setStatus(MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                            .addAllTabletStats(cloudRows(100L, 8L).getTabletStatsList())
                            .addAllTabletStats(cloudRows(200L, 13L).getTabletStatsList()).build(), false);
                } else if (requests.size() == 3) {
                    update.invoke(manager, cloudRows(200L, 18L, 3L), false);
                } else if (requests.size() == 4) {
                    update.invoke(manager, cloudRows(200L, 200L, 132L), false);
                }
                return CompletableFuture.completedFuture(null);
            }).when(manager).submitGetTabletStatsTask(Mockito.any(), Mockito.anyBoolean());
            // A failed first fetch leaves both replicas unknown; the next cycle must retry them.
            manager.runAfterCatalogReady();
            Assertions.assertEquals(1, requests.size());
            Assertions.assertEquals(2, requests.get(0).getTabletIdxCount());
            Assertions.assertFalse(restoredBase.isRowCountReported());
            Assertions.assertFalse(restoredChangelog.isRowCountReported());
            Assertions.assertFalse(base.getRowCountReported());
            Assertions.assertFalse(changelog.getRowCountReported());
            manager.runAfterCatalogReady();
            Assertions.assertEquals(2, requests.size());
            Assertions.assertEquals(2, requests.get(1).getTabletIdxCount());
            Assertions.assertEquals(List.of(200L), requests.get(1).getTabletIdsWithRowCountVersionList());
            Assertions.assertTrue(base.getRowCountReported());
            Assertions.assertTrue(changelog.getRowCountReported());
            Assertions.assertEquals(8L, table.getRowCountForIndex(40L, true));
            Assertions.assertEquals(13L, table.getRowCountForPartitionIndex(30L, 50L, true));
            // Valid, unchanged replicas resume their persisted backoff instead of polling every cycle.
            manager.runAfterCatalogReady();
            Assertions.assertEquals(2, requests.size());

            changelog.addChangelogRows(3L, 5L);
            manager.runAfterCatalogReady();
            Assertions.assertEquals(3, requests.size());
            Assertions.assertEquals(1, requests.get(2).getTabletIdxCount());
            Assertions.assertEquals(List.of(200L), requests.get(2).getTabletIdsWithRowCountVersionList());
            Assertions.assertEquals(18L, changelog.getRowCount());
            Assertions.assertTrue(changelog.getRowCountReported());

            for (long version = 4; version <= 131; version++) {
                changelog.addChangelogRows(version, 1L);
            }
            // The replica has a sample through the last counted write, but the FE has
            // not aggregated that sample. The skipped write still needs a fresh sample.
            restoredChangelog.updateRowCountReport(146L, 131L);
            restoredChangelog.setStatsIntervalIndex(8);
            changelog.addChangelogRows(132L, 1L);
            Assertions.assertEquals(146L, changelog.getRowCount());
            manager.runAfterCatalogReady();
            Assertions.assertEquals(4, requests.size());
            Assertions.assertEquals(1, requests.get(3).getTabletIdxCount());
            Assertions.assertEquals(List.of(200L), requests.get(3).getTabletIdsWithRowCountVersionList());
            Assertions.assertEquals(200L, changelog.getRowCount());
        } finally {
            Config.cloud_get_tablet_stats_version = oldStatsVersion;
        }
    }

    @Test
    public void testCloudFirstLoadClearsStaleZeroRowCountReport() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(10L, "cloud_first_load_stats");
        catalog.unprotectCreateDb(db);
        OlapTable table = new OlapTable(20L, "orders", Collections.emptyList(), KeysType.DUP_KEYS,
                Mockito.mock(PartitionInfo.class), null);
        table.setBaseIndexId(40L);
        MaterializedIndex base = new MaterializedIndex(40L, MaterializedIndex.IndexState.NORMAL);
        CloudPartition partition = new CloudPartition(30L, "p1", base, null, 10L, 20L);
        table.addPartition(partition);
        db.registerTable(table);

        CloudReplica baseReplica = new CloudReplica(100L, -1L, Replica.ReplicaState.NORMAL,
                1L, 0, 10L, 20L, 30L, 40L, -1L);
        baseReplica.setStatsIntervalIndex(7);
        baseReplica.setLastGetTabletStatsTime(System.currentTimeMillis());
        CloudTablet baseTablet = new CloudTablet(100L);
        baseTablet.addReplica(baseReplica, true);
        base.addTablet(baseTablet, null, true);

        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        Mockito.when(invertedIndex.getReplicas(100L)).thenReturn(Collections.singletonList(baseReplica));
        Mockito.when(invertedIndex.getReplicasByTabletId(100L)).thenReturn(Collections.singletonList(baseReplica));
        Method aggregate = CloudTabletStatMgr.class.getDeclaredMethod("updateStatInfo", List.class);
        aggregate.setAccessible(true);
        Method updateWithEpoch = CloudTabletStatMgr.class.getDeclaredMethod("updateTabletStat",
                GetTabletStatsResponse.class, boolean.class, long.class);
        updateWithEpoch.setAccessible(true);
        Method updateVersion = CloudGlobalTransactionMgr.class.getDeclaredMethod("updateVersion",
                CommitTxnResponse.class);
        updateVersion.setAccessible(true);
        List<GetTabletStatsRequest> requests = new ArrayList<>();
        int oldStatsVersion = Config.cloud_get_tablet_stats_version;
        Config.cloud_get_tablet_stats_version = 2;
        CloudEnv mockEnv = Mockito.mock(CloudEnv.class);
        Mockito.when(mockEnv.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(mockEnv.getCloudFEVersionSynchronizer()).thenReturn(Mockito.mock(CloudFEVersionSynchronizer.class));
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedStatic<FrontendOptions> frontend = Mockito.mockStatic(FrontendOptions.class)) {
            env.when(Env::getCurrentEnv).thenReturn(mockEnv);
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            env.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);
            frontend.when(FrontendOptions::getLocalHostAddressCached).thenReturn("127.0.0.1");
            CloudTabletStatMgr manager = Mockito.spy(new CloudTabletStatMgr());
            Mockito.doAnswer(invocation -> {
                GetTabletStatsRequest request = invocation.getArgument(0);
                requests.add(request);
                updateWithEpoch.invoke(manager, cloudRows(100L, 8L, 3L), false,
                        Replica.currentFirstLoadInvalidationEpoch());
                return CompletableFuture.completedFuture(null);
            }).when(manager).submitGetTabletStatsTask(Mockito.any(), Mockito.anyBoolean());

            // Simulate an empty table (version 1) that already reported 0 rows with version 1.
            long preCommitEpoch = Replica.currentFirstLoadInvalidationEpoch();
            updateWithEpoch.invoke(manager, cloudRows(100L, 0L, 1L), false, preCommitEpoch);
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertTrue(base.getRowCountReported());
            Assertions.assertEquals(0L, table.getRowCountForIndex(40L, true));

            // First commit jumps directly from version 1 to version 3 (e.g. two inserts in one txn).
            CommitTxnResponse commitResponse = CommitTxnResponse.newBuilder()
                    .setTxnInfo(TxnInfoPB.newBuilder().setDbId(10L).setTxnId(99L))
                    .addTableIds(20L)
                    .addPartitionIds(30L)
                    .addVersions(3L)
                    .setVersionUpdateTimeMs(200L)
                    .build();
            updateVersion.invoke(new CloudGlobalTransactionMgr(), commitResponse);
            Assertions.assertEquals(3L, partition.getCachedVisibleVersion());
            Assertions.assertFalse(baseReplica.isRowCountReported());
            Assertions.assertFalse(base.getRowCountReported());

            // A delayed pre-commit v1 reply must be rejected and must not advance backoff.
            baseReplica.setStatsIntervalIndex(7);
            updateWithEpoch.invoke(manager, cloudRows(100L, 0L, 1L), false, preCommitEpoch);
            Assertions.assertFalse(baseReplica.isRowCountReported());
            Assertions.assertEquals(0, baseReplica.getStatsIntervalIndex());

            // A delayed pre-commit legacy reply (without version) must also be rejected without advancing backoff.
            baseReplica.setStatsIntervalIndex(7);
            updateWithEpoch.invoke(manager, GetTabletStatsResponse.newBuilder()
                    .setStatus(MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .addTabletStats(TabletStatsPB.newBuilder()
                            .setIdx(TabletIndexPB.newBuilder().setTabletId(100L))
                            .setNumRows(0L))
                    .build(), false, preCommitEpoch);
            Assertions.assertFalse(baseReplica.isRowCountReported());
            Assertions.assertEquals(0, baseReplica.getStatsIntervalIndex());

            // An aggregation cycle before MS refreshes must keep the index unreported.
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertFalse(base.getRowCountReported());
            Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, table.getRowCountForIndex(40L, true));

            // Next mode-2 cycle bypasses backoff (report == null), requests row_count_version, and fetches 8 rows.
            baseReplica.setStatsIntervalIndex(8);
            baseReplica.setLastGetTabletStatsTime(System.currentTimeMillis());
            manager.runAfterCatalogReady();
            Assertions.assertEquals(1, requests.size());
            Assertions.assertEquals(List.of(100L), requests.get(0).getTabletIdsWithRowCountVersionList());
            Assertions.assertTrue(base.getRowCountReported());
            Assertions.assertEquals(8L, table.getRowCountForIndex(40L, true));
        } finally {
            Config.cloud_get_tablet_stats_version = oldStatsVersion;
        }
    }

    @Test
    public void testCloudFirstLoadPreservesSparseZeroAndRejectsInFlightOldAggregate() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(10L, "cloud_sparse_first_load");
        catalog.unprotectCreateDb(db);
        OlapTable table = new OlapTable(20L, "orders", Collections.emptyList(), KeysType.DUP_KEYS,
                Mockito.mock(PartitionInfo.class), null);
        table.setBaseIndexId(40L);
        MaterializedIndex base = new MaterializedIndex(40L, MaterializedIndex.IndexState.NORMAL);
        CloudPartition partition = new CloudPartition(30L, "p1", base, null, 10L, 20L);
        table.addPartition(partition);
        db.registerTable(table);

        CloudReplica replica1 = new CloudReplica(100L, -1L, Replica.ReplicaState.NORMAL,
                1L, 0, 10L, 20L, 30L, 40L, -1L);
        CloudReplica replica2 = new CloudReplica(101L, -1L, Replica.ReplicaState.NORMAL,
                1L, 0, 10L, 20L, 30L, 40L, -1L);
        CloudTablet tablet1 = new CloudTablet(100L);
        tablet1.addReplica(replica1, true);
        CloudTablet tablet2 = new CloudTablet(101L);
        tablet2.addReplica(replica2, true);
        base.addTablet(tablet1, null, true);
        base.addTablet(tablet2, null, true);

        // Sparse first load [8, 0] already sampled at version 2 before setCachedVisibleVersion(2) runs.
        replica1.updateRowCountReport(8L, 2L);
        replica2.updateRowCountReport(0L, 2L);
        Method aggregate = CloudTabletStatMgr.class.getDeclaredMethod("updateStatInfo", List.class);
        aggregate.setAccessible(true);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class)) {
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            CloudTabletStatMgr manager = new CloudTabletStatMgr();
            aggregate.invoke(manager, Collections.singletonList(10L));
            Assertions.assertTrue(base.getRowCountReported());
            Assertions.assertEquals(8L, table.getRowCountForIndex(40L, true));

            partition.setCachedVisibleVersion(2L, 200L, -1L);
            // Both v2 reports (including the empty bucket's zero) and the aggregated count 8 are preserved.
            Assertions.assertTrue(replica1.isRowCountReported());
            Assertions.assertTrue(replica2.isRowCountReported());
            Assertions.assertTrue(base.getRowCountReported());
            Assertions.assertEquals(8L, table.getRowCountForIndex(40L, true));
        }

        // Barrier-controlled in-flight aggregate must not publish stale 0 captured before reset.
        MaterializedIndex base2 = new MaterializedIndex(41L, MaterializedIndex.IndexState.NORMAL);
        CloudPartition partition2 = new CloudPartition(31L, "p2", base2, null, 10L, 20L);
        CloudReplica staleReplica = new CloudReplica(102L, -1L, Replica.ReplicaState.NORMAL,
                1L, 0, 10L, 20L, 31L, 41L, -1L);
        staleReplica.updateRowCountReport(0L, 1L);
        CloudTablet tablet3 = new CloudTablet(102L);
        tablet3.addReplica(staleReplica, true);
        base2.addTablet(tablet3, null, true);
        base2.setReportedRowCount(0L, true);

        long capturedEpoch = base2.getRowCountResetEpoch();
        CountDownLatch resetDone = new CountDownLatch(1);
        Thread commitThread = new Thread(() -> {
            partition2.setCachedVisibleVersion(2L, 300L, -1L);
            resetDone.countDown();
        });
        commitThread.start();
        Assertions.assertTrue(resetDone.await(5, TimeUnit.SECONDS));
        commitThread.join(5000);
        // Simulate updateStatInfo finishing after the concurrent reset with the pre-reset epoch.
        base2.setReportedRowCount(0L, true, capturedEpoch);
        Assertions.assertFalse(base2.getRowCountReported());
        Assertions.assertFalse(staleReplica.isRowCountReported());
    }

    @Test
    public void testCloudFollowerVersionSyncInvalidatesStaleZeroReport() throws Exception {
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(10L, "cloud_follower_sync");
        catalog.unprotectCreateDb(db);
        OlapTable table = new OlapTable(20L, "orders", Collections.emptyList(), KeysType.DUP_KEYS,
                Mockito.mock(PartitionInfo.class), null);
        table.setBaseIndexId(40L);
        MaterializedIndex base = new MaterializedIndex(40L, MaterializedIndex.IndexState.NORMAL);
        CloudPartition partition = new CloudPartition(30L, "p1", base, null, 10L, 20L);
        table.addPartition(partition);
        db.registerTable(table);

        CloudReplica replica = new CloudReplica(100L, -1L, Replica.ReplicaState.NORMAL,
                1L, 0, 10L, 20L, 30L, 40L, -1L);
        replica.updateRowCountReport(0L, 1L);
        replica.setStatsIntervalIndex(8);
        CloudTablet tablet = new CloudTablet(100L);
        tablet.addReplica(replica, true);
        base.addTablet(tablet, null, true);
        base.setReportedRowCount(0L, true);

        Method syncVersion = CloudFEVersionSynchronizer.class.getDeclaredMethod("syncVersion",
                Database.class, TFrontendSyncCloudVersionRequest.class);
        syncVersion.setAccessible(true);
        TFrontendSyncCloudVersionRequest req = new TFrontendSyncCloudVersionRequest();
        req.setTableVersionInfos(Collections.emptyList());
        TCloudVersionInfo partInfo = new TCloudVersionInfo();
        partInfo.setTableId(20L);
        partInfo.setPartitionId(30L);
        partInfo.setVersion(2L);
        partInfo.setVersionUpdateTime(200L);
        req.setPartitionVersionInfos(Collections.singletonList(partInfo));

        syncVersion.invoke(new CloudFEVersionSynchronizer(), db, req);
        Assertions.assertEquals(2L, partition.getCachedVisibleVersion());
        Assertions.assertFalse(replica.isRowCountReported());
        Assertions.assertFalse(base.getRowCountReported());
        Assertions.assertEquals(TableIf.UNKNOWN_ROW_COUNT, table.getRowCountForIndex(40L, true));
    }

    private MaterializedIndex createTable(InternalCatalog catalog) {
        Database db = new Database(10L, "changelog_periodic_stats");
        catalog.unprotectCreateDb(db);
        OlapTable table = new OlapTable(20L, "changelog_rows", Collections.emptyList(), KeysType.DUP_KEYS,
                Mockito.mock(PartitionInfo.class), null);
        table.setBaseIndexId(40L);
        MaterializedIndex base = new MaterializedIndex(40L, MaterializedIndex.IndexState.NORMAL);
        MaterializedIndex changelog = new MaterializedIndex(50L, MaterializedIndex.IndexState.NORMAL);
        changelog.setIsChangelog(true);
        Partition partition = new Partition(30L, "p1", base, null);
        partition.setVisibleVersionAndTime(2L, 100L);
        partition.createRollupIndex(changelog);
        table.addPartition(partition);
        db.registerTable(table);
        return changelog;
    }

    private LocalReplica localReplica(long id, long rows, boolean reported) {
        LocalReplica replica = new LocalReplica(id, id, Replica.ReplicaState.NORMAL, 2L, 0);
        if (reported) {
            replica.updateRowCountReport(rows, 2L);
        } else {
            replica.setRowCount(rows);
        }
        return replica;
    }

    private CloudReplica cloudReplica(long id) {
        return new CloudReplica(id, -1L, Replica.ReplicaState.NORMAL, 2L, 0, 10L, 20L, 30L, 50L, -1L);
    }

    private GetTabletStatsResponse cloudRows(long tabletId, long rows) {
        return cloudRows(tabletId, rows, 2L);
    }

    private GetTabletStatsResponse cloudRows(long tabletId, long rows, long version) {
        return GetTabletStatsResponse.newBuilder().addTabletStats(TabletStatsPB.newBuilder()
                .setIdx(TabletIndexPB.newBuilder().setTabletId(tabletId)).setNumRows(rows)
                .setRowCountPartitionVersion(version)).build();
    }
}
