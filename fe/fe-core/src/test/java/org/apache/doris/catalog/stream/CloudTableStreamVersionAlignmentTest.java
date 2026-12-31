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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.OlapTableWrapper.PartitionScanState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.analysis.CloudTableStreamReadStateHook;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendDistributedPlanWorkerManager;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.resource.Tag;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.tso.MasterTsoProvider;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * Verifies Cloud Table Stream read states align to the base table's statement-pinned
 * (visibleVersion, commit_tso) snapshot and that ordinary OlapScanNodes reuse that snapshot.
 */
public class CloudTableStreamVersionAlignmentTest extends TestWithFeService {

    private Database db;
    private OlapTable baseTable;
    private OlapTableStream stream;
    private CloudPartition cloudPartition;
    private OlapTable mowTable;
    private OlapTableStream mowStream;
    private CloudPartition mowCloudPartition;

    @FunctionalInterface
    private interface CloudAction {
        void run(MetaServiceProxy proxy) throws Exception;
    }

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.allow_replica_on_same_host = true;
        Config.enable_table_stream = true;
        Config.enable_feature_changelog = true;

        createDatabase("test_cloud_stream_align");
        connectContext.setDatabase("test_cloud_stream_align");

        createTable("create table test_cloud_stream_align.t_dup (\n"
                + "  k1 int,\n"
                + "  k2 int\n"
                + ")\n"
                + "duplicate key(k1)\n"
                + "partition by range(k1)\n"
                + "(partition p1 values less than (\"100\"))\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\", \"changelog.enable\"=\"true\")");

        createTable("create stream test_cloud_stream_align.s_dup "
                + "on table test_cloud_stream_align.t_dup "
                + "properties('show_initial_rows'='true')");

        createTable("create table test_cloud_stream_align.t_mow (\n"
                + "  k1 int,\n"
                + "  k2 int\n"
                + ")\n"
                + "unique key(k1)\n"
                + "partition by range(k1)\n"
                + "(partition p1 values less than (\"100\"))\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties(\"replication_num\"=\"1\", \"enable_unique_key_merge_on_write\"=\"true\", "
                + "\"changelog.enable\"=\"true\", \"changelog.need_historical_value\"=\"true\")");

        createTable("create stream test_cloud_stream_align.s_mow "
                + "on table test_cloud_stream_align.t_mow "
                + "properties('show_initial_rows'='true')");

        db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_cloud_stream_align");
        baseTable = (OlapTable) db.getTableOrMetaException("t_dup");
        stream = (OlapTableStream) db.getTableOrMetaException("s_dup");
        mowTable = (OlapTable) db.getTableOrMetaException("t_mow");
        mowStream = (OlapTableStream) db.getTableOrMetaException("s_mow");

        cloudPartition = installCloudPartition(baseTable);
        mowCloudPartition = installCloudPartition(mowTable);
    }

    private CloudPartition installCloudPartition(OlapTable table) {
        Partition orig = table.getPartition("p1");
        CloudPartition cp = new CloudPartition(orig.getId(), orig.getName(), orig.getBaseIndex(),
                orig.getDistributionInfo(), db.getId(), table.getId());
        Deencapsulation.setField(table, "versionLock", new ReentrantReadWriteLock());
        table.writeLock();
        try {
            table.addPartition(cp);
        } finally {
            table.writeUnlock();
        }
        return cp;
    }

    private void resetPartitionCache(long version, long commitTso) {
        cloudPartition = resetTablePartitionCache(baseTable, cloudPartition, version, commitTso);
    }

    private void resetMowPartitionCache(long version, long commitTso) {
        mowCloudPartition = resetTablePartitionCache(mowTable, mowCloudPartition, version, commitTso);
    }

    private CloudPartition resetTablePartitionCache(
            OlapTable table, CloudPartition current, long version, long commitTso) {
        CloudPartition cp = new CloudPartition(current.getId(), current.getName(),
                current.getBaseIndex(), current.getDistributionInfo(), db.getId(), table.getId());
        cp.setCachedVisibleVersion(version, System.currentTimeMillis(), commitTso);
        table.writeLock();
        try {
            table.addPartition(cp);
        } finally {
            table.writeUnlock();
        }
        return cp;
    }

    private void withCloudMode(CloudAction action) throws Exception {
        String prevCloudUniqueId = Config.cloud_unique_id;
        String prevMsEndpoint = Config.meta_service_endpoint;
        long prevTtl = connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        SystemInfoService prevSystemInfo = Env.getCurrentSystemInfo();
        CloudSystemInfoService cloudSystemInfo = new CloudSystemInfoService();
        List<Backend> cloudBackends = new ArrayList<>();
        Map<Long, Map<String, String>> prevTags = new HashMap<>();
        for (Backend backend : prevSystemInfo.getAllClusterBackends(false)) {
            prevTags.put(backend.getId(), new HashMap<>(backend.getTagMap()));
            backend.getTagMap().put(Tag.CLOUD_CLUSTER_NAME, "ut_cg");
            backend.getTagMap().put(Tag.CLOUD_CLUSTER_ID, "ut_cg_id");
            cloudSystemInfo.addBackend(backend);
            cloudBackends.add(backend);
        }
        cloudSystemInfo.updateCloudClusterMap(cloudBackends, Collections.emptyList());
        String prevCloudCluster = Deencapsulation.getField(connectContext, "cloudCluster");
        BackendDistributedPlanWorkerManager workers =
                new BackendDistributedPlanWorkerManager(connectContext, false, false);
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try {
            Config.cloud_unique_id = "cloud_stream_align_ut";
            Config.meta_service_endpoint = "127.0.0.1:20121";
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 600_000L;
            Deencapsulation.setField(Env.getCurrentEnv(), "systemInfo", cloudSystemInfo);
            Deencapsulation.setField(Env.getCurrentEnv().getComputeGroupMgr(), "systemInfoService", cloudSystemInfo);
            connectContext.setCloudCluster("ut_cg");
            try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class);
                    MockedConstruction<BackendDistributedPlanWorkerManager> mockedWorkers = Mockito.mockConstruction(
                            BackendDistributedPlanWorkerManager.class,
                            Mockito.withSettings().defaultAnswer(AdditionalAnswers.delegatesTo(workers)))) {
                mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);
                action.run(proxy);
            }
        } finally {
            connectContext.setCloudCluster(prevCloudCluster);
            for (Backend backend : cloudBackends) {
                backend.setTagMap(prevTags.get(backend.getId()));
            }
            Deencapsulation.setField(Env.getCurrentEnv(), "systemInfo", prevSystemInfo);
            Deencapsulation.setField(Env.getCurrentEnv().getComputeGroupMgr(), "systemInfoService", prevSystemInfo);
            Config.cloud_unique_id = prevCloudUniqueId;
            Config.meta_service_endpoint = prevMsEndpoint;
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = prevTtl;
        }
    }

    private Cloud.GetTableStreamOffsetResponse buildStreamOffsetResponse(
            Cloud.TableStreamIdentityPB identity, long partitionId,
            Cloud.TableStreamOffsetStatePB offsetState, Long offsetTso, long msVisibleVersion, long msEndTso) {
        Cloud.TableStreamPartitionReadStatePB.Builder partState =
                Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(partitionId)
                        .setOffsetState(offsetState)
                        .setVisibleVersion(msVisibleVersion)
                        .setEndTso(msEndTso);
        if (offsetTso != null) {
            partState.setOffsetTso(offsetTso);
        }
        return Cloud.GetTableStreamOffsetResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                        .setCode(Cloud.MetaServiceCode.OK))
                .addBindings(Cloud.TableStreamReadBindingResultPB.newBuilder()
                        .setIdentity(identity)
                        .addPartitionStates(partState))
                .build();
    }

    private Cloud.GetTableStreamOffsetResponse buildStreamOffsetResponse(
            Cloud.TableStreamOffsetStatePB offsetState, Long offsetTso, long msVisibleVersion, long msEndTso) {
        return buildStreamOffsetResponse(
                stream.getCloudIdentity(), cloudPartition.getId(), offsetState, offsetTso, msVisibleVersion, msEndTso);
    }

    private OlapScanNode mockPlainOlapScanNode() {
        OlapScanNode scanNode = Mockito.mock(OlapScanNode.class);
        Mockito.when(scanNode.getOlapTable()).thenReturn(baseTable);
        Mockito.when(scanNode.getSelectedPartitionIds()).thenReturn(List.of(cloudPartition.getId()));
        return scanNode;
    }

    @Test
    public void testStreamAlignsToStaleFeCacheAndPlainScanReusesPinnedVersion() throws Exception {
        // FE cache holds v2 (tso=100), while Meta Service is already at v3 (tso=200).
        resetPartitionCache(2L, 100L);

        withCloudMode(proxy -> {
            Mockito.when(proxy.getTableStreamOffset(Mockito.any()))
                    .thenReturn(buildStreamOffsetResponse(
                            Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN, null, 3L, 200L));

            StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement("SELECT 1", 0));
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resolved =
                    CloudTableStreamReadStateHook.resolveReadStates(
                            Map.of(stream.getCloudIdentity(), Set.of(cloudPartition.getId())),
                            Map.of(stream.getCloudIdentity(), baseTable),
                            stmtCtx);

            // Stream must align to FE's cached (v2, tso=100), not MS's (v3, 200).
            Cloud.TableStreamPartitionReadStatePB aligned =
                    resolved.get(stream.getCloudIdentity()).get(cloudPartition.getId());
            Assertions.assertEquals(2L, aligned.getVisibleVersion());
            Assertions.assertEquals(100L, aligned.getEndTso());
            Assertions.assertEquals(Pair.of(2L, 100L),
                    stmtCtx.getCloudPartitionVersionSnapshots().get(cloudPartition.getId()));

            // Simulate concurrent load advancing FE cache to v3 before setVisibleVersionForOlapScanNodes runs.
            cloudPartition.setCachedVisibleVersion(3L, System.currentTimeMillis(), 200L);

            OlapScanNode plainScan = mockPlainOlapScanNode();
            ScanNode.setVisibleVersionForOlapScanNodes(
                    List.of(plainScan), stmtCtx.getCloudPartitionVisibleVersions());

            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, Long>> captor = ArgumentCaptor.forClass(Map.class);
            Mockito.verify(plainScan).updateScanRangeVersions(captor.capture());
            Assertions.assertEquals(Map.of(cloudPartition.getId(), 2L), captor.getValue());
        });
    }

    @Test
    public void testEmptyFeCacheAlignsStreamToEmptyWhenMsHasData() throws Exception {
        // FE cache still sees empty v1 (-1), while MS has v2 (tso=100).
        resetPartitionCache(Partition.PARTITION_INIT_VERSION, -1L);

        withCloudMode(proxy -> {
            Mockito.when(proxy.getTableStreamOffset(Mockito.any()))
                    .thenReturn(buildStreamOffsetResponse(
                            Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED, -1L, 2L, 100L));

            StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement("SELECT 1", 0));
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resolved =
                    CloudTableStreamReadStateHook.resolveReadStates(
                            Map.of(stream.getCloudIdentity(), Set.of(cloudPartition.getId())),
                            Map.of(stream.getCloudIdentity(), baseTable),
                            stmtCtx);

            Cloud.TableStreamPartitionReadStatePB aligned =
                    resolved.get(stream.getCloudIdentity()).get(cloudPartition.getId());
            Assertions.assertEquals(Partition.PARTITION_INIT_VERSION, aligned.getVisibleVersion());
            Assertions.assertEquals(-1L, aligned.getEndTso());

            OlapTableStreamWrapper wrapper = new OlapTableStreamWrapper(
                    stream, baseTable, List.of(cloudPartition.getId()));
            wrapper.installCloudReadStates(Map.of(cloudPartition.getId(), aligned));
            Assertions.assertNull(wrapper.getOutputUpdate(cloudPartition.getId()));
            Assertions.assertTrue(wrapper.selectNonEmptyPartitionIds(
                    List.of(cloudPartition.getId()), java.util.Optional.of(StreamReadMode.INCREMENTAL)).isEmpty());
        });
    }

    @Test
    public void testStreamOffsetAheadOfStaleFeCacheAdvancesStatementSnapshot() throws Exception {
        // FE cache still sees empty v1 (-1), while another FE wrote v2 (tso=100) and consumed up to offset_tso=100.
        resetPartitionCache(Partition.PARTITION_INIT_VERSION, -1L);

        withCloudMode(proxy -> {
            Mockito.when(proxy.getTableStreamOffset(Mockito.any()))
                    .thenReturn(buildStreamOffsetResponse(
                            Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED, 100L, 2L, 100L));

            StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement("SELECT 1", 0));
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resolved =
                    CloudTableStreamReadStateHook.resolveReadStates(
                            Map.of(stream.getCloudIdentity(), Set.of(cloudPartition.getId())),
                            Map.of(stream.getCloudIdentity(), baseTable),
                            stmtCtx);

            Cloud.TableStreamPartitionReadStatePB aligned =
                    resolved.get(stream.getCloudIdentity()).get(cloudPartition.getId());
            Assertions.assertEquals(2L, aligned.getVisibleVersion());
            Assertions.assertEquals(100L, aligned.getEndTso());
            Assertions.assertEquals(100L, aligned.getOffsetTso());
            Assertions.assertEquals(Pair.of(2L, 100L),
                    stmtCtx.getCloudPartitionVersionSnapshots().get(cloudPartition.getId()));

            // Plain OlapScanNode in the same statement must also read v2.
            OlapScanNode plainScan = mockPlainOlapScanNode();
            ScanNode.setVisibleVersionForOlapScanNodes(
                    List.of(plainScan), stmtCtx.getCloudPartitionVisibleVersions());

            @SuppressWarnings("unchecked")
            ArgumentCaptor<Map<Long, Long>> captor = ArgumentCaptor.forClass(Map.class);
            Mockito.verify(plainScan).updateScanRangeVersions(captor.capture());
            Assertions.assertEquals(Map.of(cloudPartition.getId(), 2L), captor.getValue());
        });
    }

    @Test
    public void testCachedNonEmptyPartitionMissingCommitTsoRefreshesFromMs() throws Exception {
        resetPartitionCache(2L, -1L);

        long prevTtl = connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 600_000L;
        AtomicInteger msCalls = new AtomicInteger();
        try (MockedStatic<VersionHelper> mockedHelper = Mockito.mockStatic(VersionHelper.class)) {
            mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any(), Mockito.anyInt()))
                    .thenAnswer(inv -> {
                        msCalls.incrementAndGet();
                        return Cloud.GetVersionResponse.newBuilder()
                                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                        .setCode(Cloud.MetaServiceCode.OK))
                                .addVersions(2L)
                                .addVersionUpdateTimeMs(System.currentTimeMillis())
                                .addCommitTsos(150L)
                                .build();
                    });

            List<Pair<Long, Long>> result =
                    CloudPartition.getSnapshotVisibleVersionAndTso(List.of(cloudPartition), true);
            Assertions.assertEquals(1, msCalls.get());
            Assertions.assertEquals(List.of(Pair.of(2L, 150L)), result);
            Assertions.assertEquals(Pair.of(2L, 150L), cloudPartition.getCachedVisibleVersionAndTso());
        } finally {
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = prevTtl;
        }
    }

    @Test
    public void testResolveReadStatesCachesWithinStatement() throws Exception {
        resetPartitionCache(2L, 100L);

        AtomicInteger msCalls = new AtomicInteger();
        withCloudMode(proxy -> {
            Mockito.when(proxy.getTableStreamOffset(Mockito.any())).thenAnswer(inv -> {
                msCalls.incrementAndGet();
                return buildStreamOffsetResponse(
                        Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED, 50L, 3L, 200L);
            });

            StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement("SELECT 1", 0));
            Map<Cloud.TableStreamIdentityPB, Set<Long>> req = Map.of(
                    stream.getCloudIdentity(), Set.of(cloudPartition.getId()));
            Map<Cloud.TableStreamIdentityPB, OlapTable> tables = Map.of(
                    stream.getCloudIdentity(), baseTable);

            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> first =
                    CloudTableStreamReadStateHook.resolveReadStates(req, tables, stmtCtx);
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> second =
                    CloudTableStreamReadStateHook.resolveReadStates(req, tables, stmtCtx);

            Assertions.assertEquals(1, msCalls.get());
            Assertions.assertEquals(first, second);
            Cloud.TableStreamPartitionReadStatePB state =
                    first.get(stream.getCloudIdentity()).get(cloudPartition.getId());
            Assertions.assertEquals(2L, state.getVisibleVersion());
            Assertions.assertEquals(100L, state.getEndTso());
            Assertions.assertEquals(50L, state.getOffsetTso());
        });
    }

    @Test
    public void testFixedVersionWrappersIgnoreStaleFeCacheInEmptyPartitionPruning() throws Exception {
        // Stale FE cache holds empty v1, while stream read state already resolved visibleVersion=3 from MS.
        resetPartitionCache(Partition.PARTITION_INIT_VERSION, -1L);

        withCloudMode(proxy -> {
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = Long.MAX_VALUE;
            long pid = cloudPartition.getId();
            Map<Long, PartitionScanState> nonEmptyFixed = Map.of(
                    pid, new PartitionScanState(Pair.of(50L, 200L), 3L, null));
            OlapTableWrapper baseWrapper = new OlapTableWrapper(baseTable, nonEmptyFixed);
            OlapChangelogTableWrapper changelogWrapper =
                    OlapChangelogTableWrapper.forStream(baseTable, nonEmptyFixed);

            Assertions.assertEquals(List.of(pid),
                    baseWrapper.selectNonEmptyPartitionIds(List.of(pid), Optional.empty()));
            Assertions.assertEquals(List.of(pid),
                    changelogWrapper.selectNonEmptyPartitionIds(List.of(pid), Optional.empty()));

            // Conversely, a fixed v1 snapshot must still prune even if FE cache later advances to v3.
            cloudPartition.setCachedVisibleVersion(3L, System.currentTimeMillis(), 200L);
            Map<Long, PartitionScanState> emptyFixed = Map.of(
                    pid, new PartitionScanState(null, Partition.PARTITION_INIT_VERSION, null));
            OlapTableWrapper emptyBaseWrapper = new OlapTableWrapper(baseTable, emptyFixed);
            OlapChangelogTableWrapper emptyChangelogWrapper =
                    OlapChangelogTableWrapper.forStream(baseTable, emptyFixed);

            Assertions.assertTrue(
                    emptyBaseWrapper.selectNonEmptyPartitionIds(List.of(pid), Optional.empty()).isEmpty());
            Assertions.assertTrue(
                    emptyChangelogWrapper.selectNonEmptyPartitionIds(List.of(pid), Optional.empty()).isEmpty());

            // End-to-end Nereids planning of a consumed stream when FE cache stays at v1 and MS is at v3.
            resetPartitionCache(Partition.PARTITION_INIT_VERSION, -1L);
            Mockito.when(proxy.getTableStreamOffset(Mockito.any()))
                    .thenReturn(buildStreamOffsetResponse(
                            Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED, 100L, 3L, 200L));

            String sql = "SELECT k1, k2 FROM test_cloud_stream_align.s_dup";
            StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement(sql, 0));
            connectContext.setStatementContext(stmtCtx);
            LogicalPlan parsed = new NereidsParser().parseSingle(sql);
            NereidsPlanner planner = new NereidsPlanner(stmtCtx);
            planner.plan(new LogicalPlanAdapter(parsed, stmtCtx));

            List<OlapScanNode> scans = planner.getScanNodes().stream()
                    .filter(OlapScanNode.class::isInstance)
                    .map(OlapScanNode.class::cast)
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, scans.size());
            Assertions.assertEquals(List.of(cloudPartition.getId()), scans.get(0).getSelectedPartitionIds());
            Assertions.assertEquals(3L,
                    scans.get(0).getSqlCachePartitionVersions().get(cloudPartition.getId()));
        });
    }

    @Test
    public void testMowTimeTravelDoesNotPruneBaseBranchWhenFeCacheIsStaleEmpty() throws Exception {
        // Stale FE cache holds empty v1 with Long.MAX_VALUE TTL, while MS holds v3 (tso=200).
        resetMowPartitionCache(Partition.PARTITION_INIT_VERSION, -1L);

        withCloudMode(proxy -> {
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = Long.MAX_VALUE;
            try (MockedStatic<VersionHelper> mockedHelper = Mockito.mockStatic(VersionHelper.class);
                    MockedStatic<MasterTsoProvider> mockedTso = Mockito.mockStatic(MasterTsoProvider.class)) {
                mockedTso.when(() -> MasterTsoProvider.getCurrentTso(connectContext)).thenReturn(200L);
                Cloud.GetVersionResponse v3Resp = Cloud.GetVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK))
                        .setVersion(3L)
                        .addVersions(3L)
                        .addVersionUpdateTimeMs(System.currentTimeMillis())
                        .addCommitTsos(200L)
                        .build();
                mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any()))
                        .thenReturn(v3Resp);
                mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any(), Mockito.anyInt()))
                        .thenReturn(v3Resp);

                String sql = "SELECT k1, k2 FROM test_cloud_stream_align.t_mow FOR VERSION AS OF 150";
                StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement(sql, 0));
                connectContext.setStatementContext(stmtCtx);
                LogicalPlan parsed = new NereidsParser().parseSingle(sql);
                NereidsPlanner planner = new NereidsPlanner(stmtCtx);
                planner.plan(new LogicalPlanAdapter(parsed, stmtCtx));

                Assertions.assertTrue(stmtCtx.shouldBypassCloudVersionCache(mowTable.getId()));
                List<OlapScanNode> scans = planner.getScanNodes().stream()
                        .filter(OlapScanNode.class::isInstance)
                        .map(OlapScanNode.class::cast)
                        .collect(Collectors.toList());
                // Both base-table left branch and changelog right branch must survive PruneEmptyPartition.
                Assertions.assertEquals(2, scans.size());
                long baseBranchCount = scans.stream()
                        .filter(s -> !(s.getOlapTable() instanceof OlapChangelogTableWrapper))
                        .count();
                long changelogBranchCount = scans.stream()
                        .filter(s -> s.getOlapTable() instanceof OlapChangelogTableWrapper)
                        .count();
                Assertions.assertEquals(1L, baseBranchCount);
                Assertions.assertEquals(1L, changelogBranchCount);
                for (OlapScanNode scan : scans) {
                    Assertions.assertEquals(List.of(mowCloudPartition.getId()), scan.getSelectedPartitionIds());
                    Assertions.assertEquals(3L,
                            scan.getSqlCachePartitionVersions().get(mowCloudPartition.getId()));
                }
            }
        });
    }

    @Test
    public void testDupTimeTravelBypassesStaleFeCacheInPruneAndScanVersion() throws Exception {
        // Stale FE cache holds empty v1 with Long.MAX_VALUE TTL, while MS holds v3 (tso=200).
        resetPartitionCache(Partition.PARTITION_INIT_VERSION, -1L);

        withCloudMode(proxy -> {
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = Long.MAX_VALUE;
            try (MockedStatic<VersionHelper> mockedHelper = Mockito.mockStatic(VersionHelper.class);
                    MockedStatic<MasterTsoProvider> mockedTso = Mockito.mockStatic(MasterTsoProvider.class)) {
                mockedTso.when(() -> MasterTsoProvider.getCurrentTso(connectContext)).thenReturn(200L);
                Cloud.GetVersionResponse v3Resp = Cloud.GetVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK))
                        .setVersion(3L)
                        .addVersions(3L)
                        .addVersionUpdateTimeMs(System.currentTimeMillis())
                        .addCommitTsos(200L)
                        .build();
                mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any()))
                        .thenReturn(v3Resp);
                mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any(), Mockito.anyInt()))
                        .thenReturn(v3Resp);

                String sql = "SELECT k1, k2 FROM test_cloud_stream_align.t_dup FOR VERSION AS OF 150";
                StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement(sql, 0));
                connectContext.setStatementContext(stmtCtx);
                LogicalPlan parsed = new NereidsParser().parseSingle(sql);
                NereidsPlanner planner = new NereidsPlanner(stmtCtx);
                planner.plan(new LogicalPlanAdapter(parsed, stmtCtx));

                Assertions.assertTrue(stmtCtx.shouldBypassCloudVersionCache(baseTable.getId()));
                List<OlapScanNode> scans = planner.getScanNodes().stream()
                        .filter(OlapScanNode.class::isInstance)
                        .map(OlapScanNode.class::cast)
                        .collect(Collectors.toList());
                Assertions.assertEquals(1, scans.size());
                Assertions.assertEquals(List.of(cloudPartition.getId()), scans.get(0).getSelectedPartitionIds());
                Assertions.assertEquals(3L,
                        scans.get(0).getSqlCachePartitionVersions().get(cloudPartition.getId()));
            }
        });
    }

    @Test
    public void testTimeTravelBypassesStreamPinnedVersionInSameStatement() throws Exception {
        // FE cache is stale at v2 (tso=100), while MS has advanced to v3 (tso=200).
        // Stream s_mow aligns to FE cache and pins (v2, tso=100), while t_mow FOR VERSION AS OF 150
        // in the same statement must ignore the stream-pinned v2 and refresh v3 from MS.
        resetMowPartitionCache(2L, 100L);

        withCloudMode(proxy -> {
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = Long.MAX_VALUE;
            Mockito.when(proxy.getTableStreamOffset(Mockito.any()))
                    .thenReturn(buildStreamOffsetResponse(
                            mowStream.getCloudIdentity(), mowCloudPartition.getId(),
                            Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED, 50L, 3L, 200L));

            try (MockedStatic<VersionHelper> mockedHelper = Mockito.mockStatic(VersionHelper.class);
                    MockedStatic<MasterTsoProvider> mockedTso = Mockito.mockStatic(MasterTsoProvider.class)) {
                mockedTso.when(() -> MasterTsoProvider.getCurrentTso(connectContext)).thenReturn(200L);
                Cloud.GetVersionResponse v3Resp = Cloud.GetVersionResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(Cloud.MetaServiceCode.OK))
                        .setVersion(3L)
                        .addVersions(3L)
                        .addVersionUpdateTimeMs(System.currentTimeMillis())
                        .addCommitTsos(200L)
                        .build();
                mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any()))
                        .thenReturn(v3Resp);
                mockedHelper.when(() -> VersionHelper.getVersionFromMeta(Mockito.any(), Mockito.anyInt()))
                        .thenReturn(v3Resp);

                String sql = "SELECT s.k1, m.k2 FROM test_cloud_stream_align.s_mow s "
                        + "JOIN test_cloud_stream_align.t_mow FOR VERSION AS OF 150 m ON s.k1 = m.k1";
                StatementContext stmtCtx = new StatementContext(connectContext, new OriginStatement(sql, 0));
                connectContext.setStatementContext(stmtCtx);
                LogicalPlan parsed = new NereidsParser().parseSingle(sql);
                NereidsPlanner planner = new NereidsPlanner(stmtCtx);
                planner.plan(new LogicalPlanAdapter(parsed, stmtCtx));

                Assertions.assertEquals(Pair.of(2L, 100L),
                        stmtCtx.getCloudPartitionVersionSnapshots().get(mowCloudPartition.getId()));
                List<OlapScanNode> scans = planner.getScanNodes().stream()
                        .filter(OlapScanNode.class::isInstance)
                        .map(OlapScanNode.class::cast)
                        .collect(Collectors.toList());
                // 1 stream scan (fixed v2) + 2 time-travel branches (base + changelog, both refreshed to v3).
                Assertions.assertEquals(3, scans.size());
                int fixedStreamScans = 0;
                int timeTravelScans = 0;
                for (OlapScanNode scan : scans) {
                    long ver = scan.getSqlCachePartitionVersions().get(mowCloudPartition.getId());
                    if (scan.getOlapTable() instanceof OlapTableWrapper
                            && ((OlapTableWrapper) scan.getOlapTable()).hasFixedVisibleVersions()) {
                        Assertions.assertEquals(2L, ver);
                        fixedStreamScans++;
                    } else {
                        Assertions.assertEquals(3L, ver);
                        timeTravelScans++;
                    }
                }
                Assertions.assertEquals(1, fixedStreamScans);
                Assertions.assertEquals(2, timeTravelScans);
            }
        });
    }
}
