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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.analysis.CloudTableStreamReadStateHook;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Verifies Cloud Table Stream read states align to the base table's statement-pinned
 * (visibleVersion, commit_tso) snapshot and that ordinary OlapScanNodes reuse that snapshot.
 */
public class CloudTableStreamVersionAlignmentTest extends TestWithFeService {

    private Database db;
    private OlapTable baseTable;
    private OlapTableStream stream;
    private CloudPartition cloudPartition;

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

        db = (Database) Env.getCurrentInternalCatalog().getDbOrMetaException("test_cloud_stream_align");
        baseTable = (OlapTable) db.getTableOrMetaException("t_dup");
        stream = (OlapTableStream) db.getTableOrMetaException("s_dup");

        Partition orig = baseTable.getPartition("p1");
        cloudPartition = new CloudPartition(orig.getId(), orig.getName(), orig.getBaseIndex(),
                orig.getDistributionInfo(), db.getId(), baseTable.getId());
        Deencapsulation.setField(baseTable, "versionLock", new ReentrantReadWriteLock());
        baseTable.writeLock();
        try {
            baseTable.addPartition(cloudPartition);
        } finally {
            baseTable.writeUnlock();
        }
    }

    private void resetPartitionCache(long version, long commitTso) {
        cloudPartition = new CloudPartition(cloudPartition.getId(), cloudPartition.getName(),
                cloudPartition.getBaseIndex(), cloudPartition.getDistributionInfo(), db.getId(), baseTable.getId());
        cloudPartition.setCachedVisibleVersion(version, System.currentTimeMillis(), commitTso);
        baseTable.writeLock();
        try {
            baseTable.addPartition(cloudPartition);
        } finally {
            baseTable.writeUnlock();
        }
    }

    private void withCloudMode(CloudAction action) throws Exception {
        String prevCloudUniqueId = Config.cloud_unique_id;
        String prevMsEndpoint = Config.meta_service_endpoint;
        long prevTtl = connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try {
            Config.cloud_unique_id = "cloud_stream_align_ut";
            Config.meta_service_endpoint = "127.0.0.1:20121";
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = 600_000L;
            try (MockedStatic<MetaServiceProxy> mockedProxy = Mockito.mockStatic(MetaServiceProxy.class)) {
                mockedProxy.when(MetaServiceProxy::getInstance).thenReturn(proxy);
                action.run(proxy);
            }
        } finally {
            Config.cloud_unique_id = prevCloudUniqueId;
            Config.meta_service_endpoint = prevMsEndpoint;
            connectContext.getSessionVariable().cloudPartitionVersionCacheTtlMs = prevTtl;
        }
    }

    private Cloud.GetTableStreamOffsetResponse buildStreamOffsetResponse(
            Cloud.TableStreamOffsetStatePB offsetState, Long offsetTso, long msVisibleVersion, long msEndTso) {
        Cloud.TableStreamPartitionReadStatePB.Builder partState =
                Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(cloudPartition.getId())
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
                        .setIdentity(stream.getCloudIdentity())
                        .addPartitionStates(partState))
                .build();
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
}
