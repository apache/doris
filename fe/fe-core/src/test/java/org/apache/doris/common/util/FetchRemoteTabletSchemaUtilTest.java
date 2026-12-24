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

package org.apache.doris.common.util;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.Type;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.proc.ProcNodeInterface;
import org.apache.doris.common.proc.ProcResult;
import org.apache.doris.common.proc.RemoteIndexSchemaProcDir;
import org.apache.doris.common.util.FetchRemoteTabletSchemaUtil.PartitionTablets;
import org.apache.doris.common.util.FetchRemoteTabletSchemaUtil.VersionedTablet;
import org.apache.doris.proto.InternalService.PFetchRemoteSchemaRequest;
import org.apache.doris.proto.InternalService.PFetchRemoteSchemaResponse;
import org.apache.doris.proto.OlapFile.ColumnPB;
import org.apache.doris.proto.OlapFile.TabletSchemaPB;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import doris.segment_v2.SegmentV2.ColumnPathInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

class FetchRemoteTabletSchemaUtilTest {
    private static final PFetchRemoteSchemaResponse FAILED = PFetchRemoteSchemaResponse.newBuilder()
            .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.INTERNAL_ERROR.getValue())
                    .addErrorMsgs("injected metadata read failure"))
            .build();
    private static final PStatus OK = PStatus.newBuilder().setStatusCode(TStatusCode.OK.getValue()).build();

    @Test
    void reportsWorkerFailureWithoutRepeatingFanOut() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(
                Futures.immediateFuture(FAILED.toBuilder().setCoordinatorAccepted(true).build()));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> fetch(proxy, true, true));
        Assertions.assertTrue(error.getMessage().contains("injected metadata read failure"));
        Mockito.verify(proxy).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }

    @Test
    void cancelsTimedOutRequestWithoutCallingAnotherCoordinatorAfterDeadline() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        CompletableFuture<PFetchRemoteSchemaResponse> pending = new CompletableFuture<>();
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(pending);
        Tablet tablet = tabletWithReplicas(101);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> withBackends(proxy, true, true, () -> {
                    ConnectContext.get().getSessionVariable().fetchRemoteSchemaTimeoutSeconds = 0;
                    return new FetchRemoteTabletSchemaUtil(
                            ImmutableList.of(new VersionedTablet(tablet, 2L)), Optional.empty()).fetch();
                }));
        Assertions.assertTrue(error.getMessage().contains("Remote schema RPC timed out"));
        Assertions.assertTrue(pending.isCancelled());
        Mockito.verify(proxy).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }

    @Test
    void retriesAcceptedWorkerTransportFailureOnAnotherCoordinator() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        PFetchRemoteSchemaResponse networkFailure = PFetchRemoteSchemaResponse.newBuilder()
                .setCoordinatorAccepted(true)
                .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.NETWORK_ERROR.getValue()))
                .build();
        PFetchRemoteSchemaResponse success = PFetchRemoteSchemaResponse.newBuilder()
                .setStatus(OK).setTabletVersionsVerified(true)
                .setMergedSchema(TabletSchemaPB.getDefaultInstance()).build();
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(
                Futures.immediateFuture(networkFailure), Futures.immediateFuture(success));
        Assertions.assertTrue(fetch(proxy, true, true).isEmpty());
        Mockito.verify(proxy, Mockito.times(2)).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }

    @Test
    void failsWhenAllCoordinatorsFail() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any()))
                .thenReturn(Futures.immediateFuture(FAILED));
        Assertions.assertThrows(AnalysisException.class, () -> fetch(proxy, true, true));
        Mockito.verify(proxy, Mockito.times(2)).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }

    @Test
    void failsWhenTabletHasNoLiveBackend() {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Assertions.assertThrows(AnalysisException.class, () -> fetch(proxy, false, false));
    }

    @Test
    void failsWhenSuccessfulRpcHasNoSchema() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(
                Futures.immediateFuture(PFetchRemoteSchemaResponse.newBuilder().setStatus(OK).build()));
        Assertions.assertThrows(AnalysisException.class, () -> fetch(proxy, true, false));
    }

    @Test
    void retriesAndReturnsOnlyTheCompleteResponse() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        PFetchRemoteSchemaResponse recovered = PFetchRemoteSchemaResponse.newBuilder()
                .setStatus(OK).setTabletVersionsVerified(true)
                .setMergedSchema(TabletSchemaPB.newBuilder().addColumn(
                        ColumnPB.newBuilder().setUniqueId(-1).setName("v.key").setType("INT")))
                .build();
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(
                Futures.immediateFuture(FAILED), Futures.immediateFuture(recovered));
        Assertions.assertEquals(ImmutableList.of("v.key"), fetch(proxy, true, true).stream().map(Column::getName).collect(Collectors.toList()));
        Mockito.verify(proxy, Mockito.times(2)).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void acceptsCompatibleSchemaWhenVersionProofIsUnavailable(boolean coordinatorHasVersionField) throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        PFetchRemoteSchemaResponse.Builder compatibleReply = PFetchRemoteSchemaResponse.newBuilder()
                .setStatus(OK).setMergedSchema(TabletSchemaPB.newBuilder().addColumn(
                        ColumnPB.newBuilder().setUniqueId(-1).setName("v.legacy").setType("INT")));
        if (coordinatorHasVersionField) {
            compatibleReply.setTabletVersionsVerified(false);
        }
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any()))
                .thenReturn(Futures.immediateFuture(compatibleReply.build()));
        Assertions.assertEquals(ImmutableList.of("v.legacy"),
                fetch(proxy, true, false).stream().map(Column::getName).collect(Collectors.toList()));
    }

    @Test
    void prefersVerifiedSchemaOverCompatibleSchema() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        PFetchRemoteSchemaResponse legacyReply = PFetchRemoteSchemaResponse.newBuilder()
                .setStatus(OK).setMergedSchema(TabletSchemaPB.newBuilder().addColumn(
                        ColumnPB.newBuilder().setUniqueId(-1).setName("v.legacy").setType("INT"))).build();
        PFetchRemoteSchemaResponse verifiedReply = PFetchRemoteSchemaResponse.newBuilder()
                .setStatus(OK).setTabletVersionsVerified(true)
                .setMergedSchema(TabletSchemaPB.newBuilder().addColumn(
                        ColumnPB.newBuilder().setUniqueId(-1).setName("v.verified").setType("INT"))).build();
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(
                Futures.immediateFuture(legacyReply), Futures.immediateFuture(verifiedReply));
        Assertions.assertEquals(ImmutableList.of("v.verified"),
                fetch(proxy, true, true).stream().map(Column::getName).collect(Collectors.toList()));
        Mockito.verify(proxy, Mockito.times(2)).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }


    @Test
    void doesNotHideKnownWorkerFailureWithCompatibleSchema() throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        PFetchRemoteSchemaResponse legacyReply = PFetchRemoteSchemaResponse.newBuilder()
                .setStatus(OK).setMergedSchema(TabletSchemaPB.getDefaultInstance()).build();
        PFetchRemoteSchemaResponse workerFailure = PFetchRemoteSchemaResponse.newBuilder()
                .setCoordinatorAccepted(true)
                .setStatus(PStatus.newBuilder().setStatusCode(TStatusCode.INTERNAL_ERROR.getValue())
                        .addErrorMsgs("worker read failed"))
                .build();
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenReturn(
                Futures.immediateFuture(legacyReply), Futures.immediateFuture(workerFailure));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> fetch(proxy, true, true));
        Assertions.assertTrue(error.getMessage().contains("worker read failed"), error.getMessage());
        Mockito.verify(proxy, Mockito.times(2)).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
    }

    @Test
    void emptyTabletListIsValid() throws Exception {
        Assertions.assertEquals(ImmutableList.of(), new FetchRemoteTabletSchemaUtil(ImmutableList.of(), Optional.empty()).fetch());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void samplesUnevenPartitionsWithLegacyBudgets(boolean sampleByPartition) throws Exception {
        List<Tablet> wide = LongStream.rangeClosed(1, 500).mapToObj(id -> (Tablet) new LocalTablet(id))
                .collect(Collectors.toList());
        Tablet narrow = new LocalTablet(501);
        Partition widePartition = Mockito.mock(Partition.class);
        Partition narrowPartition = Mockito.mock(Partition.class);
        Mockito.when(widePartition.getId()).thenReturn(10L);
        Mockito.when(narrowPartition.getId()).thenReturn(20L);
        List<PartitionTablets> partitions = ImmutableList.of(new PartitionTablets(widePartition, wide, 2L),
                new PartitionTablets(narrowPartition, ImmutableList.of(narrow), 3L));

        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable session = new SessionVariable();
        Mockito.when(context.getSessionVariable()).thenReturn(session);
        try (MockedStatic<ConnectContext> contextStatic = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class)) {
            contextStatic.when(ConnectContext::get).thenReturn(context);
            configStatic.when(Config::isCloudMode).thenReturn(false);
            session.maxFetchRemoteTabletCount = 512;
            List<VersionedTablet> result = FetchRemoteTabletSchemaUtil.sampleTablets(partitions, sampleByPartition);
            Assertions.assertEquals(sampleByPartition ? 257 : 501, result.size());
            Assertions.assertTrue(result.stream().anyMatch(
                    entry -> entry.tablet() == narrow && entry.visibleVersion() == 3L));
            Assertions.assertTrue(result.stream().filter(entry -> entry.tablet() != narrow)
                    .allMatch(entry -> wide.contains(entry.tablet()) && entry.visibleVersion() == 2L));

            SessionVariable sender = new SessionVariable();
            sender.maxFetchRemoteTabletCount = 4;
            session.setForwardedSessionVariables(sender.getForwardVariables());
            List<PartitionTablets> smallPartitions = ImmutableList.of(
                    new PartitionTablets(widePartition, wide.subList(0, 4), 2L), partitions.get(1));
            Assertions.assertEquals(sampleByPartition ? 3 : 4,
                    FetchRemoteTabletSchemaUtil.sampleTablets(smallPartitions, sampleByPartition).size());

            session.maxFetchRemoteTabletCount = 1;
            List<VersionedTablet> single = FetchRemoteTabletSchemaUtil.sampleTablets(partitions, sampleByPartition);
            Assertions.assertEquals(1, single.size());
            if (sampleByPartition) {
                Assertions.assertSame(narrow, single.get(0).tablet());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void skipsCloudVersionLookupWhenSamplingIsDisabled(boolean sampleByPartition) throws Exception {
        CloudPartition partition = Mockito.mock(CloudPartition.class);
        List<PartitionTablets> partitions = ImmutableList.of(
                new PartitionTablets(partition, ImmutableList.of(tabletWithReplicas(101)), -1L));
        ConnectContext context = Mockito.mock(ConnectContext.class);
        SessionVariable session = new SessionVariable();
        session.maxFetchRemoteTabletCount = 0;
        Mockito.when(context.getSessionVariable()).thenReturn(session);
        try (MockedStatic<ConnectContext> contextStatic = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> cloudStatic = Mockito.mockStatic(CloudPartition.class)) {
            contextStatic.when(ConnectContext::get).thenReturn(context);
            configStatic.when(Config::isCloudMode).thenReturn(true);
            Assertions.assertTrue(FetchRemoteTabletSchemaUtil.sampleTablets(partitions, sampleByPartition).isEmpty());
            cloudStatic.verifyNoInteractions();
        }
    }

    @Test
    void collectsCloudTabletsUsingOneVersionLookup() throws Exception {
        List<CloudPartition> cloudPartitions = ImmutableList.of(Mockito.mock(CloudPartition.class),
                Mockito.mock(CloudPartition.class), Mockito.mock(CloudPartition.class));
        Tablet first = tabletWithReplicas(101);
        Tablet last = tabletWithReplicas(303);
        List<PartitionTablets> partitions = ImmutableList.of(new PartitionTablets(cloudPartitions.get(0), ImmutableList.of(first), -1L),
                new PartitionTablets(cloudPartitions.get(1), ImmutableList.of(tabletWithReplicas(202)), -1L),
                new PartitionTablets(cloudPartitions.get(2), ImmutableList.of(last), -1L));
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        long initVersion = Partition.PARTITION_INIT_VERSION;
        try (MockedStatic<ConnectContext> contextStatic = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> cloudStatic = Mockito.mockStatic(CloudPartition.class)) {
            contextStatic.when(ConnectContext::get).thenReturn(context);
            configStatic.when(Config::isCloudMode).thenReturn(true);
            cloudStatic.when(() -> CloudPartition.getSnapshotVisibleVersionFromMs(cloudPartitions, false))
                    .thenReturn(ImmutableList.of(initVersion + 1, initVersion, initVersion + 2));
            Assertions.assertEquals(ImmutableList.of(new VersionedTablet(first, initVersion + 1),
                    new VersionedTablet(last, initVersion + 2)),
                    FetchRemoteTabletSchemaUtil.sampleTablets(partitions, false));
            cloudStatic.verify(() -> CloudPartition.getSnapshotVisibleVersionFromMs(cloudPartitions, false));
        }
    }

    @Test
    void refreshesCachedEmptyCloudPartitionBeforeSkippingIt() throws Exception {
        CloudPartition partition = Mockito.mock(CloudPartition.class);
        Tablet tablet = tabletWithReplicas(101);
        Mockito.when(partition.getVisibleVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);
        Mockito.when(partition.getCachedVisibleVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        try (MockedStatic<ConnectContext> contextStatic = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> cloudStatic = Mockito.mockStatic(CloudPartition.class)) {
            contextStatic.when(ConnectContext::get).thenReturn(context);
            configStatic.when(Config::isCloudMode).thenReturn(true);
            cloudStatic.when(() -> CloudPartition.getSnapshotVisibleVersionFromMs(ImmutableList.of(partition), false))
                    .thenReturn(ImmutableList.of(Partition.PARTITION_INIT_VERSION + 1L));
            List<PartitionTablets> partitions = ImmutableList.of(new PartitionTablets(partition, ImmutableList.of(tablet), -1L));
            Assertions.assertEquals(ImmutableList.of(new VersionedTablet(tablet, Partition.PARTITION_INIT_VERSION + 1)),
                    FetchRemoteTabletSchemaUtil.sampleTablets(partitions, false));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void filtersDroppedAndRecreatedVariantRootsByParentId(boolean verified) throws Exception {
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        ColumnPB.Builder path = ColumnPB.newBuilder().setUniqueId(-1).setType("INT");
        PFetchRemoteSchemaResponse.Builder reply = PFetchRemoteSchemaResponse.newBuilder().setStatus(OK)
                .setMergedSchema(TabletSchemaPB.newBuilder()
                        .addColumn(path.setName("extra.old_key").setColumnPathInfo(
                                ColumnPathInfo.newBuilder().setParrentColumnUniqueId(17)))
                        .addColumn(path.setName("extra.new_key").setColumnPathInfo(
                                ColumnPathInfo.newBuilder().setParrentColumnUniqueId(18)))
                        .addColumn(path.setName("removed.key").setColumnPathInfo(
                                ColumnPathInfo.newBuilder().setParrentColumnUniqueId(19)))
                        .addColumn(path.setName("v.legacy").setColumnPathInfo(
                                ColumnPathInfo.newBuilder().setPath("v.legacy"))));
        if (verified) {
            reply.setTabletVersionsVerified(true);
        }
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any()))
                .thenReturn(Futures.immediateFuture(reply.build()));

        List<Column> columns = withBackends(proxy, true, false,
                () -> new FetchRemoteTabletSchemaUtil(ImmutableList.of(new VersionedTablet(tabletWithReplicas(101), 2L)),
                        Optional.of(ImmutableSet.of(18))).fetch());
        Assertions.assertEquals(ImmutableList.of("extra.new_key", "v.legacy"),
                columns.stream().map(Column::getName).collect(Collectors.toList()));
    }

    @Test
    void readsVariantPathsFromTheRequestedRollup() throws Exception {
        OlapTable table = Mockito.mock(OlapTable.class);
        MaterializedIndexMeta baseMeta = Mockito.mock(MaterializedIndexMeta.class);
        MaterializedIndexMeta rollupMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(table.getBaseIndexId()).thenReturn(1L);
        Mockito.when(table.getIndexMetaByIndexId(1L)).thenReturn(baseMeta);
        Mockito.when(table.getIndexMetaByIndexId(2L)).thenReturn(rollupMeta);
        Mockito.when(table.getEnableLightSchemaChange()).thenReturn(true);
        Column rollupRoot = new Column("v", Type.VARIANT);
        rollupRoot.setUniqueId(1);
        Mockito.when(table.getSchemaByIndexId(2L)).thenReturn(ImmutableList.of(rollupRoot));

        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getVisibleVersion()).thenReturn(3L);
        Tablet baseTablet = tabletWithReplicas(101);
        Tablet rollupTablet = tabletWithReplicas(202);
        MaterializedIndex base = Mockito.mock(MaterializedIndex.class);
        Mockito.when(base.getTablets()).thenReturn(ImmutableList.of(baseTablet));
        Mockito.when(partition.getBaseIndex()).thenReturn(base);
        MaterializedIndex rollup = Mockito.mock(MaterializedIndex.class);
        Mockito.when(rollup.getTablets()).thenReturn(ImmutableList.of(rollupTablet));
        Mockito.when(partition.getIndex(2L)).thenReturn(rollup);
        Mockito.when(table.getPartitions()).thenReturn(ImmutableList.of(partition));

        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenAnswer(invocation -> {
            PFetchRemoteSchemaRequest request = invocation.getArgument(1);
            Assertions.assertEquals(ImmutableList.of(202L), request.getTabletLocation(0).getTabletIdList());
            Assertions.assertEquals(ImmutableList.of(3L), request.getTabletLocation(0).getTabletVisibleVersionList());
            return Futures.immediateFuture(PFetchRemoteSchemaResponse.newBuilder()
                    .setStatus(OK).setTabletVersionsVerified(true)
                    .setMergedSchema(TabletSchemaPB.newBuilder().addColumn(
                            ColumnPB.newBuilder().setUniqueId(-1).setName("v.key").setType("INT")
                                    .setColumnPathInfo(ColumnPathInfo.newBuilder().setParrentColumnUniqueId(1))))
                    .build());
        });
        try (MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class)) {
            configStatic.when(Config::isCloudMode).thenReturn(false);
            ProcResult result = withBackends(proxy, true, false,
                    () -> new RemoteIndexSchemaProcDir(table, 2L).fetchResult());
            Assertions.assertEquals(ImmutableList.of("v", "v.key"), result.getRows().stream().map(row -> row.get(0)).collect(Collectors.toList()));
        }
    }

    @Test
    void scalarRollupReturnsCatalogFieldsWithoutReadingTablets() throws Exception {
        OlapTable table = Mockito.mock(OlapTable.class);
        MaterializedIndexMeta baseMeta = Mockito.mock(MaterializedIndexMeta.class);
        MaterializedIndexMeta rollupMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(table.getBaseIndexId()).thenReturn(1L);
        Mockito.when(table.getIndexMetaByIndexId(1L)).thenReturn(baseMeta);
        Mockito.when(table.getIndexMetaByIndexId(2L)).thenReturn(rollupMeta);
        Mockito.when(table.getSchemaByIndexId(2L)).thenReturn(ImmutableList.of(new Column("id", Type.INT)));
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(table.getPartitions()).thenReturn(ImmutableList.of(partition));
        Mockito.when(table.getPartition("p1")).thenReturn(partition);

        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        try (MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class)) {
            configStatic.when(Config::isCloudMode).thenReturn(true);
            withBackends(proxy, true, false, () -> {
                RemoteIndexSchemaProcDir dir = new RemoteIndexSchemaProcDir(table, 2L);
                Assertions.assertEquals(ImmutableList.of("id"),
                        dir.fetchResult().getRows().stream().map(row -> row.get(0)).collect(Collectors.toList()));
                Assertions.assertEquals(ImmutableList.of("id"),
                        dir.lookup("p1").fetchResult().getRows().stream().map(row -> row.get(0)).collect(Collectors.toList()));
                Assertions.assertThrows(AnalysisException.class, () -> dir.lookup("missing"));
                return null;
            });
        }
        Mockito.verify(partition, Mockito.never()).getIndex(Mockito.anyLong());
        Mockito.verifyNoInteractions(proxy);
    }

    @Test
    void rejectsRemoteColumnsFromAConcurrentLightSchemaChange() throws Exception {
        OlapTable table = Mockito.mock(OlapTable.class);
        MaterializedIndexMeta indexMeta = Mockito.mock(MaterializedIndexMeta.class);
        AtomicInteger schemaVersion = new AtomicInteger(7);
        Mockito.when(indexMeta.getSchemaVersion()).thenAnswer(invocation -> schemaVersion.get());
        Mockito.when(table.getIndexMetaByIndexId(1L)).thenReturn(indexMeta);
        Mockito.when(table.getBaseIndexId()).thenReturn(1L);
        Mockito.when(table.getSchemaByIndexId(1L)).thenReturn(ImmutableList.of(new Column("old_root", Type.VARIANT)));
        Partition partition = Mockito.mock(Partition.class);
        MaterializedIndex index = Mockito.mock(MaterializedIndex.class);
        Mockito.when(partition.getVisibleVersion()).thenReturn(2L);
        Mockito.when(partition.getIndex(1L)).thenReturn(index);
        Tablet tablet = tabletWithReplicas(101);
        Mockito.when(index.getTablets()).thenReturn(ImmutableList.of(tablet));
        Mockito.when(table.getPartitions()).thenReturn(ImmutableList.of(partition));
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenAnswer(invocation -> {
            schemaVersion.incrementAndGet();
            return Futures.immediateFuture(PFetchRemoteSchemaResponse.newBuilder()
                    .setStatus(OK).setTabletVersionsVerified(true)
                    .setMergedSchema(TabletSchemaPB.newBuilder().addColumn(
                            ColumnPB.newBuilder().setUniqueId(-1).setName("new_root.key").setType("INT")))
                    .build());
        });
        try (MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class)) {
            configStatic.when(Config::isCloudMode).thenReturn(false);
            AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                    () -> withBackends(proxy, true, false,
                            () -> new RemoteIndexSchemaProcDir(table, 1L).fetchResult()));
            Assertions.assertTrue(failure.getMessage().contains("Table schema changed"), failure.getMessage());
            Mockito.verify(proxy).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
        }
    }

    @Test
    void propagatesCloudBatchVersionLookupFailure() {
        List<CloudPartition> cloudPartitions = ImmutableList.of(Mockito.mock(CloudPartition.class),
                Mockito.mock(CloudPartition.class));
        List<PartitionTablets> partitions = ImmutableList.of(
                new PartitionTablets(cloudPartitions.get(0), ImmutableList.of(tabletWithReplicas(101)), -1L),
                new PartitionTablets(cloudPartitions.get(1), ImmutableList.of(tabletWithReplicas(202)), -1L));
        RpcException unavailable = new RpcException("meta-service", "injected batch version failure");
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        try (MockedStatic<ConnectContext> contextStatic = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> cloudStatic = Mockito.mockStatic(CloudPartition.class)) {
            contextStatic.when(ConnectContext::get).thenReturn(context);
            configStatic.when(Config::isCloudMode).thenReturn(true);
            cloudStatic.when(() -> CloudPartition.getSnapshotVisibleVersionFromMs(cloudPartitions, false))
                    .thenThrow(unavailable);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> FetchRemoteTabletSchemaUtil.sampleTablets(partitions, false));
            Assertions.assertTrue(error.getMessage().contains("could not fetch partition versions"));
            Assertions.assertSame(unavailable, error.getCause());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keepsSchemaAndTabletsTogetherAcrossConcurrentIndexReplacement(boolean namedPartition) throws Exception {
        ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.doAnswer(invocation -> {
            lock.readLock().lock();
            return null;
        }).when(table).readLock();
        Mockito.doAnswer(invocation -> {
            lock.readLock().unlock();
            return null;
        }).when(table).readUnlock();
        long indexId = 1;
        MaterializedIndexMeta indexMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(table.getIndexMetaByIndexId(indexId)).thenReturn(indexMeta);
        Mockito.when(table.getBaseIndexId()).thenReturn(indexId);
        AtomicReference<List<Column>> schema = new AtomicReference<>(ImmutableList.of(new Column("before", Type.VARIANT)));
        Mockito.when(table.getSchemaByIndexId(indexId)).thenAnswer(invocation -> {
            Assertions.assertTrue(lock.getReadHoldCount() > 0);
            return schema.get();
        });

        CloudPartition partition = Mockito.mock(CloudPartition.class);
        Mockito.when(table.getPartitions()).thenReturn(ImmutableList.of(partition));
        Mockito.when(table.getPartition("p1")).thenReturn(partition);
        Tablet originalTablet = tabletWithReplicas(101);
        Tablet replacementTablet = tabletWithReplicas(202);
        MaterializedIndex original = Mockito.mock(MaterializedIndex.class);
        Mockito.when(original.getTablets()).thenReturn(ImmutableList.of(originalTablet));
        MaterializedIndex replacement = Mockito.mock(MaterializedIndex.class);
        Mockito.when(replacement.getTablets()).thenReturn(ImmutableList.of(replacementTablet));
        AtomicReference<MaterializedIndex> baseIndex = new AtomicReference<>(original);
        Mockito.when(partition.getIndex(indexId)).thenAnswer(invocation -> {
            Assertions.assertTrue(lock.getReadHoldCount() > 0);
            return baseIndex.get();
        });
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any())).thenAnswer(invocation -> {
            Assertions.assertEquals(0, lock.getReadHoldCount());
            PFetchRemoteSchemaRequest request = invocation.getArgument(1);
            Assertions.assertEquals(ImmutableList.of(101L), request.getTabletLocation(0).getTabletIdList());
            Assertions.assertEquals(ImmutableList.of(2L), request.getTabletLocation(0).getTabletVisibleVersionList());
            return Futures.immediateFuture(PFetchRemoteSchemaResponse.newBuilder()
                    .setStatus(OK).setTabletVersionsVerified(true)
                    .setMergedSchema(TabletSchemaPB.getDefaultInstance()).build());
        });

        try (MockedStatic<Config> configStatic = Mockito.mockStatic(Config.class);
                MockedStatic<CloudPartition> cloudStatic = Mockito.mockStatic(CloudPartition.class)) {
            configStatic.when(Config::isCloudMode).thenReturn(true);
            cloudStatic.when(() -> CloudPartition.getSnapshotVisibleVersionFromMs(ImmutableList.of(partition), false))
                    .thenAnswer(invocation -> {
                        Assertions.assertEquals(0, lock.getReadHoldCount());
                        CompletableFuture.runAsync(() -> {
                            lock.writeLock().lock();
                            try {
                                schema.set(ImmutableList.of(new Column("after", Type.VARIANT)));
                                baseIndex.set(replacement);
                            } finally {
                                lock.writeLock().unlock();
                            }
                        }).get(5, TimeUnit.SECONDS);
                        return ImmutableList.of(Partition.PARTITION_INIT_VERSION + 1L);
                    });
            ProcResult result = withBackends(proxy, true, false, () -> {
                RemoteIndexSchemaProcDir dir = new RemoteIndexSchemaProcDir(table, indexId);
                ProcNodeInterface node = namedPartition ? dir.lookup("p1") : dir;
                return node.fetchResult();
            });
            Assertions.assertEquals(ImmutableList.of("before"), result.getRows().stream().map(row -> row.get(0)).collect(Collectors.toList()));
            Mockito.verify(proxy).fetchRemoteTabletSchemaAsync(Mockito.any(), Mockito.any());
        }
    }

    private List<Column> fetch(BackendServiceProxy proxy, boolean firstAlive, boolean secondAlive) throws Exception {
        Tablet tablet = tabletWithReplicas(101);
        return withBackends(proxy, firstAlive, secondAlive,
                () -> new FetchRemoteTabletSchemaUtil(
                        ImmutableList.of(new VersionedTablet(tablet, 2L)), Optional.empty()).fetch());
    }

    private Tablet tabletWithReplicas(long tabletId) {
        Tablet tablet = Mockito.mock(Tablet.class);
        Mockito.when(tablet.getId()).thenReturn(tabletId);
        Replica first = Mockito.mock(Replica.class);
        Replica second = Mockito.mock(Replica.class);
        Mockito.when(first.isAlive()).thenReturn(true);
        Mockito.when(second.isAlive()).thenReturn(true);
        Mockito.when(first.getBackendIdWithoutException()).thenReturn(1L);
        Mockito.when(second.getBackendIdWithoutException()).thenReturn(2L);
        Mockito.when(tablet.getReplicas()).thenReturn(ImmutableList.of(first, second));
        return tablet;
    }

    private <T> T withBackends(BackendServiceProxy proxy, boolean firstAlive, boolean secondAlive,
            Callable<T> fetch) throws Exception {
        SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
        Backend firstBackend = new Backend(1L, "backend1", 9050);
        firstBackend.setAlive(firstAlive);
        Backend secondBackend = new Backend(2L, "backend2", 9050);
        secondBackend.setAlive(secondAlive);
        Mockito.when(systemInfo.getBackend(1L)).thenReturn(firstBackend);
        Mockito.when(systemInfo.getBackend(2L)).thenReturn(secondBackend);

        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<BackendServiceProxy> proxyStatic = Mockito.mockStatic(BackendServiceProxy.class);
                MockedStatic<ConnectContext> contextStatic = Mockito.mockStatic(ConnectContext.class)) {
            envStatic.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);
            proxyStatic.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            contextStatic.when(ConnectContext::get).thenReturn(context);
            return fetch.call();
        }
    }
}
