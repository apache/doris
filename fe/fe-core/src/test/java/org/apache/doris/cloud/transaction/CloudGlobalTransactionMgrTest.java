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

package org.apache.doris.cloud.transaction;

import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.catalog.stream.CloudOlapTableStreamUpdate;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudFEVersionSynchronizer;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.proto.Cloud.AbortTxnResponse;
import org.apache.doris.cloud.proto.Cloud.AdvanceTsoFenceResponse;
import org.apache.doris.cloud.proto.Cloud.BeginTxnResponse;
import org.apache.doris.cloud.proto.Cloud.CheckTxnConflictResponse;
import org.apache.doris.cloud.proto.Cloud.CommitTxnRequest;
import org.apache.doris.cloud.proto.Cloud.CommitTxnResponse;
import org.apache.doris.cloud.proto.Cloud.GetCurrentMaxTxnResponse;
import org.apache.doris.cloud.proto.Cloud.MetaServiceCode;
import org.apache.doris.cloud.proto.Cloud.ScanTxnLabelRequest;
import org.apache.doris.cloud.proto.Cloud.ScanTxnLabelResponse;
import org.apache.doris.cloud.proto.Cloud.TxnInfoPB;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.DuplicatedRequestException;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.LabelAlreadyUsedException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.extensions.insert.streaming.StreamingTaskTxnCommitAttachment;
import org.apache.doris.load.DeleteJob;
import org.apache.doris.load.routineload.RLTaskTxnCommitAttachment;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TCloudVersionInfo;
import org.apache.doris.thrift.TFrontendSyncCloudVersionRequest;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTabletCommitInfo;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.SubTransactionState;
import org.apache.doris.transaction.TabletCommitInfo;
import org.apache.doris.transaction.TransactionCommitFailedException;
import org.apache.doris.transaction.TransactionNotFoundException;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnStateChangeCallback;
import org.apache.doris.tso.TSOService;

import com.google.common.collect.Lists;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.OngoingStubbing;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

public class CloudGlobalTransactionMgrTest {

    private static final String RPC_ERROR = "rpc_error";

    private static FakeEditLog fakeEditLog;
    private static FakeEnv fakeEnv;
    private static GlobalTransactionMgrIface masterTransMgr;
    private static Env masterEnv;

    private TransactionState.TxnCoordinator transactionSource = new TransactionState.TxnCoordinator(
            TransactionState.TxnSourceType.FE, 0, "localfe", System.currentTimeMillis());

    @BeforeEach
    public void setUp() throws Exception {

        Config.cloud_unique_id = "cloud_unique_id";
        Config.meta_service_endpoint = "127.0.0.1:20121";
        fakeEditLog = new FakeEditLog();
        fakeEnv = new FakeEnv();
        Env catalog = CatalogTestUtil.createTestCatalog();
        masterEnv = Mockito.mock(CloudEnv.class, AdditionalAnswers.delegatesTo(catalog));
        Mockito.doReturn(new CloudFEVersionSynchronizer()).when((CloudEnv) masterEnv).getCloudFEVersionSynchronizer();
        // Env.getCurrentGlobalTransactionMgr reads the field directly rather than calling the delegated getter.
        Deencapsulation.setField(masterEnv, "globalTransactionMgr", catalog.getGlobalTransactionMgr());
        FakeEnv.setEnv(masterEnv);
        FakeEnv.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        masterTransMgr = masterEnv.getGlobalTransactionMgr();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
        if (fakeEnv != null) {
            fakeEnv.close();
        }
        if (fakeEditLog != null) {
            fakeEditLog.close();
        }
    }

    private static TxnInfoPB scanTxnInfo(long id, String label) {
        return TxnInfoPB.newBuilder().setDbId(42).setTxnId(id).setLabel(label)
                .setStatus(Cloud.TxnStatusPB.TXN_STATUS_VISIBLE)
                .setLoadJobSourceType(Cloud.LoadJobSourceTypePB.LOAD_JOB_SRC_TYPE_BACKEND_STREAMING)
                .setCoordinator(Cloud.TxnCoordinatorPB.newBuilder()
                        .setSourceType(Cloud.TxnSourceTypePB.TXN_SOURCE_TYPE_BE))
                .build();
    }

    @Test
    public void testShowTxnLabelMatchPagesAndCapsMatchingRows() throws Exception {
        int previousMaxRows = Config.cloud_show_txn_label_match_max_rows;
        int previousPageSize = Config.cloud_show_txn_label_match_scan_page_size;
        Config.cloud_show_txn_label_match_max_rows = 2;
        Config.cloud_show_txn_label_match_scan_page_size = 7;
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Cloud.MetaServiceResponseStatus ok =
                    Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK).build();
            ByteString firstCursor = ByteString.copyFromUtf8("first");
            ByteString secondCursor = ByteString.copyFromUtf8("second");
            Mockito.when(proxy.scanTxnLabel(Mockito.any())).thenReturn(
                    ScanTxnLabelResponse.newBuilder().setStatus(ok).setNextKey(firstCursor).build(),
                    ScanTxnLabelResponse.newBuilder().setStatus(ok)
                            .addTxnInfos(scanTxnInfo(10, "load-oldest-done"))
                            .addTxnInfos(scanTxnInfo(15, "load-old-done"))
                            .addTxnInfos(scanTxnInfo(99, "load-nonmatch"))
                            .setNextKey(secondCursor).build(),
                    ScanTxnLabelResponse.newBuilder().setStatus(ok)
                            .addTxnInfos(scanTxnInfo(21, "load-new-done"))
                            .build());

            List<List<String>> rows = masterTransMgr.getDbTransInfoByLabelMatch(42, "load-.*-done");
            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals(List.of("21", "load-new-done"), rows.get(0).subList(0, 2));
            Assertions.assertEquals(List.of("15", "load-old-done"), rows.get(1).subList(0, 2));

            ArgumentCaptor<ScanTxnLabelRequest> captor = ArgumentCaptor.forClass(ScanTxnLabelRequest.class);
            Mockito.verify(proxy, Mockito.times(3)).scanTxnLabel(captor.capture());
            List<ScanTxnLabelRequest> requests = captor.getAllValues();
            ScanTxnLabelRequest first = requests.get(0);
            Assertions.assertEquals(42, first.getDbId());
            Assertions.assertEquals("load-", first.getLabelPrefix());
            Assertions.assertFalse(first.hasStartKey());
            for (ScanTxnLabelRequest page : requests) {
                Assertions.assertEquals(7, page.getLimit());
            }
            Assertions.assertEquals(firstCursor, requests.get(1).getStartKey());
            Assertions.assertEquals(secondCursor, requests.get(2).getStartKey());
        } finally {
            Config.cloud_show_txn_label_match_max_rows = previousMaxRows;
            Config.cloud_show_txn_label_match_scan_page_size = previousPageSize;
        }
    }

    @ParameterizedTest
    @CsvSource({".*done, ''", "load.*|other, ''", "ab?, a", "ab*, a", "ab{0}, a", "load_.*, load_",
            "a.b.*, a", "ab, ab", "a(b|c).*, ''", "ab+, ab", "ab\\.c, ab", "ab(?i)c, ab"})
    public void testShowTxnLabelMatchUsesLiteralPrefix(String regex, String prefix) throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Mockito.when(proxy.scanTxnLabel(Mockito.any())).thenReturn(ScanTxnLabelResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .build());

            Assertions.assertTrue(masterTransMgr.getDbTransInfoByLabelMatch(42, regex).isEmpty());
            ArgumentCaptor<ScanTxnLabelRequest> captor = ArgumentCaptor.forClass(ScanTxnLabelRequest.class);
            Mockito.verify(proxy).scanTxnLabel(captor.capture());
            Assertions.assertEquals(prefix, captor.getValue().getLabelPrefix());
        }
    }

    @Test
    public void testShowTxnLabelMatchFailsOnScanBudget() throws Exception {
        int previousMaxScan = Config.cloud_show_txn_label_match_max_scan_keys;
        Config.cloud_show_txn_label_match_max_scan_keys = 2;
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Cloud.MetaServiceResponseStatus ok =
                    Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK).build();
            ScanTxnLabelResponse lastPage = ScanTxnLabelResponse.newBuilder().setStatus(ok)
                    .addTxnInfos(scanTxnInfo(1, "nonmatch"))
                    .addTxnInfos(scanTxnInfo(2, "load-done"))
                    .build();
            Mockito.when(proxy.scanTxnLabel(Mockito.any())).thenReturn(
                    ScanTxnLabelResponse.newBuilder().setStatus(ok)
                            .setNextKey(ByteString.copyFromUtf8("first")).setScannedKeys(1).build(),
                    ScanTxnLabelResponse.newBuilder().setStatus(ok)
                            .setNextKey(ByteString.copyFromUtf8("second")).setScannedKeys(1).build(),
                    lastPage);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> masterTransMgr.getDbTransInfoByLabelMatch(42, ".*done"));
            Assertions.assertTrue(error.getMessage().contains("cloud_show_txn_label_match_max_scan_keys"));
            ArgumentCaptor<ScanTxnLabelRequest> captor = ArgumentCaptor.forClass(ScanTxnLabelRequest.class);
            Mockito.verify(proxy, Mockito.times(2)).scanTxnLabel(captor.capture());
            Assertions.assertEquals(2, captor.getAllValues().get(0).getMaxScanKeys());
            Assertions.assertEquals(1, captor.getAllValues().get(1).getMaxScanKeys());

            // Without scanned_keys the two infos exceed the one-key allowance, but the scan is complete.
            Config.cloud_show_txn_label_match_max_scan_keys = 1;
            Assertions.assertEquals(1, masterTransMgr.getDbTransInfoByLabelMatch(42, ".*done").size());
        } finally {
            Config.cloud_show_txn_label_match_max_scan_keys = previousMaxScan;
        }
    }

    @Test
    public void testShowTxnLabelMatchRejectsUnchangedCursor() throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            ScanTxnLabelResponse page = ScanTxnLabelResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .setNextKey(ByteString.copyFromUtf8("cursor"))
                    .setScannedKeys(1)
                    .build();
            Mockito.when(proxy.scanTxnLabel(Mockito.any())).thenReturn(page);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> masterTransMgr.getDbTransInfoByLabelMatch(42, "load.*"));
            Assertions.assertTrue(error.getMessage().contains("unchanged transaction label scan cursor"));
            Mockito.verify(proxy, Mockito.times(2)).scanTxnLabel(Mockito.any());
        }
    }

    @Test
    public void testShowTxnLabelMatchFailsOnExpiredDeadline() {
        int previousTimeout = Config.cloud_show_txn_label_match_timeout_ms;
        Config.cloud_show_txn_label_match_timeout_ms = 0;
        try {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> masterTransMgr.getDbTransInfoByLabelMatch(42, ".*done"));
            Assertions.assertTrue(error.getMessage().contains(
                    "SHOW TRANSACTION label scan exceeded 0 ms; use a longer literal prefix"));
            Assertions.assertTrue(error.getMessage().contains("cloud_show_txn_label_match_timeout_ms"));
            Assertions.assertTrue(error.getMessage().contains("query_timeout"));
        } finally {
            Config.cloud_show_txn_label_match_timeout_ms = previousTimeout;
        }
    }

    @Test
    public void testShowTxnLabelMatchRequiresNewMetaService() throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Mockito.when(proxy.scanTxnLabel(Mockito.any()))
                    .thenThrow(new RpcException("", "method not found", Status.UNIMPLEMENTED.asRuntimeException()));

            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> masterTransMgr.getDbTransInfoByLabelMatch(42, "load.*"));
            Assertions.assertTrue(error.getMessage().contains("upgrade MetaService"));
        }
    }

    @Test
    public void testAdvanceTsoFence() throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Mockito.when(proxy.advanceTsoFence(Mockito.any())).thenReturn(AdvanceTsoFenceResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .setTsoFence(101).build());
            Assertions.assertEquals(101, masterTransMgr.advanceTsoFence(100));
            ArgumentCaptor<Cloud.AdvanceTsoFenceRequest> capture =
                    ArgumentCaptor.forClass(Cloud.AdvanceTsoFenceRequest.class);
            Mockito.verify(proxy).advanceTsoFence(capture.capture());
            Assertions.assertEquals(100, capture.getValue().getProposedFenceTso());
        }
    }

    @Test
    public void testBeginTransaction() throws Exception {
        AtomicLong id = new AtomicLong(1000);
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Mockito.doAnswer(invocation -> {
                BeginTxnResponse.Builder beginTxnResponseBuilder = BeginTxnResponse.newBuilder();
                beginTxnResponseBuilder.setTxnId(id.getAndIncrement())
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK).setMsg("OK"));
                return beginTxnResponseBuilder.build();
            }).when(mockProxy).beginTxn(Mockito.any());

            long transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1, Lists.newArrayList(CatalogTestUtil.testTableId1),
                    CatalogTestUtil.testTxnLabel1,
                    transactionSource,
                    TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

            Assertions.assertEquals(transactionId + 1, id.get());
        }
    }

    @Test
    public void testBeginTransactionConflict() throws Exception {
        AtomicLong id = new AtomicLong(1000);
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            final int[] times = {1};
            Mockito.doAnswer(invocation -> {
                BeginTxnResponse.Builder beginTxnResponseBuilder = BeginTxnResponse.newBuilder();
                if (times[0] > 5) {
                    beginTxnResponseBuilder.setTxnId(id.getAndIncrement())
                            .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK).setMsg("OK"));
                } else {
                    beginTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.KV_TXN_CONFLICT).setMsg("kv txn conflict"));
                }
                times[0]++;
                return beginTxnResponseBuilder.build();
            }).when(mockProxy).beginTxn(Mockito.any());

            long transactionId = masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1, Lists.newArrayList(CatalogTestUtil.testTableId1),
                    CatalogTestUtil.testTxnLabel1,
                    transactionSource,
                    TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);

            Assertions.assertEquals(transactionId + 1, id.get());
        }
    }

    @Test
    public void testBeginTransactionLabelAlreadyUsedException() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            BeginTxnResponse response = BeginTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.TXN_LABEL_ALREADY_USED).setMsg("label already used"))
                    .build();
            Mockito.doReturn(response).when(mockProxy).beginTxn(Mockito.any());

            Assertions.assertThrows(LabelAlreadyUsedException.class,
                    () -> {
                            masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1, Lists.newArrayList(CatalogTestUtil.testTableId1),
                                    CatalogTestUtil.testTxnLabel1,
                                    transactionSource,
                                    TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
                });
        }
    }

    @Test
    public void testBeginTransactionDuplicatedRequestException() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            BeginTxnResponse response = BeginTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.TXN_DUPLICATED_REQ).setMsg("duplicated request"))
                    .build();
            Mockito.doReturn(response).when(mockProxy).beginTxn(Mockito.any());

            Assertions.assertThrows(DuplicatedRequestException.class,
                    () -> {
                            masterTransMgr.beginTransaction(CatalogTestUtil.testDbId1, Lists.newArrayList(CatalogTestUtil.testTableId1),
                                    CatalogTestUtil.testTxnLabel1,
                                    transactionSource,
                                    TransactionState.LoadJobSourceType.FRONTEND, Config.stream_load_default_timeout_second);
                });
        }
    }

    @Test
    public void testCommitTransaction() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            TxnInfoPB.Builder txnInfoBuilder = TxnInfoPB.newBuilder();
            txnInfoBuilder.setDbId(CatalogTestUtil.testTableId1);
            txnInfoBuilder.addAllTableIds(Lists.newArrayList(CatalogTestUtil.testTableId1));
            txnInfoBuilder.setLabel(CatalogTestUtil.testTxnLabel1);
            txnInfoBuilder.setListenerId(-1);
            CommitTxnResponse response = CommitTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setTxnInfo(txnInfoBuilder.build())
                    .build();
            Mockito.doReturn(response).when(mockProxy).commitTxn(Mockito.any());

            long transactionId = 123533;
            Table testTable1 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(testTable1),
                    transactionId, null, null);
        }
    }

    @ParameterizedTest
    @CsvSource({"normal,missing,-1,reject", "streaming,missing,-1,reject", "2pc,missing,-1,reject",
            "subtxn,missing,-1,reject", "normal,TXN_STATUS_PREPARED,12345,reject",
            "normal,TXN_STATUS_PRECOMMITTED,12345,reject", "normal,TXN_STATUS_ABORTED,12345,reject",
            "normal,TXN_STATUS_COMMITTED,-1,success", "normal,TXN_STATUS_COMMITTED,0,success",
            "normal,TXN_STATUS_COMMITTED,,success",
            "normal,rpc_error,-1,reject", "normal,TXN_STATUS_VISIBLE,12345,success",
            "normal,TXN_STATUS_COMMITTED,12345,success", "normal,TXN_STATUS_VISIBLE,-1,success",
            "normal,TXN_STATUS_VISIBLE,,success",
            "subtxn,TXN_STATUS_VISIBLE,12345,success", "2pc,TXN_STATUS_VISIBLE,12345,2pc_error"})
    public void testDisabledChangelogCommitRetry(String mode, String status, Long persistedTso, String outcome)
            throws Exception {
        long expectedTso = persistedTso == null ? -1 : persistedTso;
        boolean streamingJob = mode.equals("streaming");
        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        OlapTable plainTable = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
        OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
        // The base catalog fixture uses local partitions; successful retries invalidate Cloud version caches.
        for (Partition partition : List.copyOf(table.getPartitions())) {
            table.addPartition(new CloudPartition(partition.getId(), partition.getName(), partition.getBaseIndex(),
                    partition.getDistributionInfo(), db.getId(), table.getId()));
        }
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        ReentrantReadWriteLock jobLock = new ReentrantReadWriteLock(true);
        StreamingTaskTxnCommitAttachment attachment = streamingJob
                ? new StreamingTaskTxnCommitAttachment(9876, 9877, 1, 1, 1, 1, 0, "[]") : null;
        TxnStateChangeCallback callback = streamingJob
                ? Mockito.mock(StreamingInsertJob.class, Mockito.CALLS_REAL_METHODS)
                : Mockito.mock(TxnStateChangeCallback.class);
        Mockito.doReturn(9876L).when(callback).getId();
        if (streamingJob) {
            Deencapsulation.setField(callback, "lock", jobLock);
            // Reproduce beforeCommitted's lock/attachment contract; exercise the real failure callback.
            Mockito.doAnswer(invocation -> {
                jobLock.writeLock().lock();
                ((TransactionState) invocation.getArgument(0)).setTxnCommitAttachment(attachment);
                return null;
            }).when(callback).beforeCommitted(Mockito.any());
        }
        masterTransMgr.getCallbackFactory().addCallback(callback);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            Config.enable_feature_changelog = false;
            table.setChangelogConfig(new ChangelogConfig(true, ChangelogConfig.TTL_SECONDS, false));
            Mockito.doReturn(new TSOService()).when(masterEnv).getTSOService();
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            if (status.equals("rpc_error")) {
                Mockito.when(proxy.getTxn(Mockito.any())).thenThrow(new RpcException("MS", "unavailable"));
            } else if (!status.equals("missing")) {
                TxnInfoPB.Builder stored = TxnInfoPB.newBuilder().setDbId(db.getId()).setTxnId(123533)
                        .addTableIds(table.getId()).setListenerId(9876).setLabel("row_retry")
                        .setStatus(Cloud.TxnStatusPB.valueOf(status));
                if (persistedTso != null) {
                    stored.setCommitTso(persistedTso);
                }
                Mockito.when(proxy.getTxn(Mockito.any())).thenReturn(Cloud.GetTxnResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                        .setTxnInfo(stored).build());
                Mockito.when(proxy.commitTxn(Mockito.any())).thenReturn(CommitTxnResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(mode.equals("2pc")
                                ? MetaServiceCode.TXN_ALREADY_VISIBLE : MetaServiceCode.OK).setMsg("already visible"))
                        .setTxnInfo(stored.setStatus(Cloud.TxnStatusPB.TXN_STATUS_VISIBLE)).build());
            }

            for (int attempt = 0; attempt < 2; attempt++) {
                Executable commit = () -> {
                    if (mode.equals("2pc")) {
                        masterTransMgr.commitTransaction2PC(db, List.of(plainTable, table), 123533, 1000);
                    } else if (mode.equals("subtxn")) {
                        masterTransMgr.commitAndPublishTransaction(db, 123533, List.of(
                                new SubTransactionState(123533, plainTable, List.of(
                                        new TTabletCommitInfo(CatalogTestUtil.testTabletId1,
                                                CatalogTestUtil.testBackendId1)),
                                        SubTransactionState.SubTransactionType.INSERT),
                                new SubTransactionState(123534, table, List.of(
                                        new TTabletCommitInfo(CatalogTestUtil.testTabletId2,
                                                CatalogTestUtil.testBackendId1)),
                                        SubTransactionState.SubTransactionType.INSERT)), 1000);
                    } else {
                        masterTransMgr.commitTransactionWithoutLock(db.getId(), List.of(table),
                                123533, null, attachment);
                    }
                };
                if (outcome.equals("success")) {
                    Assertions.assertDoesNotThrow(commit);
                } else if (outcome.equals("2pc_error")) {
                    UserException exception = Assertions.assertThrows(UserException.class, commit);
                    Assertions.assertTrue(exception.getMessage().contains("already visible"));
                } else {
                    TransactionCommitFailedException exception = Assertions.assertThrows(
                            TransactionCommitFailedException.class, commit);
                    Assertions.assertTrue(exception.getCause().getMessage().contains("enable_feature_changelog"));
                }
                Assertions.assertEquals(0, jobLock.getWriteHoldCount());
                Assertions.assertNull(plainTable.getCommitLockOwner());
                Assertions.assertNull(table.getCommitLockOwner());
            }
            if (outcome.equals("reject")) {
                Mockito.verify(proxy, Mockito.never()).commitTxn(Mockito.any());
            } else {
                ArgumentCaptor<CommitTxnRequest> request = ArgumentCaptor.forClass(CommitTxnRequest.class);
                Mockito.verify(proxy, Mockito.times(2)).commitTxn(request.capture());
                for (CommitTxnRequest sent : request.getAllValues()) {
                    Assertions.assertEquals(expectedTso > 0, sent.hasCommitTso());
                    Assertions.assertEquals(expectedTso > 0, sent.getEnableCheckCommitTsoFence());
                    if (expectedTso > 0) {
                        Assertions.assertEquals(expectedTso, sent.getCommitTso());
                    }
                }
                if (outcome.equals("success")) {
                    ArgumentCaptor<TransactionState> result = ArgumentCaptor.forClass(TransactionState.class);
                    Mockito.verify(callback, Mockito.times(2)).afterCommitted(result.capture(), Mockito.eq(true));
                    Assertions.assertEquals(TransactionStatus.VISIBLE, result.getValue().getTransactionStatus());
                    Assertions.assertEquals(expectedTso, result.getValue().getCommitTSO());
                    Mockito.verify(callback, Mockito.times(2)).afterVisible(Mockito.any(), Mockito.eq(true));
                }
            }
        } finally {
            masterTransMgr.getCallbackFactory().removeCallback(9876);
            while (jobLock.isWriteLockedByCurrentThread()) {
                jobLock.writeLock().unlock();
            }
            disableChangelog(table);
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
        }
    }

    // Turns a fixture table that a test gave changelog back into a table without changelog.
    private static void disableChangelog(OlapTable table) {
        table.getTableProperty().modifyTableProperties(PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE, "false");
        table.getTableProperty().buildBinlogConfig();
    }

    @Test
    public void testCommitTransactionRetriesWithTsoAboveFence() throws Exception {
        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        OlapTable table = (OlapTable) masterEnv.getInternalCatalog()
                .getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(CatalogTestUtil.testTableId1);
        try {
            Config.enable_feature_changelog = true;
            FakeEnv.setEnv(masterEnv);
            table.setChangelogConfig(new ChangelogConfig(true, ChangelogConfig.TTL_SECONDS, false));

            TSOService tsoService = Mockito.mock(TSOService.class);
            Mockito.when(tsoService.getCommitTSO(Mockito.eq(CatalogTestUtil.testDbId1),
                    Mockito.eq(123533L), Mockito.anySet())).thenReturn(100L);
            Mockito.when(tsoService.getCommitTSOAfterFence(Mockito.eq(CatalogTestUtil.testDbId1),
                    Mockito.eq(123533L), Mockito.anySet(), Mockito.eq(100L), Mockito.eq(200L)))
                    .thenReturn(201L);
            Mockito.doReturn(tsoService).when(masterEnv).getTSOService();

            MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
            TxnInfoPB txnInfo = TxnInfoPB.newBuilder()
                    .setDbId(CatalogTestUtil.testDbId1)
                    .addTableIds(CatalogTestUtil.testTableId1)
                    .setTxnId(123533L)
                    .setListenerId(-1)
                    .build();
            Mockito.when(proxy.commitTxn(Mockito.any()))
                    .thenReturn(CommitTxnResponse.newBuilder()
                                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                            .setCode(MetaServiceCode.TXN_COMMIT_TSO_EXPIRED))
                                    .setTsoFence(200L)
                                    .build(),
                            CommitTxnResponse.newBuilder()
                                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                            .setCode(MetaServiceCode.OK))
                                    .setTxnInfo(txnInfo)
                                    .build());
            try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
                mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
                masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1,
                        Lists.newArrayList(table), 123533L, null, null);
            }

            ArgumentCaptor<Cloud.CommitTxnRequest> requests =
                    ArgumentCaptor.forClass(Cloud.CommitTxnRequest.class);
            Mockito.verify(proxy, Mockito.times(2)).commitTxn(requests.capture());
            Assertions.assertEquals(100L, requests.getAllValues().get(0).getCommitTso());
            Assertions.assertTrue(requests.getAllValues().get(0).getEnableCheckCommitTsoFence());
            Assertions.assertEquals(201L, requests.getAllValues().get(1).getCommitTso());
            Assertions.assertTrue(requests.getAllValues().get(1).getEnableCheckCommitTsoFence());
            Mockito.verify(proxy, Mockito.never()).getTxn(Mockito.any());
            Mockito.verify(tsoService).markTxnFinished(CatalogTestUtil.testDbId1, 123533L);
        } finally {
            disableChangelog(table);
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
        }
    }

    @Test
    public void testCommitTransactionCarriesTableStreamUpdates() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            TxnInfoPB txnInfo = TxnInfoPB.newBuilder()
                    .setDbId(CatalogTestUtil.testDbId1)
                    .addTableIds(CatalogTestUtil.testTableId1)
                    .setTxnId(123533)
                    .setLabel(CatalogTestUtil.testTxnLabel1)
                    .setListenerId(-1)
                    .build();
            Mockito.doReturn(CommitTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setTxnInfo(txnInfo)
                    .build()).when(mockProxy).commitTxn(Mockito.any());

            Cloud.TableStreamIdentityPB identity = Cloud.TableStreamIdentityPB.newBuilder()
                    .setBaseDbId(10)
                    .setBaseTableId(20)
                    .setStreamDbId(30)
                    .setStreamId(40)
                    .build();
            Cloud.TableStreamPartitionUpdatePB partitionUpdate =
                    Cloud.TableStreamPartitionUpdatePB.newBuilder()
                            .setPartitionId(50)
                            .setExpectedState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setExpectedOffsetTso(60)
                            .setNextOffsetTso(70)
                            .build();
            CloudOlapTableStreamUpdate update = new CloudOlapTableStreamUpdate(identity,
                    java.util.Map.of(50L, partitionUpdate));
            TableStreamUpdateInfo updateInfo = new TableStreamUpdateInfo(30L, 40L, update);
            Cloud.TableStreamIdentityPB secondIdentity = Cloud.TableStreamIdentityPB.newBuilder()
                    .setBaseDbId(11)
                    .setBaseTableId(21)
                    .setStreamDbId(31)
                    .setStreamId(41)
                    .build();
            Cloud.TableStreamPartitionUpdatePB secondPartitionUpdate =
                    Cloud.TableStreamPartitionUpdatePB.newBuilder()
                            .setPartitionId(51)
                            .setExpectedState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                            .setNextOffsetTso(71)
                            .build();
            CloudOlapTableStreamUpdate secondUpdate = new CloudOlapTableStreamUpdate(secondIdentity,
                    java.util.Map.of(51L, secondPartitionUpdate));
            TableStreamUpdateInfo secondUpdateInfo = new TableStreamUpdateInfo(31L, 41L, secondUpdate);
            Table table = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);

            masterTransMgr.commitAndPublishTransaction(
                    masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1),
                    Lists.newArrayList(table), 123533, Lists.newArrayList(), 10_000, null,
                    Lists.newArrayList(updateInfo, secondUpdateInfo));

            ArgumentCaptor<Cloud.CommitTxnRequest> requestCaptor =
                    ArgumentCaptor.forClass(Cloud.CommitTxnRequest.class);
            Mockito.verify(mockProxy).commitTxn(requestCaptor.capture());
            Assertions.assertEquals(2, requestCaptor.getValue().getTableStreamUpdatesCount());
            Assertions.assertEquals(identity, requestCaptor.getValue().getTableStreamUpdates(0).getIdentity());
            Assertions.assertEquals(partitionUpdate.toBuilder().setBaseRowCount(-1).setChangelogRowCount(-1).build(),
                    requestCaptor.getValue().getTableStreamUpdates(0).getPartitionUpdates(0));
            Assertions.assertEquals(secondIdentity,
                    requestCaptor.getValue().getTableStreamUpdates(1).getIdentity());
            Assertions.assertEquals(secondPartitionUpdate.toBuilder()
                            .setBaseRowCount(-1).setChangelogRowCount(-1).build(),
                    requestCaptor.getValue().getTableStreamUpdates(1).getPartitionUpdates(0));
        }
    }

    @Test
    public void testStreamBaselineUsesAcceptedCountsAfterLostCommitResponse() throws Exception {
        Database db = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
        Column key = new Column("k", PrimitiveType.INT);
        key.setIsKey(true);
        List<Column> schema = List.of(key);
        OlapTable source = new OlapTable(1000L, "row_count_source", schema, KeysType.DUP_KEYS,
                new PartitionInfo(), new RandomDistributionInfo(1));
        source.setChangelogConfig(new ChangelogConfig(true, ChangelogConfig.TTL_SECONDS, false));
        source.getPartitionInfo().addPartition(1003L, DataProperty.DEFAULT_HDD_DATA_PROPERTY,
                new ReplicaAllocation((short) 1), false, true);
        source.setBaseIndexId(1001L);
        source.setIndexMeta(1001L, "row_count_source", schema, 1, 1,
                (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        source.setChangelogIndexMeta(new MaterializedIndexMeta(1002L, source.generateTableChangelogSchema(), 1, 1,
                (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS, null), "changelog");
        MaterializedIndex base = new MaterializedIndex(1001L, MaterializedIndex.IndexState.NORMAL);
        MaterializedIndex changelog = new MaterializedIndex(1002L, MaterializedIndex.IndexState.NORMAL);
        base.setRowCount(50L);
        changelog.setRowCount(100L);
        CloudPartition partition = new CloudPartition(1003L, "p1", base, new RandomDistributionInfo(1),
                db.getId(), source.getId());
        partition.createRollupIndex(changelog);
        source.addPartition(partition);
        db.registerTable(source);
        OlapTableStream stream = new OlapTableStream(1004L, "row_count_stream", source);
        db.registerTable(stream);
        Cloud.TableStreamIdentityPB identity = Cloud.TableStreamIdentityPB.newBuilder()
                .setBaseDbId(db.getId()).setBaseTableId(source.getId())
                .setStreamDbId(db.getId()).setStreamId(stream.getId()).build();
        Cloud.TableStreamPartitionUpdatePB offset = Cloud.TableStreamPartitionUpdatePB.newBuilder()
                .setPartitionId(1003L).setExpectedState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setExpectedOffsetTso(100L).setNextOffsetTso(200L).build();
        TableStreamUpdateInfo update = new TableStreamUpdateInfo(db.getId(), stream.getId(),
                new CloudOlapTableStreamUpdate(identity, Map.of(1003L, offset)));
        Table sink = db.getTableOrMetaException(CatalogTestUtil.testTableId1);
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        AtomicReference<Cloud.TableStreamPartitionUpdatePB> accepted = new AtomicReference<>();
        Mockito.when(proxy.commitTxn(Mockito.any())).thenAnswer(invocation -> {
            CommitTxnRequest request = invocation.getArgument(0);
            Cloud.TableStreamPartitionUpdatePB sample = request.getTableStreamUpdates(0).getPartitionUpdates(0);
            if (accepted.compareAndSet(null, sample)) {
                Assertions.assertEquals(50L, sample.getBaseRowCount());
                Assertions.assertEquals(100L, sample.getChangelogRowCount());
                base.setRowCount(70L);
                changelog.setRowCount(130L);
                throw new RpcException("MS", "response lost after commit");
            }
            Assertions.assertEquals(70L, sample.getBaseRowCount());
            Assertions.assertEquals(130L, sample.getChangelogRowCount());
            return CommitTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .setTxnInfo(TxnInfoPB.newBuilder().setDbId(db.getId()).addTableIds(sink.getId())
                            .setTxnId(123533L).setListenerId(-1)).build();
        });
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Executable commit = () -> masterTransMgr.commitAndPublishTransaction(db, List.of(sink), 123533L,
                    List.of(), 10_000L, null, List.of(update));
            Assertions.assertThrows(UserException.class, commit);
            Assertions.assertDoesNotThrow(commit);
        }
        Mockito.verify(proxy, Mockito.times(2)).commitTxn(Mockito.any());
        Assertions.assertNull(stream.getPartitionState(1003L));
        Cloud.TableStreamPartitionUpdatePB first = accepted.get();
        Cloud.TableStreamPartitionReadStatePB read = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setPartitionId(1003L).setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(200L).setEndTso(300L).setVisibleVersion(3L)
                .setBaseRowCount(first.getBaseRowCount()).setChangelogRowCount(first.getChangelogRowCount()).build();
        OlapTableStreamWrapper wrapper = new OlapTableStreamWrapper(stream, source, List.of());
        wrapper.installCloudReadStates(Map.of(1003L, read));
        Assertions.assertEquals(30L, wrapper.estimateChangelogRead(List.of(1003L),
                Map.of(1003L, Pair.of(201L, 301L)), BaseTableStream.StreamScanType.APPEND_ONLY).get(1003L));
    }

    @Test
    public void testSkipMakeTmpRsVisibleForIncompleteLazyCommit() throws Exception {
        CommitTxnResponse response = CommitTxnResponse.newBuilder()
                .setTxnInfo(TxnInfoPB.newBuilder().setTxnId(12345L).build())
                .setIsLazyCommit(true)
                .setIsLazyCommitIncomplete(true)
                .build();

        Assertions.assertFalse(invokeNotifyBesMakeTmpRsVisible(response));
    }

    @Test
    public void testMakeTmpRsVisibleForNonLazyCommitWithIncompleteFlag() throws Exception {
        CommitTxnResponse response = CommitTxnResponse.newBuilder()
                .setTxnInfo(TxnInfoPB.newBuilder().setTxnId(12346L).build())
                .setIsLazyCommit(false)
                .setIsLazyCommitIncomplete(true)
                .build();

        Assertions.assertTrue(invokeNotifyBesMakeTmpRsVisible(response));
    }

    @Test
    public void testMakeTmpRsVisibleForCompletedLazyCommit() throws Exception {
        CommitTxnResponse response = CommitTxnResponse.newBuilder()
                .setTxnInfo(TxnInfoPB.newBuilder().setTxnId(12347L).build())
                .setIsLazyCommit(true)
                .setIsLazyCommitIncomplete(false)
                .build();

        Assertions.assertTrue(invokeNotifyBesMakeTmpRsVisible(response));
    }

    @Test
    public void testMakeTmpRsVisibleForNonLazyCommit() throws Exception {
        CommitTxnResponse response = CommitTxnResponse.newBuilder()
                .setTxnInfo(TxnInfoPB.newBuilder().setTxnId(12348L).build())
                .setIsLazyCommit(false)
                .setIsLazyCommitIncomplete(false)
                .build();

        Assertions.assertTrue(invokeNotifyBesMakeTmpRsVisible(response));
    }

    private boolean invokeNotifyBesMakeTmpRsVisible(CommitTxnResponse response) throws Exception {
        boolean originalEnableNotify = Config.enable_notify_be_after_load_txn_commit;
        try {
            Config.enable_notify_be_after_load_txn_commit = true;
            AtomicBoolean notified = new AtomicBoolean(false);
            CloudGlobalTransactionMgr transactionMgr = new CloudGlobalTransactionMgr() {
                @Override
                public void sendMakeCloudTmpRsVisibleTasks(long txnId,
                        List<TTabletCommitInfo> commitInfos, Map<Long, Long> partitionVersionMap,
                        long updateVersionVisibleTime) {
                    notified.set(true);
                }
            };
            Method notifyMethod = CloudGlobalTransactionMgr.class.getDeclaredMethod(
                    "notifyBesMakeTmpRsVisible", CommitTxnResponse.class, List.class);
            notifyMethod.setAccessible(true);

            List<TabletCommitInfo> tabletCommitInfos =
                    Lists.newArrayList(new TabletCommitInfo(10001L, 10002L));

            notifyMethod.invoke(transactionMgr, response, tabletCommitInfos);
            return notified.get();
        } finally {
            Config.enable_notify_be_after_load_txn_commit = originalEnableNotify;
        }
    }

    @Test
    public void testCommitTransactionAlreadyVisible() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            TxnInfoPB.Builder txnInfoBuilder = TxnInfoPB.newBuilder();
            txnInfoBuilder.setDbId(CatalogTestUtil.testTableId1);
            txnInfoBuilder.addAllTableIds(Lists.newArrayList(CatalogTestUtil.testTableId1));
            txnInfoBuilder.setLabel(CatalogTestUtil.testTxnLabel1);
            txnInfoBuilder.setListenerId(-1);
            CommitTxnResponse response = CommitTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.TXN_ALREADY_VISIBLE).setMsg("txn already visible"))
                    .setTxnInfo(txnInfoBuilder.build())
                    .build();
            Mockito.doReturn(response).when(mockProxy).commitTxn(Mockito.any());

            long transactionId = 123533;
            Table testTable1 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(testTable1),
                    transactionId, null, null);
        }
    }

    @Test
    public void testCommitTransactionAlreadyAborted() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            TxnInfoPB.Builder txnInfoBuilder = TxnInfoPB.newBuilder();
            txnInfoBuilder.setDbId(CatalogTestUtil.testTableId1);
            txnInfoBuilder.addAllTableIds(Lists.newArrayList(CatalogTestUtil.testTableId1));
            txnInfoBuilder.setLabel(CatalogTestUtil.testTxnLabel1);
            txnInfoBuilder.setListenerId(-1);
            CommitTxnResponse response = CommitTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.TXN_ALREADY_ABORTED).setMsg("txn already aborted"))
                    .setTxnInfo(txnInfoBuilder.build())
                    .build();
            Mockito.doReturn(response).when(mockProxy).commitTxn(Mockito.any());

            Assertions.assertThrows(UserException.class,
                    () -> {
                            long transactionId = 123533;
                            Table testTable1 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
                            masterTransMgr.commitTransactionWithoutLock(
                                    CatalogTestUtil.testDbId1, Lists.newArrayList(testTable1), transactionId, null, null);
                });
        }
    }

    @Test
    public void testCommitTransactionConflict() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            final int[] times = {1};
            Mockito.doAnswer(invocation -> {
                CommitTxnResponse.Builder commitTxnResponseBuilder = CommitTxnResponse.newBuilder();
                if (times[0] > 5) {
                    TxnInfoPB.Builder txnInfoBuilder = TxnInfoPB.newBuilder();
                    txnInfoBuilder.setDbId(CatalogTestUtil.testTableId1);
                    txnInfoBuilder.addAllTableIds(Lists.newArrayList(CatalogTestUtil.testTableId1));
                    txnInfoBuilder.setLabel(CatalogTestUtil.testTxnLabel1);
                    txnInfoBuilder.setListenerId(-1);
                    commitTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.TXN_ALREADY_VISIBLE).setMsg("txn already visible"))
                            .setTxnInfo(txnInfoBuilder.build());
                } else {
                    commitTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.KV_TXN_CONFLICT).setMsg("kv txn conflict"));
                }
                times[0]++;
                return commitTxnResponseBuilder.build();
            }).when(mockProxy).commitTxn(Mockito.any());
            long transactionId = 123533;
            Table testTable1 = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                    .getTableOrMetaException(CatalogTestUtil.testTableId1);
            masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1, Lists.newArrayList(testTable1),
                    transactionId, null, null);
        }
    }

    @Test
    public void testAbortTransaction() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            long transactionId = 123533;
            Cloud.GetTxnResponse getTxnResponse = Cloud.GetTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setTxnInfo(buildTxnInfo(transactionId))
                    .build();
            AbortTxnResponse abortTxnResponse = AbortTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .build();
            Mockito.doReturn(getTxnResponse).when(mockProxy).getTxn(Mockito.any());
            Mockito.doReturn(abortTxnResponse).when(mockProxy).abortTxn(Mockito.any());
            masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, transactionId, "User Cancelled");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAbortDeleteTransactionRemovesCallback(boolean alreadyAborted) throws Exception {
        long transactionId = 123535;
        long jobId = 1002;
        DeleteJob job = Mockito.spy(new DeleteJob(jobId, transactionId, "delete_abort", Map.of(), null));
        masterTransMgr.getCallbackFactory().addCallback(job);

        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            TxnInfoPB txnInfo = buildTxnInfo(transactionId).toBuilder()
                    .setListenerId(jobId)
                    .setStatus(alreadyAborted ? Cloud.TxnStatusPB.TXN_STATUS_ABORTED
                            : Cloud.TxnStatusPB.TXN_STATUS_PREPARED)
                    .build();
            Mockito.when(proxy.getTxn(Mockito.any())).thenReturn(Cloud.GetTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .setTxnInfo(txnInfo).build());
            AbortTxnResponse.Builder response = AbortTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(alreadyAborted ? MetaServiceCode.TXN_ALREADY_ABORTED : MetaServiceCode.OK));
            if (!alreadyAborted) {
                response.setTxnInfo(txnInfo.toBuilder().setStatus(Cloud.TxnStatusPB.TXN_STATUS_ABORTED)
                        .setReason("User Cancelled"));
            }
            Mockito.when(proxy.abortTxn(Mockito.any())).thenReturn(response.build());

            if (alreadyAborted) {
                TransactionNotFoundException exception = Assertions.assertThrows(TransactionNotFoundException.class,
                        () -> masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, transactionId,
                                "User Cancelled"));
                Assertions.assertTrue(exception.getMessage().contains("is already aborted"), exception.getMessage());
            } else {
                masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, transactionId, "User Cancelled");
            }

            Mockito.verify(job).beforeAborted(Mockito.any());
            Mockito.verify(job).afterAborted(Mockito.any(), Mockito.eq(!alreadyAborted), Mockito.anyString());
            Assertions.assertNull(masterTransMgr.getCallbackFactory().getCallback(jobId),
                    "an aborted cloud DELETE must release its callback even when MS aborted it first");
        } finally {
            masterTransMgr.getCallbackFactory().removeCallback(jobId);
        }
    }

    @Test
    public void testAbortRoutineLoadTransactionWithAttachment() throws Exception {
        long transactionId = 123534;
        long jobId = 1001;
        RLTaskTxnCommitAttachment attachment = new RLTaskTxnCommitAttachment(
                Cloud.RLTaskTxnCommitAttachmentPB.newBuilder()
                        .setJobId(jobId)
                        .setTaskId(Cloud.UniqueIdPB.newBuilder().setHi(1).setLo(2))
                        .setProgress(Cloud.RoutineLoadProgressPB.newBuilder())
                        .setFirstErrorMsg("invalid source row")
                        .build());
        TxnStateChangeCallback callback = Mockito.mock(TxnStateChangeCallback.class);
        Mockito.when(callback.getId()).thenReturn(jobId);
        masterTransMgr.getCallbackFactory().addCallback(callback);

        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            Mockito.doAnswer(invocation -> {
                Cloud.AbortTxnRequest request = invocation.getArgument(0);
                Assertions.assertTrue(request.hasCommitAttachment());
                Assertions.assertEquals("invalid source row", request.getCommitAttachment()
                        .getRlTaskTxnCommitAttachment().getFirstErrorMsg());
                return AbortTxnResponse.newBuilder()
                        .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                                .setCode(MetaServiceCode.OK).setMsg("OK"))
                        .setTxnInfo(buildTxnInfo(transactionId).toBuilder()
                                .setStatus(Cloud.TxnStatusPB.TXN_STATUS_ABORTED)
                                .setReason("data quality error")
                                .setCommitAttachment(request.getCommitAttachment()))
                        .build();
            }).when(mockProxy).abortTxn(Mockito.any());

            masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, transactionId,
                    "data quality error", attachment, Lists.newArrayList());

            ArgumentCaptor<TransactionState> txnStateCaptor = ArgumentCaptor.forClass(TransactionState.class);
            Mockito.verify(callback).afterAborted(txnStateCaptor.capture(), Mockito.eq(true),
                    Mockito.eq("data quality error"));
            RLTaskTxnCommitAttachment callbackAttachment =
                    (RLTaskTxnCommitAttachment) txnStateCaptor.getValue().getTxnCommitAttachment();
            Assertions.assertEquals("invalid source row", callbackAttachment.getFirstErrorMsg());
        } finally {
            masterTransMgr.getCallbackFactory().removeCallback(jobId);
        }
    }

    @Test
    public void testAbortTransactionByLabel() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            AbortTxnResponse response = AbortTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .build();
            Mockito.doReturn(response).when(mockProxy).abortTxn(Mockito.any());
            masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, CatalogTestUtil.testTxnLabel1, "User Cancelled");
        }
    }

    @Test
    public void testAbortTransactionConflict() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            long transactionId = 123533;
            Cloud.GetTxnResponse getTxnResponse = Cloud.GetTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setTxnInfo(buildTxnInfo(transactionId))
                    .build();
            final int[] times = {1};
            Mockito.doReturn(getTxnResponse).when(mockProxy).getTxn(Mockito.any());
            Mockito.doAnswer(invocation -> {
                AbortTxnResponse.Builder abortTxnResponseBuilder = AbortTxnResponse.newBuilder();
                if (times[0] > 5) {
                    abortTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"));
                    return abortTxnResponseBuilder.build();
                } else {
                    abortTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.KV_TXN_CONFLICT).setMsg("kv txn conflict"));
                }
                times[0]++;
                return abortTxnResponseBuilder.build();
            }).when(mockProxy).abortTxn(Mockito.any());
            masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, transactionId, "User Cancelled");
        }
    }

    @Test
    public void testAbortTransactionByLabelConflict() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            final int[] times = {1};
            Mockito.doAnswer(invocation -> {
                AbortTxnResponse.Builder abortTxnResponseBuilder = AbortTxnResponse.newBuilder();
                if (times[0] > 5) {
                    abortTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"));
                    return abortTxnResponseBuilder.build();
                } else {
                    abortTxnResponseBuilder.setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.KV_TXN_CONFLICT).setMsg("kv txn conflict"));
                }
                times[0]++;
                return abortTxnResponseBuilder.build();
            }).when(mockProxy).abortTxn(Mockito.any());
            masterTransMgr.abortTransaction(CatalogTestUtil.testDbId1, CatalogTestUtil.testTxnLabel1, "User Cancelled");
        }
    }

    @Test
    public void testIsPreviousTransactionsFinished() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            CheckTxnConflictResponse response = CheckTxnConflictResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setFinished(true)
                    .build();
            Mockito.doReturn(response).when(mockProxy).checkTxnConflict(Mockito.any());
            boolean result = masterTransMgr.isPreviousTransactionsFinished(12131231,
                    CatalogTestUtil.testDbId1, Lists.newArrayList(CatalogTestUtil.testTableId1));
            Assertions.assertEquals(result, true);
        }
    }

    @Test
    public void testIsPreviousTransactionsFinishedException() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            CheckTxnConflictResponse response = CheckTxnConflictResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setFinished(false)
                    .build();
            Mockito.doReturn(response).when(mockProxy).checkTxnConflict(Mockito.any());
            boolean result = masterTransMgr.isPreviousTransactionsFinished(12131231,
                    CatalogTestUtil.testDbId1, Lists.newArrayList(CatalogTestUtil.testTableId1));
            Assertions.assertEquals(result, false);
        }
    }

    @Test
    public void testGetNextTransactionId() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            GetCurrentMaxTxnResponse response = GetCurrentMaxTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setCurrentMaxTxnId(1000)
                    .build();
            Mockito.doReturn(response).when(mockProxy).getCurrentMaxTxnId(Mockito.any());
            long result = masterTransMgr.getNextTransactionId();
            Assertions.assertEquals(1000, result);
        }
    }

    @Test
    public void testGetTransactionIdWatermarkUsesExclusiveMetaServiceBound() throws Exception {
        MetaServiceProxy mockProxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mockedStatic = Mockito.mockStatic(MetaServiceProxy.class)) {
            mockedStatic.when(MetaServiceProxy::getInstance).thenReturn(mockProxy);
            GetCurrentMaxTxnResponse response = GetCurrentMaxTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.OK).setMsg("OK"))
                    .setCurrentMaxTxnId(1000)
                    .build();
            Mockito.doReturn(response).when(mockProxy).getCurrentMaxTxnId(Mockito.any());

            long result = masterTransMgr.getTransactionIdWatermark();

            Assertions.assertEquals(1001, result);
        }
    }

    @Test
    public void testChangelogCommitCountsAreSeparateAndIdempotent() throws Exception {
        CloudPartition first = addCloudPartition(1000);
        CloudPartition second = addCloudPartition(2000);
        MaterializedIndex firstIndex = addChangelogIndex(first, 11, 101);
        MaterializedIndex secondIndex = addChangelogIndex(second, 12, 102);
        firstIndex.appendTablets(List.of(new LocalTablet(103)));
        Cloud.ChangelogStatsPB firstStats = changelogStats(first, firstIndex, 3, 9);
        CommitTxnResponse response = visibleRetry(List.of(first.getTableId(), second.getTableId())).toBuilder()
                .addChangelogStats(firstStats).addChangelogStats(changelogStats(second, secondIndex, 3, 15)).build();
        masterTransMgr.afterCommitTxnResp(response, null, List.of());
        Assertions.assertEquals(9, firstIndex.getRowCount());
        Assertions.assertEquals(15, secondIndex.getRowCount());
        Assertions.assertFalse(firstIndex.getRowCountReported());
        masterTransMgr.afterCommitTxnResp(response, null, List.of());
        Assertions.assertEquals(9, firstIndex.getRowCount());
        Assertions.assertEquals(15, secondIndex.getRowCount());
        ((CloudGlobalTransactionMgr) masterTransMgr).updateChangelogRowCounts(response.toBuilder()
                .clearChangelogStats().addChangelogStats(changelogStats(first, firstIndex, 5, 4)).build());
        ((CloudGlobalTransactionMgr) masterTransMgr).updateChangelogRowCounts(response.toBuilder()
                .clearChangelogStats().addChangelogStats(changelogStats(first, firstIndex, 4, 2)).build());
        Assertions.assertEquals(15, firstIndex.getRowCount());
        firstIndex.setChangelogReportedRowCount(1, true, 5, 5);
        masterTransMgr.afterCommitTxnResp(response, null, List.of());
        Assertions.assertEquals(1, firstIndex.getRowCount());
        // The changelog path never creates base-table analysis statistics.
        Assertions.assertNull(masterEnv.getAnalysisManager().findTableStatsStatus(first.getTableId()));
    }

    @Test
    public void testChangelogIgnoresIncompleteAndReplacedData() throws Exception {
        CloudPartition partition = addCloudPartition(1000);
        MaterializedIndex index = addChangelogIndex(partition, 11, 101);
        CommitTxnResponse response = visibleRetry(List.of(partition.getTableId())).toBuilder()
                .addChangelogStats(changelogStats(partition, index, 3, 8)).build();
        CloudGlobalTransactionMgr manager = (CloudGlobalTransactionMgr) masterTransMgr;
        manager.updateChangelogRowCounts(response.toBuilder().setIsLazyCommitIncomplete(true).build());
        manager.updateChangelogRowCounts(response.toBuilder().setTxnInfo(response.getTxnInfo().toBuilder()
                .setStatus(Cloud.TxnStatusPB.TXN_STATUS_COMMITTED)).build());
        manager.updateChangelogRowCounts(response.toBuilder().setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                .setCode(MetaServiceCode.KV_TXN_CONFLICT)).build());
        manager.updateChangelogRowCounts(response.toBuilder().clearChangelogStats()
                .addChangelogStats(changelogStats(partition, index, 2, 0)).build());
        Assertions.assertEquals(-1, index.getRowCount());
        Assertions.assertFalse(index.getRowCountReported());
        index.clearTabletsForRestore();
        index.appendTablets(List.of(new LocalTablet(102)));
        manager.updateChangelogRowCounts(response);
        Assertions.assertEquals(-1, index.getRowCount());
        MaterializedIndex replacement = addChangelogIndex(partition, 11, 103);
        manager.updateChangelogRowCounts(response);
        Assertions.assertEquals(-1, replacement.getRowCount());
        getCloudTable(partition).getPartitionInfo().addPartition(partition.getId(),
                new DataProperty(org.apache.doris.thrift.TStorageMedium.HDD),
                ReplicaAllocation.DEFAULT_ALLOCATION, false, true);
        getCloudTable(partition).dropPartitionAndReserveTablet(partition.getName());
        manager.updateChangelogRowCounts(response);
        Assertions.assertEquals(-1, replacement.getRowCount());
    }

    private MaterializedIndex addChangelogIndex(CloudPartition partition, long indexId, long tabletId) {
        MaterializedIndex index = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
        index.setIsChangelog(true);
        index.appendTablets(List.of(new LocalTablet(tabletId)));
        partition.createRollupIndex(index);
        return index;
    }

    private Cloud.ChangelogStatsPB changelogStats(CloudPartition partition, MaterializedIndex index,
            long version, long rows) {
        return Cloud.ChangelogStatsPB.newBuilder().setTableId(partition.getTableId())
                .setPartitionId(partition.getId()).setIndexId(index.getId()).setVersion(version)
                .addAllTabletIds(index.getTabletIdsInOrder()).setUpdatedRowCount(rows).build();
    }

    @Test
    public void testVisibleRetryInvalidatesTableAndPartitionVersions() throws Exception {
        useVersionCaches();
        CloudPartition first = addCloudPartition(1000);
        CloudPartition second = addCloudPartition(2000);
        OlapTable firstTable = getCloudTable(first);
        OlapTable secondTable = getCloudTable(second);
        CommitTxnResponse response = visibleRetry(List.of(first.getTableId(), second.getTableId()));
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenReturn(partitionVersion(4));
            masterTransMgr.afterCommitTxnResp(response, null, List.of());
            versions.verifyNoInteractions();
            Assertions.assertEquals(2, first.getCachedVisibleVersion());
            Assertions.assertEquals(2, firstTable.getCachedTableVersion());
            Assertions.assertEquals(4, first.getVisibleVersion());
            Assertions.assertEquals(List.of(4L), CloudPartition.getSnapshotVisibleVersion(List.of(second)));
            Assertions.assertEquals(4, firstTable.getVisibleVersion());
            Assertions.assertEquals(List.of(4L), OlapTable.getVisibleVersionInBatch(List.of(secondTable)));
            Assertions.assertEquals(4, first.getCachedVisibleVersion());
            Assertions.assertEquals(4, second.getCachedVisibleVersion());
            Assertions.assertEquals(40, first.getVisibleVersionTime());
            Assertions.assertEquals(400, first.getTso());
            // Current versions must not become the original transaction's BE promotion outcome.
            Assertions.assertEquals(0, response.getVersionsCount());
            Assertions.assertEquals(4, first.getVisibleVersion());
            Assertions.assertEquals(List.of(4L), CloudPartition.getSnapshotVisibleVersion(List.of(second)));
            Assertions.assertEquals(4, firstTable.getVisibleVersion());
            Assertions.assertEquals(List.of(4L), OlapTable.getVisibleVersionInBatch(List.of(secondTable)));
            versions.verify(() -> VersionHelper.getVersionFromMeta(Mockito.any()), Mockito.times(4));
        }
    }

    @Test
    public void testIncompleteCommitDoesNotRefreshPartitionVersions() throws Exception {
        CloudPartition partition = addCloudPartition(1000);
        CommitTxnResponse response = visibleRetry(List.of(partition.getTableId()));
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            masterTransMgr.afterCommitTxnResp(response.toBuilder().setTxnInfo(response.getTxnInfo().toBuilder()
                    .setStatus(Cloud.TxnStatusPB.TXN_STATUS_COMMITTED)).build(), null, List.of());
            masterTransMgr.afterCommitTxnResp(response.toBuilder().setIsLazyCommit(true)
                    .setIsLazyCommitIncomplete(true).build(), null, List.of());
            Assertions.assertEquals(2, partition.getCachedVisibleVersion());
            versions.verifyNoInteractions();
        }
    }

    @Test
    public void testVisibleRetrySkipsDroppedTable() throws Exception {
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            masterTransMgr.afterCommitTxnResp(visibleRetry(List.of(1000L)), null, List.of());
            versions.verifyNoInteractions();
        }
    }

    @Test
    public void testMowVisiblePrecheckInvalidatesVersions() throws Exception {
        useVersionCaches();
        CloudPartition partition = addCloudPartition(1000);
        TxnInfoPB txnInfo = visibleRetry(List.of(partition.getTableId())).getTxnInfo();
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(proxy.getTxn(Mockito.any())).thenReturn(Cloud.GetTxnResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                .setTxnInfo(txnInfo).build());
        try (MockedStatic<MetaServiceProxy> proxyMock = Mockito.mockStatic(MetaServiceProxy.class);
                MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            proxyMock.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenReturn(partitionVersion(4));
            Method check = CloudGlobalTransactionMgr.class.getDeclaredMethod("checkTransactionStateBeforeCommit",
                    long.class, long.class);
            check.setAccessible(true);
            Assertions.assertEquals(false, check.invoke(masterTransMgr, txnInfo.getDbId(), txnInfo.getTxnId()));
            versions.verifyNoInteractions();
            Assertions.assertEquals(4, partition.getVisibleVersion());
            Assertions.assertEquals(4, getCloudTable(partition).getVisibleVersion());
            Assertions.assertEquals(4, partition.getCachedVisibleVersion());
        }
    }

    @Test
    public void testRefreshFailurePreservesCommitCallbacks() throws Exception {
        useVersionCaches();
        CloudPartition partition = addCloudPartition(1000);
        CommitTxnResponse retry = visibleRetry(List.of(partition.getTableId()));
        CommitTxnResponse response = retry.toBuilder()
                .setTxnInfo(retry.getTxnInfo().toBuilder().setListenerId(42)).build();
        TxnStateChangeCallback callback = Mockito.mock(TxnStateChangeCallback.class);
        Mockito.when(callback.getId()).thenReturn(42L);
        masterTransMgr.getCallbackFactory().addCallback(callback);
        Mockito.clearInvocations(callback);
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        Mockito.when(proxy.commitTxn(Mockito.any())).thenReturn(response);
        Table table = masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(partition.getTableId());
        try (MockedStatic<MetaServiceProxy> proxyMock = Mockito.mockStatic(MetaServiceProxy.class);
                MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            proxyMock.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any()))
                    .thenThrow(new RpcException("MS", "unavailable"));
            Assertions.assertDoesNotThrow(() -> masterTransMgr.commitTransactionWithoutLock(CatalogTestUtil.testDbId1,
                    List.of(table), response.getTxnInfo().getTxnId(), null, null));
            Assertions.assertEquals(2, partition.getCachedVisibleVersion());
            versions.verifyNoInteractions();
            Mockito.verify(callback).afterCommitted(Mockito.argThat(state ->
                    state.getTransactionStatus() == TransactionStatus.VISIBLE), Mockito.eq(true));
            Mockito.verify(callback).afterVisible(Mockito.argThat(state ->
                    state.getTransactionStatus() == TransactionStatus.VISIBLE), Mockito.eq(true));
            // A version outage fails the following read, not the already committed transaction.
            Assertions.assertThrows(RuntimeException.class, partition::getVisibleVersion);
            Assertions.assertThrows(RpcException.class, ((OlapTable) table)::getVisibleVersion);
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenReturn(partitionVersion(4));
            Assertions.assertEquals(4, partition.getVisibleVersion());
            Assertions.assertEquals(4, ((OlapTable) table).getVisibleVersion());
            Mockito.verifyNoMoreInteractions(callback);
        }
    }

    @Test
    public void testSinglePartitionReadCannotClearConcurrentInvalidation() throws Exception {
        checkReadCannotClearConcurrentInvalidation(false, false);
    }

    @Test
    public void testBatchPartitionReadCannotClearConcurrentInvalidation() throws Exception {
        checkReadCannotClearConcurrentInvalidation(false, true);
    }

    @Test
    public void testSingleTableReadCannotClearConcurrentInvalidation() throws Exception {
        checkReadCannotClearConcurrentInvalidation(true, false);
    }

    @Test
    public void testBatchTableReadCannotClearConcurrentInvalidation() throws Exception {
        checkReadCannotClearConcurrentInvalidation(true, true);
    }

    private void checkReadCannotClearConcurrentInvalidation(boolean tableVersion, boolean batch) throws Exception {
        useVersionCaches();
        CloudPartition partition = addCloudPartition(1000);
        OlapTable table = getCloudTable(partition);
        ConnectContext.get().getSessionVariable().cloudPartitionVersionCacheTtlMs = 0;
        ConnectContext.get().getSessionVariable().cloudTableVersionCacheTtlMs = 0;
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenAnswer(invocation -> {
                // The MS snapshot predates the commit, but its reply arrives after cache invalidation.
                masterTransMgr.afterCommitTxnResp(visibleRetry(List.of(table.getId())), null, List.of());
                useVersionCaches();
                return partitionVersion(2);
            });
            if (tableVersion) {
                Assertions.assertEquals(2L, batch
                        ? OlapTable.getVisibleVersionInBatch(List.of(table)).get(0) : table.getVisibleVersion());
            } else {
                Assertions.assertEquals(2L, batch
                        ? CloudPartition.getSnapshotVisibleVersion(List.of(partition)).get(0)
                        : partition.getVisibleVersion());
            }
            // A delayed ordinary commit notification cannot repair an unknown version either.
            table.setCachedTableVersion(3);
            partition.setCachedVisibleVersion(3, 30);
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenReturn(partitionVersion(4));
            if (tableVersion) {
                Assertions.assertEquals(4, table.getVisibleVersion());
                Assertions.assertEquals(4, table.getVisibleVersion());
            } else {
                Assertions.assertEquals(4, partition.getVisibleVersion());
                Assertions.assertEquals(4, partition.getVisibleVersion());
            }
            versions.verify(() -> VersionHelper.getVersionFromMeta(Mockito.any()), Mockito.times(2));
        }
    }

    @Test
    public void testInvalidationWaitsForVersionSnapshotReaders() throws Exception {
        CloudPartition partition = addCloudPartition(1000);
        OlapTable table = getCloudTable(partition);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch started = new CountDownLatch(1);
        table.versionReadLock();
        CompletableFuture<Void> invalidation;
        try {
            invalidation = CompletableFuture.runAsync(() -> {
                try (FakeEnv ignored = new FakeEnv()) {
                    started.countDown();
                    ((CloudEnv) masterEnv).getCloudFEVersionSynchronizer()
                            .invalidateVersionCaches(CatalogTestUtil.testDbId1, List.of(table.getId()));
                }
            }, executor);
            Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
            Assertions.assertThrows(TimeoutException.class, () -> invalidation.get(200, TimeUnit.MILLISECONDS));
        } finally {
            table.versionReadUnlock();
            executor.shutdown();
        }
        invalidation.get(5, TimeUnit.SECONDS);
        Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    public void testBatchRefreshInstallsVersionsUnderWriteLock() throws Exception {
        CloudPartition first = addCloudPartition(1000);
        OlapTable table = getCloudTable(first);
        CloudPartition second = Mockito.spy(new CloudPartition(1002, "p2", new MaterializedIndex(),
                new RandomDistributionInfo(1), CatalogTestUtil.testDbId1, table.getId()));
        table.addPartition(second);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<CompletableFuture<Void>> snapshotReader = new AtomicReference<>();
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenReturn(
                    partitionVersion(4).toBuilder().addVersions(4).addVersionUpdateTimeMs(40).addCommitTsos(400)
                            .addHasPendingTxns(false).build());
            Mockito.doAnswer(invocation -> {
                CountDownLatch started = new CountDownLatch(1);
                CompletableFuture<Void> reader = CompletableFuture.runAsync(() -> {
                    started.countDown();
                    table.versionReadLock();
                    try {
                        Assertions.assertEquals(4, first.getCachedVisibleVersion());
                        Assertions.assertEquals(4, second.getCachedVisibleVersion());
                    } finally {
                        table.versionReadUnlock();
                    }
                }, executor);
                snapshotReader.set(reader);
                Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
                Assertions.assertThrows(TimeoutException.class, () -> reader.get(200, TimeUnit.MILLISECONDS));
                return invocation.callRealMethod();
            }).when(second).setCachedVisibleVersion(4, 40, 400);
            CloudPartition.getSnapshotVisibleVersionFromMs(List.of(first, second), false);
            snapshotReader.get().get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdown();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testFollowerInvalidatesTableAndAllPartitions() throws Exception {
        useVersionCaches();
        CloudPartition partition = addCloudPartition(1000);
        OlapTable table = getCloudTable(partition);
        CloudPartition second = new CloudPartition(1002, "p2", new MaterializedIndex(),
                new RandomDistributionInfo(1), CatalogTestUtil.testDbId1, table.getId());
        second.setCachedVisibleVersion(2, 20);
        table.addPartition(second);
        TFrontendSyncCloudVersionRequest request = new TFrontendSyncCloudVersionRequest()
                .setDbId(CatalogTestUtil.testDbId1).setPartitionVersionInfos(List.of())
                .setTableVersionInfos(List.of(new TCloudVersionInfo().setTableId(table.getId()).setVersion(-1)));
        Mockito.doReturn(false).when(masterEnv).isMaster();
        FrontendServiceImpl service = new FrontendServiceImpl(null);
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            Assertions.assertEquals(TStatusCode.OK, service.syncCloudVersion(request).getStatusCode());
            versions.verifyNoInteractions();
            // Even a delayed regular version push must leave these caches invalid.
            service.syncCloudVersion(new TFrontendSyncCloudVersionRequest()
                    .setDbId(CatalogTestUtil.testDbId1).setPartitionVersionInfos(List.of())
                    .setTableVersionInfos(List.of(new TCloudVersionInfo().setTableId(table.getId()).setVersion(3))));
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenReturn(partitionVersion(4));
            Assertions.assertEquals(4, table.getVisibleVersion());
            Assertions.assertEquals(4, partition.getVisibleVersion());
            Assertions.assertEquals(4, second.getVisibleVersion());
            versions.verify(() -> VersionHelper.getVersionFromMeta(Mockito.any()), Mockito.times(3));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInvalidationIsPushedThroughVersionRpc() throws Exception {
        CloudPartition partition = addCloudPartition(1000);
        boolean syncEnabled = Config.cloud_enable_version_syncer;
        GenericPool<FrontendService.Client> originalPool = ClientPool.frontendVersionPool;
        GenericPool<FrontendService.Client> pool = Mockito.mock(GenericPool.class);
        FrontendService.Client client = Mockito.mock(FrontendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any())).thenReturn(client);
        CompletableFuture<TFrontendSyncCloudVersionRequest> sent = new CompletableFuture<>();
        CountDownLatch returned = new CountDownLatch(1);
        Mockito.when(client.syncCloudVersion(Mockito.any())).thenAnswer(invocation -> {
            sent.complete(invocation.getArgument(0));
            return new TStatus(TStatusCode.OK);
        });
        Mockito.doAnswer(invocation -> {
            returned.countDown();
            return null;
        }).when(pool).returnObject(Mockito.any(), Mockito.eq(client));
        CloudEnv sender = (CloudEnv) masterEnv;
        Frontend follower = Mockito.mock(Frontend.class);
        Mockito.when(follower.isAlive()).thenReturn(true);
        Mockito.when(follower.getHost()).thenReturn("127.0.0.2");
        Mockito.when(follower.getRpcPort()).thenReturn(9020);
        Mockito.doReturn(List.of(follower)).when(sender).getFrontends(null);
        Mockito.doReturn(new HostInfo("127.0.0.1", 9010)).when(sender).getSelfNode();
        try {
            FakeEnv.setEnv(sender);
            Config.cloud_enable_version_syncer = true;
            ClientPool.frontendVersionPool = pool;
            masterTransMgr.afterCommitTxnResp(visibleRetry(List.of(partition.getTableId())), null, List.of());
            TFrontendSyncCloudVersionRequest request = sent.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(returned.await(5, TimeUnit.SECONDS));
            // Check the actual Thrift payload as well as the sender's Java objects.
            TFrontendSyncCloudVersionRequest decoded = new TFrontendSyncCloudVersionRequest();
            new org.apache.thrift.TDeserializer().deserialize(decoded,
                    new org.apache.thrift.TSerializer().serialize(request));
            Assertions.assertEquals(CatalogTestUtil.testDbId1, decoded.getDbId());
            Assertions.assertTrue(decoded.getPartitionVersionInfos().isEmpty());
            Assertions.assertEquals(1, decoded.getTableVersionInfosSize());
            Assertions.assertEquals(partition.getTableId(), decoded.getTableVersionInfos().get(0).getTableId());
            Assertions.assertEquals(-1, decoded.getTableVersionInfos().get(0).getVersion());
        } finally {
            FakeEnv.setEnv(masterEnv);
            ClientPool.frontendVersionPool = originalPool;
            Config.cloud_enable_version_syncer = syncEnabled;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNonBatchPartitionVersionsBypassCache(boolean waitForPendingTxns) throws Exception {
        boolean previousBatch = Config.calc_delete_bitmap_get_versions_in_batch;
        boolean previousWait = Config.calc_delete_bitmap_get_versions_waiting_for_pending_txns;
        useVersionCaches();
        CloudPartition partition = addCloudPartition(1000);
        try (MockedStatic<VersionHelper> versions = mockVersionHelper()) {
            Config.calc_delete_bitmap_get_versions_in_batch = false;
            Config.calc_delete_bitmap_get_versions_waiting_for_pending_txns = waitForPendingTxns;
            Assertions.assertEquals(2, partition.getVisibleVersion());
            versions.verifyNoInteractions();
            versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any())).thenAnswer(invocation -> {
                Cloud.GetVersionRequest request = invocation.getArgument(0);
                Assertions.assertFalse(request.getBatchMode());
                Assertions.assertEquals(partition.getId(), request.getPartitionId());
                Assertions.assertEquals(waitForPendingTxns, request.getWaitForPendingTxn());
                return partitionVersion(4);
            });
            Method getVersions = CloudGlobalTransactionMgr.class.getDeclaredMethod("getPartitionVersions", Map.class);
            getVersions.setAccessible(true);
            Assertions.assertEquals(Map.of(partition.getId(), 5L),
                    getVersions.invoke(masterTransMgr, Map.of(partition.getId(), partition)));
            Assertions.assertEquals(4, partition.getCachedVisibleVersion());
            versions.verify(() -> VersionHelper.getVersionFromMeta(Mockito.any()));
        } finally {
            Config.calc_delete_bitmap_get_versions_in_batch = previousBatch;
            Config.calc_delete_bitmap_get_versions_waiting_for_pending_txns = previousWait;
        }
    }

    private CloudPartition addCloudPartition(long tableId) throws Exception {
        OlapTable table = new OlapTable(tableId, "version_cache_" + tableId, List.of(), KeysType.DUP_KEYS,
                new PartitionInfo(), new RandomDistributionInfo(1));
        CloudPartition partition = new CloudPartition(tableId + 1, "p1", new MaterializedIndex(),
                new RandomDistributionInfo(1), CatalogTestUtil.testDbId1, tableId);
        partition.setCachedVisibleVersion(2, 20, 200);
        table.addPartition(partition);
        table.setCachedTableVersion(2);
        masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1).registerTable(table);
        return partition;
    }

    private MockedStatic<VersionHelper> mockVersionHelper() {
        MockedStatic<VersionHelper> versions = Mockito.mockStatic(VersionHelper.class);
        // Batch reads pass an explicit retry limit; share the response stub with single-version reads.
        versions.when(() -> VersionHelper.getVersionFromMeta(Mockito.any(), Mockito.anyInt()))
                .thenAnswer(invocation -> VersionHelper.getVersionFromMeta(invocation.getArgument(0)));
        return versions;
    }

    private CommitTxnResponse visibleRetry(List<Long> tableIds) {
        return CommitTxnResponse.newBuilder()
                .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                .setTxnInfo(buildTxnInfo(100).toBuilder().clearTableIds().addAllTableIds(tableIds)
                        .setStatus(Cloud.TxnStatusPB.TXN_STATUS_VISIBLE).setCommitTso(300)).build();
    }

    private Cloud.GetVersionResponse partitionVersion(long version) {
        return Cloud.GetVersionResponse.newBuilder().setVersion(version).addVersions(version)
                .addVersionUpdateTimeMs(version * 10).addCommitTsos(version * 100).addHasPendingTxns(false).build();
    }

    private OlapTable getCloudTable(CloudPartition partition) throws Exception {
        return (OlapTable) masterEnv.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1)
                .getTableOrMetaException(partition.getTableId());
    }

    private void useVersionCaches() {
        ConnectContext context = new ConnectContext();
        context.setSessionVariable(new SessionVariable());
        context.getSessionVariable().cloudPartitionVersionCacheTtlMs = Long.MAX_VALUE;
        context.getSessionVariable().cloudTableVersionCacheTtlMs = Long.MAX_VALUE;
        context.setThreadLocalInfo();
    }

    // One get_txn by label gives both the label's latest transaction and its id; get_txn_id is not needed.
    @ParameterizedTest
    @ValueSource(strings = {"TXN_STATUS_PREPARED", "TXN_STATUS_PRECOMMITTED", "TXN_STATUS_COMMITTED",
            "TXN_STATUS_VISIBLE", "TXN_STATUS_ABORTED"})
    public void testGetTransactionIdReadsTxnIdFromGetTxn(String status) throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Mockito.when(proxy.getTxn(Mockito.any())).thenReturn(Cloud.GetTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .setTxnInfo(buildTxnInfo(123535).toBuilder().setStatus(Cloud.TxnStatusPB.valueOf(status)))
                    .build());
            Mockito.when(proxy.getTxnId(Mockito.any())).thenReturn(Cloud.GetTxnIdResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder().setCode(MetaServiceCode.OK))
                    .setTxnId(999).build());

            Assertions.assertEquals(123535L,
                    masterTransMgr.getTransactionId(CatalogTestUtil.testDbId1, CatalogTestUtil.testTxnLabel1));
            ArgumentCaptor<Cloud.GetTxnRequest> request = ArgumentCaptor.forClass(Cloud.GetTxnRequest.class);
            Mockito.verify(proxy).getTxn(request.capture());
            Assertions.assertEquals(CatalogTestUtil.testTxnLabel1, request.getValue().getLabel());
            Assertions.assertEquals(CatalogTestUtil.testDbId1, request.getValue().getDbId());
            Mockito.verify(proxy, Mockito.never()).getTxnId(Mockito.any());
        }
    }

    @Test
    public void testGetTransactionIdByMissingLabelReturnsNull() throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            Mockito.when(proxy.getTxn(Mockito.any())).thenReturn(Cloud.GetTxnResponse.newBuilder()
                    .setStatus(Cloud.MetaServiceResponseStatus.newBuilder()
                            .setCode(MetaServiceCode.TXN_ID_NOT_FOUND).setMsg("Label [missing] has not found"))
                    .build());

            Assertions.assertNull(masterTransMgr.getTransactionId(CatalogTestUtil.testDbId1, "missing"));
        }
    }

    // A failed lookup must not be reported as a missing label: SHOW TRANSACTION would say "does not exist"
    // for a transaction that exists.
    @ParameterizedTest
    @ValueSource(strings = {"KV_TXN_GET_ERR", "MAX_QPS_LIMIT", "INVALID_ARGUMENT", "UNDEFINED_ERR", RPC_ERROR})
    public void testGetTransactionIdFailsOnLookupError(String error) throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            stubLookupFailure(Mockito.when(proxy.getTxn(Mockito.any())), error,
                    status -> Cloud.GetTxnResponse.newBuilder().setStatus(status).build());

            AnalysisException e = Assertions.assertThrows(AnalysisException.class, () -> masterTransMgr
                    .getTransactionId(CatalogTestUtil.testDbId1, CatalogTestUtil.testTxnLabel1));
            Assertions.assertTrue(e.getMessage().contains(error.equals(RPC_ERROR) ? "unavailable" : "lookup failed"),
                    e.getMessage());
            Mockito.verify(proxy, Mockito.never()).getTxnId(Mockito.any());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"TXN_ID_NOT_FOUND", "KV_TXN_GET_ERR", "MAX_QPS_LIMIT", RPC_ERROR})
    public void testGetTransactionIdByLabelWithStatusReportsOnlyMissingAsNotFound(String code) throws Exception {
        MetaServiceProxy proxy = Mockito.mock(MetaServiceProxy.class);
        try (MockedStatic<MetaServiceProxy> mocked = Mockito.mockStatic(MetaServiceProxy.class)) {
            mocked.when(MetaServiceProxy::getInstance).thenReturn(proxy);
            stubLookupFailure(Mockito.when(proxy.getTxnId(Mockito.any())), code,
                    status -> Cloud.GetTxnIdResponse.newBuilder().setStatus(status).build());

            UserException e = Assertions.assertThrows(UserException.class,
                    () -> masterTransMgr.getTransactionIdByLabel(CatalogTestUtil.testDbId1,
                            CatalogTestUtil.testTxnLabel1, Lists.newArrayList(TransactionStatus.PRECOMMITTED)));
            if (code.equals("TXN_ID_NOT_FOUND")) {
                Assertions.assertInstanceOf(TransactionNotFoundException.class, e);
            } else {
                Assertions.assertFalse(e instanceof TransactionNotFoundException, e.getMessage());
                Assertions.assertTrue(e.getMessage().contains(code.equals(RPC_ERROR) ? "unavailable"
                        : "lookup failed"), e.getMessage());
            }
        }
    }

    private static <T> void stubLookupFailure(OngoingStubbing<T> lookup, String code,
            Function<Cloud.MetaServiceResponseStatus, T> buildResponse) {
        if (code.equals(RPC_ERROR)) {
            lookup.thenThrow(new RpcException("MS", "unavailable"));
        } else {
            lookup.thenReturn(buildResponse.apply(Cloud.MetaServiceResponseStatus.newBuilder()
                    .setCode(MetaServiceCode.valueOf(code)).setMsg("lookup failed").build()));
        }
    }

    private TxnInfoPB buildTxnInfo(long transactionId) {
        return TxnInfoPB.newBuilder()
                .setDbId(CatalogTestUtil.testDbId1)
                .addAllTableIds(Lists.newArrayList(CatalogTestUtil.testTableId1))
                .setTxnId(transactionId)
                .setLabel(CatalogTestUtil.testTxnLabel1)
                .setListenerId(0L)
                .setStatus(Cloud.TxnStatusPB.TXN_STATUS_PREPARED)
                .build();
    }
}
