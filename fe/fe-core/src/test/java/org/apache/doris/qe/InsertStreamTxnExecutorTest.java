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

package org.apache.doris.qe;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.nereids.load.NereidsStreamLoadPlanner;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.Types;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TOlapTableIndexTablets;
import org.apache.doris.thrift.TOlapTableLocationParam;
import org.apache.doris.thrift.TOlapTablePartition;
import org.apache.doris.thrift.TOlapTablePartitionParam;
import org.apache.doris.thrift.TOlapTableSink;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TPipelineInstanceParams;
import org.apache.doris.thrift.TPlanFragment;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TTabletLocation;
import org.apache.doris.thrift.TTxnParams;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionEntry;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class InsertStreamTxnExecutorTest {

    @Test
    public void testSelectBackendForTxnLoadUsesCurrentClusterBackends() throws Exception {
        SystemInfoService systemInfoService = Mockito.spy(new SystemInfoService());
        Backend otherClusterBackend = createBackend(10001L, "127.0.0.1", 9060);
        Backend currentClusterBackend = createBackend(10002L, "127.0.0.2", 9061);
        systemInfoService.addBackend(otherClusterBackend);
        systemInfoService.addBackend(currentClusterBackend);
        Mockito.doReturn(ImmutableMap.of(currentClusterBackend.getId(), currentClusterBackend))
                .when(systemInfoService).getBackendsByCurrentCluster();

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentSystemInfo).thenReturn(systemInfoService);

            Backend selectedBackend = InsertStreamTxnExecutor.selectBackendForTxnLoad();

            Assertions.assertEquals(currentClusterBackend.getId(), selectedBackend.getId());
        }
    }

    @ParameterizedTest
    @CsvSource({"20, 20, 1", "30, 10, 0"})
    public void testAdaptiveBucketAtDispatch(long executionBe, long ownerBe, int bucket) throws Exception {
        // BE 20 owns the second bucket. BE 30 owns neither and must route to a remote tablet.
        Backend backend = createBackend(executionBe, "127.0.0.1", 9060);
        SystemInfoService systemInfo = Mockito.mock(SystemInfoService.class);
        Mockito.when(systemInfo.getBackendsByCurrentCluster()).thenReturn(ImmutableMap.of(executionBe, backend));
        Mockito.when(systemInfo.selectBackendIdsByPolicy(Mockito.any(), Mockito.eq(1), Mockito.anyList()))
                .thenReturn(List.of(executionBe));
        Database db = new Database(1L, "db");
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(table.tryReadLock(1, TimeUnit.MINUTES)).thenReturn(true);
        TransactionEntry entry = new TransactionEntry(new TTxnParams(), db, table);
        TUniqueId loadId = new TUniqueId(1L, 2L);
        TStreamLoadPutRequest request = new TStreamLoadPutRequest().setDb("db").setTbl("tbl").setLoadId(loadId)
                .setFileType(TFileType.FILE_STREAM).setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        TxnWriteSchemaSnapshot snapshot = new TxnWriteSchemaSnapshot(2L, Map.of(3L, 1), Map.of(), false);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.execPlanFragmentsAsync(Mockito.any(), Mockito.any(TPipelineFragmentParamsList.class),
                Mockito.eq(false))).thenReturn(CompletableFuture.completedFuture(
                InternalService.PExecPlanFragmentResult.newBuilder()
                        .setStatus(Types.PStatus.newBuilder().setStatusCode(TStatusCode.OK.getValue())).build()));
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        try (MockedStatic<Env> env = Mockito.mockStatic(Env.class);
                MockedStatic<BackendServiceProxy> transport = Mockito.mockStatic(BackendServiceProxy.class);
                MockedConstruction<NereidsStreamLoadPlanner> planners = Mockito.mockConstruction(
                        NereidsStreamLoadPlanner.class, (planner, context) -> {
                            Mockito.when(planner.plan(loadId)).thenReturn(adaptivePlan());
                            Mockito.when(planner.getWriteSchemaSnapshot()).thenReturn(snapshot);
                        })) {
            env.when(Env::getCurrentEnv).thenReturn(Mockito.mock(Env.class));
            env.when(Env::getCurrentSystemInfo).thenReturn(systemInfo);
            env.when(Env::getCurrentGlobalTransactionMgr).thenReturn(txnMgr);
            transport.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            new InsertStreamTxnExecutor(entry).beginTransaction(request, snapshot.getIndexSchemaVersions());
            ArgumentCaptor<TPipelineFragmentParamsList> plansCaptor =
                    ArgumentCaptor.forClass(TPipelineFragmentParamsList.class);
            Mockito.verify(proxy).execPlanFragmentsAsync(Mockito.any(), plansCaptor.capture(), Mockito.eq(false));
            TOlapTableSink sink = plansCaptor.getValue().getParamsList().get(0)
                    .getFragment().getOutputSink().getOlapTableSink();
            TOlapTablePartition partition = sink.getPartition().getPartitions().get(0);
            Assertions.assertTrue(sink.isSetEnableAdaptiveRandomBucket() && sink.isEnableAdaptiveRandomBucket());
            Assertions.assertEquals(ownerBe, partition.getBucketBeId());
            Assertions.assertEquals(bucket, partition.getLoadTabletIdx());
            Assertions.assertEquals(List.of(bucket), partition.getLocalBucketSeqs());
            Assertions.assertEquals(ownerBe, partition.getIndexes().get(0).getBucketBeId());
            Assertions.assertEquals(List.of(bucket), partition.getIndexes().get(0).getLocalBucketSeqs());
        }
    }

    private TPipelineFragmentParams adaptivePlan() {
        TOlapTablePartition partition = new TOlapTablePartition().setId(4L).setNumBuckets(2).setLoadTabletIdx(0);
        partition.addToIndexes(new TOlapTableIndexTablets(3L, List.of(100L, 101L)));
        TOlapTableSink sink = new TOlapTableSink().setEnableAdaptiveRandomBucket(true)
                .setPartition(new TOlapTablePartitionParam().setPartitions(List.of(partition)))
                .setLocation(new TOlapTableLocationParam().setTablets(List.of(
                        new TTabletLocation(100L, List.of(10L)), new TTabletLocation(101L, List.of(20L)))));
        TPipelineFragmentParams params = new TPipelineFragmentParams().setFragment(new TPlanFragment()
                .setOutputSink(new TDataSink(TDataSinkType.OLAP_TABLE_SINK).setOlapTableSink(sink)));
        params.addToLocalParams(new TPipelineInstanceParams().setFragmentInstanceId(new TUniqueId(1L, 3L))
                .setPerNodeScanRanges(Map.of()));
        return params;
    }

    private Backend createBackend(long id, String host, int brpcPort) {
        Backend backend = new Backend(id, host, 9050);
        backend.setAlive(true);
        backend.setBrpcPort(brpcPort);
        return backend;
    }
}
