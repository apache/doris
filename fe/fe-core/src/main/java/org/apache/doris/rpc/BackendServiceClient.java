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

package org.apache.doris.rpc;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.PBackendServiceGrpc;
import org.apache.doris.proto.Types;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TNetworkAddress;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.MessageLite;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class BackendServiceClient {
    public static final Logger LOG = LogManager.getLogger(BackendServiceClient.class);
    private static final BackendServiceClientChannelProvider CHANNEL_PROVIDER =
            BackendServiceClientChannelProviderFactory.create();

    public static boolean supportsPrivateFileKeys() {
        return CHANNEL_PROVIDER.supportsPrivateFileKeys();
    }

    private final TNetworkAddress address;
    private final PBackendServiceGrpc.PBackendServiceFutureStub stub;
    private final PBackendServiceGrpc.PBackendServiceBlockingStub blockingStub;
    private final ManagedChannel channel;
    private final long execPlanTimeout;
    private final boolean internalRpc;
    private volatile long authBackendId;

    public BackendServiceClient(TNetworkAddress address, String resolvedIp, Executor executor) {
        this(address, resolvedIp, executor, true);
    }

    public BackendServiceClient(TNetworkAddress address, String resolvedIp, Executor executor, boolean internalRpc) {
        this.address = address;
        this.internalRpc = internalRpc;
        channel = CHANNEL_PROVIDER.createChannel(address, resolvedIp, executor, internalRpc);
        stub = PBackendServiceGrpc.newFutureStub(channel);
        blockingStub = PBackendServiceGrpc.newBlockingStub(channel);
        // execPlanTimeout should be greater than future.get timeout, otherwise future will throw ExecutionException
        execPlanTimeout = Config.remote_fragment_exec_timeout_ms + 5000;
    }

    private PBackendServiceGrpc.PBackendServiceFutureStub authenticatedStub(String method, MessageLite request) {
        return authenticatedStub(method, request, 0, 0);
    }

    private PBackendServiceGrpc.PBackendServiceFutureStub authenticatedStub(
            String method, MessageLite request, long remoteBackendId, int remoteClusterId) {
        // Providers without a bound worker identity retain their authorization contract.
        // Native remote workers carry the destination identity from their catalog topology.
        if (!internalRpc) {
            // Public signatures are safe to send to an explicitly selected remote worker.
            // Its administrator must trust this FE key; the private key is never shared.
            return remoteBackendId <= 0 ? stub : signedStub(method, request, remoteBackendId, remoteClusterId);
        }
        SystemInfoService system = Env.getCurrentSystemInfo();
        Backend target = system.getBackend(authBackendId);
        // Channels can survive a backend being dropped and re-added at the same endpoint.
        // Resolve the cached ID through live metadata rather than retaining a removed Backend.
        // The common path stays O(1), while endpoint reuse refreshes the signing target.
        if (target == null || target.getBrpcPort() != address.port || !target.getHost().equals(address.hostname)) {
            target = system.getAllClusterBackendsNoException().values().stream()
                    .filter(backend -> backend.getBrpcPort() == address.port
                            && backend.getHost().equals(address.hostname))
                    .findFirst().orElseThrow(() -> new IllegalStateException("Unknown internal RPC backend"));
            authBackendId = target.getId();
        }
        return signedStub(method, request, target.getId(), Env.getCurrentEnv().getClusterId());
    }

    private PBackendServiceGrpc.PBackendServiceFutureStub signedStub(
            String method, MessageLite request, long backendId, int clusterId) {
        return stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(
                InternalRpcRequestSigner.getInstance().sign(method, backendId, clusterId, request,
                        System.currentTimeMillis())));
    }

    public ListenableFuture<Boolean> isFrontendKeyRegistered(String key) {
        ListenableFuture<Types.PHandShakeResponse> response = stub.withDeadlineAfter(2, TimeUnit.SECONDS)
                .handShake(Types.PHandShakeRequest.newBuilder().setFrontendPublicKey(key).build());
        // Older workers do not enforce this signature scheme and omit the optional field.
        ListenableFuture<Boolean> registration = Futures.transform(response,
                value -> !value.hasFrontendKeyRegistered() || value.getFrontendKeyRegistered(),
                MoreExecutors.directExecutor());
        return Futures.catching(registration, StatusRuntimeException.class, failure -> null,
                MoreExecutors.directExecutor());
    }

    public static boolean supportsRemoteWorkers() {
        return CHANNEL_PROVIDER.supportsRemoteWorkers();
    }

    // Is the underlying channel in a normal state? (That means the RPC call will not fail immediately)
    public boolean isNormalState() {
        ConnectivityState state = channel.getState(false);
        return state == ConnectivityState.CONNECTING
                || state == ConnectivityState.IDLE
                || state == ConnectivityState.READY;
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentAsync(
            InternalService.PExecPlanFragmentRequest request) {
        return execPlanFragmentAsync(request, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentAsync(
            InternalService.PExecPlanFragmentRequest request, long backendId, int clusterId) {
        return authenticatedStub("exec_plan_fragment", request, backendId, clusterId)
                .withDeadlineAfter(execPlanTimeout, TimeUnit.MILLISECONDS)
                .execPlanFragment(request);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentPrepareAsync(
            InternalService.PExecPlanFragmentRequest request) {
        return execPlanFragmentPrepareAsync(request, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentPrepareAsync(
            InternalService.PExecPlanFragmentRequest request, long backendId, int clusterId) {
        return authenticatedStub("exec_plan_fragment_prepare", request, backendId, clusterId)
                .withDeadlineAfter(execPlanTimeout, TimeUnit.MILLISECONDS)
                .execPlanFragmentPrepare(request);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(
            InternalService.PExecPlanFragmentStartRequest request) {
        return execPlanFragmentStartAsync(request, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(
            InternalService.PExecPlanFragmentStartRequest request, long backendId, int clusterId) {
        return authenticatedStub("exec_plan_fragment_start", request, backendId, clusterId)
                .withDeadlineAfter(execPlanTimeout, TimeUnit.MILLISECONDS)
                .execPlanFragmentStart(request);
    }

    public ListenableFuture<InternalService.PCancelPlanFragmentResult> cancelPlanFragmentAsync(
            InternalService.PCancelPlanFragmentRequest request) {
        return stub.withDeadlineAfter(execPlanTimeout, TimeUnit.MILLISECONDS)
                .cancelPlanFragment(request);
    }

    public ListenableFuture<InternalService.PFetchDataResult> fetchDataAsync(
            InternalService.PFetchDataRequest request) {
        return stub.fetchData(request);
    }

    public Future<InternalService.PTabletKeyLookupResponse> fetchTabletDataAsync(
            InternalService.PTabletKeyLookupRequest request) {
        return authenticatedStub("tablet_fetch_data", request).tabletFetchData(request);
    }

    public InternalService.PFetchDataResult fetchDataSync(InternalService.PFetchDataRequest request) {
        return blockingStub.fetchData(request);
    }

    public Future<InternalService.PFetchArrowFlightSchemaResult> fetchArrowFlightSchema(
            InternalService.PFetchArrowFlightSchemaRequest request) {
        return stub.fetchArrowFlightSchema(request);
    }

    public Future<InternalService.POutfileWriteSuccessResult> outfileWriteSuccessAsync(
            InternalService.POutfileWriteSuccessRequest request) {
        return stub.outfileWriteSuccess(request);
    }

    public Future<InternalService.PFetchTableSchemaResult> fetchTableStructureAsync(
            InternalService.PFetchTableSchemaRequest request) {
        return stub.fetchTableSchema(request);
    }

    public Future<InternalService.PJdbcTestConnectionResult> testJdbcConnection(
            InternalService.PJdbcTestConnectionRequest request) {
        return authenticatedStub("test_jdbc_connection", request).testJdbcConnection(request);
    }

    public Future<InternalService.PCacheResponse> updateCache(InternalService.PUpdateCacheRequest request) {
        return stub.updateCache(request);
    }

    public Future<InternalService.PFetchCacheResult> fetchCache(InternalService.PFetchCacheRequest request) {
        return stub.fetchCache(request);
    }

    public Future<InternalService.PCacheResponse> clearCache(InternalService.PClearCacheRequest request) {
        return stub.clearCache(request);
    }

    public Future<InternalService.PProxyResult> getInfo(InternalService.PProxyRequest request) {
        return stub.getInfo(request);
    }

    public Future<InternalService.PSendDataResult> sendData(InternalService.PSendDataRequest request) {
        return stub.sendData(request);
    }

    public Future<InternalService.PRollbackResult> rollback(InternalService.PRollbackRequest request) {
        return stub.rollback(request);
    }

    public Future<InternalService.PCommitResult> commit(InternalService.PCommitRequest request) {
        return stub.commit(request);
    }

    public Future<InternalService.PConstantExprResult> foldConstantExpr(InternalService.PConstantExprRequest request) {
        return authenticatedStub("fold_constant_expr", request).foldConstantExpr(request);
    }

    public Future<InternalService.PFetchColIdsResponse> getColIdsByTabletIds(
            InternalService.PFetchColIdsRequest request) {
        return stub.getColumnIdsByTabletIds(request);
    }

    public Future<InternalService.PReportStreamLoadStatusResponse> reportStreamLoadStatus(
                            InternalService.PReportStreamLoadStatusRequest request) {
        return stub.reportStreamLoadStatus(request);
    }

    public Future<InternalService.PFetchRemoteSchemaResponse> fetchRemoteTabletSchemaAsync(
            InternalService.PFetchRemoteSchemaRequest request) {
        return stub.fetchRemoteTabletSchema(request);
    }

    public Future<InternalService.PGlobResponse> glob(InternalService.PGlobRequest request) {
        return stub.glob(request);
    }

    public Future<InternalService.PGroupCommitInsertResponse> groupCommitInsert(
            InternalService.PGroupCommitInsertRequest request) {
        return authenticatedStub("group_commit_insert", request).groupCommitInsert(request);
    }

    public Future<InternalService.PGetWalQueueSizeResponse> getWalQueueSize(
            InternalService.PGetWalQueueSizeRequest request) {
        return stub.getWalQueueSize(request);
    }

    public Future<InternalService.PAlterVaultSyncResponse> alterVaultSync(
            InternalService.PAlterVaultSyncRequest request) {
        return stub.alterVaultSync(request);
    }

    public ListenableFuture<InternalService.PSyncTabletMetaResponse> syncTabletMeta(
            InternalService.PSyncTabletMetaRequest request) {
        return stub.syncTabletMeta(request);
    }

    public Future<InternalService.PGetBeResourceResponse> getBeResource(InternalService.PGetBeResourceRequest request,
            int timeoutSec) {
        return stub.withDeadlineAfter(timeoutSec, TimeUnit.SECONDS).getBeResource(request);
    }

    public Future<InternalService.PDeleteDictionaryResponse> deleteDictionary(
            InternalService.PDeleteDictionaryRequest request, int timeoutSec) {
        return stub.withDeadlineAfter(timeoutSec, TimeUnit.SECONDS).deleteDictionary(request);
    }

    public Future<InternalService.PCommitRefreshDictionaryResponse> commitRefreshDictionary(
            InternalService.PCommitRefreshDictionaryRequest request, int timeoutSec) {
        return stub.withDeadlineAfter(timeoutSec, TimeUnit.SECONDS).commitRefreshDictionary(request);
    }

    public Future<InternalService.PAbortRefreshDictionaryResponse> abortRefreshDictionary(
            InternalService.PAbortRefreshDictionaryRequest request, int timeoutSec) {
        return stub.withDeadlineAfter(timeoutSec, TimeUnit.SECONDS).abortRefreshDictionary(request);
    }

    public Future<InternalService.PRequestCdcClientResult> requestCdcClient(
            InternalService.PRequestCdcClientRequest request) {
        return stub.requestCdcClient(request);
    }

    public Future<InternalService.PRequestCdcClientResult> requestCdcClient(
            InternalService.PRequestCdcClientRequest request, int timeoutSec) {
        return stub.withDeadlineAfter(timeoutSec, TimeUnit.SECONDS).requestCdcClient(request);
    }

    public void shutdown() {
        ConnectivityState state = channel.getState(false);
        LOG.warn("shut down backend service client: {}, channel state: {}", address, state);
        if (!channel.isShutdown()) {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    LOG.warn("Timed out gracefully shutting down connection: {}. ", channel);
                }
            } catch (InterruptedException e) {
                return;
            }
        }

        if (!channel.isTerminated()) {
            channel.shutdownNow();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    LOG.warn("Timed out forcefully shutting down connection: {}. ", channel);
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }
}
