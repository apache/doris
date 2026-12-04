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
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.PBackendServiceGrpc;
import org.apache.doris.proto.Types;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.MessageLite;
import io.grpc.ConnectivityState;
import io.grpc.Deadline;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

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
    private final AuthorityPublisher authorityPublisher;

    @FunctionalInterface
    interface AuthorityPublisher {
        void publish(long backendId) throws Exception;
    }

    private volatile long authBackendId;

    private record Target(long backendId, int clusterId, long epoch) {
    }

    private static final ListeningExecutorService REGISTRATION_EXECUTOR = MoreExecutors.listeningDecorator(
            ThreadPoolManager.newDaemonFixedThreadPool(Config.heartbeat_mgr_threads_num,
                    Config.heartbeat_mgr_blocking_queue_size, "rpc-authority-registration", true,
                    new java.util.concurrent.ThreadPoolExecutor.AbortPolicy()));
    private static final ScheduledExecutorService ADMISSION_TIMER = admissionTimer();

    private static ScheduledExecutorService admissionTimer() {
        java.util.concurrent.ScheduledThreadPoolExecutor timer =
                ThreadPoolManager.newDaemonScheduledThreadPool(1, "rpc-authority-deadline", true);
        // Successful RPCs must not retain a timer node until their original deadline.
        timer.setRemoveOnCancelPolicy(true);
        return timer;
    }

    private Target admittedTarget;
    private Admission admission;

    // One owner can be blocked in a non-interruptible journal write. Keep only live,
    // bounded waiters: nonCancellationPropagating would retain every cancelled wrapper
    // on that owner's listener stack until the journal eventually completes.
    private static final class Admission {
        private final SettableFuture<Void> completed = SettableFuture.create();
        private final Set<SettableFuture<Void>> waiters = new HashSet<>();

        private Admission() {
            completed.addListener(() -> {
                List<SettableFuture<Void>> pending;
                synchronized (this) {
                    pending = new ArrayList<>(waiters);
                    waiters.clear();
                }
                for (SettableFuture<Void> waiter : pending) {
                    waiter.setFuture(completed);
                }
            }, MoreExecutors.directExecutor());
        }

        private synchronized ListenableFuture<Void> newWaiter() {
            if (completed.isDone()) {
                return completed;
            }
            if (waiters.size() >= Math.max(1, Config.grpc_threadmgr_threads_nums)) {
                return Futures.immediateFailedFuture(new RejectedExecutionException("Too many authority waiters"));
            }
            SettableFuture<Void> waiter = SettableFuture.create();
            waiters.add(waiter);
            waiter.addListener(() -> {
                synchronized (this) {
                    waiters.remove(waiter);
                }
            }, MoreExecutors.directExecutor());
            return waiter;
        }
    }

    public BackendServiceClient(TNetworkAddress address, String resolvedIp, Executor executor) {
        this(address, resolvedIp, executor, true);
    }

    public BackendServiceClient(TNetworkAddress address, String resolvedIp, Executor executor, boolean internalRpc) {
        this(address, resolvedIp, executor, internalRpc, FrontendRpcAuthority::registerSelf);
    }

    BackendServiceClient(TNetworkAddress address, String resolvedIp, Executor executor, boolean internalRpc,
            AuthorityPublisher authorityPublisher) {
        this.authorityPublisher = authorityPublisher;
        this.address = address;
        this.internalRpc = internalRpc;
        channel = CHANNEL_PROVIDER.createChannel(address, resolvedIp, executor, internalRpc);
        stub = PBackendServiceGrpc.newFutureStub(channel);
        blockingStub = PBackendServiceGrpc.newBlockingStub(channel);
        // execPlanTimeout should be greater than future.get timeout, otherwise future will throw ExecutionException
        execPlanTimeout = Config.remote_fragment_exec_timeout_ms + 5000;
    }

    private Target localTarget() {
        return localTarget(authBackendId);
    }

    private Target localTarget(long backendId) {
        SystemInfoService system = Env.getCurrentSystemInfo();
        Backend target = system.getBackend(backendId > 0 ? backendId : authBackendId);
        // Resolve through live metadata so endpoint reuse cannot retain a dropped backend's identity.
        if (target == null || target.getBrpcPort() != address.port || !target.getHost().equals(address.hostname)) {
            target = system.getAllClusterBackendsNoException().values().stream()
                    .filter(backend -> backend.getBrpcPort() == address.port
                            && backend.getHost().equals(address.hostname))
                    .findFirst().orElseThrow(() -> new IllegalStateException("Unknown internal RPC backend"));
        }
        authBackendId = target.getId();
        return new Target(target.getId(), Env.getCurrentEnv().getClusterId(), target.getProcessEpoch());
    }

    private synchronized Admission admit(Target target, boolean repair) {
        if (target.equals(admittedTarget) && admission != null
                && (!repair || !admission.completed.isDone())) {
            return admission;
        }
        Admission shared = new Admission();
        admittedTarget = target;
        admission = shared;
        String key = InternalRpcRequestSigner.getInstance().getPublicKey();
        ListenableFuture<Void> work = Futures.transformAsync(isFrontendKeyRegistered(key), registered -> {
            if (Boolean.TRUE.equals(registered)) {
                return Futures.immediateVoidFuture();
            }
            if (registered == null) {
                return Futures.immediateFailedFuture(new IllegalStateException("Backend authority is unreachable"));
            }
            // Blocking control-plane calls use a separate bounded executor, never gRPC's callbacks.
            return Futures.transformAsync(REGISTRATION_EXECUTOR.submit(() -> {
                try {
                    authorityPublisher.publish(target.backendId());
                } catch (Exception failure) {
                    // This transport belongs to FE authority publication, not executable BE traffic.
                    throw new RpcException.AuthorityException(failure);
                }
                return null;
            }), unused -> Futures.transform(isFrontendKeyRegistered(key), acknowledged -> {
                if (acknowledged == null) {
                    throw new IllegalStateException("Backend authority is unreachable");
                }
                if (!acknowledged) {
                    throw new RpcException.AuthorityException("Backend has not acknowledged frontend authority");
                }
                return null;
            }, MoreExecutors.directExecutor()), MoreExecutors.directExecutor());
        }, MoreExecutors.directExecutor());
        // A registration may own a durable journal write. Interrupting it can terminate
        // the FE. Bound each caller's view instead, and retain this shared work until it
        // really finishes so timed-out callers cannot enqueue duplicate journal owners.
        shared.completed.setFuture(work);
        shared.completed.addListener(() -> {
            if (hasFailed(shared.completed)) {
                synchronized (this) {
                    if (admission == shared) {
                        admission = null;
                    }
                }
            }
        }, MoreExecutors.directExecutor());
        return shared;
    }

    private static boolean hasFailed(ListenableFuture<?> future) {
        try {
            Futures.getDone(future);
            return false;
        } catch (Exception e) {
            return true;
        }
    }

    public ListenableFuture<Void> awaitExecutionAuthority() {
        return awaitExecutionAuthority(0);
    }

    public ListenableFuture<Void> awaitExecutionAuthority(long backendId) {
        // Scanner planning already knows the member ID. Validate its live endpoint,
        // avoiding a full topology scan for every cold channel in a large export.
        return Futures.withTimeout(admit(localTarget(backendId), true).newWaiter(),
                execPlanTimeout, TimeUnit.MILLISECONDS, ADMISSION_TIMER);
    }

    private static final class ExecutionFuture<T> extends AbstractFuture<T> {
        private synchronized ListenableFuture<T> dispatch(Supplier<ListenableFuture<T>> send) {
            return isCancelled() ? Futures.immediateCancelledFuture() : send.get();
        }

        private void follow(ListenableFuture<T> work) {
            setFuture(work);
        }

        @Override
        public synchronized boolean cancel(boolean mayInterruptIfRunning) {
            // Guava can already be running the admission callback when cancellation wins.
            // Serialize the actual send with cancel so BE cancellation cannot overtake a late dispatch.
            return super.cancel(mayInterruptIfRunning);
        }
    }

    private <T> ListenableFuture<T> execute(String method, MessageLite request, long backendId, int clusterId,
            Function<PBackendServiceGrpc.PBackendServiceFutureStub, ListenableFuture<T>> dispatch,
            Function<T, Types.PStatus> status) {
        return execute(method, request, backendId, clusterId, dispatch, status, null);
    }

    private <T> ListenableFuture<T> execute(String method, MessageLite request, long backendId, int clusterId,
            Function<PBackendServiceGrpc.PBackendServiceFutureStub, ListenableFuture<T>> dispatch,
            Function<T, Types.PStatus> status, Deadline queryDeadline) {
        // Preserve existing execution budgets: only fragment RPCs own this deadline.
        // Other callers retain their existing wait policy; their admission is still bounded.
        Deadline deadline = method.startsWith("exec_plan_fragment")
                ? Deadline.after(execPlanTimeout, TimeUnit.MILLISECONDS) : null;
        if (queryDeadline != null) {
            deadline = deadline.minimum(queryDeadline);
        }
        if (!internalRpc) {
            // Remote authorities are explicitly configured by the destination administrator.
            PBackendServiceGrpc.PBackendServiceFutureStub remote = backendId <= 0 ? stub
                    : signedStub(method, request, backendId, clusterId);
            return dispatch.apply(deadline == null ? remote : remote.withDeadline(deadline));
        }
        Target target = localTarget(backendId);
        ExecutionFuture<T> execution = new ExecutionFuture<>();
        execution.follow(executeAdmitted(method, request, target, deadline, dispatch, status, false, execution));
        return execution;
    }

    private <T> ListenableFuture<T> executeAdmitted(String method, MessageLite request, Target target,
            Deadline deadline, Function<PBackendServiceGrpc.PBackendServiceFutureStub, ListenableFuture<T>> dispatch,
            Function<T, Types.PStatus> status, boolean repair, ExecutionFuture<T> execution) {
        long remaining = deadline == null ? TimeUnit.MILLISECONDS.toNanos(execPlanTimeout)
                : deadline.timeRemaining(TimeUnit.NANOSECONDS);
        if (remaining <= 0) {
            return Futures.immediateFailedFuture(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException());
        }
        // Each waiter owns its deadline and cancellation. Neither can poison shared admission.
        Admission owner = admit(target, repair);
        remaining = deadline == null ? remaining : deadline.timeRemaining(TimeUnit.NANOSECONDS);
        if (remaining <= 0) {
            return Futures.immediateFailedFuture(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException());
        }
        ListenableFuture<Void> ready = Futures.withTimeout(owner.newWaiter(), remaining, TimeUnit.NANOSECONDS,
                ADMISSION_TIMER);
        return Futures.transformAsync(ready, unused -> {
            if (deadline != null && deadline.isExpired()) {
                return Futures.immediateFailedFuture(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException());
            }
            // Timestamp after admission, which may have consumed most of the request budget.
            PBackendServiceGrpc.PBackendServiceFutureStub authenticated = signedStub(
                    method, request, target.backendId(), target.clusterId());
            ListenableFuture<T> response = execution.dispatch(() -> {
                if (deadline != null && deadline.isExpired()) {
                    return Futures.immediateFailedFuture(io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException());
                }
                return dispatch.apply(deadline == null ? authenticated : authenticated.withDeadline(deadline));
            });
            return Futures.transformAsync(response, value -> {
                Types.PStatus resultStatus = status.apply(value);
                if (!repair && resultStatus.getStatusCode() == TStatusCode.NOT_AUTHORIZED.getValue()
                        && resultStatus.getRpcAuthRegistrationRequired()) {
                    // This typed response is emitted only before execution. Ambiguous failures
                    // and ordinary authorization errors must never replay an executable request.
                    return executeAdmitted(method, request, target, deadline, dispatch, status, true, execution);
                }
                return Futures.immediateFuture(value);
            }, MoreExecutors.directExecutor());
        }, MoreExecutors.directExecutor());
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
        return execPlanFragmentAsync(request, backendId, clusterId, null);
    }

    Future<InternalService.PExecPlanFragmentResult> execPlanFragmentAsync(
            InternalService.PExecPlanFragmentRequest request, long backendId, int clusterId, Deadline deadline) {
        return execute("exec_plan_fragment", request, backendId, clusterId,
                client -> client.execPlanFragment(request),
                InternalService.PExecPlanFragmentResult::getStatus, deadline);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentPrepareAsync(
            InternalService.PExecPlanFragmentRequest request) {
        return execPlanFragmentPrepareAsync(request, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentPrepareAsync(
            InternalService.PExecPlanFragmentRequest request, long backendId, int clusterId) {
        return execPlanFragmentPrepareAsync(request, backendId, clusterId, null);
    }

    Future<InternalService.PExecPlanFragmentResult> execPlanFragmentPrepareAsync(
            InternalService.PExecPlanFragmentRequest request, long backendId, int clusterId, Deadline deadline) {
        return execute("exec_plan_fragment_prepare", request, backendId, clusterId,
                client -> client.execPlanFragmentPrepare(request),
                InternalService.PExecPlanFragmentResult::getStatus, deadline);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(
            InternalService.PExecPlanFragmentStartRequest request) {
        return execPlanFragmentStartAsync(request, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(
            InternalService.PExecPlanFragmentStartRequest request, long backendId, int clusterId) {
        return execPlanFragmentStartAsync(request, backendId, clusterId, null);
    }

    Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(
            InternalService.PExecPlanFragmentStartRequest request, long backendId, int clusterId, Deadline deadline) {
        return execute("exec_plan_fragment_start", request, backendId, clusterId,
                client -> client.execPlanFragmentStart(request),
                InternalService.PExecPlanFragmentResult::getStatus, deadline);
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
        return execute("tablet_fetch_data", request, 0, 0,
                client -> client.tabletFetchData(request), InternalService.PTabletKeyLookupResponse::getStatus);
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
        return execute("test_jdbc_connection", request, 0, 0,
                client -> client.testJdbcConnection(request), InternalService.PJdbcTestConnectionResult::getStatus);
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
        return execute("fold_constant_expr", request, 0, 0,
                client -> client.foldConstantExpr(request), InternalService.PConstantExprResult::getStatus);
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
        return execute("group_commit_insert", request, 0, 0,
                client -> client.groupCommitInsert(request), InternalService.PGroupCommitInsertResponse::getStatus);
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
