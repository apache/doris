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
import org.apache.doris.common.Status;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.doris.RemoteDorisExternalCatalog;
import org.apache.doris.datasource.scan.FileScanEncryptionGuard;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.InternalService.PAlterVaultSyncRequest;
import org.apache.doris.proto.InternalService.PAlterVaultSyncResponse;
import org.apache.doris.proto.InternalService.PExecPlanFragmentStartRequest;
import org.apache.doris.proto.InternalService.PGetWalQueueSizeRequest;
import org.apache.doris.proto.InternalService.PGetWalQueueSizeResponse;
import org.apache.doris.proto.InternalService.PGroupCommitInsertRequest;
import org.apache.doris.proto.InternalService.PGroupCommitInsertResponse;
import org.apache.doris.proto.Types;
import org.apache.doris.thrift.TFoldConstantParams;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.Maps;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.ByteString;
import io.grpc.Deadline;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;

import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class BackendServiceProxy {
    private static final Logger LOG = LogManager.getLogger(BackendServiceProxy.class);
    // use exclusive lock to make sure only one thread can add or remove client from serviceMap.
    // use concurrent map to allow access serviceMap in multi thread.
    private ReentrantLock lock = new ReentrantLock();

    private static Executor grpcThreadPool = ThreadPoolManager.newDaemonCacheThreadPool(
            Config.grpc_threadmgr_threads_nums,
            "grpc_thread_pool", true);

    private final Map<TNetworkAddress, BackendServiceClientExtIp> serviceMap;
    private final boolean internalRpc;

    public BackendServiceProxy() {
        this(true);
    }

    BackendServiceProxy(boolean internalRpc) {
        this.internalRpc = internalRpc;
        serviceMap = Maps.newConcurrentMap();
    }

    private static class Holder {
        private static final int PROXY_NUM = Config.backend_proxy_num;
        private static BackendServiceProxy[] proxies = new BackendServiceProxy[PROXY_NUM];
        private static BackendServiceProxy[] remoteProxies = new BackendServiceProxy[PROXY_NUM];
        private static AtomicInteger count = new AtomicInteger();

        static {
            for (int i = 0; i < proxies.length; i++) {
                proxies[i] = new BackendServiceProxy();
                remoteProxies[i] = new BackendServiceProxy(false);
            }
        }

        static BackendServiceProxy get(boolean internalRpc) {
            // Independent clusters must not consume a cached private channel at the same address.
            BackendServiceProxy[] selected = internalRpc ? proxies : remoteProxies;
            return selected[Math.abs(count.addAndGet(1) % PROXY_NUM)];
        }
    }

    public static BackendServiceProxy getInstance() {
        return Holder.get(true);
    }

    public static BackendServiceProxy getInstance(boolean internalRpc) {
        return internalRpc ? getInstance() : Holder.get(false);
    }

    public static BackendRpcTarget bindTarget(TNetworkAddress address, long catalogId) {
        return bindTarget(address, catalogId, 0, 0);
    }

    public static BackendRpcTarget bindTarget(TNetworkAddress address, long catalogId, long backendId) {
        return bindTarget(address, catalogId, backendId, getRemoteClusterId(catalogId));
    }

    public static int getRemoteClusterId(long catalogId) {
        int clusterId = 0;
        if (catalogId != InternalCatalog.INTERNAL_CATALOG_ID) {
            CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
            if (catalog instanceof RemoteDorisExternalCatalog) {
                RemoteDorisExternalCatalog remote = (RemoteDorisExternalCatalog) catalog;
                remote.makeSureInitialized();
                clusterId = remote.getFeServiceClient().getClusterId();
            }
        }
        return clusterId;
    }

    public static BackendRpcTarget bindTarget(TNetworkAddress address, long catalogId, long backendId, int clusterId) {
        // Local fan-out already knows each worker ID; retain it for constant-time live identity lookup.
        return new BackendRpcTarget(address, catalogId == InternalCatalog.INTERNAL_CATALOG_ID
                ? getInstance() : getInstance(false), backendId,
                clusterId);
    }

    /** A query's worker identity and cache shard stay fixed while channels can reconnect or change IP. */
    public static final class BackendRpcTarget {
        private final TNetworkAddress address;
        private final BackendServiceProxy proxy;
        private final long backendId;
        private final int clusterId;

        public BackendRpcTarget(TNetworkAddress address, BackendServiceProxy proxy) {
            this(address, proxy, 0, 0);
        }

        private BackendRpcTarget(TNetworkAddress address, BackendServiceProxy proxy,
                long backendId, int clusterId) {
            this.address = Objects.requireNonNull(address).deepCopy();
            this.proxy = Objects.requireNonNull(proxy);
            this.backendId = backendId;
            this.clusterId = clusterId;
        }

        public void requireFileEncryption(long backendId) {
            NativeFileEncryptionSupport.require(backendId, address);
        }

        public Future<InternalService.PExecPlanFragmentResult> prepare(ByteString fragments, boolean twoPhase)
                throws RpcException {
            return backendId > 0
                    ? proxy.execPlanFragmentsAsync(address, fragments, twoPhase, backendId, clusterId)
                    : proxy.execPlanFragmentsAsync(address, fragments, twoPhase);
        }

        public Future<InternalService.PExecPlanFragmentResult> start(
                InternalService.PExecPlanFragmentStartRequest request) throws RpcException {
            return backendId > 0
                    ? proxy.execPlanFragmentStartAsync(address, request, backendId, clusterId)
                    : proxy.execPlanFragmentStartAsync(address, request);
        }

        public Future<InternalService.PExecPlanFragmentResult> prepare(
                ByteString fragments, boolean twoPhase, Deadline deadline) throws RpcException {
            return proxy.execPlanFragmentsAsync(address, fragments, twoPhase,
                    backendId, clusterId, deadline);
        }

        public Future<InternalService.PExecPlanFragmentResult> start(
                InternalService.PExecPlanFragmentStartRequest request, Deadline deadline) throws RpcException {
            return proxy.execPlanFragmentStartAsync(address, request, backendId, clusterId, deadline);
        }

        public ListenableFuture<InternalService.PCancelPlanFragmentResult> cancel(TUniqueId queryId, Status reason)
                throws RpcException {
            return proxy.cancelPipelineXPlanFragmentAsync(address, queryId, reason);
        }

        public Future<InternalService.PFetchDataResult> fetch(InternalService.PFetchDataRequest request,
                FutureCallback<InternalService.PFetchDataResult> callback) throws RpcException {
            return proxy.fetchDataAsyncWithCallback(address, request, callback);
        }

        public void remove() {
            proxy.removeProxy(address);
        }
    }

    private class BackendServiceClientExtIp {
        private String realIp;
        private BackendServiceClient client;

        public BackendServiceClientExtIp(String realIp, BackendServiceClient client) {
            this.realIp = realIp;
            this.client = client;
        }

    }

    public void removeProxy(TNetworkAddress address) {
        LOG.warn("begin to remove proxy: {}", address);
        BackendServiceClientExtIp serviceClientExtIp;
        lock.lock();
        try {
            serviceClientExtIp = serviceMap.remove(address);
        } finally {
            lock.unlock();
        }

        if (serviceClientExtIp != null) {
            serviceClientExtIp.client.shutdown();
        }
    }

    public ListenableFuture<Void> awaitExecutionAuthority(TNetworkAddress address) throws UnknownHostException {
        return getProxy(address).awaitExecutionAuthority();
    }

    public ListenableFuture<Void> awaitExecutionAuthority(TNetworkAddress address, long backendId)
            throws UnknownHostException {
        return getProxy(address).awaitExecutionAuthority(backendId);
    }

    public ListenableFuture<Boolean> isFrontendKeyRegistered(TNetworkAddress address, String key) {
        try {
            return getProxy(address).isFrontendKeyRegistered(key);
        } catch (UnknownHostException e) {
            LOG.debug("Cannot reach backend while checking FE key registration: {}", address, e);
            return com.google.common.util.concurrent.Futures.immediateFuture(null);
        }
    }

    private BackendServiceClient getProxy(TNetworkAddress address) throws UnknownHostException {
        String realIp = Env.getCurrentEnv().getDnsCache().get(address.hostname);

        // Check if DNS resolution failed (returns empty string)
        if (realIp.isEmpty() && Config.enable_fqdn_mode) {
            String errorMsg = String.format("Failed to resolve hostname: %s. DNS cache returned empty IP address.",
                    address.hostname);
            LOG.warn(errorMsg);
            throw new UnknownHostException(errorMsg);
        }

        BackendServiceClientExtIp serviceClientExtIp = serviceMap.get(address);
        if (serviceClientExtIp != null && serviceClientExtIp.realIp.equals(realIp)
                && serviceClientExtIp.client.isNormalState()) {
            return serviceClientExtIp.client;
        }

        // not exist, create one and return.
        BackendServiceClient removedClient = null;
        lock.lock();
        try {
            serviceClientExtIp = serviceMap.get(address);
            if (serviceClientExtIp != null && !serviceClientExtIp.realIp.equals(realIp)) {
                LOG.warn("Cached ip changed, before ip: {}, curIp: {}", serviceClientExtIp.realIp, realIp);
                serviceMap.remove(address);
                removedClient = serviceClientExtIp.client;
                serviceClientExtIp = null;
            }
            if (serviceClientExtIp != null && !serviceClientExtIp.client.isNormalState()) {
                // At this point we cannot judge the progress of reconnecting the underlying channel.
                // In the worst case, it may take two minutes. But we can't stand the connection refused
                // for two minutes, so rebuild the channel directly.
                serviceMap.remove(address);
                removedClient = serviceClientExtIp.client;
                serviceClientExtIp = null;
            }
            if (serviceClientExtIp == null) {
                // Pass resolved IP to BackendServiceClient to avoid DNS resolution at gRPC layer
                BackendServiceClient client = new BackendServiceClient(address, realIp, grpcThreadPool, internalRpc);
                serviceMap.put(address, new BackendServiceClientExtIp(realIp, client));
            }
            return serviceMap.get(address).client;
        } finally {
            lock.unlock();
            if (removedClient != null) {
                removedClient.shutdown();
            }
        }
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            TPipelineFragmentParamsList params, boolean twoPhaseExecution) throws TException, RpcException {
        // This direct entry bypasses the pipeline task builder, but has the same transport restriction.
        FileScanEncryptionGuard.checkFragments(params,
                () -> NativeFileEncryptionSupport.supported(address), internalRpc);
        InternalService.PExecPlanFragmentRequest.Builder builder =
                InternalService.PExecPlanFragmentRequest.newBuilder();
        if (Config.use_compact_thrift_rpc) {
            builder.setRequest(
                    ByteString.copyFrom(new TSerializer(new TCompactProtocol.Factory()).serialize(params)));
            builder.setCompact(true);
        } else {
            builder.setRequest(ByteString.copyFrom(new TSerializer().serialize(params))).build();
            builder.setCompact(false);
        }
        // VERSION 3 means we send TPipelineFragmentParamsList
        builder.setVersion(InternalService.PFragmentRequestVersion.VERSION_3);

        return execPlanFragmentsAsync(address, builder.build(), twoPhaseExecution);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            ByteString serializedFragments, boolean twoPhaseExecution) throws RpcException {
        return execPlanFragmentsAsync(address, serializedFragments, twoPhaseExecution, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            ByteString serializedFragments, boolean twoPhaseExecution, long remoteBackendId, int remoteClusterId)
            throws RpcException {
        return execPlanFragmentsAsync(address, serializedFragments, twoPhaseExecution,
                remoteBackendId, remoteClusterId, null);
    }

    private Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            ByteString serializedFragments, boolean twoPhaseExecution, long remoteBackendId, int remoteClusterId,
            Deadline deadline) throws RpcException {
        InternalService.PExecPlanFragmentRequest.Builder builder =
                InternalService.PExecPlanFragmentRequest.newBuilder();
        builder.setRequest(serializedFragments);
        builder.setCompact(true);
        // VERSION 3 means we send TPipelineFragmentParamsList
        builder.setVersion(InternalService.PFragmentRequestVersion.VERSION_3);
        return execPlanFragmentsAsync(address, builder.build(), twoPhaseExecution,
                remoteBackendId, remoteClusterId, deadline);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            InternalService.PExecPlanFragmentRequest pRequest, boolean twoPhaseExecution)
            throws RpcException {
        return execPlanFragmentsAsync(address, pRequest, twoPhaseExecution, 0, 0);
    }

    private Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            InternalService.PExecPlanFragmentRequest pRequest, boolean twoPhaseExecution,
            long remoteBackendId, int remoteClusterId)
            throws RpcException {
        return execPlanFragmentsAsync(address, pRequest, twoPhaseExecution, remoteBackendId, remoteClusterId, null);
    }

    private Future<InternalService.PExecPlanFragmentResult> execPlanFragmentsAsync(TNetworkAddress address,
            InternalService.PExecPlanFragmentRequest pRequest, boolean twoPhaseExecution,
            long remoteBackendId, int remoteClusterId, Deadline deadline) throws RpcException {
        MetricRepo.BE_COUNTER_QUERY_RPC_ALL.getOrAdd(address.hostname).increase(1L);
        MetricRepo.BE_COUNTER_QUERY_RPC_SIZE.getOrAdd(address.hostname).increase((long) pRequest.getSerializedSize());
        try {
            final BackendServiceClient client = getProxy(address);
            if (deadline != null) {
                return twoPhaseExecution
                        ? client.execPlanFragmentPrepareAsync(pRequest, remoteBackendId, remoteClusterId, deadline)
                        : client.execPlanFragmentAsync(pRequest, remoteBackendId, remoteClusterId, deadline);
            }
            if (twoPhaseExecution) {
                return remoteBackendId > 0
                        ? client.execPlanFragmentPrepareAsync(pRequest, remoteBackendId, remoteClusterId)
                        : client.execPlanFragmentPrepareAsync(pRequest);
            } else {
                return remoteBackendId > 0 ? client.execPlanFragmentAsync(pRequest, remoteBackendId, remoteClusterId)
                        : client.execPlanFragmentAsync(pRequest);
            }
        } catch (Throwable e) {
            LOG.warn("Execute plan fragment catch a exception, address={}:{}", address.getHostname(), address.getPort(),
                    e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(TNetworkAddress address,
            PExecPlanFragmentStartRequest request) throws RpcException {
        return execPlanFragmentStartAsync(address, request, 0, 0);
    }

    public Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(TNetworkAddress address,
            PExecPlanFragmentStartRequest request, long remoteBackendId, int remoteClusterId)
            throws RpcException {
        return execPlanFragmentStartAsync(address, request, remoteBackendId, remoteClusterId, null);
    }

    private Future<InternalService.PExecPlanFragmentResult> execPlanFragmentStartAsync(TNetworkAddress address,
            PExecPlanFragmentStartRequest request, long remoteBackendId, int remoteClusterId, Deadline deadline)
            throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            if (deadline != null) {
                return client.execPlanFragmentStartAsync(request, remoteBackendId, remoteClusterId, deadline);
            }
            return remoteBackendId > 0 ? client.execPlanFragmentStartAsync(request, remoteBackendId, remoteClusterId)
                    : client.execPlanFragmentStartAsync(request);
        } catch (Exception e) {
            throw new RpcException(address.hostname, e.getMessage(), e);
        }
    }

    public ListenableFuture<InternalService.PCancelPlanFragmentResult> cancelPlanFragmentAsync(TNetworkAddress address,
            Status cancelReason) throws RpcException {
        final InternalService.PCancelPlanFragmentRequest pRequest =
                InternalService.PCancelPlanFragmentRequest.newBuilder()
                        // instance id is not used, but it is a required field.
                        .setFinstId(Types.PUniqueId.newBuilder().setHi(0).setLo(0).build())
                        .setCancelReason(cancelReason.getPCancelReason())
                        .setCancelStatus(cancelReason.toPStatus()).build();
        try {
            final BackendServiceClient client = getProxy(address);
            return client.cancelPlanFragmentAsync(pRequest);
        } catch (Throwable e) {
            LOG.warn("Cancel plan fragment catch a exception, address={}:{}", address.getHostname(), address.getPort(),
                    e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public ListenableFuture<InternalService.PCancelPlanFragmentResult> cancelPipelineXPlanFragmentAsync(
            TNetworkAddress address, TUniqueId queryId, Status cancelReason) throws RpcException {
        final InternalService.PCancelPlanFragmentRequest pRequest = InternalService.PCancelPlanFragmentRequest
                .newBuilder()
                // instance id is not used, but it is a required field.
                .setFinstId(Types.PUniqueId.newBuilder().setHi(0).setLo(0).build())
                .setCancelReason(cancelReason.getPCancelReason())
                .setCancelStatus(cancelReason.toPStatus())
                .setQueryId(Types.PUniqueId.newBuilder().setHi(queryId.hi).setLo(queryId.lo).build()).build();
        try {
            final BackendServiceClient client = getProxy(address);
            return client.cancelPlanFragmentAsync(pRequest);
        } catch (Throwable e) {
            LOG.warn("Cancel plan fragment catch a exception, address={}:{}", address.getHostname(), address.getPort(),
                    e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PFetchDataResult> fetchDataAsync(
            TNetworkAddress address, InternalService.PFetchDataRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchDataAsync(request);
        } catch (Throwable e) {
            LOG.warn("fetch data catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PFetchDataResult> fetchDataAsyncWithCallback(
            TNetworkAddress address, InternalService.PFetchDataRequest request,
            FutureCallback<InternalService.PFetchDataResult> callback) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            ListenableFuture<InternalService.PFetchDataResult> future = client.fetchDataAsync(request);
            Futures.addCallback(
                    future, callback,
                    grpcThreadPool);
            return future;
        } catch (Throwable e) {
            LOG.warn("fetch data catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PTabletKeyLookupResponse> fetchTabletDataAsync(
            TNetworkAddress address, InternalService.PTabletKeyLookupRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchTabletDataAsync(request);
        } catch (Throwable e) {
            LOG.warn("fetch tablet data catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public InternalService.PFetchDataResult fetchDataSync(
            TNetworkAddress address, InternalService.PFetchDataRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchDataSync(request);
        } catch (Throwable e) {
            LOG.warn("fetch data catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PFetchArrowFlightSchemaResult> fetchArrowFlightSchema(
            TNetworkAddress address, InternalService.PFetchArrowFlightSchemaRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchArrowFlightSchema(request);
        } catch (Throwable e) {
            LOG.warn("fetch arrow flight schema catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.POutfileWriteSuccessResult> outfileWriteSuccessAsync(TNetworkAddress address,
            InternalService.POutfileWriteSuccessRequest request)  throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.outfileWriteSuccessAsync(request);
        } catch (Throwable e) {
            LOG.warn("outfile write success file catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PFetchTableSchemaResult> fetchTableStructureAsync(
            TNetworkAddress address, InternalService.PFetchTableSchemaRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchTableStructureAsync(request);
        } catch (Throwable e) {
            LOG.warn("fetch table structure catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PJdbcTestConnectionResult> testJdbcConnection(
            TNetworkAddress address, InternalService.PJdbcTestConnectionRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.testJdbcConnection(request);
        } catch (Throwable e) {
            LOG.warn("test jdbc connection catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PReportStreamLoadStatusResponse> reportStreamLoadStatus(
            TNetworkAddress address, InternalService.PReportStreamLoadStatusRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.reportStreamLoadStatus(request);
        } catch (Throwable e) {
            LOG.warn("report stream load status catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PCacheResponse> updateCache(
            TNetworkAddress address, InternalService.PUpdateCacheRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.updateCache(request);
        } catch (Throwable e) {
            LOG.warn("update cache catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PFetchCacheResult> fetchCache(
            TNetworkAddress address, InternalService.PFetchCacheRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchCache(request);
        } catch (Throwable e) {
            LOG.warn("fetch cache catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PCacheResponse> clearCache(
            TNetworkAddress address, InternalService.PClearCacheRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.clearCache(request);
        } catch (Throwable e) {
            LOG.warn("clear cache catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PProxyResult> getInfo(
            TNetworkAddress address, InternalService.PProxyRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.getInfo(request);
        } catch (Throwable e) {
            LOG.warn("failed to get info, address={}:{}", address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PSendDataResult> sendData(
            TNetworkAddress address, Types.PUniqueId fragmentInstanceId,
            Types.PUniqueId loadId, List<InternalService.PDataRow> data)
            throws RpcException {

        final InternalService.PSendDataRequest.Builder pRequest = InternalService.PSendDataRequest.newBuilder();
        pRequest.setFragmentInstanceId(fragmentInstanceId);
        pRequest.setLoadId(loadId);
        pRequest.addAllData(data);
        try {
            final BackendServiceClient client = getProxy(address);
            return client.sendData(pRequest.build());
        } catch (Throwable e) {
            LOG.warn("failed to send data, address={}:{}", address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PRollbackResult> rollback(TNetworkAddress address,
            Types.PUniqueId fragmentInstanceId, Types.PUniqueId loadId)
            throws RpcException {
        final InternalService.PRollbackRequest pRequest = InternalService.PRollbackRequest.newBuilder()
                .setFragmentInstanceId(fragmentInstanceId).setLoadId(loadId).build();
        try {
            final BackendServiceClient client = getProxy(address);
            return client.rollback(pRequest);
        } catch (Throwable e) {
            LOG.warn("failed to rollback, address={}:{}", address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PCommitResult> commit(TNetworkAddress address,
            Types.PUniqueId fragmentInstanceId, Types.PUniqueId loadId)
            throws RpcException {
        final InternalService.PCommitRequest pRequest = InternalService.PCommitRequest.newBuilder()
                .setFragmentInstanceId(fragmentInstanceId).setLoadId(loadId).build();
        try {
            final BackendServiceClient client = getProxy(address);
            return client.commit(pRequest);
        } catch (Throwable e) {
            LOG.warn("failed to commit, address={}:{}", address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PConstantExprResult> foldConstantExpr(
            TNetworkAddress address, TFoldConstantParams tParams) throws RpcException, TException {
        final InternalService.PConstantExprRequest pRequest = InternalService.PConstantExprRequest.newBuilder()
                .setRequest(ByteString.copyFrom(new TSerializer().serialize(tParams))).build();

        try {
            final BackendServiceClient client = getProxy(address);
            return client.foldConstantExpr(pRequest);
        } catch (Throwable e) {
            LOG.warn("failed to fold constant expr, address={}:{}", address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PFetchColIdsResponse> getColumnIdsByTabletIds(TNetworkAddress address,
            InternalService.PFetchColIdsRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.getColIdsByTabletIds(request);
        } catch (Throwable e) {
            LOG.warn("failed to fetch column id from address={}:{}", address.getHostname(), address.getPort());
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PGlobResponse> glob(TNetworkAddress address,
            InternalService.PGlobRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.glob(request);
        } catch (Throwable e) {
            LOG.warn("failed to glob dir from BE {}:{}, path: {}, error: ",
                    address.getHostname(), address.getPort(), request.getPattern());
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<PGroupCommitInsertResponse> groupCommitInsert(TNetworkAddress address,
            PGroupCommitInsertRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.groupCommitInsert(request);
        } catch (Throwable e) {
            LOG.warn("failed to group commit insert from address={}:{}", address.getHostname(),
                    address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<PGetWalQueueSizeResponse> getWalQueueSize(TNetworkAddress address,
            PGetWalQueueSizeRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.getWalQueueSize(request);
        } catch (Throwable e) {
            LOG.warn("failed to get wal queue size from address={}:{}", address.getHostname(),
                    address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<PAlterVaultSyncResponse> alterVaultSync(TNetworkAddress address,
            PAlterVaultSyncRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.alterVaultSync(request);
        } catch (Throwable e) {
            LOG.warn("failed to alter vault sync from address={}:{}", address.getHostname(),
                    address.getPort(), e);
            throw new RpcException(address.getHostname(), e.getMessage());
        }
    }

    public ListenableFuture<InternalService.PSyncTabletMetaResponse> syncTabletMeta(TNetworkAddress address,
            InternalService.PSyncTabletMetaRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.syncTabletMeta(request);
        } catch (Throwable e) {
            LOG.warn("failed to sync tablet meta from address={}:{}", address.getHostname(),
                    address.getPort(), e);
            throw new RpcException(address.getHostname(), e.getMessage());
        }
    }

    public Future<InternalService.PFetchRemoteSchemaResponse> fetchRemoteTabletSchemaAsync(
            TNetworkAddress address, InternalService.PFetchRemoteSchemaRequest request) throws RpcException {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.fetchRemoteTabletSchemaAsync(request);
        } catch (Throwable e) {
            LOG.warn("fetch remote tablet schema catch a exception, address={}:{}",
                    address.getHostname(), address.getPort(), e);
            throw new RpcException(address.hostname, e.getMessage());
        }
    }

    public Future<InternalService.PGetBeResourceResponse> getBeResourceAsync(TNetworkAddress address, int timeoutSec,
            InternalService.PGetBeResourceRequest request) {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.getBeResource(request, timeoutSec);
        } catch (Throwable e) {
            LOG.warn("get be resource failed, address={}:{}",
                    address.getHostname(), address.getPort(), e);
        }
        return null;
    }

    public Future<InternalService.PDeleteDictionaryResponse> deleteDictionaryAsync(TNetworkAddress address,
            int timeoutSec, InternalService.PDeleteDictionaryRequest request) {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.deleteDictionary(request, timeoutSec);
        } catch (Throwable e) {
            LOG.warn("delete dictionary failed, address={}:{}", address.getHostname(), address.getPort(), e);
        }
        return null;
    }

    public Future<InternalService.PCommitRefreshDictionaryResponse> commitDictionaryAsync(TNetworkAddress address,
            int timeoutSec, InternalService.PCommitRefreshDictionaryRequest request) {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.commitRefreshDictionary(request, timeoutSec);
        } catch (Throwable e) {
            LOG.warn("commit refresh dictionary failed, address={}:{}", address.getHostname(), address.getPort(), e);
        }
        return null;
    }

    public Future<InternalService.PAbortRefreshDictionaryResponse> abortDictionaryAsync(TNetworkAddress address,
            int timeoutSec, InternalService.PAbortRefreshDictionaryRequest request) {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.abortRefreshDictionary(request, timeoutSec);
        } catch (Throwable e) {
            LOG.warn("abort refrersh dictionary failed, address={}:{}", address.getHostname(), address.getPort(), e);
        }
        return null;
    }

    public Future<InternalService.PRequestCdcClientResult> requestCdcClient(TNetworkAddress address,
            InternalService.PRequestCdcClientRequest request) {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.requestCdcClient(request);
        } catch (Throwable e) {
            LOG.warn("request cdc client failed, address={}:{}", address.getHostname(), address.getPort(), e);
        }
        return null;
    }

    public Future<InternalService.PRequestCdcClientResult> requestCdcClient(TNetworkAddress address,
            InternalService.PRequestCdcClientRequest request, int timeoutSec) {
        try {
            final BackendServiceClient client = getProxy(address);
            return client.requestCdcClient(request, timeoutSec);
        } catch (Throwable e) {
            LOG.warn("request cdc client failed, address={}:{}", address.getHostname(), address.getPort(), e);
        }
        return null;
    }
}
