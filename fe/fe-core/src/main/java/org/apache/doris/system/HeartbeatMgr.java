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

package org.apache.doris.system;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.cloud.proto.Cloud.ClusterStatus;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.UserException;
import org.apache.doris.common.Version;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.HttpURLUtil;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.persist.HbPackage;
import org.apache.doris.resource.Tag;
import org.apache.doris.rpc.InternalRpcRequestSigner;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FeDiskInfo;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.HeartbeatResponse.HbStatus;
import org.apache.doris.system.SystemInfoService.HostInfo;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.HeartbeatService;
import org.apache.doris.thrift.TBackendInfo;
import org.apache.doris.thrift.TBrokerOperationStatus;
import org.apache.doris.thrift.TBrokerOperationStatusCode;
import org.apache.doris.thrift.TBrokerPingBrokerRequest;
import org.apache.doris.thrift.TBrokerVersion;
import org.apache.doris.thrift.TCloudClusterInfo;
import org.apache.doris.thrift.TFrontendInfo;
import org.apache.doris.thrift.TFrontendPingFrontendRequest;
import org.apache.doris.thrift.TFrontendPingFrontendResult;
import org.apache.doris.thrift.TFrontendPingFrontendStatusCode;
import org.apache.doris.thrift.THeartbeatResult;
import org.apache.doris.thrift.TMasterInfo;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaloBrokerService;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.transport.TTransportException;

import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Heartbeat manager run as a daemon at a fix interval.
 * For now, it will send heartbeat to all Frontends, Backends and Brokers
 */
public class HeartbeatMgr extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(HeartbeatMgr.class);

    private final ExecutorService executor;
    private final ThreadPoolExecutor frontendExecutor;
    private SystemInfoService nodeMgr;
    private HeartbeatFlags heartbeatFlags;
    private final ExecutorService abortTxnExecutor;
    private final ExecutorService changelogTtlExecutor;
    private final AtomicBoolean changelogTtlRefreshPending = new AtomicBoolean();

    private record BackendHeartbeatAddress(TNetworkAddress address, String peerHost) {
    }

    private final Map<Long, BackendHeartbeatAddress> backendHeartbeatAddresses = Maps.newConcurrentMap();
    private long lastChangelogTtlRefreshMs;
    private long authorityVersion;


    private static volatile AtomicReference<TMasterInfo> masterInfo = new AtomicReference<>();

    public HeartbeatMgr(SystemInfoService nodeMgr, boolean needRegisterMetric) {
        super("heartbeat mgr", Config.heartbeat_interval_second * 1000);
        this.nodeMgr = nodeMgr;
        this.executor = ThreadPoolManager.newDaemonFixedThreadPool(Config.heartbeat_mgr_threads_num,
                Config.heartbeat_mgr_blocking_queue_size, "heartbeat-mgr-pool", needRegisterMetric);
        // A stalled FE must not occupy the worker that sends BE/broker heartbeats, even with one thread.
        this.frontendExecutor = ThreadPoolManager.newDaemonFixedThreadPool(Config.heartbeat_mgr_threads_num,
                Config.heartbeat_mgr_blocking_queue_size, "frontend-heartbeat-pool", needRegisterMetric,
                new ThreadPoolExecutor.AbortPolicy());
        this.abortTxnExecutor = ThreadPoolManager.newDaemonFixedThreadPool(1,
                Config.heartbeat_mgr_blocking_queue_size, "abort-txn-executor", needRegisterMetric);
        // ATTN(changelog-rename): formerly "row-binlog-ttl-reference"
        this.changelogTtlExecutor = ThreadPoolManager.newDaemonFixedThreadPool(1, 1,
                "changelog-ttl-reference", needRegisterMetric);
        this.heartbeatFlags = new HeartbeatFlags();
    }

    public void setMaster(int clusterId, String token, long epoch) {
        TMasterInfo tMasterInfo = new TMasterInfo(
                new TNetworkAddress(FrontendOptions.getLocalHostAddress(), Config.rpc_port), clusterId, epoch);
        tMasterInfo.setToken(token);
        // small_file_mgr at BE downloads from FE using this port,
        // by trying http then fallback to https(for http_port=0 cases).
        tMasterInfo.setHttpPort(HttpURLUtil.getHttpPort());
        long flags = heartbeatFlags.getHeartbeatFlags();
        tMasterInfo.setHeartbeatFlags(flags);
        if (Config.isCloudMode()) {
            // Set the endpoint for the metadata service in cloud mode
            tMasterInfo.setMetaServiceEndpoint(Config.meta_service_endpoint);
        }
        masterInfo.set(tMasterInfo);
    }

    // Called by the dedicated refresh worker, never by a heartbeat sender. The CAS discards
    // a result acquired across a master transition (setMaster replaces the object).
    public static boolean refreshChangelogTtlReferenceTso() {
        TMasterInfo before = masterInfo.get();
        if (before == null || !Config.enable_feature_changelog) {
            return false;
        }
        try {
            long tso = Env.getCurrentTSOService().getTSO();
            TMasterInfo after = new TMasterInfo(before);
            after.setChangelogTtlReferenceTso(Math.max(before.getChangelogTtlReferenceTso(), tso));
            return masterInfo.compareAndSet(before, after);
        } catch (RuntimeException e) {
            LOG.warn("Failed to refresh changelog TTL reference; keep previous boundary", e);
            return false;
        }
    }

    private record RpcAuthority(TMasterInfo master, List<TFrontendInfo> frontends) {
        TMasterInfo envelope() {
            // Deep-copy only the small target envelope. Generated Thrift copy constructors
            // would otherwise allocate the entire membership list once per backend.
            return new TMasterInfo(master).setFrontendInfos(frontends);
        }
    }

    public long getMasterEpoch() {
        TMasterInfo current = masterInfo.get();
        if (current == null) {
            throw new IllegalStateException("Master authority is not initialized");
        }
        return current.getEpoch();
    }

    // Capture the epoch and complete authority together. The sequence orders even concurrent
    // on-demand publications, so a slow old heartbeat cannot roll back a newer registration.
    private RpcAuthority captureRpcAuthority() {
        return Env.getCurrentEnv().withFrontendRpcAuthorityLock(() -> {
            TMasterInfo current = masterInfo.get();
            if (current == null || !Env.getCurrentEnv().isMaster()) {
                throw new IllegalStateException("Frontend is not master");
            }
            TMasterInfo snapshot = new TMasterInfo(current);
            snapshot.setRpcAuthorityVersion(++authorityVersion);
            if (Config.isCloudMode()) {
                snapshot.setMetaServiceEndpoint(Config.meta_service_endpoint);
            }
            return new RpcAuthority(snapshot, List.copyOf(Env.getCurrentEnv().getFrontendInfos()));
        });
    }

    public HeartbeatResponse publishRpcAuthority(Backend backend) {
        return new BackendHeartbeatHandler(backend, captureRpcAuthority()).call();
    }

    public void applyFrontendHeartbeat(FrontendHbResponse response) {
        applyFrontendHeartbeats(List.of(response));
    }

    private void applyFrontendHeartbeats(List<FrontendHbResponse> responses) {
        Env env = Env.getCurrentEnv();
        env.withFrontendRpcAuthorityLock(() -> {
            HbPackage changes = new HbPackage();
            for (FrontendHbResponse response : responses) {
                Frontend member = env.getFeByName(response.getName());
                if (member == null || !response.matchesIdentity(member, member.getRpcIdentityVersion())) {
                    continue;
                }
                if (response.getStatus() == HbStatus.BAD && !member.isAlive() && member.getProcessUUID() == 0) {
                    // A repeated failure changes only transient diagnostics, not persisted authority.
                    handleHbResponse(response, false);
                    continue;
                }
                changes.addHbResponse(response);
            }
            if (!changes.getHbResults().isEmpty()) {
                // Preserve writer order and durable-before-live publication with one commit for
                // the entire FE round, rather than N serial synchronous journal transactions.
                env.getEditLog().logHeartbeat(changes);
                for (HeartbeatResponse response : changes.getHbResults()) {
                    handleHbResponse(response, false);
                }
            }
            return null;
        });
    }

    @Override
    protected void runAfterCatalogReady() {
        if (DebugPointUtil.isEnable("HeartbeatMgr.pause")) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastChangelogTtlRefreshMs >= 15000 && changelogTtlRefreshPending.compareAndSet(false, true)) {
            lastChangelogTtlRefreshMs = now;
            changelogTtlExecutor.submit(() -> {
                try {
                    if (Env.getCurrentEnv().isMaster()) {
                        refreshChangelogTtlReferenceTso();
                    }
                } finally {
                    changelogTtlRefreshPending.set(false);
                }
            });
        }
        List<Future<HeartbeatResponse>> hbResponses = Lists.newArrayList();
        List<Backend> bes;
        try {
            bes = nodeMgr.getAllBackendsByAllCluster().values().asList();
        } catch (UserException e) {
            LOG.warn("can not get backends", e);
            return;
        }
        clearRemovedBackendHeartbeatPools();
        RpcAuthority authority = captureRpcAuthority();
        for (Backend backend : bes) {
            BackendHeartbeatHandler handler = new BackendHeartbeatHandler(backend, authority);
            hbResponses.add(executor.submit(handler));
        }

        // send broker heartbeat;
        Map<String, List<FsBroker>> brokerMap = Maps.newHashMap(
                Env.getCurrentEnv().getBrokerMgr().getBrokerListMap());
        for (Map.Entry<String, List<FsBroker>> entry : brokerMap.entrySet()) {
            for (FsBroker brokerAddress : entry.getValue()) {
                BrokerHeartbeatHandler handler = new BrokerHeartbeatHandler(entry.getKey(), brokerAddress,
                        masterInfo.get().getNetworkAddress().getHostname());
                hbResponses.add(executor.submit(handler));
            }
        }

        // Dispatch workers before any FE queue backpressure or slow ping can delay this round.
        List<FutureTask<HeartbeatResponse>> frontendTasks = Lists.newArrayList();
        for (Frontend frontend : Env.getCurrentEnv().getFrontends(null)) {
            FrontendHeartbeatHandler handler = Env.getCurrentEnv().withFrontendRpcAuthorityLock(
                    () -> new FrontendHeartbeatHandler(frontend, Env.getCurrentEnv().getClusterId(),
                            Env.getCurrentEnv().getToken()));
            FutureTask<HeartbeatResponse> task = new FutureTask<>(handler);
            frontendTasks.add(task);
            hbResponses.add(task);
        }
        dispatchDeferredFrontendHeartbeats(frontendExecutor, frontendTasks);
        HbPackage hbPackage = new HbPackage();
        collectHeartbeatResponses(hbResponses, hbPackage);
        Env.getCurrentEnv().getEditLog().logHeartbeat(hbPackage);
    }

    static void dispatchDeferredFrontendHeartbeats(ThreadPoolExecutor frontendExecutor,
            List<FutureTask<HeartbeatResponse>> deferredFrontends) {
        ThreadPoolManager.BlockedPolicy backpressure =
                new ThreadPoolManager.BlockedPolicy("frontend-heartbeat-pool", 60);
        // Worker heartbeats have already been dispatched. Preserve FE pool parallelism and admit every peer
        // instead of dropping a stable tail of the membership list or serializing slow pings on this daemon.
        for (FutureTask<HeartbeatResponse> deferred : deferredFrontends) {
            try {
                frontendExecutor.execute(deferred);
            } catch (RejectedExecutionException e) {
                try {
                    backpressure.rejectedExecution(deferred, frontendExecutor);
                } catch (RejectedExecutionException unavailable) {
                    deferred.run();
                }
            }
        }
    }

    private void collectHeartbeatResponses(List<Future<HeartbeatResponse>> hbResponses, HbPackage hbPackage) {
        List<FrontendHbResponse> frontendResponses = Lists.newArrayList();
        Iterator<Future<HeartbeatResponse>> pending = hbResponses.iterator();
        while (pending.hasNext()) {
            Future<HeartbeatResponse> future = pending.next();
            boolean isChanged = false;
            try {
                // the heartbeat rpc's timeout is 5 seconds, so we will not be blocked here very long.
                HeartbeatResponse response = future.get();
                pending.remove();
                if (response.getStatus() != HbStatus.OK) {
                    LOG.warn("get bad heartbeat response: {}", response);
                }
                if (response instanceof FrontendHbResponse frontendResponse) {
                    frontendResponses.add(frontendResponse);
                    continue;
                }
                isChanged = handleHbResponse(response, false);

                if (isChanged) {
                    if (response instanceof BackendHbResponse) {
                        BackendHbResponse backendResponse = (BackendHbResponse) response;
                        Backend backend = nodeMgr.getBackend(backendResponse.getBeId());
                        // A backend can be removed while the asynchronous heartbeat is in flight.
                        if (backend != null) {
                            response = backend.heartbeatForJournal(backendResponse);
                        }
                    }
                    hbPackage.addHbResponse(response);
                }
            } catch (InterruptedException | ExecutionException e) {
                pending.remove();
                LOG.warn("got exception when doing heartbeat", e);
            }
        } // end for all results
        applyFrontendHeartbeats(frontendResponses);
    }

    private boolean handleHbResponse(HeartbeatResponse response, boolean isReplay) {
        switch (response.getType()) {
            case FRONTEND: {
                FrontendHbResponse hbResponse = (FrontendHbResponse) response;
                Frontend fe = Env.getCurrentEnv().getFeByName(hbResponse.getName());
                if (fe != null) {
                    return fe.handleHbResponse(hbResponse, isReplay);
                }
                break;
            }
            case BACKEND: {
                BackendHbResponse hbResponse = (BackendHbResponse) response;
                Backend be = nodeMgr.getBackend(hbResponse.getBeId());
                if (be != null) {
                    long oldStartTime = be.getLastStartTime();
                    boolean isChanged = be.handleHbResponse(hbResponse, isReplay);
                    if (DebugPointUtil.isEnable("HeartbeatMgr.abortTxnWhenCoordinateBeDown")) {
                        submitAbortTxnTaskByExecutor(() -> Env.getCurrentGlobalTransactionMgr()
                                    .abortTxnWhenCoordinateBeDown(be.getId(), be.getHost(), 100), "down");
                    }
                    if (hbResponse.getStatus() == HbStatus.OK) {
                        long newStartTime = be.getLastStartTime();
                        // oldStartTime > 0 means it is not the first heartbeat
                        if (DebugPointUtil.isEnable("FE.abortTxnWhenCoordinateBeRestart")) {
                            submitAbortTxnTaskByExecutor(() -> Env.getCurrentGlobalTransactionMgr()
                                    .abortTxnWhenCoordinateBeRestart(be.getId(), be.getHost(), newStartTime + 1000),
                                    "restart");
                        }
                        if (!isReplay && Config.enable_abort_txn_by_checking_coordinator_be
                                && oldStartTime != newStartTime && oldStartTime > 0) {
                            submitAbortTxnTaskByExecutor(() -> Env.getCurrentGlobalTransactionMgr()
                                    .abortTxnWhenCoordinateBeRestart(be.getId(), be.getHost(), newStartTime),
                                    "restart");
                        }
                    } else {
                        // invalid all connections cached in ClientPool
                        ClientPool.backendPool.clearPool(new TNetworkAddress(be.getHost(), be.getBePort()));
                        long lostTimeMs = System.currentTimeMillis() - be.getLastUpdateMs();
                        long timeoutMs = Config.abort_txn_after_lost_heartbeat_time_second * 1000L;
                        boolean nonNormalCloudCluster = Config.isCloudMode()
                                && !ClusterStatus.NORMAL.name().equals(be.getCloudClusterStatus());
                        // Bound repeated MS scans for inactive clusters to [timeoutMs, 2 * timeoutMs).
                        if (!isReplay && be.getLastUpdateMs() > 0 && lostTimeMs >= timeoutMs
                                && (!nonNormalCloudCluster || lostTimeMs < 2 * timeoutMs)) {
                            submitAbortTxnTaskByExecutor(() -> Env.getCurrentGlobalTransactionMgr()
                                    .abortTxnWhenCoordinateBeDown(be.getId(), be.getHost(), 100), "down");
                        }
                    }
                    return isChanged;
                }
                break;
            }
            case BROKER: {
                BrokerHbResponse hbResponse = (BrokerHbResponse) response;
                FsBroker broker = Env.getCurrentEnv().getBrokerMgr().getBroker(
                        hbResponse.getName(), hbResponse.getHost(), hbResponse.getPort());
                if (broker != null) {
                    boolean isChanged = broker.handleHbResponse(hbResponse);
                    if (hbResponse.getStatus() != HbStatus.OK) {
                        // invalid all connections cached in ClientPool
                        ClientPool.brokerPool.clearPool(new TNetworkAddress(broker.host, broker.port));
                    }
                    return isChanged;
                }
                break;
            }
            default:
                break;
        }
        return false;
    }

    private void submitAbortTxnTaskByExecutor(Runnable task, String reason) {
        long start = System.currentTimeMillis();
        try {
            abortTxnExecutor.submit(() -> {
                LOG.info("start abort txn task, reason={}, start_ts={}", reason, start);
                try {
                    task.run();
                    long duration = System.currentTimeMillis() - start;
                    LOG.info("finish abort txn task, reason={}, start_ts={}, cost_ms={}", reason, start, duration);
                } catch (Exception e) {
                    long duration = System.currentTimeMillis() - start;
                    LOG.warn("abort txn task({}) failed, start_ts={}, cost_ms={}", reason, start, duration, e);
                }
            });
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - start;
            LOG.warn("failed to submit abort txn task({}), start_ts={}, cost_ms={}", reason, start, duration, e);
        }
    }

    void clearRemovedBackendHeartbeatPools() {
        backendHeartbeatAddresses.entrySet().removeIf(entry -> {
            // Removed BEs will never borrow again, so their idle connections must be closed here.
            if (nodeMgr.getBackend(entry.getKey()) == null) {
                ClientPool.backendHeartbeatPool.clearPool(entry.getValue().address(), entry.getValue().peerHost());
                return true;
            }
            return false;
        });
    }

    // backend heartbeat
    class BackendHeartbeatHandler implements Callable<HeartbeatResponse> {
        private Backend backend;
        private final RpcAuthority authority;

        public BackendHeartbeatHandler(Backend backend, List<TFrontendInfo> feInfos) {
            this(backend, new RpcAuthority(new TMasterInfo(masterInfo.get()), List.copyOf(feInfos)));
        }

        private BackendHeartbeatHandler(Backend backend, RpcAuthority authority) {
            this.backend = backend;
            this.authority = authority;
        }

        @Override
        public HeartbeatResponse call() {
            HeartbeatResponse response = pingOnce();
            // We ping twice here to avoid immediately failure due to connection reset.
            if (response.getStatus() != HbStatus.OK) {
                response = pingOnce();
            }
            return response;
        }

        private HeartbeatResponse pingOnce() {
            long backendId = backend.getId();
            HeartbeatService.Client client = null;

            String peerHost = backend.getHost();
            TNetworkAddress beAddr = new TNetworkAddress(peerHost, backend.getHeartbeatPort());
            boolean ok = false;
            try {
                // Each target owns the mutable envelope; the captured identity list is read-only.
                TMasterInfo copiedMasterInfo = authority.envelope();
                copiedMasterInfo.setBackendIp(backend.getHost());
                long flags = heartbeatFlags.getHeartbeatFlags();
                copiedMasterInfo.setHeartbeatFlags(flags);
                copiedMasterInfo.setBackendId(backendId);
                copiedMasterInfo.setAuthToken(Env.getCurrentEnv().getTokenManager().acquireToken());
                if (Config.isCloudMode()) {
                    String cloudUniqueId = backend.getTagMap().get(Tag.CLOUD_UNIQUE_ID);
                    copiedMasterInfo.setCloudUniqueId(cloudUniqueId);
                    long reportInterval = Config.rehash_tablet_after_be_dead_seconds * 1000L;
                    copiedMasterInfo.setTabletReportInactiveDurationMs(reportInterval);
                    TCloudClusterInfo clusterInfo = new TCloudClusterInfo();
                    clusterInfo.setIsStandby(backend.isInStandbyCluster());
                    String computeGroupId = backend.getCloudClusterId();
                    if (computeGroupId != null && !computeGroupId.isEmpty()) {
                        clusterInfo.setCloudComputeGroupId(computeGroupId);
                    }
                    copiedMasterInfo.setCloudClusterInfo(clusterInfo);
                }
                THeartbeatResult result;
                if (!FeConstants.runningUnitTest) {
                    if (Config.enable_fqdn_mode) {
                        String realIp = Env.getCurrentEnv().getDnsCache().get(peerHost);
                        // DNSCache returns an empty address when the first lookup fails.
                        if (realIp.isEmpty()) {
                            throw new UnknownHostException("Failed to resolve hostname: " + peerHost);
                        }
                        beAddr = new TNetworkAddress(realIp, backend.getHeartbeatPort());
                    }
                    BackendHeartbeatAddress endpoint = new BackendHeartbeatAddress(beAddr, peerHost);
                    BackendHeartbeatAddress previousAddress = backendHeartbeatAddresses.put(backendId, endpoint);
                    // A reused Pod IP can lead to a healthy connection to the wrong BE, even when
                    // its heartbeat succeeds. Switch pools as soon as DNSCache observes the new IP.
                    if (previousAddress != null && !previousAddress.equals(endpoint)) {
                        ClientPool.backendHeartbeatPool.clearPool(
                                previousAddress.address(), previousAddress.peerHost());
                    }
                    client = ClientPool.backendHeartbeatPool.borrowObject(beAddr, peerHost);
                    result = client.heartbeat(copiedMasterInfo);
                } else {
                    // Mocked result
                    TBackendInfo backendInfo = new TBackendInfo();
                    backendInfo.setBePort(1);
                    backendInfo.setHttpPort(2);
                    backendInfo.setBeRpcPort(3);
                    backendInfo.setBrpcPort(4);
                    backendInfo.setArrowFlightSqlPort(8);
                    backendInfo.setVersion("test-1234");
                    result = new THeartbeatResult();
                    result.setStatus(new TStatus(TStatusCode.OK));
                    result.setBackendInfo(backendInfo);
                }

                String debugDeadBeIds = DebugPointUtil.getDebugParamOrDefault(
                        "HeartbeatMgr.BackendHeartbeatHandler", "deadBeIds", "");
                if (!Strings.isNullOrEmpty(debugDeadBeIds)
                        && Arrays.stream(debugDeadBeIds.split(",")).anyMatch(id -> Long.parseLong(id) == backendId)) {
                    result.getStatus().setStatusCode(TStatusCode.INTERNAL_ERROR);
                    result.getStatus().addToErrorMsgs("debug point HeartbeatMgr.deadBeIds set dead be");
                }

                if (result.getStatus().getStatusCode() == TStatusCode.OK) {
                    TBackendInfo tBackendInfo = result.getBackendInfo();
                    int bePort = tBackendInfo.getBePort();
                    int httpPort = tBackendInfo.getHttpPort();
                    int brpcPort = -1;
                    if (tBackendInfo.isSetBrpcPort()) {
                        brpcPort = tBackendInfo.getBrpcPort();
                    }
                    int arrowFlightSqlPort = -1;
                    if (tBackendInfo.isSetArrowFlightSqlPort()) {
                        arrowFlightSqlPort = tBackendInfo.getArrowFlightSqlPort();
                    }
                    String version = "";
                    if (tBackendInfo.isSetVersion()) {
                        version = tBackendInfo.getVersion();
                    }
                    long beStartTime = tBackendInfo.getBeStartTime();
                    String nodeRole = Tag.VALUE_MIX;
                    if (tBackendInfo.isSetBeNodeRole()) {
                        nodeRole = tBackendInfo.getBeNodeRole().toLowerCase(Locale.ROOT);
                    }

                    long fragmentNum = tBackendInfo.getFragmentExecutingCount();
                    long lastFragmentUpdateTime = tBackendInfo.getFragmentLastActiveTime();

                    boolean isShutDown = false;
                    if (tBackendInfo.isSetIsShutdown()) {
                        isShutDown = tBackendInfo.isIsShutdown();
                    }
                    long beMemory = tBackendInfo.isSetBeMem() ? tBackendInfo.getBeMem() : 0;
                    BackendHbResponse response = new BackendHbResponse(backendId, bePort, httpPort, brpcPort,
                            System.currentTimeMillis(), beStartTime, version, nodeRole,
                            fragmentNum, lastFragmentUpdateTime, isShutDown, arrowFlightSqlPort, beMemory);
                    response.setPaimonRustReaderSupported(tBackendInfo.isSetSupportsPaimonRustReader()
                            && tBackendInfo.isSupportsPaimonRustReader());
                    response.setNativeFileEncryptionSupported(tBackendInfo.isSetSupportsNativeFileEncryption()
                            && tBackendInfo.isSupportsNativeFileEncryption());
                    response.setLanceApproxModeSupported(tBackendInfo.isSetSupportsLanceApproxMode()
                            && tBackendInfo.isSupportsLanceApproxMode());
                    ok = true;
                    return response;
                } else {
                    return new BackendHbResponse(backendId, backend.getHost(), backend.getLastUpdateMs(),
                            result.getStatus().getErrorMsgs().isEmpty()
                                    ? "Unknown error" : result.getStatus().getErrorMsgs().get(0));
                }
            } catch (Exception e) {
                LOG.warn("backend heartbeat got exception", e);
                return new BackendHbResponse(backendId, backend.getHost(), backend.getLastUpdateMs(),
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            } finally {
                if (client != null) {
                    if (ok) {
                        ClientPool.backendHeartbeatPool.returnObject(beAddr, client, peerHost);
                    } else {
                        // Identity errors are normal RPC replies. Reusing that socket would keep
                        // contacting the wrong BE after DNS has converged.
                        ClientPool.backendHeartbeatPool.invalidateObject(beAddr, client, peerHost);
                    }
                }
            }
        }
    }

    // frontend heartbeat
    public static class FrontendHeartbeatHandler implements Callable<HeartbeatResponse> {
        private final Frontend fe;
        private final int clusterId;
        private final String token;
        private final String host;
        private final int rpcPort;
        private final long identityVersion;

        public FrontendHeartbeatHandler(Frontend fe, int clusterId, String token) {
            this.fe = fe;
            this.clusterId = clusterId;
            this.token = token;
            host = fe.getHost();
            rpcPort = fe.getRpcPort();
            identityVersion = fe.getRpcIdentityVersion();
        }

        @Override
        public HeartbeatResponse call() {
            return ((FrontendHbResponse) ping()).forIdentity(fe, identityVersion);
        }

        private HeartbeatResponse ping() {
            HostInfo selfNode = Env.getCurrentEnv().getSelfNode();
            // A host can contain multiple FE membership identities with separate signing keys.
            if (host.equals(selfNode.getHost()) && fe.getEditLogPort() == selfNode.getPort()) {
                // heartbeat to self
                if (Env.getCurrentEnv().isReady()) {
                    return new FrontendHbResponse(fe.getNodeName(), Config.query_port, Config.rpc_port,
                            Config.arrow_flight_sql_port, Env.getCurrentEnv().getMaxJournalId(),
                            System.currentTimeMillis(),
                            Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH,
                            ExecuteEnv.getInstance().getStartupTime(), ExecuteEnv.getInstance().getDiskInfos(),
                            ExecuteEnv.getInstance().getProcessUUID(), Config.local_resource_group)
                            .withRpcPublicKey(InternalRpcRequestSigner.getInstance().getPublicKey());
                } else {
                    return new FrontendHbResponse(fe.getNodeName(), "not ready");
                }
            }

            // Falling back to our own socket would publish our key under the peer's identity.
            if (host.equals(selfNode.getHost())
                    && (rpcPort <= 0 || rpcPort == Config.rpc_port)) {
                return new FrontendHbResponse(fe.getNodeName(),
                        "Colocated frontend requires a known RPC endpoint distinct from the local endpoint");
            }
            return getHeartbeatResponse();
        }

        private HeartbeatResponse getHeartbeatResponse() {
            int targetPort = rpcPort > 0 ? rpcPort : Config.rpc_port;
            try {
                try {
                    return getHeartbeatResponse(targetPort);
                } catch (TTransportException e) {
                    // A replayed endpoint can predate a configuration restart. Rediscovery is ambiguous
                    // on any host with multiple FE identities, including a possible hit on our own socket.
                    if (targetPort != Config.rpc_port
                            && !host.equals(Env.getCurrentEnv().getSelfNode().getHost())
                            && Env.getCurrentEnv().getFrontends(null).stream()
                                    .filter(member -> member.getHost().equals(host)).count() == 1) {
                        return getHeartbeatResponse(Config.rpc_port);
                    }
                    throw e;
                }
            } catch (Exception e) {
                return new FrontendHbResponse(fe.getNodeName(),
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            }
        }

        public FrontendHbResponse pingEndpoint(int endpointPort) throws Exception {
            return ((FrontendHbResponse) getHeartbeatResponse(endpointPort, true)).forIdentity(fe, identityVersion);
        }

        private HeartbeatResponse getHeartbeatResponse(int rpcPort) throws Exception {
            return getHeartbeatResponse(rpcPort, false);
        }

        private HeartbeatResponse getHeartbeatResponse(int rpcPort, boolean requireIdentity) throws Exception {
            FrontendService.Client client = null;
            TNetworkAddress addr = new TNetworkAddress(host, rpcPort);
            boolean ok = false;
            try {
                client = ClientPool.frontendHeartbeatPool.borrowObject(addr);
                TFrontendPingFrontendRequest request = new TFrontendPingFrontendRequest(clusterId, token);
                request.setExpectedNodeName(fe.getNodeName());
                request.setExpectedEditLogPort(fe.getEditLogPort());
                request.setDeployMode(Env.getCurrentEnv().getDeployMode());
                TFrontendPingFrontendResult result = client.ping(request);
                ok = true;
                if (result.getStatus() == TFrontendPingFrontendStatusCode.OK) {
                    if ((requireIdentity || result.isSetRpcPublicKey())
                            && (!result.isSetNodeName() || !result.isSetEditLogPort())
                            || result.isSetNodeName() && !fe.getNodeName().equals(result.getNodeName())
                            || result.isSetEditLogPort() && fe.getEditLogPort() != result.getEditLogPort()) {
                        return new FrontendHbResponse(fe.getNodeName(), "Frontend identity mismatch");
                    }
                    return new FrontendHbResponse(fe.getNodeName(), result.getQueryPort(),
                            result.getRpcPort(), result.getArrowFlightSqlPort(), result.getReplayedJournalId(),
                            System.currentTimeMillis(), result.getVersion(), result.getLastStartupTime(),
                            FeDiskInfo.fromThrifts(result.getDiskInfos()), result.getProcessUUID(),
                            result.getLocalResourceGroup()).withRpcPublicKey(result.getRpcPublicKey());
                } else {
                    return new FrontendHbResponse(fe.getNodeName(), result.getMsg());
                }
            } finally {
                if (ok) {
                    ClientPool.frontendHeartbeatPool.returnObject(addr, client);
                } else {
                    ClientPool.frontendHeartbeatPool.invalidateObject(addr, client);
                }
            }
        }
    }

    // broker heartbeat handler
    public static class BrokerHeartbeatHandler implements Callable<HeartbeatResponse> {
        private String brokerName;
        private FsBroker broker;
        private String clientId;

        public BrokerHeartbeatHandler(String brokerName, FsBroker broker, String clientId) {
            this.brokerName = brokerName;
            this.broker = broker;
            this.clientId = clientId;
        }

        @Override
        public HeartbeatResponse call() {
            TPaloBrokerService.Client client = null;
            TNetworkAddress addr = new TNetworkAddress(broker.host, broker.port);
            boolean ok = false;
            try {
                client = ClientPool.brokerPool.borrowObject(addr);
                TBrokerPingBrokerRequest request = new TBrokerPingBrokerRequest(TBrokerVersion.VERSION_ONE,
                        clientId);
                TBrokerOperationStatus status = client.ping(request);
                ok = true;

                if (status.getStatusCode() != TBrokerOperationStatusCode.OK) {
                    return new BrokerHbResponse(brokerName, broker.host, broker.port, status.getMessage());
                } else {
                    return new BrokerHbResponse(brokerName, broker.host, broker.port, System.currentTimeMillis());
                }

            } catch (Exception e) {
                return new BrokerHbResponse(brokerName, broker.host, broker.port,
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            } finally {
                if (ok) {
                    ClientPool.brokerPool.returnObject(addr, client);
                } else {
                    ClientPool.brokerPool.invalidateObject(addr, client);
                }
            }
        }
    }

    public void replayHearbeat(HbPackage hbPackage) {
        for (HeartbeatResponse hbResult : hbPackage.getHbResults()) {
            handleHbResponse(hbResult, true);
        }
    }

}
