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
import org.apache.doris.catalog.TokenManager;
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
import org.apache.doris.thrift.TInternalToken;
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

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Heartbeat manager run as a daemon at a fix interval.
 * For now, it will send heartbeat to all Frontends, Backends and Brokers
 */
public class HeartbeatMgr extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(HeartbeatMgr.class);

    private final ExecutorService executor;
    private SystemInfoService nodeMgr;
    private HeartbeatFlags heartbeatFlags;
    private final ExecutorService abortTxnExecutor;
    private final ExecutorService changelogTtlExecutor;
    private final AtomicBoolean changelogTtlRefreshPending = new AtomicBoolean();

    private record BackendHeartbeatAddress(TNetworkAddress address, String peerHost) {
    }

    private final Map<Long, BackendHeartbeatAddress> backendHeartbeatAddresses = Maps.newConcurrentMap();
    private long lastChangelogTtlRefreshMs;

    private record HeartbeatProgress(long requestTime, long replayedJournalId, boolean success) {
    }

    private record PersistedTokens(TokenManager.Snapshot snapshot, long journalId) {
    }

    // Runtime observations only; never restore confirmations from replayed heartbeat records.
    private final Map<String, HeartbeatProgress> heartbeatProgress = new HashMap<>();
    private volatile PersistedTokens persistedTokens;

    private static volatile AtomicReference<TMasterInfo> masterInfo = new AtomicReference<>();

    public HeartbeatMgr(SystemInfoService nodeMgr, boolean needRegisterMetric) {
        super("heartbeat mgr", Config.heartbeat_interval_second * 1000);
        this.nodeMgr = nodeMgr;
        this.executor = ThreadPoolManager.newDaemonFixedThreadPool(Config.heartbeat_mgr_threads_num,
                Config.heartbeat_mgr_blocking_queue_size, "heartbeat-mgr-pool", needRegisterMetric);
        this.abortTxnExecutor = ThreadPoolManager.newDaemonFixedThreadPool(1,
                Config.heartbeat_mgr_blocking_queue_size, "abort-txn-executor", needRegisterMetric);
        // ATTN(changelog-rename): formerly "row-binlog-ttl-reference"
        this.changelogTtlExecutor = ThreadPoolManager.newDaemonFixedThreadPool(1, 1,
                "changelog-ttl-reference", needRegisterMetric);
        this.heartbeatFlags = new HeartbeatFlags();
    }

    public synchronized void setMaster(int clusterId, String token, long epoch) {
        heartbeatProgress.clear();
        persistedTokens = null;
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

    /**
     * At each round:
     * 1. send heartbeat to all nodes
     * 2. collect the heartbeat response from all nodes, and handle them
     */
    @Override
    protected void runAfterCatalogReady() {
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
        if (Config.isCloudMode() && masterInfo.get() != null) {
            masterInfo.get().setMetaServiceEndpoint(Config.meta_service_endpoint);
        }
        // Get feInfos of previous iteration.
        List<TFrontendInfo> feInfos = Env.getCurrentEnv().getFrontendInfos();
        List<Future<HeartbeatResponse>> hbResponses = Lists.newArrayList();
        // send backend heartbeat
        List<Backend> bes;
        try {
            bes = nodeMgr.getAllBackendsByAllCluster().values().asList();
        } catch (UserException e) {
            LOG.warn("can not get backends", e);
            return;
        }
        List<Frontend> frontends = Env.getCurrentEnv().getFrontends(null);
        Set<String> nodes = new HashSet<>();
        for (Backend backend : bes) {
            nodes.add("BE:" + backend.getId());
        }
        for (Frontend frontend : frontends) {
            if (!frontend.getHost().equals(Env.getCurrentEnv().getSelfNode().getHost())) {
                nodes.add("FE:" + frontend.getNodeName());
            }
        }
        prepareHeartbeatRound(nodes);
        long epoch = masterInfo.get().getEpoch();
        clearRemovedBackendHeartbeatPools();
        for (Backend backend : bes) {
            BackendHeartbeatHandler handler = new BackendHeartbeatHandler(backend, feInfos);
            hbResponses.add(executor.submit(handler));
        }

        // send frontend heartbeat
        for (Frontend frontend : frontends) {
            FrontendHeartbeatHandler handler = new FrontendHeartbeatHandler(frontend,
                    Env.getCurrentEnv().getClusterId(),
                    Env.getCurrentEnv().getToken());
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

        // collect all heartbeat responses and handle them.
        // and also we find which node's info is changed, if is changed, we need collect them and write
        // an edit log to synchronize the info to other Frontends
        HbPackage hbPackage = new HbPackage();
        for (Future<HeartbeatResponse> future : hbResponses) {
            boolean isChanged = false;
            try {
                // the heartbeat rpc's timeout is 5 seconds, so we will not be blocked here very long.
                HeartbeatResponse response = future.get();
                if (response.getStatus() != HbStatus.OK) {
                    LOG.warn("get bad heartbeat response: {}", response);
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
                LOG.warn("got exception when doing heartbeat", e);
            }
        } // end for all results

        Env env = Env.getCurrentEnv();
        // A round may finish after this FE loses its Master term.
        if (!env.isMaster() || env.getEpoch() != epoch) {
            return;
        }
        env.getTokenManager().advance(env);
        persistHeartbeat(env, hbPackage);
    }

    synchronized void prepareHeartbeatRound(Set<String> nodes) {
        heartbeatProgress.keySet().retainAll(nodes);
        for (String node : nodes) {
            heartbeatProgress.putIfAbsent(node, new HeartbeatProgress(Long.MIN_VALUE, -1, false));
        }
    }

    synchronized void updateHeartbeatProgress(String node, long epoch, long requestTime,
            long replayedJournalId, boolean success) {
        HeartbeatProgress previous = heartbeatProgress.get(node);
        if (masterInfo.get().getEpoch() != epoch || previous == null || requestTime <= previous.requestTime()) {
            return;
        }
        // Replace failed or restarted-node observations rather than retaining their old confirmation.
        heartbeatProgress.put(node, new HeartbeatProgress(requestTime, replayedJournalId, success));
    }

    public synchronized long getMinBackendHeartbeatTime() {
        return heartbeatProgress.entrySet().stream().filter(entry -> entry.getKey().startsWith("BE:"))
                .mapToLong(entry -> entry.getValue().success() ? entry.getValue().requestTime() : Long.MIN_VALUE)
                .min().orElse(Long.MAX_VALUE);
    }

    public synchronized long getMinFrontendReplayedJournalId() {
        return heartbeatProgress.entrySet().stream().filter(entry -> entry.getKey().startsWith("FE:"))
                .mapToLong(entry -> entry.getValue().success() ? entry.getValue().replayedJournalId() : -1)
                .min().orElse(Long.MAX_VALUE);
    }

    public long getTokenJournalId(TokenManager.Snapshot snapshot) {
        PersistedTokens persisted = persistedTokens;
        return persisted != null && persisted.snapshot() == snapshot ? persisted.journalId() : -1;
    }

    public void persistHeartbeat(Env env, HbPackage hbPackage) {
        TokenManager.Snapshot snapshot = env.getTokenManager().getSnapshot();
        hbPackage.setTokens(snapshot.getTokens(), snapshot.getActiveSigningTokenId());
        long journalId = env.getEditLog().logHeartbeat(hbPackage);
        // Keep the first committed position for this snapshot. Moving it on every heartbeat
        // would keep a follower that is one round behind waiting for a perpetually newer journal.
        if (persistedTokens == null || persistedTokens.snapshot() != snapshot) {
            persistedTokens = new PersistedTokens(snapshot, journalId);
        }
    }

    private static void recordHeartbeat(String node, long epoch, long requestTime,
            long replayedJournalId, boolean success) {
        Env env = Env.getCurrentEnv();
        if (env.isMaster() && env.getEpoch() == epoch) {
            env.getHeartbeatMgr().updateHeartbeatProgress(node, epoch, requestTime, replayedJournalId, success);
        }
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
        private List<TFrontendInfo> feInfos;

        public BackendHeartbeatHandler(Backend backend, List<TFrontendInfo> feInfos) {
            this.backend = backend;
            this.feInfos = feInfos;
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
            // Timestamp before reading the token snapshot, so an older request cannot confirm a newer list.
            long requestTime = System.nanoTime();
            long epoch = masterInfo.get().getEpoch();
            try {
                TMasterInfo copiedMasterInfo = new TMasterInfo(masterInfo.get());
                epoch = copiedMasterInfo.getEpoch();
                copiedMasterInfo.setBackendIp(backend.getHost());
                long flags = heartbeatFlags.getHeartbeatFlags();
                copiedMasterInfo.setHeartbeatFlags(flags);
                copiedMasterInfo.setBackendId(backendId);
                copiedMasterInfo.setFrontendInfos(feInfos);
                TokenManager.Snapshot tokens = Env.getCurrentEnv().getTokenManager().getSnapshot();
                if (tokens == null || epoch != Env.getCurrentEnv().getEpoch()) {
                    throw new UserException("Internal tokens are not initialized for this Master epoch");
                }
                List<TInternalToken> thriftTokens = new ArrayList<>();
                for (TokenManager.TokenEntry entry : tokens.getTokens()) {
                    thriftTokens.add(new TInternalToken().setTokenId(entry.getTokenId()).setToken(entry.getToken()));
                }
                copiedMasterInfo.setTokens(thriftTokens);
                copiedMasterInfo.setActiveSigningTokenId(tokens.getActiveSigningTokenId());
                copiedMasterInfo.setAuthToken(tokens.getActiveToken());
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
                recordHeartbeat("BE:" + backendId, epoch, requestTime, -1, ok);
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
        private Frontend fe;
        private int clusterId;
        private String token;

        public FrontendHeartbeatHandler(Frontend fe, int clusterId, String token) {
            this.fe = fe;
            this.clusterId = clusterId;
            this.token = token;
        }

        @Override
        public HeartbeatResponse call() {
            HostInfo selfNode = Env.getCurrentEnv().getSelfNode();
            if (fe.getHost().equals(selfNode.getHost())) {
                // heartbeat to self
                if (Env.getCurrentEnv().isReady()) {
                    return new FrontendHbResponse(fe.getNodeName(), Config.query_port, Config.rpc_port,
                            Config.arrow_flight_sql_port, Env.getCurrentEnv().getMaxJournalId(),
                            System.currentTimeMillis(),
                            Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH,
                            ExecuteEnv.getInstance().getStartupTime(), ExecuteEnv.getInstance().getDiskInfos(),
                            ExecuteEnv.getInstance().getProcessUUID(), Config.local_resource_group);
                } else {
                    return new FrontendHbResponse(fe.getNodeName(), "not ready");
                }
            }

            return getHeartbeatResponse();
        }

        private HeartbeatResponse getHeartbeatResponse() {
            FrontendService.Client client = null;
            TNetworkAddress addr = new TNetworkAddress(fe.getHost(), Config.rpc_port);
            boolean ok = false;
            long requestTime = System.nanoTime();
            long epoch = Env.getCurrentEnv().getEpoch();
            boolean heartbeatSuccess = false;
            long replayedJournalId = -1;
            try {
                client = ClientPool.frontendHeartbeatPool.borrowObject(addr);
                TFrontendPingFrontendRequest request = new TFrontendPingFrontendRequest(clusterId, token);
                request.setDeployMode(Env.getCurrentEnv().getDeployMode());
                TFrontendPingFrontendResult result = client.ping(request);
                ok = true;
                if (result.getStatus() == TFrontendPingFrontendStatusCode.OK) {
                    heartbeatSuccess = true;
                    replayedJournalId = result.getReplayedJournalId();
                    return new FrontendHbResponse(fe.getNodeName(), result.getQueryPort(),
                            result.getRpcPort(), result.getArrowFlightSqlPort(), result.getReplayedJournalId(),
                            System.currentTimeMillis(), result.getVersion(), result.getLastStartupTime(),
                            FeDiskInfo.fromThrifts(result.getDiskInfos()), result.getProcessUUID(),
                            result.getLocalResourceGroup());
                } else {
                    return new FrontendHbResponse(fe.getNodeName(), result.getMsg());
                }
            } catch (Exception e) {
                return new FrontendHbResponse(fe.getNodeName(),
                        Strings.isNullOrEmpty(e.getMessage()) ? "got exception" : e.getMessage());
            } finally {
                recordHeartbeat("FE:" + fe.getNodeName(), epoch, requestTime,
                        replayedJournalId, heartbeatSuccess);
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

    public void replayHearbeat(HbPackage hbPackage, Env env) {
        if (hbPackage.getTokens() != null || hbPackage.getActiveSigningTokenId() != null) {
            env.getTokenManager().replay(hbPackage.getTokens(), hbPackage.getActiveSigningTokenId());
        }
        for (HeartbeatResponse hbResult : hbPackage.getHbResults()) {
            handleHbResponse(hbResult, true);
        }
    }

}
