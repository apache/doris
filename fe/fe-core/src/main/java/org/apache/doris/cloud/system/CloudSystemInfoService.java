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

package org.apache.doris.cloud.system;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.ColocateGroupSchema;
import org.apache.doris.catalog.ColocateTableIndex.GroupId;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.TabletSlidingWindowAccessStats;
import org.apache.doris.cloud.catalog.CloudColocatePlacement;
import org.apache.doris.cloud.catalog.CloudComputeGroupMeta;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.proto.Cloud.ClusterPB;
import org.apache.doris.cloud.proto.Cloud.InstanceInfoPB;
import org.apache.doris.cloud.proto.Cloud.ObjectStoreInfoPB;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.LogUtils;
import org.apache.doris.common.Pair;
import org.apache.doris.common.RandomIdentifierGenerator;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyBackendOp;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.resource.Tag;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TStorageMedium;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.lang3.time.StopWatch;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class CloudSystemInfoService extends SystemInfoService {
    private static final Logger LOG = LogManager.getLogger(CloudSystemInfoService.class);

    // use rw lock to make sure only one thread can change clusterIdToBackend and clusterNameToId
    private static final ReadWriteLock rwlock = new ReentrantReadWriteLock();

    private static final Lock rlock = rwlock.readLock();

    private static final Lock wlock = rwlock.writeLock();

    // for show cluster and cache user owned cluster
    // clusterId -> List<Backend>
    // pls make sure each cluster's backend list is sorted by backendId
    protected Map<String, List<Backend>> clusterIdToBackend = new ConcurrentHashMap<>();
    // clusterName -> clusterId
    protected Map<String, String> clusterNameToId = new ConcurrentHashMap<>();

    // clusterId -> CloudComputeGroupMeta
    protected Map<String, CloudComputeGroupMeta> computeGroupIdToComputeGroup = new ConcurrentHashMap<>();

    private final Map<ColocatePlacementKey, ColocatePlacementCache> colocatePlacementCache =
            new ConcurrentHashMap<>();

    private InstanceInfoPB.Status instanceStatus;

    // Written and consumed by the journal replay thread; additions never strand existing routes.
    private long replayBackendRemovalVersion;

    public long getReplayBackendRemovalVersion() {
        return replayBackendRemovalVersion;
    }

    public long getCloudColocateHrwBeId(GroupId groupId, String clusterId, List<Long> availableBeIds, long idx) {
        return getCloudColocateHrwBeIdInternal(groupId, clusterId, availableBeIds, idx, -1);
    }

    @VisibleForTesting
    public long getCloudColocateHrwBeIdForTest(GroupId groupId, String clusterId, List<Long> availableBeIds,
            long idx, int bucketNumForTest) {
        return getCloudColocateHrwBeIdInternal(groupId, clusterId, availableBeIds, idx, bucketNumForTest);
    }

    private long getCloudColocateHrwBeIdInternal(GroupId groupId, String clusterId, List<Long> availableBeIds,
            long idx, int bucketNumForTest) {
        long[] candidateBeIds = availableBeIds.stream().mapToLong(Long::longValue).toArray();
        ColocatePlacementKey key = new ColocatePlacementKey(groupId, clusterId);
        long fingerprint = fingerprintBackendIds(candidateBeIds);
        ColocatePlacementCache cache = colocatePlacementCache.get(key);
        if (cache != null && cache.same(fingerprint)) {
            checkCloudColocateBucketIdx(groupId, clusterId, idx, cache.bucketNum);
            return cache.beIdByBucket[(int) idx];
        }

        // Resolve bucketNum BEFORE compute(): getColocateBucketsNum acquires the colocate-index
        // read lock, while removeTable() evicts this cache holding the colocate-index write lock.
        // Acquiring the colocate lock inside the ConcurrentHashMap compute() bin lock would invert
        // that order and risk an ABBA deadlock, so the locked fetch must stay outside compute().
        int bucketNum = bucketNumForTest > 0 ? bucketNumForTest : getColocateBucketsNum(groupId);
        cache = colocatePlacementCache.compute(key, (ignored, oldCache) -> {
            if (oldCache != null && oldCache.same(fingerprint, bucketNum)) {
                return oldCache;
            }
            return ColocatePlacementCache.build(fingerprint, candidateBeIds, groupId.grpId, bucketNum);
        });
        checkCloudColocateBucketIdx(groupId, clusterId, idx, cache.bucketNum);
        return cache.beIdByBucket[(int) idx];
    }

    private static long fingerprintBackendIds(long[] beIds) {
        long sum = 0;
        for (long beId : beIds) {
            sum += mix64(beId);
        }
        return mix64(sum) ^ mix64(beIds.length);
    }

    private static long mix64(long value) {
        value ^= value >>> 33;
        value *= 0xff51afd7ed558ccdL;
        value ^= value >>> 33;
        value *= 0xc4ceb9fe1a85ec53L;
        value ^= value >>> 33;
        return value;
    }

    private static int getColocateBucketsNum(GroupId groupId) {
        ColocateGroupSchema groupSchema = Env.getCurrentColocateIndex().getGroupSchema(groupId);
        Preconditions.checkState(groupSchema != null, "missing colocate group schema for group %s", groupId);
        return groupSchema.getBucketsNum();
    }

    public int getCloudColocateBucketsNum(GroupId groupId) {
        return getColocateBucketsNum(groupId);
    }

    public static void checkCloudColocateBucketIdx(GroupId groupId, String clusterId, long idx, int bucketNum) {
        if (idx < 0 || idx >= bucketNum) {
            throw new IllegalStateException(String.format(
                    "colocate bucket idx %s is outside bucket num %s for group %s, cluster %s",
                    idx, bucketNum, groupId, clusterId));
        }
    }

    @Override
    public void invalidateCloudColocatePlacement(GroupId groupId) {
        colocatePlacementCache.keySet().removeIf(key -> key.groupId.equals(groupId));
    }

    public void invalidateCloudColocatePlacement(String clusterId) {
        colocatePlacementCache.keySet().removeIf(key -> key.clusterId.equals(clusterId));
    }

    private static class ColocatePlacementKey {
        private final GroupId groupId;
        private final String clusterId;

        private ColocatePlacementKey(GroupId groupId, String clusterId) {
            this.groupId = groupId;
            this.clusterId = clusterId;
        }

        @Override
        public boolean equals(Object obj) {
            if (!(obj instanceof ColocatePlacementKey)) {
                return false;
            }
            ColocatePlacementKey other = (ColocatePlacementKey) obj;
            return groupId.equals(other.groupId) && clusterId.equals(other.clusterId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(groupId, clusterId);
        }
    }

    private static class ColocatePlacementCache {
        private final long fingerprint;
        private final int bucketNum;
        private final long[] beIdByBucket;

        private ColocatePlacementCache(long fingerprint, int bucketNum, long[] beIdByBucket) {
            this.fingerprint = fingerprint;
            this.bucketNum = bucketNum;
            this.beIdByBucket = beIdByBucket;
        }

        private static ColocatePlacementCache build(long fingerprint, long[] candidateBeIds, long grpId,
                int bucketNum) {
            long[] beIdByBucket = new long[bucketNum];
            for (int i = 0; i < bucketNum; i++) {
                beIdByBucket[i] = CloudColocatePlacement.pickBackendId(grpId, i, candidateBeIds);
            }
            return new ColocatePlacementCache(fingerprint, bucketNum, beIdByBucket);
        }

        private boolean same(long otherFingerprint) {
            return fingerprint == otherFingerprint;
        }

        private boolean same(long otherFingerprint, int otherBucketNum) {
            return fingerprint == otherFingerprint && bucketNum == otherBucketNum;
        }

    }

    public void addVirtualClusterInfoToMapsNoLock(String clusterId, String clusterName) {
        LOG.info("add virtual cluster info to maps, clusterId={}, clusterName={}", clusterId, clusterName);
        clusterNameToId.put(clusterName, clusterId);
        clusterIdToBackend.computeIfAbsent(clusterId, k -> new ArrayList<>());
    }

    public void renameVirtualClusterInfoFromMapsNoLock(String clusterId, String oldClusterName, String newClusterName) {
        LOG.info("remove virtual cluster info from maps, clusterId={}, name from {} to {}",
                clusterId, oldClusterName, newClusterName);
        clusterNameToId.put(newClusterName, clusterId);
        clusterNameToId.remove(oldClusterName, clusterId);
    }

    // Physical and virtual group checkers fetch and apply snapshots independently.
    // For example:
    // 1. A current physical snapshot installs name -> newId.
    // 2. A delayed virtual snapshot overwrites it with name -> oldId.
    // 3. A later virtual snapshot removes oldId and its name mapping.
    // The new physical group's metadata and BEs still exist, but its name mapping
    // is missing. Normal add/rename detection cannot repair it because neither
    // the group ID nor the BE names have changed.
    //
    // Reconcile name mappings for locally installed groups on every sync cycle.
    // Callers must exclude records whose metadata reconciliation was rejected.
    // This does not reject stale snapshots; it restores the current mapping once
    // a later cycle applies current metadata from the meta service.
    public void refreshComputeGroupNames(Collection<Cloud.ClusterPB> remoteComputeGroups) {
        wlock.lock();
        try {
            for (Cloud.ClusterPB group : remoteComputeGroups) {
                String id = group.getClusterId();
                // Empty physical groups and rejected virtual groups may not be installed locally.
                // Do not create a name pointing to missing metadata.
                if (!computeGroupIdToComputeGroup.containsKey(id)) {
                    continue;
                }
                String name = group.getClusterName();
                String previousId = clusterNameToId.put(name, id);
                if (!id.equals(previousId)) {
                    LOG.warn("repair compute group name mapping from meta service, name={}, oldId={}, currentId={}",
                            name, previousId, id);
                }
            }
        } finally {
            wlock.unlock();
        }
    }

    public CloudComputeGroupMeta getComputeGroupByName(String computeGroupName) {
        // rlock guards the compound name->id->group lookup: writers (add/remove/rename)
        // update both maps under wlock, and the read must observe a consistent snapshot
        // so callers like getPhysicalCluster don't transiently see a virtual group name
        // with a null group and fall back to treating it as a physical cluster.
        if (LOG.isDebugEnabled()) {
            LOG.debug("get id {} computeGroupIdToComputeGroup : {} ", computeGroupName, computeGroupIdToComputeGroup);
        }
        try {
            rlock.lock();
            String id = clusterNameToId.get(computeGroupName);
            return id == null ? null : computeGroupIdToComputeGroup.get(id);
        } finally {
            rlock.unlock();
        }
    }

    public boolean containsCloudCluster(String clusterName) {
        return !Strings.isNullOrEmpty(clusterName) && clusterNameToId.containsKey(clusterName);
    }

    // Resolve the cluster id for the current ConnectContext: physical-cluster lookup,
    // priv check, status check (reject MANUAL_SHUTDOWN), wait-for-autoStart, existence
    // check, finally name->id mapping. The result is identical for every tablet/replica
    // within a single request, so hot paths should resolve once and reuse the cached value.
    public String getCurrentClusterId() throws ComputeGroupException {
        ConnectContext context = ConnectContext.get();
        if (context == null) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("connect context is null in getCurrentClusterId");
            }
            throw new ComputeGroupException("connect context not set cluster ",
                    ComputeGroupException.FailedTypeEnum.CONNECT_CONTEXT_NOT_SET);
        }

        String cluster = getPhysicalCluster(context.getCloudCluster());
        if (LOG.isDebugEnabled()) {
            LOG.debug("get compute group by context {}", cluster);
        }

        UserIdentity currentUid = context.getCurrentUserIdentity();
        if (currentUid == null || Strings.isNullOrEmpty(currentUid.getQualifiedUser())) {
            LOG.info("connect context user is null.");
            throw new ComputeGroupException("connect context's user is null",
                    ComputeGroupException.FailedTypeEnum.CURRENT_USER_NO_AUTH_TO_USE_DEFAULT_COMPUTE_GROUP);
        }
        try {
            ((CloudEnv) Env.getCurrentEnv()).checkCloudClusterPriv(cluster);
        } catch (Exception e) {
            LOG.warn("check compute group {} for {} auth failed.", cluster, currentUid);
            throw new ComputeGroupException(
                    String.format("context compute group %s check auth failed, user is %s", cluster, currentUid),
                    ComputeGroupException.FailedTypeEnum.CURRENT_USER_NO_AUTH_TO_USE_DEFAULT_COMPUTE_GROUP);
        }

        String clusterStatus = getCloudStatusByName(cluster);
        if (!Strings.isNullOrEmpty(clusterStatus)
                && Cloud.ClusterStatus.valueOf(clusterStatus) == Cloud.ClusterStatus.MANUAL_SHUTDOWN) {
            LOG.warn("auto start compute group {} in manual shutdown status", cluster);
            throw new ComputeGroupException(
                    String.format("The current compute group %s has been manually shutdown", cluster),
                    ComputeGroupException.FailedTypeEnum.CURRENT_COMPUTE_GROUP_BEEN_MANUAL_SHUTDOWN);
        }

        return resolveClusterIdByName(cluster);
    }

    // Resolve a known cluster name to its id, handling auto-start (cluster may resume
    // under a different name) and validating the cluster is registered.
    public String resolveClusterIdByName(String cluster) throws ComputeGroupException {
        String wakeUPCluster = "";
        try {
            wakeUPCluster = waitForAutoStart(cluster);
        } catch (DdlException e) {
            LOG.warn("cant resume compute group {}, exception", cluster, e);
        }
        if (!Strings.isNullOrEmpty(wakeUPCluster) && !cluster.equals(wakeUPCluster)) {
            cluster = wakeUPCluster;
            LOG.warn("get backend input compute group {} useless, so auto start choose a new one compute group {}",
                    cluster, wakeUPCluster);
        }
        if (Strings.isNullOrEmpty(cluster)) {
            LOG.warn("failed to get available be, clusterName: {}", cluster);
            throw new ComputeGroupException("compute group name is empty",
                ComputeGroupException.FailedTypeEnum.CONNECT_CONTEXT_NOT_SET_COMPUTE_GROUP);
        }
        if (!containsCloudCluster(cluster)) {
            LOG.warn("compute group: {} is not existed", cluster);
            throw new ComputeGroupException(
                String.format("The current compute group %s is not registered in the system", cluster),
                ComputeGroupException.FailedTypeEnum.CURRENT_COMPUTE_GROUP_NOT_EXIST);
        }
        return getCloudClusterIdByName(cluster);
    }

    public CloudComputeGroupMeta getComputeGroupById(String computeGroupId) {
        try {
            rlock.lock();
            return computeGroupIdToComputeGroup.get(computeGroupId);
        } finally {
            rlock.unlock();
        }
    }

    public void addComputeGroup(String computeGroupId, CloudComputeGroupMeta computeGroup) {
        LOG.debug("add id {} computeGroupIdToComputeGroup : {} ", computeGroupId, computeGroupIdToComputeGroup);
        try {
            wlock.lock();
            computeGroupIdToComputeGroup.put(computeGroupId, computeGroup);
            addVirtualClusterInfoToMapsNoLock(computeGroupId, computeGroup.getName());
        } finally {
            wlock.unlock();
        }
    }

    public boolean isStandByComputeGroup(String clusterName) {
        List<CloudComputeGroupMeta> virtualGroups = getComputeGroups(true);
        for (CloudComputeGroupMeta vcg : virtualGroups) {
            if (vcg.getPolicy().getStandbyComputeGroup().equals(clusterName)) {
                return true;
            }
        }
        return false;
    }

    public List<CloudComputeGroupMeta> getComputeGroups(boolean virtual) {
        LOG.debug("get virtual {} computeGroupIdToComputeGroup : {} ", virtual, computeGroupIdToComputeGroup);
        try {
            rlock.lock();
            return computeGroupIdToComputeGroup.values().stream().filter(computeGroup -> {
                if (virtual) {
                    return computeGroup.isVirtual();
                }
                return true;
            }).collect(Collectors.toList());
        } finally {
            rlock.unlock();
        }
    }

    // get sub compute group Owned by which virtual compute group
    public String ownedByVirtualComputeGroup(String computeGroupName) {
        try {
            rlock.lock();
            for (CloudComputeGroupMeta vcg : getComputeGroups(true)) {
                if (computeGroupName.equals(vcg.getPolicy().getActiveComputeGroup())) {
                    return vcg.getName();
                }
                if (vcg.getPolicy().getStandbyComputeGroup().equals(computeGroupName)) {
                    return vcg.getName();
                }
                if (vcg.getSubComputeGroups().stream().anyMatch(subCgName -> subCgName.equals(computeGroupName))) {
                    return vcg.getName();
                }
            }
            return null;
        } finally {
            rlock.unlock();
        }
    }

    // Remove local metadata for a physical or virtual compute group. Physical backends
    // must be removed by the caller before removing the group.
    public void removeComputeGroup(String computeGroupId, String computeGroupName) {
        try {
            wlock.lock();
            LOG.info("remove compute group, id={}, name={}", computeGroupId, computeGroupName);
            computeGroupIdToComputeGroup.remove(computeGroupId);
            clusterIdToBackend.remove(computeGroupId);
            // Earlier checkers could publish aliases from rejected renames. Remove every name
            // still owned by this ID, without removing names already reused by another group.
            clusterNameToId.entrySet().removeIf(entry -> computeGroupId.equals(entry.getValue()));
            invalidateCloudColocatePlacement(computeGroupId);
        } finally {
            wlock.unlock();
        }
    }

    public void renameVirtualComputeGroup(String computeGroupId, String oldComputeGroupName,
                                          CloudComputeGroupMeta newComputeGroup) {
        try {
            wlock.lock();
            computeGroupIdToComputeGroup.put(computeGroupId, newComputeGroup);
            renameVirtualClusterInfoFromMapsNoLock(computeGroupId, oldComputeGroupName, newComputeGroup.getName());
        } finally {
            wlock.unlock();
        }
    }

    @Override
    public Pair<Map<Tag, List<Long>>, TStorageMedium> selectBackendIdsForReplicaCreation(
            ReplicaAllocation replicaAlloc, Map<Tag, Integer> nextIndexs,
            TStorageMedium storageMedium, boolean isStorageMediumSpecified,
            boolean isOnlyForCheck)
            throws DdlException {
        return Pair.of(Maps.newHashMap(), storageMedium);
    }

    /**
     * Gets cloud cluster from remote with either clusterId or clusterName
     *
     * @param clusterName cluster name
     * @param clusterId   cluster id
     * @return
     */
    public Cloud.GetClusterResponse getCloudCluster(String clusterName, String clusterId, String userName) {
        Cloud.GetClusterRequest.Builder builder = Cloud.GetClusterRequest.newBuilder();
        builder.setCloudUniqueId(Config.cloud_unique_id)
            .setRequestIp(FrontendOptions.getLocalHostAddressCached())
            .setClusterName(clusterName).setClusterId(clusterId).setMysqlUserName(userName);
        final Cloud.GetClusterRequest pRequest = builder.build();
        Cloud.GetClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().getCluster(pRequest);
            return response;
        } catch (RpcException e) {
            LOG.warn("rpcToMetaGetClusterInfo exception: {}", e.getMessage());
            throw new RuntimeException(e);
        }
    }

    public void updateCloudBackends(List<Backend> toAdd, List<Backend> toDel) {
        wlock.lock();
        try {
            updateCloudBackendsUnLock(toAdd, toDel);
        } finally {
            wlock.unlock();
        }
    }

    public void updateCloudBackendsUnLock(List<Backend> toAdd, List<Backend> toDel) {
        // Deduplicate and validate
        if (toAdd.isEmpty() && toDel.isEmpty()) {
            LOG.info("nothing to do");
            return;
        }
        Set<String> existedBes = idToBackendRef.values().stream()
                .map(i -> i.getHost() + ":" + i.getHeartbeatPort())
                .collect(Collectors.toSet());
        if (LOG.isDebugEnabled()) {
            LOG.debug("deduplication existedBes={}, before deduplication toAdd={} toDel={}", existedBes, toAdd, toDel);
        }
        toAdd = toAdd.stream().filter(i -> !existedBes.contains(i.getHost() + ":" + i.getHeartbeatPort()))
            .collect(Collectors.toList());
        toDel = toDel.stream().filter(i -> existedBes.contains(i.getHost() + ":" + i.getHeartbeatPort()))
            .collect(Collectors.toList());
        if (LOG.isDebugEnabled()) {
            LOG.debug("after deduplication toAdd={} toDel={}", toAdd, toDel);
        }

        Map<String, List<Backend>> existedHostToBeList = idToBackendRef.values().stream().collect(Collectors.groupingBy(
                Backend::getHost));
        for (Backend be : toAdd) {
            Env.getCurrentEnv().getEditLog().logAddBackend(be);
            LOG.info("added cloud backend={} ", be);

            String host = be.getHost();
            if (existedHostToBeList.keySet().contains(host)) {
                if (be.isSmoothUpgradeDst()) {
                    LOG.info("a new BE process will start on the existed node for smooth upgrading");
                    int beNum = existedHostToBeList.get(host).size();
                    Backend colocatedBe = existedHostToBeList.get(host).get(0);
                    if (beNum != 1) {
                        LOG.warn("find multiple co-located BEs, num: {}, select the 1st {} as migration src", beNum,
                                colocatedBe.getId());
                    }
                    colocatedBe.setSmoothUpgradeSrc(true);
                    handleNewBeOnSameNode(colocatedBe, be);
                } else {
                    LOG.warn("a new BE process will start on the existed node, it should not happend unless testing");
                }
            }
        }
        for (Backend be : toDel) {
            // drop be, set it not alive
            be.setAlive(false);
            be.setLastMissingHeartbeatTime(System.currentTimeMillis());
            Env.getCurrentEnv().getEditLog().logDropBackend(be);
            TabletSlidingWindowAccessStats.getInstance().removeBackend(be.getId());
            LOG.info("dropped cloud backend={}, and lastMissingHeartbeatTime={}", be, be.getLastMissingHeartbeatTime());
        }

        // Update idToBackendRef
        Map<Long, Backend> copiedBackends = Maps.newHashMap(idToBackendRef);
        toAdd.forEach(i -> copiedBackends.put(i.getId(), i));
        toDel.forEach(i -> copiedBackends.remove(i.getId()));
        ImmutableMap<Long, Backend> newIdToBackend = ImmutableMap.copyOf(copiedBackends);
        idToBackendRef = newIdToBackend;
        // backends is changed, regenerated tablet number metrics
        // metric repo should be regenerated after setting `idToBackendRef`
        LOG.info("Add {} and delete {} backend metrics", toAdd.size(), toDel.size());
        MetricRepo.generateBackendsTabletMetrics();

        // Update idToReportVersionRef
        Map<Long, AtomicLong> copiedReportVersions = Maps.newHashMap(idToReportVersionRef);
        toAdd.forEach(i -> copiedReportVersions.put(i.getId(), new AtomicLong(0L)));
        toDel.forEach(i -> copiedReportVersions.remove(i.getId()));
        ImmutableMap<Long, AtomicLong> newIdToReportVersion = ImmutableMap.copyOf(copiedReportVersions);
        idToReportVersionRef = newIdToReportVersion;

        updateCloudClusterMapNoLock(toAdd, toDel);
    }

    private void handleNewBeOnSameNode(Backend oldBe, Backend newBe) {
        LOG.info("new BE {} starts on the same node as existing BE {}", newBe.getId(), oldBe.getId());
        ((CloudEnv) Env.getCurrentEnv()).getCloudTabletRebalancer()
                .addTabletMigrationTask(oldBe.getId(), newBe.getId());
    }

    public void updateCloudClusterMap(List<Backend> toAdd, List<Backend> toDel) {
        wlock.lock();
        try {
            updateCloudClusterMapNoLock(toAdd, toDel);
        } finally {
            wlock.unlock();
        }
    }

    public void updateCloudClusterMapNoLock(List<Backend> toAdd, List<Backend> toDel) {
        Set<String> clusterNameSet = new HashSet<>();
        for (Backend b : toAdd) {
            String clusterName = b.getCloudClusterName();
            String clusterId = b.getCloudClusterId();
            if (clusterName.isEmpty() || clusterId.isEmpty()) {
                LOG.warn("cloud cluster name or id empty: id={}, name={}", clusterId, clusterName);
                continue;
            }
            clusterNameSet.add(clusterName);
            if (clusterNameSet.size() != 1) {
                LOG.warn("toAdd be list have multi clusterName, please check, Set: {}", clusterNameSet);
            }

            clusterNameToId.put(clusterName, clusterId);
            // add to computeGroupIdToComputeGroup
            CloudComputeGroupMeta cg = new CloudComputeGroupMeta(
                    clusterId, clusterName, CloudComputeGroupMeta.ComputeTypeEnum.COMPUTE);
            addComputeGroup(clusterId, cg);

            List<Backend> be = clusterIdToBackend.get(clusterId);
            if (be == null) {
                be = new ArrayList<>();
                clusterIdToBackend.put(clusterId, be);
            }
            Set<String> existed = be.stream().map(i -> i.getHost() + ":" + i.getHeartbeatPort())
                    .collect(Collectors.toSet());
            // Deduplicate
            boolean alreadyExisted = existed.contains(b.getHost() + ":" + b.getHeartbeatPort());
            if (alreadyExisted) {
                LOG.info("BE already existed, clusterName={} clusterId={} backendNum={} backend={}",
                        clusterName, clusterId, be.size(), b);
                continue;
            }
            List<Backend> sortBackends = Lists.newArrayList(be);
            sortBackends.add(b);
            Collections.sort(sortBackends, Comparator.comparing(Backend::getId));
            clusterIdToBackend.put(clusterId, sortBackends);
            MetricRepo.registerCloudMetrics(clusterId, clusterName);
            LOG.info("update (add) cloud cluster map, clusterName={} clusterId={} backendNum={} current backend={}",
                    clusterName, clusterId, sortBackends.size(), sortBackends);
        }

        for (Backend b : toDel) {
            String clusterName = b.getCloudClusterName();
            String clusterId = b.getCloudClusterId();
            // We actually don't care about cluster name here
            if (clusterName.isEmpty() || clusterId.isEmpty()) {
                LOG.warn("cloud cluster name or id empty: id={}, name={}", clusterId, clusterName);
                continue;
            }
            List<Backend> be = clusterIdToBackend.get(clusterId);
            if (be == null) {
                LOG.warn("try to remove a non-existing cluster, clusterId={} clusterName={}",
                        clusterId, clusterName);
                continue;
            }
            Set<Long> d = toDel.stream().map(Backend::getId).collect(Collectors.toSet());
            be = be.stream().filter(i -> !d.contains(i.getId())).collect(Collectors.toList());
            // ATTN: clusterId may have zero nodes
            clusterIdToBackend.replace(clusterId, be);
            // ATTN: Empty clusters are treated as dropped clusters.
            if (be.isEmpty()) {
                LOG.info("del clusterId {} and clusterName {} due to be nodes eq 0", clusterId, clusterName);
                MetricRepo.unregisterCloudMetrics(clusterId, clusterName, toDel);

                // remove from computeGroupIdToComputeGroup
                removeComputeGroup(clusterId, clusterName);
            }
            LOG.info("update (del) cloud cluster map, clusterName={} clusterId={} backendNum={} current backend={}",
                    clusterName, clusterId, be.size(), b);
        }
    }

    public synchronized void updateFrontends(List<Frontend> toAdd, List<Frontend> toDel)
            throws DdlException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("updateCloudFrontends toAdd={} toDel={}", toAdd, toDel);
        }
        String masterIp = Env.getCurrentEnv().getMasterHost();
        for (Frontend fe : toDel) {
            if (masterIp.equals(fe.getHost())) {
                continue;
            }
            try {
                Env.getCurrentEnv().dropFrontendFromBDBJE(fe.getRole(), fe.getHost(), fe.getEditLogPort());
                LOG.info("dropped cloud frontend={} ", fe);
            } catch (DdlException e) {
                LOG.warn("failed to drop cloud frontend={} ", fe);
            }
        }

        for (Frontend fe : toAdd) {
            if (masterIp.equals(fe.getHost())) {
                continue;
            }
            try {
                Env.getCurrentEnv().addFrontend(fe.getRole(),
                        fe.getHost(), fe.getEditLogPort(), fe.getNodeName(), fe.getCloudUniqueId());
                LOG.info("added cloud frontend={} ", fe);
            } catch (DdlException e) {
                LOG.warn("failed to add cloud frontend={} ", fe);
            }
        }
    }

    public static boolean updateFileCacheJobIds(CloudComputeGroupMeta cg, List<String> jobIds) {
        Cloud.ClusterPolicy policy = Cloud.ClusterPolicy.newBuilder()
                .setType(Cloud.ClusterPolicy.PolicyType.ActiveStandby)
                .addAllCacheWarmupJobids(jobIds).build();

        Cloud.ClusterPB clusterPB = Cloud.ClusterPB.newBuilder()
                .setClusterId(cg.getId())
                .setClusterPolicy(policy)
                .build();
        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(Cloud.AlterClusterRequest.Operation.ALTER_VCLUSTER_INFO)
                .setCluster(clusterPB)
                .build();

        Cloud.AlterClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("update file cache jobIds, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("update file cache jobIds, response: {}", response);
                return false;
            }
            return true;
        } catch (RpcException e) {
            LOG.warn("failed to update file cache jobIds {}", cg, e);
            return false;
        }
    }

    /*
    message ClusterPolicy {
        enum PolicyType {
            ActiveStandby = 0;
        }
        optional PolicyType type = 1;
        optional string active_cluster_name = 2;
        repeated string standby_cluster_names = 3;
        optional int64 failover_failure_threshold = 4;
        optional int64 unhealthy_node_threshold_percent = 5;
        repeated string cacheWarmupJobIds = 6;
    }
    */

    private void switchActiveStandby(CloudComputeGroupMeta cg, String active, String standby) {
        Cloud.ClusterPolicy policy = cg.getPolicy().toPb().toBuilder()
                .clearStandbyClusterNames()
                .addStandbyClusterNames(active)
                .setActiveClusterName(standby)
                .build();

        Cloud.ClusterPB clusterPB = Cloud.ClusterPB.newBuilder()
                .setClusterId(cg.getId())
                .setClusterPolicy(policy)
                .build();

        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setInstanceId(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(Cloud.AlterClusterRequest.Operation.ALTER_VCLUSTER_INFO)
                .setCluster(clusterPB)
                .build();

        Cloud.AlterClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("switch compute group, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("failed to switch compute group, response: {}", response);
                /*
                throw new DdlException("failed to alter backends errorCode: " + response.getStatus().getCode()
                    + " msg: " + response.getStatus().getMsg());
                */
            }
        } catch (RpcException e) {
            //throw new DdlException("failed to alter backends", e);
            LOG.warn("failed to switch compute group {}", e);
        }
    }

    private void alterBackendCluster(List<HostInfo> hostInfos, String computeGroupId, String cloudUniqueId,
                                     Cloud.AlterClusterRequest.Operation operation) throws DdlException {
        if (Strings.isNullOrEmpty(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())) {
            throw new DdlException("unable to alter backends due to empty cloud_instance_id");
        }
        // Issue rpc to meta to alter node, then fe master would add this node to its frontends
        ClusterPB clusterPB = ClusterPB.newBuilder()
                .setClusterId(computeGroupId)
                .setType(ClusterPB.Type.COMPUTE)
                .build();

        for (HostInfo hostInfo : hostInfos) {
            Cloud.NodeInfoPB nodeInfoPB = Cloud.NodeInfoPB.newBuilder()
                    .setCloudUniqueId(cloudUniqueId)
                    .setIp(hostInfo.getHost())
                    .setHost(hostInfo.getHost())
                    .setHeartbeatPort(hostInfo.getPort())
                    .setCtime(System.currentTimeMillis() / 1000)
                    .build();
            clusterPB = clusterPB.toBuilder().addNodes(nodeInfoPB).build();
        }

        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setInstanceId(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(operation)
                .setCluster(clusterPB)
                .build();

        Cloud.AlterClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("alter cluster, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("alter backends not ok, response: {}", response);
                throw new DdlException("failed to alter backends errorCode: " + response.getStatus().getCode()
                        + " msg: " + response.getStatus().getMsg());
            }
        } catch (RpcException e) {
            throw new DdlException("failed to alter backends", e);
        }
    }

    /**
     * @param hostInfos : backend's ip, hostName and port
     * @throws DdlException
     */
    @Override
    public void addBackends(List<HostInfo> hostInfos, Map<String, String> tagMap) throws UserException {
        // issue rpc to meta to add this node, then fe master would add this node to its backends
        if (Strings.isNullOrEmpty(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())) {
            throw new DdlException("unable to add backends due to empty cloud_instance_id");
        }
        if (hostInfos.isEmpty()) {
            return;
        }
        String clusterName = tagMap.getOrDefault(Tag.COMPUTE_GROUP_NAME, Tag.VALUE_DEFAULT_COMPUTE_GROUP_NAME);
        if (clusterName.isEmpty()) {
            throw new UserException("ComputeGroup'name can not be empty");
        }

        String computeGroupId = tryCreateComputeGroup(clusterName,
                RandomIdentifierGenerator.generateRandomIdentifier(8));
        String instanceId = ((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId();
        String cloudUniqueId = "1:" + instanceId + ":" + RandomIdentifierGenerator.generateRandomIdentifier(8);

        String publicEndpoint = tagMap.getOrDefault(Tag.PUBLIC_ENDPOINT, "");
        String privateEndpoint = tagMap.getOrDefault(Tag.PRIVATE_ENDPOINT, "");

        Cloud.ClusterPB clusterPB = Cloud.ClusterPB.newBuilder()
                .setClusterId(computeGroupId)
                .setType(Cloud.ClusterPB.Type.COMPUTE)
                .build();

        for (HostInfo hostInfo : hostInfos) {
            Cloud.NodeInfoPB nodeInfoPB = Cloud.NodeInfoPB.newBuilder()
                    .setCloudUniqueId(cloudUniqueId)
                    .setIp(hostInfo.getHost())
                    .setHost(hostInfo.getHost())
                    .setHeartbeatPort(hostInfo.getPort())
                    .setCtime(System.currentTimeMillis() / 1000)
                    .setPublicEndpoint(publicEndpoint)
                    .setPrivateEndpoint(privateEndpoint)
                    .build();
            clusterPB = clusterPB.toBuilder().addNodes(nodeInfoPB).build();
            LOG.info("adding backend node: host={}, port={}, publicEndpoint={}, privateEndpoint={}",
                    hostInfo.getHost(), hostInfo.getPort(), publicEndpoint, privateEndpoint);
        }

        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setInstanceId(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(Cloud.AlterClusterRequest.Operation.ADD_NODE)
                .setCluster(clusterPB)
                .build();

        Cloud.AlterClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("add backends, request: {}, response: {}", LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("add backends not ok, response: {}", response);
                throw new DdlException("failed to add backends errorCode: " + response.getStatus().getCode()
                        + " msg: " + response.getStatus().getMsg());
            }
        } catch (RpcException e) {
            throw new DdlException("failed to add backends", e);
        }
    }

    // final entry of dropping backend
    // We can not do it in batch, because be may belong to different clusters.
    // Maybe we can opt it in the future.
    @Override
    public void dropBackend(String host, int heartbeatPort) throws DdlException {
        Backend droppedBackend = getBackendWithHeartbeatPort(host, heartbeatPort);
        if (droppedBackend == null) {
            throw new DdlException("backend does not exists[" + NetUtils
                    .getHostPortInAccessibleFormat(host, heartbeatPort) + "]");
        }
        String computeGroupId = droppedBackend.getTagMap().get(Tag.CLOUD_CLUSTER_ID);
        if (computeGroupId == null || computeGroupId.isEmpty()) {
            throw new DdlException("Failed to get cluster ID for backend: " + droppedBackend.getId());
        }

        List<HostInfo> hostInfos = new ArrayList<>();
        hostInfos.add(new HostInfo(host, heartbeatPort));

        String cloudUniqueId = droppedBackend.getCloudUniqueId();
        alterBackendCluster(hostInfos, computeGroupId, cloudUniqueId,
                Cloud.AlterClusterRequest.Operation.DROP_NODE);
    }

    @Override
    public void decommissionBackend(Backend backend) throws UserException {
        String computeGroupId = backend.getTagMap().get(Tag.CLOUD_CLUSTER_ID);
        if (computeGroupId == null || computeGroupId.isEmpty()) {
            throw new UserException("Failed to get cluster ID for backend: " + backend.getId());
        }

        List<HostInfo> hostInfos = new ArrayList<>();
        hostInfos.add(new HostInfo(backend.getHost(), backend.getHeartbeatPort()));
        try {
            String cloudUniqueId = backend.getCloudUniqueId();
            alterBackendCluster(hostInfos, computeGroupId, cloudUniqueId,
                                Cloud.AlterClusterRequest.Operation.DECOMMISSION_NODE);
        } catch (DdlException e) {
            String errorMessage = e.getMessage();
            LOG.warn("Failed to decommission backend: {}", errorMessage);
            throw new UserException(errorMessage);
        }
    }

    @Override
    public void modifyBackends(ModifyBackendOp op) throws UserException {
        throw new UserException("Modifying backends is not supported in cloud mode");
    }

    @Override
    public void modifyBackendHostName(String srcHost, int srcPort, String destHost) throws UserException {
        throw new UserException("Modifying backend hostname is not supported in cloud mode");
    }

    @Override
    public void replayAddBackend(Backend newBackend) {
        super.replayAddBackend(newBackend);
        List<Backend> toAdd = new ArrayList<>();
        toAdd.add(newBackend);
        updateCloudClusterMap(toAdd, new ArrayList<>());
    }

    @Override
    public void replayDropBackend(Backend backend) {
        super.replayDropBackend(backend);
        List<Backend> toDel = new ArrayList<>();
        toDel.add(backend);
        updateCloudClusterMap(new ArrayList<>(), toDel);
        replayBackendRemovalVersion++;
    }

    @Override
    public void replayModifyBackend(Backend backend) {
        Backend memBe = getBackend(backend.getId());
        if (memBe == null) {
            return;
        }
        // for rename cluster
        String originalClusterName = memBe.getCloudClusterName();
        String originalClusterId = memBe.getCloudClusterId();
        String newClusterName = backend.getTagMap().getOrDefault(Tag.CLOUD_CLUSTER_NAME, "");
        if (!originalClusterName.equals(newClusterName)) {
            // rename
            updateClusterNameToId(newClusterName, originalClusterName, originalClusterId);
            LOG.info("cloud mode replay rename cluster, "
                    + "originalClusterName: {}, originalClusterId: {}, newClusterName: {}",
                    originalClusterName, originalClusterId, newClusterName);
        }
        super.replayModifyBackend(backend);
    }

    public boolean availableBackendsExists() {
        if (FeConstants.runningUnitTest) {
            return true;
        }
        rlock.lock();
        try {
            if (null == clusterNameToId || clusterNameToId.isEmpty()) {
                return false;
            }

            return clusterIdToBackend != null && !clusterIdToBackend.isEmpty()
                && clusterIdToBackend.values().stream().anyMatch(list -> list != null && !list.isEmpty());
        } finally {
            rlock.unlock();
        }
    }

    public boolean containClusterName(String clusterName) {
        return clusterNameToId.containsKey(clusterName);
    }

    @Override
    public int getMinPipelineExecutorSize(String clusterName) {
        if (Strings.isNullOrEmpty(clusterName)) {
            return 1;
        }
        List<Backend> currentBackends = getBackendsByClusterName(clusterName);
        if (currentBackends == null || currentBackends.isEmpty()) {
            return 1;
        }
        return currentBackends.stream()
                .mapToInt(Backend::getPipelineExecutorSize)
                .filter(size -> size > 0)
                .min()
                .orElse(1);
    }

    @Override
    public int getTabletNumByBackendId(long beId) {
        return ((CloudEnv) Env.getCurrentEnv())
                .getCloudTabletRebalancer()
                .getTabletNumByBackendId(beId);
    }

    @Override
    public ImmutableMap<Long, Backend> getBackendsByCurrentCluster() throws AnalysisException {
        ConnectContext ctx = ConnectContext.get();
        if (ctx == null) {
            throw new AnalysisException("connect context is null");
        }

        Map<Long, Backend> idToBackend = Maps.newHashMap();
        try {
            String cluster = ctx.getCloudCluster();
            if (Strings.isNullOrEmpty(cluster)) {
                throw new AnalysisException("cluster name is empty");
            }
            waitForAutoStart(cluster);

            List<Backend> backends =  getBackendsByClusterName(cluster);
            for (Backend be : backends) {
                idToBackend.put(be.getId(), be);
            }
        } catch (ComputeGroupException | DdlException e) {
            throw new AnalysisException(e.getMessage());
        }

        return ImmutableMap.copyOf(idToBackend);
    }

    public List<Backend> getBackendsByClusterName(final String clusterName) {
        String physicalClusterName = getPhysicalCluster(clusterName);
        String clusterId = clusterNameToId.getOrDefault(physicalClusterName, "");
        LOG.debug("getBackendsByClusterName clusterName={} "
                + "physicalClusterName={} clusterId={} clusterNameToId={} clusterIdToBackend={}",
                clusterName, physicalClusterName, clusterId, clusterNameToId, clusterIdToBackend);
        if (clusterId.isEmpty()) {
            return new ArrayList<>();
        }
        // copy a new List
        return new ArrayList<>(clusterIdToBackend.getOrDefault(clusterId, new ArrayList<>()));
    }

    public List<Backend> getBackendsByClusterId(final String clusterId) {
        String clusterName = getClusterNameByClusterId(clusterId);
        String physicalClusterName = getPhysicalCluster(clusterName);
        String physicalClusterId = getCloudClusterIdByName(physicalClusterName);
        LOG.debug("getBackendsByClusterId clusterName={} "
                + "physicalClusterName={} clusterId={} clusterNameToId={} clusterIdToBackend={}",
                clusterName, physicalClusterName, clusterId, clusterNameToId, clusterIdToBackend);

        // copy a new List
        return new ArrayList<>(clusterIdToBackend.getOrDefault(physicalClusterId, new ArrayList<>()));
    }

    public String getPhysicalCluster(String clusterName) {
        CloudComputeGroupMeta cg = getComputeGroupByName(clusterName);
        if (cg == null) {
            return clusterName;
        }

        if (!cg.isVirtual()) {
            return clusterName;
        }

        CloudComputeGroupMeta.Policy policy = cg.getPolicy();
        // todo check policy
        String acgName = policy.getActiveComputeGroup();
        if (acgName != null) {
            CloudComputeGroupMeta acg = getComputeGroupByName(acgName);
            if (acg != null) {
                if (isComputeGroupAvailable(acgName, policy.getUnhealthyNodeThresholdPercent())) {
                    acg.setUnavailableSince(-1);
                    return acgName;
                } else {
                    if (acg.getUnavailableSince() <= 0) {
                        acg.setUnavailableSince(System.currentTimeMillis()
                                - computeGroupFailureCount(acgName) * Config.heartbeat_interval_second * 1000);
                    }
                }
            }
        }

        String scgName = policy.getStandbyComputeGroup();
        if (scgName != null) {
            CloudComputeGroupMeta scg = getComputeGroupByName(scgName);
            if (scg != null) {
                if (isComputeGroupAvailable(scgName, policy.getUnhealthyNodeThresholdPercent())) {
                    scg.setUnavailableSince(-1);
                    CloudComputeGroupMeta acg = getComputeGroupByName(acgName);
                    if (acg == null || System.currentTimeMillis() - acg.getUnavailableSince()
                            > policy.getFailoverFailureThreshold() * Config.heartbeat_interval_second * 1000) {
                        switchActiveStandby(cg, acgName, scgName);
                        String acgId = acg == null ? clusterNameToId.get(acgName) : acg.getId();
                        MetricRepo.increaseVirtualComputeGroupSwitch(cg.getId(), cg.getName(), acgId,
                                acgName, scg.getId(), scgName);
                        policy.setActiveComputeGroup(scgName);
                        policy.setStandbyComputeGroup(acgName);
                        cg.setNeedRebuildFileCache(true);
                    }
                    return scgName;
                } else {
                    if (scg.getUnavailableSince() <= 0) {
                        scg.setUnavailableSince(System.currentTimeMillis()
                                - computeGroupFailureCount(scgName) * Config.heartbeat_interval_second * 1000);
                    }
                }
            }
        }

        if (acgName != null) {
            return acgName;
        } else {
            return clusterName;
        }
    }

    public boolean isComputeGroupAvailable(String cg, long unhealthyNodeThresholdPercent) {
        List<Backend> bes = getBackendsByClusterName(cg);
        if (bes == null || bes.isEmpty()) {
            return false;
        }

        long deadBeNum = 0;
        for (Backend be : bes) {
            if (!be.isAlive()) {
                deadBeNum++;
            }
        }
        if (deadBeNum * 100 / bes.size() >= unhealthyNodeThresholdPercent) {
            return false;
        }

        return true;
    }

    public int computeGroupFailureCount(String cg) {
        List<Backend> bes = getBackendsByClusterName(cg);
        if (bes == null || bes.isEmpty()) {
            return 0;
        }

        int failureCount = 0;
        for (Backend be : bes) {
            if (!be.isAlive()) {
                if (failureCount == 0) {
                    failureCount = be.getHeartbeatFailureCounter();
                } else {
                    failureCount = Math.min(be.getHeartbeatFailureCounter(), failureCount);
                }
            }
        }

        return failureCount;
    }

    public String getClusterNameByBeAddr(String beEndpoint) {
        rlock.lock();
        try {
            for (Map.Entry<String, List<Backend>> idBe : clusterIdToBackend.entrySet()) {
                if (idBe.getValue().stream().anyMatch(be -> be.getAddress().equals(beEndpoint))) {
                    return getClusterNameByClusterIdNoLock(idBe.getKey());
                }
            }
            return null;
        } finally {
            rlock.unlock();
        }
    }

    public List<String> getCloudClusterIds() {
        return new ArrayList<>(clusterIdToBackend.keySet());
    }

    public String getCloudStatusByName(final String clusterName) {
        String clusterId = clusterNameToId.getOrDefault(clusterName, "");
        if (Strings.isNullOrEmpty(clusterId)) {
            // for rename cluster or dropped cluster
            LOG.warn("cant find clusterId by clusteName {}", clusterName);
            return "";
        }
        // It is safe to return a null/empty status string, the caller handles it properly
        return getCloudStatusByIdNoLock(clusterId);
    }

    public String getCloudStatusById(final String clusterId) {
        rlock.lock();
        try {
            return getCloudStatusByIdNoLock(clusterId);
        } finally {
            rlock.unlock();
        }
    }

    public Set<String> getClusterStatus(List<Backend> backends) {
        // ATTN: found bug, In the same cluster, the cluster status in the tags of BE nodes is inconsistent.
        // Using a set to collect the cluster statuses from the BE nodes.
        return backends.stream().map(Backend::getCloudClusterStatus).collect(Collectors.toSet());
    }

    public String getCloudStatusByIdNoLock(final String clusterId) {
        List<Backend> bes = clusterIdToBackend.getOrDefault(clusterId, new ArrayList<>());
        Optional<String> hasNormal = bes.stream().map(Backend::getCloudClusterStatus)
                .filter(status -> status.equals(String.valueOf(Cloud.ClusterStatus.NORMAL))).findAny();
        return hasNormal.orElseGet(() -> bes.stream().map(Backend::getCloudClusterStatus).findFirst()
            .orElse(String.valueOf(Cloud.ClusterStatus.NORMAL)));
    }

    public void updateClusterNameToId(final String newName,
                                      final String originalName, final String clusterId) {
        wlock.lock();
        try {
            clusterNameToId.remove(originalName, clusterId);
            clusterNameToId.put(newName, clusterId);
        } finally {
            wlock.unlock();
        }
    }

    public String getCloudClusterIdByName(String clusterName) {
        LOG.debug("clusterNameToId {}", clusterNameToId);
        return clusterNameToId.get(clusterName);
    }

    public String getClusterNameByClusterId(final String clusterId) {
        rlock.lock();
        try {
            return getClusterNameByClusterIdNoLock(clusterId);
        } finally {
            rlock.unlock();
        }
    }

    public String getClusterNameByClusterIdNoLock(final String clusterId) {
        String clusterName = "";
        for (Map.Entry<String, String> entry : clusterNameToId.entrySet()) {
            if (entry.getValue().equals(clusterId)) {
                clusterName = entry.getKey();
                break;
            }
        }
        return clusterName;
    }

    public List<String> getCloudClusterNames() {
        rlock.lock();
        try {
            return new ArrayList<>(clusterNameToId.keySet()).stream().filter(c -> !Strings.isNullOrEmpty(c))
                .sorted(Comparator.naturalOrder()).collect(Collectors.toList());
        } finally {
            rlock.unlock();
        }
    }

    // use cluster $clusterName
    // return clusterName for userName
    public String addCloudCluster(final String clusterName, final String userName) throws UserException {
        if ((Strings.isNullOrEmpty(clusterName) && Strings.isNullOrEmpty(userName))
                || (!Strings.isNullOrEmpty(clusterName) && !Strings.isNullOrEmpty(userName))) {
            // clusterName or userName just only need one.
            LOG.warn("addCloudCluster args err clusterName {}, userName {}", clusterName, userName);
            return "";
        }

        String clusterId;
        wlock.lock();
        try {
            // First time this method is called, build cloud cluster map
            if (clusterNameToId.isEmpty() || clusterIdToBackend.isEmpty()) {
                List<Backend> toAdd = Maps.newHashMap(idToBackendRef)
                        .values().stream()
                        .filter(i -> i.getTagMap().containsKey(Tag.CLOUD_CLUSTER_ID))
                        .filter(i -> i.getTagMap().containsKey(Tag.CLOUD_CLUSTER_NAME))
                        .collect(Collectors.toList());
                // The larger bakendId the later it was added, the order matters
                toAdd.sort((x, y) -> Long.compare(x.getId(), y.getId()));
                updateCloudClusterMapNoLock(toAdd, new ArrayList<>());
            }

            if (Strings.isNullOrEmpty(userName)) {
                // use clusterName
                LOG.info("try to add a cloud cluster, clusterName={}", clusterName);
                clusterId = clusterNameToId.get(clusterName);
                clusterId = clusterId == null ? "" : clusterId;
                if (clusterIdToBackend.containsKey(clusterId)) { // Cluster already added
                    LOG.info("cloud cluster already added, clusterName={}, clusterId={}", clusterName, clusterId);
                    return "";
                }
            }
        } finally {
            wlock.unlock();
        }

        LOG.info("begin to get cloud cluster from remote, clusterName={}, userName={}", clusterName, userName);

        // Get cloud cluster info from resource manager
        Cloud.GetClusterResponse response = getCloudCluster(clusterName, "", userName);
        if (!response.hasStatus() || !response.getStatus().hasCode()
                || response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("get cluster info from meta failed, clusterName={}, incomplete response: {}",
                        clusterName, LogUtils.maskCloudUniqueIdInLog(response));
            }
            throw new UserException("no cluster clusterName: " + clusterName + " or userName: " + userName + " found");
        }

        // Note: get_cluster interface cluster(option -> repeated), so it has at least one cluster.
        if (response.getClusterCount() == 0) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("meta service error , return cluster zero, plz check it, "
                        + "cloud_unique_id={}, clusterId={}, response={}",
                        LogUtils.maskCloudUniqueId(Config.cloud_unique_id), Config.cloud_sql_server_cluster_id,
                        LogUtils.maskCloudUniqueIdInLog(response));
            }
            throw new UserException("get cluster return zero cluster info");
        }

        ClusterPB cpb = response.getCluster(0);
        clusterId = cpb.getClusterId();
        String clusterNameMeta = cpb.getClusterName();
        Cloud.ClusterStatus clusterStatus = cpb.hasClusterStatus()
                ? cpb.getClusterStatus() : Cloud.ClusterStatus.NORMAL;
        String clusterPublicEndpoint = cpb.getPublicEndpoint();
        String clusterPrivateEndpoint = cpb.getPrivateEndpoint();
        // Prepare backends
        List<Backend> backends = new ArrayList<>();
        for (Cloud.NodeInfoPB node : cpb.getNodesList()) {
            Map<String, String> newTagMap = Tag.DEFAULT_BACKEND_TAG.toMap();

            newTagMap.put(Tag.CLOUD_CLUSTER_NAME, clusterNameMeta);
            newTagMap.put(Tag.CLOUD_CLUSTER_ID, clusterId);
            newTagMap.put(Tag.CLOUD_CLUSTER_STATUS, String.valueOf(clusterStatus));
            // Prioritize node-level endpoint configuration, use cluster-level endpoint if
            // node endpoint is empty
            String nodePublicEndpoint = node.hasPublicEndpoint() && !node.getPublicEndpoint().isEmpty()
                    ? node.getPublicEndpoint()
                    : clusterPublicEndpoint;
            String nodePrivateEndpoint = node.hasPrivateEndpoint() && !node.getPrivateEndpoint().isEmpty()
                    ? node.getPrivateEndpoint()
                    : clusterPrivateEndpoint;

            newTagMap.put(Tag.PUBLIC_ENDPOINT, nodePublicEndpoint);
            newTagMap.put(Tag.PRIVATE_ENDPOINT, nodePrivateEndpoint);
            newTagMap.put(Tag.CLOUD_UNIQUE_ID, node.getCloudUniqueId());
            Backend b = new Backend(Env.getCurrentEnv().getNextId(), node.getIp(), node.getHeartbeatPort());
            b.setTagMap(newTagMap);
            backends.add(b);
            LOG.info(
                    "new backend to add, clusterName={} clusterId={} backend={}, publicEndpoint={}, privateEndpoint={}",
                    clusterNameMeta, clusterId, b.toString(), nodePublicEndpoint, nodePrivateEndpoint);
        }

        updateCloudBackends(backends, new ArrayList<>());
        return clusterNameMeta;
    }

    // Return the ref of concurrentMap clusterIdToBackend
    public Map<String, List<Backend>> getCloudClusterIdToBackend(boolean needVirtual) {
        Map<String, List<Backend>> map = new ConcurrentHashMap<>();
        rlock.lock();
        try {
            for (Map.Entry<String, List<Backend>> idBe : clusterIdToBackend.entrySet()) {
                String clusterId = idBe.getKey();
                if (!computeGroupIdToComputeGroup.containsKey(clusterId)) {
                    LOG.warn("cant find clusterId {} in computeGroupIdToComputeGroup {}",
                            clusterId, computeGroupIdToComputeGroup);
                    continue;
                }
                CloudComputeGroupMeta computeGroup = computeGroupIdToComputeGroup.get(clusterId);
                if (!needVirtual && computeGroup.isVirtual()) {
                    continue;
                }
                map.put(clusterId, idBe.getValue());
            }
            return map;
        } finally {
            rlock.unlock();
        }
    }

    /**
     * Returns the backend only when it belongs to the backend pool currently selected for
     * {@code clusterName}. The name may identify a physical or virtual compute group; virtual
     * routing is resolved internally. Backend health and load availability are not checked here.
     *
     * @return the matching backend, or null if the cluster or backend is absent or the backend is
     *         outside the current pool
     */
    public Backend getBackendInCurrentCluster(String clusterName, long backendId) {
        rlock.lock();
        try {
            String physicalClusterName = getPhysicalCluster(clusterName);
            String clusterId = clusterNameToId.get(physicalClusterName);
            if (Strings.isNullOrEmpty(clusterId)) {
                return null;
            }
            List<Backend> backends = clusterIdToBackend.get(clusterId);
            if (backends == null) {
                return null;
            }

            int low = 0;
            int high = backends.size() - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                Backend backend = backends.get(mid);
                int result = Long.compare(backend.getId(), backendId);
                if (result < 0) {
                    low = mid + 1;
                } else if (result > 0) {
                    high = mid - 1;
                } else {
                    return backend;
                }
            }
            return null;
        } finally {
            rlock.unlock();
        }
    }

    public ImmutableMap<Long, Backend> getCloudIdToBackend(String clusterName) {
        rlock.lock();
        try {
            return getCloudIdToBackendNoLock(clusterName);
        } finally {
            rlock.unlock();
        }
    }

    public ImmutableMap<Long, Backend> getCloudIdToBackendNoLock(String clusterName) {
        String physicalClusterName = getPhysicalCluster(clusterName);
        String clusterId = clusterNameToId.get(physicalClusterName);
        if (Strings.isNullOrEmpty(clusterId)) {
            LOG.warn("cant find clusterId, this cluster may be has been dropped, clusterName={}", physicalClusterName);
            return ImmutableMap.of();
        }
        List<Backend> backends = clusterIdToBackend.get(clusterId);
        Map<Long, Backend> idToBackend = Maps.newHashMap();
        for (Backend be : backends) {
            idToBackend.put(be.getId(), be);
        }
        return ImmutableMap.copyOf(idToBackend);
    }

    // Return the ref of concurrentMap clusterNameToId
    public Map<String, String> getCloudClusterNameToId(boolean needVirtual) {
        Map<String, String> map = new ConcurrentHashMap<>();
        rlock.lock();
        try {
            for (Map.Entry<String, String> nameAndId : clusterNameToId.entrySet()) {
                String clusterId = nameAndId.getValue();
                CloudComputeGroupMeta computeGroup = computeGroupIdToComputeGroup.get(clusterId);
                if (computeGroup == null) {
                    LOG.warn("cant find clusterId {} in computeGroupIdToComputeGroup {}",
                            clusterId, computeGroupIdToComputeGroup);
                    continue;
                }
                if (!needVirtual && computeGroup.isVirtual()) {
                    continue;
                }
                map.put(nameAndId.getKey(), clusterId);
            }
            return map;
        } finally {
            rlock.unlock();
        }
    }

    // FrontendCluster = SqlServerCluster
    private void alterFrontendCluster(FrontendNodeType role, String host, int editLogPort,
            String cloudUnqiueID, Cloud.AlterClusterRequest.Operation op) throws DdlException {
        if (Strings.isNullOrEmpty(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())) {
            throw new DdlException("unable to alter frontend due to empty cloud_instance_id");
        }

        Cloud.NodeInfoPB.NodeType nodeType;
        if (role == FrontendNodeType.MASTER) {
            nodeType = Cloud.NodeInfoPB.NodeType.FE_MASTER;
        } else if (role == FrontendNodeType.FOLLOWER) {
            nodeType = Cloud.NodeInfoPB.NodeType.FE_FOLLOWER;
        } else if (role == FrontendNodeType.OBSERVER) {
            nodeType = Cloud.NodeInfoPB.NodeType.FE_OBSERVER;
        } else {
            throw new DdlException("unable to alter frontend due to invalid role");
        }

        ClusterPB clusterPB = buildFrontendCluster(nodeType, host, editLogPort, cloudUnqiueID);
        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setInstanceId(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(op)
                .setCluster(clusterPB)
                .build();

        Cloud.AlterClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("alter cluster, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("alter frontend not ok, response: {}", response);
                throw new DdlException("failed to alter frontend errorCode: " + response.getStatus().getCode()
                        + " msg: " + response.getStatus().getMsg());
            }
        } catch (RpcException e) {
            throw new DdlException("failed to alter frontend", e);
        }
    }

    private ClusterPB buildFrontendCluster(Cloud.NodeInfoPB.NodeType type, String host, int editLogPort,
            String cloudUniqueId) {
        Cloud.NodeInfoPB node = Cloud.NodeInfoPB.newBuilder()
                .setCloudUniqueId(cloudUniqueId)
                .setIp(host)
                .setHost(host)
                .setEditLogPort(editLogPort)
                .setNodeType(type)
                .setCtime(System.currentTimeMillis() / 1000)
                .build();
        return ClusterPB.newBuilder()
                .setClusterId(Config.cloud_sql_server_cluster_id)
                .setClusterName(Config.cloud_sql_server_cluster_name)
                .setType(ClusterPB.Type.SQL)
                .addNodes(node)
                .build();
    }

    public Cloud.MetaServiceResponseStatus bootstrapInstance(String instanceId, String host, int editLogPort)
            throws RpcException {
        Cloud.BootstrapInstanceRequest request = Cloud.BootstrapInstanceRequest.newBuilder()
                .setInstanceId(instanceId)
                .setInitialFeCluster(buildFrontendCluster(Cloud.NodeInfoPB.NodeType.FE_MASTER, host, editLogPort,
                        Config.cloud_unique_id))
                .build();
        return MetaServiceProxy.getInstance().bootstrapInstance(request).getStatus();
    }

    public void addFrontend(FrontendNodeType role, String host, int editLogPort) throws DdlException {
        Cloud.AlterClusterRequest.Operation op;
        op = role == FrontendNodeType.MASTER ? Cloud.AlterClusterRequest.Operation.ADD_CLUSTER
                            : Cloud.AlterClusterRequest.Operation.ADD_NODE;
        alterFrontendCluster(role, host, editLogPort, Config.cloud_unique_id, op);
    }

    public void dropFrontend(Frontend frontend) throws DdlException {
        alterFrontendCluster(frontend.getRole(), frontend.getHost(), frontend.getEditLogPort(),
                frontend.getCloudUniqueId(), Cloud.AlterClusterRequest.Operation.DROP_NODE);
    }

    private String tryCreateComputeGroup(String clusterName, String computeGroupId) throws UserException {
        if (Strings.isNullOrEmpty(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())) {
            throw new DdlException("unable to create compute group due to empty cloud_instance_id");
        }

        ClusterPB clusterPB = ClusterPB.newBuilder()
                .setClusterId(computeGroupId)
                .setClusterName(clusterName)
                .setType(ClusterPB.Type.COMPUTE)
                .build();

        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setCloudUniqueId(Config.cloud_unique_id)
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(Cloud.AlterClusterRequest.Operation.ADD_CLUSTER)
                .setCluster(clusterPB)
                .build();

        Cloud.AlterClusterResponse response;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("alter cluster, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK
                    && response.getStatus().getCode() != Cloud.MetaServiceCode.ALREADY_EXISTED) {
                LOG.warn("create cluster not ok, response: {}", response);
                throw new UserException("failed to create cluster errorCode: " + response.getStatus().getCode()
                        + " msg: " + response.getStatus().getMsg());
            }

            if (response.getStatus().getCode() == Cloud.MetaServiceCode.OK) {
                return computeGroupId;
            } else if (response.getStatus().getCode() == Cloud.MetaServiceCode.ALREADY_EXISTED) {
                Cloud.GetClusterResponse clusterResponse = getCloudCluster(clusterName, "", "");
                if (clusterResponse.getStatus().getCode() == Cloud.MetaServiceCode.OK) {
                    if (clusterResponse.getClusterCount() > 0) {
                        ClusterPB cluster = clusterResponse.getCluster(0);
                        return cluster.getClusterId();
                    } else {
                        throw new UserException("Cluster information not found in the response");
                    }
                } else {
                    throw new UserException("Failed to get cluster. Error code: "
                            + clusterResponse.getStatus().getCode() + ", message: "
                            + clusterResponse.getStatus().getMsg());
                }
            } else {
                throw new UserException("Failed to create or get cluster. Error code: "
                        + response.getStatus().getCode() + ", message: " + response.getStatus().getMsg());
            }
        } catch (RpcException e) {
            throw new UserException("failed to create cluster", e);
        }

    }

    public List<Pair<String, Integer>> getCurrentObFrontends() {
        List<Frontend> frontends = Env.getCurrentEnv().getFrontends(FrontendNodeType.OBSERVER);
        List<Pair<String, Integer>> frontendsPair = new ArrayList<>();
        for (Frontend frontend : frontends) {
            frontendsPair.add(Pair.of(frontend.getHost(), frontend.getEditLogPort()));
        }
        return frontendsPair;
    }

    public Cloud.GetInstanceResponse getCloudInstance() {
        Cloud.GetInstanceRequest.Builder builder = Cloud.GetInstanceRequest.newBuilder();
        builder.setCloudUniqueId(Config.cloud_unique_id).setRequestIp(FrontendOptions.getLocalHostAddressCached());
        final Cloud.GetInstanceRequest pRequest = builder.build();
        Cloud.GetInstanceResponse response;
        try {
            response = MetaServiceProxy.getInstance().getInstance(pRequest);
            return response;
        } catch (RpcException e) {
            LOG.warn("rpcToGetInstance exception: {}", e.getMessage());
        }
        return null;
    }

    public InstanceInfoPB.Status getInstanceStatus() {
        return this.instanceStatus;
    }

    public void setInstanceStatus(InstanceInfoPB.Status instanceStatus) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("fe set instance status {}", instanceStatus);
        }
        if (this.instanceStatus != instanceStatus) {
            LOG.info("fe change instance status from {} to {}", this.instanceStatus, instanceStatus);
        }
        this.instanceStatus = instanceStatus;
    }

    public void waitForAutoStartCurrentCluster() throws DdlException {
        ConnectContext context = ConnectContext.get();
        if (context != null) {
            String cloudCluster = "";
            try {
                cloudCluster = context.getCloudCluster();
            } catch (ComputeGroupException e) {
                LOG.warn("failed to get cloud cluster", e);
                return;
            }
            if (!Strings.isNullOrEmpty(cloudCluster)) {
                waitForAutoStart(cloudCluster);
            }
        }
    }

    public String getClusterNameAutoStart(final String clusterName) {
        if (!Strings.isNullOrEmpty(clusterName)) {
            return clusterName;
        }

        ConnectContext context = ConnectContext.get();
        if (context == null) {
            LOG.warn("auto start cant get context so new it");
            context = new ConnectContext();
        }
        ConnectContext.CloudClusterResult cloudClusterTypeAndName = context.getCloudClusterByPolicy();
        if (cloudClusterTypeAndName == null) {
            LOG.warn("get cluster from ctx err");
            return null;
        }
        if (cloudClusterTypeAndName.comment
                == ConnectContext.CloudClusterResult.Comment.DEFAULT_CLUSTER_SET_BUT_NOT_EXIST) {
            LOG.warn("get default cluster from ctx err");
            return null;
        }

        Preconditions.checkState(!Strings.isNullOrEmpty(cloudClusterTypeAndName.clusterName),
                "get cluster name empty");
        LOG.info("get cluster to resume {}", cloudClusterTypeAndName);
        return cloudClusterTypeAndName.clusterName;
    }

    public String waitForAutoStart(String clusterName) throws DdlException {
        if (Config.isNotCloudMode() || !Config.enable_auto_start_for_cloud_cluster) {
            return null;
        }
        String resolvedClusterName = getClusterNameAutoStart(clusterName);
        if (Strings.isNullOrEmpty(resolvedClusterName)) {
            LOG.warn("auto start in cloud mode, but clusterName empty {}", resolvedClusterName);
            return null;
        }
        String clusterStatusStr = getCloudStatusByName(resolvedClusterName);
        Cloud.ClusterStatus clusterStatus = parseClusterStatusOrNull(clusterStatusStr, resolvedClusterName);
        if (clusterStatus == null) {
            LOG.warn("auto start in cloud mode, but clusterStatus empty {}", clusterStatusStr);
            // for cluster rename or cluster dropped
            return null;
        }

        if (clusterStatus == Cloud.ClusterStatus.MANUAL_SHUTDOWN) {
            LOG.warn("auto start cluster {} in manual shutdown status", resolvedClusterName);
            throw new DdlException("cluster " + resolvedClusterName + " is in manual shutdown");
        }

        // notify ms -> wait for clusterStatus to normal
        LOG.debug("auto start wait cluster {} status {}", resolvedClusterName, clusterStatus);
        if (clusterStatus != Cloud.ClusterStatus.NORMAL) {
            // ATTN: prevent `Automatic Analyzer` daemon threads from pulling up clusters
            // FeConstants.INTERNAL_DB_NAME ? see StatisticsUtil.buildConnectContext
            ConnectContext ctx = ConnectContext.get();
            if (shouldIgnoreAutoStart(ctx)) {
                LOG.warn("auto start daemon thread db {}, not resume cluster {}-{}",
                        ctx.getDatabase(), resolvedClusterName, clusterStatus);
                return null;
            }
            notifyMetaServiceToResumeCluster(resolvedClusterName);
        }
        // wait 5 mins
        int retryTimes = Config.auto_start_wait_to_resume_times < 0 ? 300 : Config.auto_start_wait_to_resume_times;
        String finalClusterName = resolvedClusterName;
        String initialClusterStatus = clusterStatusStr;
        withTemporaryNereidsTimeout(() -> {
            waitForClusterToResume(finalClusterName, retryTimes, initialClusterStatus);
        });
        return resolvedClusterName;
    }

    private Cloud.ClusterStatus parseClusterStatusOrNull(String clusterStatusStr, String clusterName) {
        if (Strings.isNullOrEmpty(clusterStatusStr)) {
            // for cluster rename or cluster dropped
            LOG.warn("cant find clusterStatus in fe, clusterName {}", clusterName);
            return null;
        }
        try {
            return Cloud.ClusterStatus.valueOf(clusterStatusStr);
        } catch (Throwable t) {
            LOG.warn("invalid clusterStatus {} for clusterName {}", clusterStatusStr, clusterName, t);
            return null;
        }
    }

    private boolean shouldIgnoreAutoStart(ConnectContext ctx) {
        if (ctx == null) {
            return false;
        }
        String dbName = ctx.getDatabase();
        if (Strings.isNullOrEmpty(dbName) || Config.auto_start_ignore_resume_db_names == null) {
            return false;
        }
        for (String ignore : Config.auto_start_ignore_resume_db_names) {
            if (dbName.equals(ignore)) {
                return true;
            }
        }
        return false;
    }

    private void notifyMetaServiceToResumeCluster(String clusterName) throws DdlException {
        Cloud.AlterClusterRequest.Builder builder = Cloud.AlterClusterRequest.newBuilder();
        builder.setCloudUniqueId(Config.cloud_unique_id);
        builder.setRequestIp(FrontendOptions.getLocalHostAddressCached());
        builder.setOp(Cloud.AlterClusterRequest.Operation.SET_CLUSTER_STATUS);

        ClusterPB.Builder clusterBuilder = ClusterPB.newBuilder();
        clusterBuilder.setClusterId(getCloudClusterIdByName(clusterName));
        clusterBuilder.setClusterStatus(Cloud.ClusterStatus.TO_RESUME);
        builder.setCluster(clusterBuilder);

        try {
            Cloud.AlterClusterRequest request = builder.build();
            Cloud.AlterClusterResponse response = MetaServiceProxy.getInstance().alterCluster(request);
            if (LOG.isInfoEnabled()) {
                LOG.info("alter cluster, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("notify to resume cluster not ok, cluster {}, response: {}", clusterName, response);
            }
            LOG.info("notify to resume cluster {}, response: {} ", clusterName, response);
        } catch (RpcException e) {
            LOG.warn("failed to notify to resume cluster {}", clusterName, e);
            throw new DdlException("notify to resume cluster not ok");
        }
    }

    /**
     * Wait for cluster to resume to NORMAL status with alive backends.
     * @param clusterName the name of the cluster
     * @param retryTimes maximum number of retry attempts
     * @param initialClusterStatus the initial cluster status
     * @throws DdlException if the cluster fails to resume within the retry limit
     */
    private void waitForClusterToResume(String clusterName, int retryTimes, String initialClusterStatus)
            throws DdlException {
        int retryTime = 0;
        StopWatch stopWatch = new StopWatch();
        stopWatch.start();
        boolean hasAutoStart = false;
        boolean existAliveBe = true;
        String clusterStatusStr = initialClusterStatus;
        Cloud.ClusterStatus clusterStatus = parseClusterStatusOrNull(clusterStatusStr, clusterName);
        Cloud.ClusterStatus lastLoggedStatus = clusterStatus;
        boolean lastLoggedExistAliveBe = existAliveBe;

        while ((clusterStatus != Cloud.ClusterStatus.NORMAL || !existAliveBe || pauseForResumeDebugPoint())
            && retryTime < retryTimes) {
            hasAutoStart = true;
            ++retryTime;
            // sleep random millis [0.5, 1] s
            int sleepMs = ThreadLocalRandom.current().nextInt(500, 1001);
            try {
                if (retryTime > retryTimes / 2) {
                    // sleep random millis [1, 1.5] s
                    sleepMs = ThreadLocalRandom.current().nextInt(1000, 1501);
                }
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                LOG.info("change cluster sleep wait InterruptedException: ", e);
            }
            clusterStatusStr = getCloudStatusByName(clusterName);
            clusterStatus = parseClusterStatusOrNull(clusterStatusStr, clusterName);
            // Check that the bes node in the cluster have at least one alive
            existAliveBe = getBackendsByClusterName(clusterName).stream().anyMatch(Backend::isAlive);

            // Reduce log spam: log when status changes / alive-be changes / every 10 retries
            boolean statusChanged = lastLoggedStatus != clusterStatus;
            boolean aliveChanged = lastLoggedExistAliveBe != existAliveBe;
            boolean periodicLog = (retryTime % 10 == 0);
            if (statusChanged || aliveChanged || periodicLog) {
                LOG.info("resume cluster {} retry {}/{}, sleepMs {}, status {}(raw={}), existAliveBe {}",
                        clusterName, retryTime, retryTimes, sleepMs,
                        clusterStatus, clusterStatusStr, existAliveBe);
                lastLoggedStatus = clusterStatus;
                lastLoggedExistAliveBe = existAliveBe;
            } else if (LOG.isDebugEnabled()) {
                LOG.debug("resume cluster {} retry {}/{}, sleepMs {}, status {}(raw={}), existAliveBe {}",
                        clusterName, retryTime, retryTimes, sleepMs,
                        clusterStatus, clusterStatusStr, existAliveBe);
            }
        }
        if (retryTime >= retryTimes) {
            // auto start timeout
            stopWatch.stop();
            LOG.warn("auto start cluster {} timeout, wait {} ms", clusterName, stopWatch.getTime());
            throw new DdlException("auto start cluster timeout");
        }

        stopWatch.stop();
        if (hasAutoStart) {
            LOG.info("auto start cluster {}, start cost {} ms", clusterName, stopWatch.getTime());
        }
    }

    private boolean pauseForResumeDebugPoint() {
        DebugPointUtil.DebugPoint pause =
                DebugPointUtil.getDebugPoint("CloudSystemInfoService.waitForClusterToResume.pause");
        ConnectContext ctx = ConnectContext.get();
        return pause != null && ctx != null && ctx.getConnectionId() == pause.param("connection_id", -1);
    }

    /**
     * Temporarily set nereids timeout and restore it after execution.
     * @param runnable the code to execute with the temporary timeout
     * @throws DdlException if the runnable throws DdlException
     */
    private void withTemporaryNereidsTimeout(RunnableWithException runnable) throws DdlException {
        ConnectContext ctx = ConnectContext.get();
        if (ctx == null) {
            runnable.run();
            return;
        }

        SessionVariable sessionVariable = ctx.getSessionVariable();
        if (!sessionVariable.enableNereidsTimeout) {
            runnable.run();
            return;
        }

        StmtExecutor executor = ctx.getExecutor();
        if (executor == null) {
            runnable.run();
            return;
        }

        SummaryProfile profile = ctx.getExecutor().getSummaryProfile();
        if (profile == null) {
            runnable.run();
            return;
        }
        profile.setWarmup(true);
        runnable.run();
    }

    @FunctionalInterface
    private interface RunnableWithException {
        void run() throws DdlException;
    }


    public String getInstanceId(String cloudUniqueId) throws IOException {
        Cloud.GetInstanceRequest.Builder builder = Cloud.GetInstanceRequest.newBuilder();
        builder.setCloudUniqueId(cloudUniqueId).setRequestIp(FrontendOptions.getLocalHostAddressCached());

        Cloud.GetInstanceResponse response;
        try {
            Cloud.GetInstanceRequest request = builder.build();
            response = MetaServiceProxy.getInstance().getInstance(request);
            response = hideAkSkForStorageVault(response.toBuilder());
            boolean failed = response.getStatus().getCode() != Cloud.MetaServiceCode.OK;
            boolean logInfo = LOG.isInfoEnabled();
            boolean logWarn = failed && LOG.isWarnEnabled();
            if (logInfo || logWarn) {
                String maskedResponse = LogUtils.maskCloudUniqueIdInLog(response);
                if (logInfo) {
                    LOG.info("get instance info, request: {}, response: {}",
                            LogUtils.maskCloudUniqueIdInLog(request), maskedResponse);
                }
                if (logWarn) {
                    LOG.warn("Failed to get instance info, response: {}", maskedResponse);
                }
            }
            if (failed) {
                throw new IOException("Failed to get instance info");
            }
            return response.getInstance().getInstanceId();
        } catch (RpcException e) {
            LOG.warn("Failed to get instance info {}", LogUtils.maskCloudUniqueId(cloudUniqueId), e);
            throw new IOException("Failed to get instance info");
        }
    }

    private String hideKey(String key) {
        if (key == null || key.isEmpty()) {
            return "";
        }

        int keyLen = key.length();
        int reservedCount = (keyLen > 6) ? 6 : (keyLen > 2 ? keyLen - 2 : 0);
        int xCount = keyLen - reservedCount;

        int leftXCount = xCount / 2;
        StringBuilder result = new StringBuilder();

        for (int i = 0; i < leftXCount; i++) {
            result.append('x');
        }

        int startIndex = leftXCount;
        int endIndex = startIndex + reservedCount;
        result.append(key.substring(startIndex, endIndex));

        int rightXCount = xCount - leftXCount;
        for (int i = 0; i < rightXCount; i++) {
            result.append('x');
        }
        return result.toString();
    }

    public Cloud.GetInstanceResponse hideAkSkForStorageVault(Cloud.GetInstanceResponse.Builder resp) {
        if (resp == null) {
            return null;
        }

        if (resp.getInstance().getObjInfoCount() == 0) {
            return resp.build();
        }

        for (int i = 0; i < resp.getInstance().getObjInfoCount(); i++) {
            ObjectStoreInfoPB objInfo = resp.getInstance().getObjInfo(i);
            if (objInfo == null) {
                continue;
            }
            if (objInfo.hasAk()) {
                String ak = objInfo.getAk();
                String hiddenAk = hideKey(ak);
                resp.getInstanceBuilder().getObjInfoBuilder(i).setAk(hiddenAk);
            }
            if (objInfo.hasSk()) {
                String sk = objInfo.getSk();
                String hiddenSk = hideKey(sk);
                resp.getInstanceBuilder().getObjInfoBuilder(i).setSk(hiddenSk);
            }
        }
        return resp.build();
    }

    public void renameComputeGroup(String originalName, String newGroupName) throws UserException {
        String cloudInstanceId = ((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId();
        if (Strings.isNullOrEmpty(cloudInstanceId)) {
            throw new DdlException("unable to rename compute group due to empty cloud_instance_id");
        }
        String originalComputeGroupId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterIdByName(originalName);
        if (Strings.isNullOrEmpty(originalComputeGroupId)) {
            LOG.info("rename original compute group {} not found, unable to rename", originalName);
            throw new DdlException("compute group '" + originalName + "' not found, unable to rename");
        }
        // check newGroupName has existed
        if (((CloudSystemInfoService) Env.getCurrentSystemInfo()).getCloudClusterNames().contains(newGroupName)) {
            LOG.info("rename new compute group {} has existed in instance, unable to rename", newGroupName);
            throw new DdlException("compute group '" + newGroupName + "' has existed in warehouse, unable to rename");
        }

        ClusterPB clusterPB = ClusterPB.newBuilder()
                .setClusterId(originalComputeGroupId)
                .setClusterName(newGroupName)
                .setType(ClusterPB.Type.COMPUTE)
                .build();

        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setInstanceId(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(Cloud.AlterClusterRequest.Operation.RENAME_CLUSTER)
                .setReplaceIfExistingEmptyTargetCluster(true)
                .setCluster(clusterPB)
                .build();


        Cloud.AlterClusterResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("alter rename compute group not ok, response: {}", response);
                throw new UserException("failed to rename compute group errorCode: " + response.getStatus().getCode()
                    + " msg: " + response.getStatus().getMsg() + " may be you can try later");
            }
        } catch (RpcException e) {
            LOG.warn("alter rename compute group rpc exception");
            throw new UserException("failed to alter rename compute group", e);
        } finally {
            if (LOG.isInfoEnabled()) {
                LOG.info("alter rename compute group, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
        }
    }

    public void alterComputeGroupProperties(String computeGroupName, Map<String, String> properties)
            throws UserException {
        String cloudInstanceId = ((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId();
        if (Strings.isNullOrEmpty(cloudInstanceId)) {
            throw new DdlException("unable to alter compute group properties due to empty cloud_instance_id");
        }
        String computeGroupId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                .getCloudClusterIdByName(computeGroupName);
        if (Strings.isNullOrEmpty(computeGroupId)) {
            LOG.info("alter compute group properties {} not found, unable to alter", computeGroupName);
            throw new DdlException("compute group '" + computeGroupName + "' not found, unable to alter properties");
        }

        ClusterPB clusterPB = ClusterPB.newBuilder()
                .setClusterId(computeGroupId)
                .setClusterName(computeGroupName)
                .setType(ClusterPB.Type.COMPUTE)
                .putAllProperties(properties)
                .build();

        Cloud.AlterClusterRequest request = Cloud.AlterClusterRequest.newBuilder()
                .setInstanceId(((CloudEnv) Env.getCurrentEnv()).getCloudInstanceId())
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setOp(Cloud.AlterClusterRequest.Operation.ALTER_PROPERTIES)
                .setCluster(clusterPB)
                .build();


        Cloud.AlterClusterResponse response = null;
        try {
            response = MetaServiceProxy.getInstance().alterCluster(request);
            if (response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                LOG.warn("alter compute group properties not ok, response: {}", response);
                throw new UserException("failed to alter compute group properties errorCode: "
                    + response.getStatus().getCode()
                    + " msg: " + response.getStatus().getMsg() + " may be you can try later");
            }
        } catch (RpcException e) {
            LOG.warn("alter compute group properties rpc exception");
            throw new UserException("failed to alter compute group properties", e);
        } finally {
            if (LOG.isInfoEnabled()) {
                LOG.info("alter compute group properties, request: {}, response: {}",
                        LogUtils.maskCloudUniqueIdInLog(request), response);
            }
        }
    }
}
