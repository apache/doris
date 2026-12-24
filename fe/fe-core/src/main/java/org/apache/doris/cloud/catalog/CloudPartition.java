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

package org.apache.doris.cloud.catalog;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Table;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.proto.Cloud.MetaServiceCode;
import org.apache.doris.cloud.rpc.VersionHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendOptions;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * Internal representation of partition-related metadata.
 */
public class CloudPartition extends Partition {
    private static final Logger LOG = LogManager.getLogger(CloudPartition.class);

    // not Serialized
    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "tableId")
    private long tableId;

    // This value is set when get the version from meta-service, 0 means version is not cached yet
    private volatile long lastVersionCachedTimeMs = 0;

    // Only an MS read started after invalidation may make this cache valid again.
    private final AtomicLong versionCacheEpoch = new AtomicLong();
    private final AtomicLong refreshedVersionCacheEpoch = new AtomicLong();

    private ReentrantLock lock = new ReentrantLock(true);

    public CloudPartition(long id, String name, MaterializedIndex baseIndex,
                          DistributionInfo distributionInfo, long dbId, long tableId) {
        super(id, name, baseIndex, distributionInfo);
        super.setVisibleVersion(-1); // cloud partition version is not resident in FE memory, -1 mean unknown
        super.nextVersion = -1;
        this.dbId = dbId;
        this.tableId = tableId;
    }

    public CloudPartition() {
        super();
    }

    public long getDbId() {
        return this.dbId;
    }

    public void setDbId(long dbId) {
        this.dbId = dbId;
    }

    public long getTableId() {
        return this.tableId;
    }

    public void setTableId(long tableId) {
        this.tableId = tableId;
    }

    protected void setVisibleVersion(long visibleVersion) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("setVisibleVersion use CloudPartition {}", super.getName());
        }
        return;
    }

    public void setCachedVisibleVersion(long version, long versionUpdateTimeMs) {
        setCachedVisibleVersion(version, versionUpdateTimeMs, -1);
    }

    public void setCachedVisibleVersion(long version, long versionUpdateTimeMs, long tso) {
        // we only care the version should increase monotonically and ignore the readers
        LOG.debug("setCachedVisibleVersion use CloudPartition {}, version: {}, old version: {}",
                super.getId(), version, super.getVisibleVersion());
        lock.lock();
        try {
            if (version > super.getVisibleVersion()
                    || (version == super.getVisibleVersion() && super.getTso() <= 0 && tso > 0)) {
                super.setVisibleVersionAndTime(version, versionUpdateTimeMs, tso);
            }
        } finally {
            lock.unlock();
        }

        // versionUpdateTimeMs is the version mtime in MS, which is unlikely equal to lastVersionCachedTimeMs in FE
        lastVersionCachedTimeMs = System.currentTimeMillis();
    }

    public Pair<Long, Long> getCachedVisibleVersionAndTso() {
        lock.lock();
        try {
            return Pair.of(super.getVisibleVersion(), super.getTso());
        } finally {
            lock.unlock();
        }
    }

    @Override
    public long getCachedVisibleVersion() {
        return super.getVisibleVersion();
    }

    public void invalidateCachedVisibleVersion() {
        versionCacheEpoch.incrementAndGet();
    }

    @VisibleForTesting
    protected boolean isCachedVersionExpired() {
        if (lastVersionCachedTimeMs == 0 || versionCacheEpoch.get() != refreshedVersionCacheEpoch.get()) {
            return true;
        }
        ConnectContext ctx = ConnectContext.get();
        long cacheExpirationMs = ctx == null ? VariableMgr.getDefaultSessionVariable().cloudPartitionVersionCacheTtlMs
                : ctx.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        if (cacheExpirationMs <= 0) { // always expired
            return true;
        }
        return System.currentTimeMillis() - lastVersionCachedTimeMs > cacheExpirationMs;
    }

    @Override
    public long getVisibleVersion() {
        if (Env.isCheckpointThread() || Config.enable_check_compatibility_mode) {
            return super.getVisibleVersion();
        }

        if (!isCachedVersionExpired()) {
            return getCachedVisibleVersion();
        }

        return getVisibleVersionFromMs(shouldWaitForPendingTxns());
    }

    private static boolean shouldWaitForPendingTxns() {
        ConnectContext ctx = ConnectContext.get();
        return ctx == null ? VariableMgr.getDefaultSessionVariable().cloudGetVersionWaitForPendingTxn
                : ctx.getSessionVariable().cloudGetVersionWaitForPendingTxn;
    }

    public long getVisibleVersionFromMs(boolean waitForPendingTxns) {
        long cacheEpoch = versionCacheEpoch.get();
        if (LOG.isDebugEnabled()) {
            LOG.debug("getVisibleVersionFromMs use CloudPartition {}, waitForPendingTxns: {}",
                    super.getName(), waitForPendingTxns);
        }

        Cloud.GetVersionRequest request = Cloud.GetVersionRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(this.dbId)
                .setTableId(this.tableId)
                .setPartitionId(super.getId())
                .setBatchMode(false)
                .setWaitForPendingTxn(waitForPendingTxns)
                .build();

        try {
            waitForVersionDebugPoint();
            Cloud.GetVersionResponse resp = VersionHelper.getVersionFromMeta(request);
            long version = -1;
            long mTime = -1;
            if (resp.getStatus().getCode() == MetaServiceCode.OK) {
                version = resp.getVersion();
                // Cache visible version, see hasData() for details.
                mTime = resp.getVersionUpdateTimeMsList().size() == 1 ? resp.getVersionUpdateTimeMs(0) : 0;
                long tso = resp.getCommitTsosList().size() == 1 ? resp.getCommitTsos(0) : -1;
                if (LOG.isDebugEnabled()) {
                    LOG.debug("get version from meta service, version: {}, tso: {}, partition: {}",
                            version, tso, super.getId());
                }
                cacheVisibleVersion(version, mTime, tso, cacheEpoch, isVersionCacheable(resp, 0, 1));
                return version;
            } else {
                assert resp.getStatus().getCode() == MetaServiceCode.VERSION_NOT_FOUND;
                version = Partition.PARTITION_INIT_VERSION;
                mTime = System.currentTimeMillis();
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("get version from meta service, version: {}, partition: {}", version, super.getId());
            }
            cacheVisibleVersion(version, mTime, -1, cacheEpoch, isVersionCacheable(resp, 0, 1));
            return version;
        } catch (RpcException e) {
            throw new RuntimeException("get version from meta service failed");
        }
    }

    private static void waitForVersionDebugPoint() {
        String pausePoint = "CloudPartition.getVisibleVersionFromMs.pause";
        ConnectContext ctx = ConnectContext.get();
        DebugPointUtil.DebugPoint pause = DebugPointUtil.getDebugPoint(pausePoint);
        while (pause != null && ctx != null && ctx.getConnectionId() == pause.param("connection_id", -1)) {
            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
            pause = DebugPointUtil.getDebugPoint(pausePoint);
        }
    }

    private void cacheVisibleVersion(long version, long updateTimeMs, long tso, long cacheEpoch, boolean cacheable) {
        if (!cacheable) {
            // Invalidate before touching the timestamp, even when the cache was valid before this read.
            invalidateCachedVisibleVersion();
        }
        setCachedVisibleVersion(version, updateTimeMs, tso);
        if (cacheable) {
            // A response must not acknowledge an invalidation that happened after its request started.
            refreshedVersionCacheEpoch.accumulateAndGet(cacheEpoch, Math::max);
        }
    }

    private static boolean isVersionCacheable(Cloud.GetVersionResponse response, int index, int size) {
        if (response.getHasPendingTxnsCount() == 0) {
            // Older MS does not report pending state. Preserve its existing cache behavior.
            if (index == 0 && LOG.isDebugEnabled()) {
                LOG.debug("MS version response has no pending transaction state; using legacy cache behavior"
                        + " for {} partitions", size);
            }
            return true;
        }
        return response.getHasPendingTxnsCount() == size && !response.getHasPendingTxns(index);
    }

    // Select the non-empty partitions and return the ids.
    public static List<Long> selectNonEmptyPartitionIds(List<CloudPartition> partitions) {
        return selectNonEmptyPartitionIds(partitions, false);
    }

    // Select non-empty partitions while bypassing the version cache for cached-empty or unknown partitions.
    public static List<Long> selectNonEmptyPartitionIdsFromMs(List<CloudPartition> partitions) {
        return selectNonEmptyPartitionIds(partitions, true);
    }

    private static List<Long> selectNonEmptyPartitionIds(List<CloudPartition> partitions, boolean forceRefresh) {
        List<Long> nonEmptyPartitionIds = new ArrayList<>(partitions.size());
        List<CloudPartition> unknowns = new ArrayList<>(partitions.size());
        for (CloudPartition partition : partitions) {
            if (partition.hasDataCached()) {
                nonEmptyPartitionIds.add(partition.getId());
            } else {
                unknowns.add(partition);
            }
        }
        if (unknowns.isEmpty()) {
            return nonEmptyPartitionIds;
        }

        SummaryProfile profile = getSummaryProfile();
        if (profile != null) {
            profile.incGetPartitionVersionByHasDataCount();
        }

        try {
            List<Long> versions = forceRefresh
                    ? CloudPartition.getSnapshotVisibleVersionFromMs(unknowns, false)
                    : CloudPartition.getSnapshotVisibleVersion(unknowns);

            int size = versions.size();
            for (int i = 0; i < size; i++) {
                if (versions.get(i) > Partition.PARTITION_INIT_VERSION) {
                    nonEmptyPartitionIds.add(unknowns.get(i).getId());
                }
            }

            return nonEmptyPartitionIds;
        } catch (RpcException e) {
            throw new RuntimeException("get version from meta service failed");
        }
    }

    // Get visible version from the specified partitions;
    //
    // Return the visible version in order of the specified partition ids
    public static List<Long> getSnapshotVisibleVersionFromMs(List<CloudPartition> partitions) throws RpcException {
        return getSnapshotVisibleVersionFromMs(partitions, shouldWaitForPendingTxns());
    }

    public static List<Long> getSnapshotVisibleVersionFromMs(
            List<CloudPartition> partitions, boolean waitForPendingTxns) throws RpcException {
        return getSnapshotVisibleVersionFromMs(
                partitions, waitForPendingTxns, Config.metaServiceRpcRetryTimes());
    }

    public static List<Long> getSnapshotVisibleVersionFromMs(
            List<CloudPartition> partitions, boolean waitForPendingTxns, int maxAttempts) throws RpcException {
        return getSnapshotVisibleVersionAndTsoFromMs(partitions, waitForPendingTxns, maxAttempts)
                .stream()
                .map(pair -> pair.first)
                .collect(Collectors.toList());
    }

    public static List<Pair<Long, Long>> getSnapshotVisibleVersionAndTsoFromMs(
            List<CloudPartition> partitions) throws RpcException {
        return getSnapshotVisibleVersionAndTsoFromMs(
                partitions, shouldWaitForPendingTxns(), Config.metaServiceRpcRetryTimes());
    }

    public static List<Pair<Long, Long>> getSnapshotVisibleVersionAndTsoFromMs(
            List<CloudPartition> partitions, boolean waitForPendingTxns, int maxAttempts) throws RpcException {
        if (partitions.isEmpty()) {
            return new ArrayList<>();
        }

        List<Long> dbIds = new ArrayList<>();
        List<Long> tableIds = new ArrayList<>();
        List<Long> partitionIds = new ArrayList<>();
        List<Long> versionUpdateTimesMs = new ArrayList<>();
        List<Long> commitTsos = new ArrayList<>();
        List<Boolean> cacheableVersions = new ArrayList<>();
        List<Long> cacheEpochs = new ArrayList<>();
        for (CloudPartition partition : partitions) {
            dbIds.add(partition.getDbId());
            tableIds.add(partition.getTableId());
            partitionIds.add(partition.getId());
            cacheEpochs.add(partition.versionCacheEpoch.get());
        }

        List<Long> versions = getSnapshotVisibleVersion(
                dbIds, tableIds, partitionIds, versionUpdateTimesMs, commitTsos, cacheableVersions,
                waitForPendingTxns, maxAttempts);

        // Cache visible version, see hasData() for details.
        int size = versions.size();
        boolean hasCommitTsos = commitTsos.size() == size;
        List<Pair<Long, Long>> result = new ArrayList<>(size);
        List<OlapTable> tables = getTables(partitions);
        for (OlapTable table : tables) {
            table.versionWriteLock();
        }
        try {
            for (int i = 0; i < size; ++i) {
                Long version = versions.get(i);
                if (version > Partition.PARTITION_INIT_VERSION) {
                    // For compatibility, the existing partitions may not have mtime
                    long mTime = versions.size() == versionUpdateTimesMs.size() ? versionUpdateTimesMs.get(i) : 0;
                    long tso = hasCommitTsos ? commitTsos.get(i) : -1;
                    partitions.get(i).cacheVisibleVersion(version, mTime, tso,
                            cacheEpochs.get(i), cacheableVersions.get(i));
                    result.add(Pair.of(version, tso));
                } else { // No data has been written to this partition
                    partitions.get(i).cacheVisibleVersion(Partition.PARTITION_INIT_VERSION,
                            System.currentTimeMillis(), -1, cacheEpochs.get(i), cacheableVersions.get(i));
                    result.add(Pair.of(Partition.PARTITION_INIT_VERSION, -1L));
                }
            }
        } finally {
            for (int i = tables.size() - 1; i >= 0; i--) {
                tables.get(i).versionWriteUnlock();
            }
        }

        return result;
    }

    private static List<OlapTable> getTables(List<CloudPartition> partitions) {
        Map<Long, OlapTable> tableMap = new HashMap<>();
        for (CloudPartition partition : partitions) {
            if (tableMap.containsKey(partition.getTableId())) {
                continue;
            }
            Database db = Env.getCurrentInternalCatalog().getDbNullable(partition.getDbId());
            if (db == null) {
                continue;
            }
            Table table = db.getTableNullable(partition.getTableId());
            if (table == null) {
                continue;
            }
            tableMap.put(partition.getTableId(), (OlapTable) table);
        }
        List<OlapTable> tables = tableMap.values().stream().collect(Collectors.toCollection(ArrayList::new));
        Collections.sort(tables, Comparator.comparingLong(o -> o.getId()));
        return tables;
    }

    // Get visible version from the specified partitions;
    //
    // Return the visible version in order of the specified partition ids, -1 means version NOT FOUND.
    public static List<Long> getSnapshotVisibleVersion(List<CloudPartition> partitions) throws RpcException {
        return getSnapshotVisibleVersionAndTso(partitions, false)
                .stream()
                .map(pair -> pair.first)
                .collect(Collectors.toList());
    }

    // Get visible version and commit TSO from the specified partitions in order.
    // When requireCommitTsoForNonEmpty is true, a cached non-empty partition missing a valid commit TSO
    // is treated as expired so the paired (version, commit_tso) is refreshed from meta-service.
    public static List<Pair<Long, Long>> getSnapshotVisibleVersionAndTso(
            List<CloudPartition> partitions, boolean requireCommitTsoForNonEmpty) throws RpcException {
        if (partitions.isEmpty()) {
            return Collections.emptyList();
        }

        ConnectContext ctx = ConnectContext.get();
        long cloudPartitionVersionCacheTtlMs = ctx == null
                ? VariableMgr.getDefaultSessionVariable().cloudPartitionVersionCacheTtlMs
                : ctx.getSessionVariable().cloudPartitionVersionCacheTtlMs;
        if (cloudPartitionVersionCacheTtlMs <= 0) { // No cached versions will be used
            return getSnapshotVisibleVersionAndTsoFromMs(partitions);
        }

        // null entry means to be fetched from meta-service
        List<Pair<Long, Long>> allVersions = new ArrayList<>(partitions.size());
        List<CloudPartition> expiredPartitions = new ArrayList<>(partitions.size());
        List<OlapTable> tables = getTables(partitions);
        for (OlapTable table : tables) {
            table.versionReadLock();
        }
        try {
            for (CloudPartition partition : partitions) {
                Pair<Long, Long> verAndTso = partition.getCachedVisibleVersionAndTso();
                boolean missingCommitTso = requireCommitTsoForNonEmpty
                        && verAndTso.first > Partition.PARTITION_INIT_VERSION
                        && verAndTso.second <= 0;
                if (partition.isCachedVersionExpired() || verAndTso.first <= 0 || missingCommitTso) {
                    expiredPartitions.add(partition);
                    allVersions.add(null);
                } else {
                    allVersions.add(verAndTso);
                }
            }
        } finally {
            for (int i = tables.size() - 1; i >= 0; i--) {
                tables.get(i).versionReadUnlock();
            }
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("cloudPartitionVersionCacheTtlMs={}, numPartitions={}, numFilteredPartitions={}",
                    cloudPartitionVersionCacheTtlMs, partitions.size(), partitions.size() - expiredPartitions.size());
        }

        List<Pair<Long, Long>> msVersions = null;
        if (!expiredPartitions.isEmpty()) { // Not all partition versions are from cache
            msVersions = getSnapshotVisibleVersionAndTsoFromMs(expiredPartitions);
        }
        int verMsIdx = 0;
        for (int i = 0; i < allVersions.size(); ++i) { // ATTN: keep the assigning order!!!
            if (allVersions.get(i) == null && msVersions != null) {
                allVersions.set(i, msVersions.get(verMsIdx++));
            }
        }
        if (!expiredPartitions.isEmpty()) { // Not all partition versions are from cache
            assert verMsIdx == msVersions.size()
                    : "size not match, idx=" + verMsIdx + " verSize=" + msVersions.size();
        }
        return allVersions;
    }

    // Get visible versions for the specified partitions.
    //
    // Return the visible version in order of the specified partition ids
    private static List<Long> getSnapshotVisibleVersion(List<Long> dbIds, List<Long> tableIds, List<Long> partitionIds,
            List<Long> versionUpdateTimesMs, List<Long> commitTsos, List<Boolean> cacheableVersions,
            boolean waitForPendingTxns, int maxAttempts)
            throws RpcException {
        assert dbIds.size() == partitionIds.size() :
                "partition ids size: " + partitionIds.size() + " should equals to db ids size: " + dbIds.size();
        assert tableIds.size() == partitionIds.size() :
                "partition ids size: " + partitionIds.size() + " should equals to tablet ids size: " + tableIds.size();

        Cloud.GetVersionRequest req = Cloud.GetVersionRequest.newBuilder()
                .setRequestIp(FrontendOptions.getLocalHostAddressCached())
                .setDbId(-1)
                .setTableId(-1)
                .setPartitionId(-1)
                .setBatchMode(true)
                .addAllDbIds(dbIds)
                .addAllTableIds(tableIds)
                .addAllPartitionIds(partitionIds)
                .setWaitForPendingTxn(waitForPendingTxns)
                .build();

        if (LOG.isDebugEnabled()) {
            LOG.debug("getVisibleVersion use CloudPartition {}", partitionIds.toString());
        }
        waitForVersionDebugPoint();
        Cloud.GetVersionResponse resp = VersionHelper.getVersionFromMeta(req, maxAttempts);
        if (resp.getStatus().getCode() != MetaServiceCode.OK) {
            throw new RpcException("get visible version", "unexpected status " + resp.getStatus());
        }

        List<Long> versions = resp.getVersionsList();
        if (versions.size() != partitionIds.size()) {
            throw new RpcException("get visible version",
                    "wrong number of versions, required " + partitionIds.size() + ", but got " + versions.size());
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("get version from meta service, partitions: {}, versions: {}", partitionIds, versions);
        }

        if (versionUpdateTimesMs != null) {
            versionUpdateTimesMs.addAll(resp.getVersionUpdateTimeMsList());
        }
        if (commitTsos != null) {
            commitTsos.addAll(resp.getCommitTsosList());
        }

        int size = versions.size();
        List<Long> normalizedVersions = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            cacheableVersions.add(isVersionCacheable(resp, i, size));
            long version = versions.get(i);
            // -1 means version NOT FOUND.
            normalizedVersions.add(version == -1 ? Partition.PARTITION_INIT_VERSION : version);
        }
        return normalizedVersions;
    }

    @Override
    public long getCommittedVersion() {
        // Cloud partition version is managed by meta-service, not resident in FE memory.
        return -1;
    }

    @Override
    public long getNextVersion() {
        // use meta service visibleVersion
        if (LOG.isDebugEnabled()) {
            LOG.debug("getNextVersion use CloudPartition {}", super.getName());
        }
        return -1;
    }

    @Override
    public void setNextVersion(long nextVersion) {
        // use meta service visibleVersion
        if (LOG.isDebugEnabled()) {
            LOG.debug("setNextVersion use CloudPartition {} Version {}", super.getName(), nextVersion);
        }
        return;
    }

    @Override
    public void updateVersionForRestore(long visibleVersion) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("updateVersionForRestore use CloudPartition {} version for restore: visible: {}",
                    super.getName(), visibleVersion);
        }
        return;
    }

    @Override
    public void updateVisibleVersion(long visibleVersion) {
        // use meta service visibleVersion
        if (LOG.isDebugEnabled()) {
            LOG.debug("updateVisibleVersion use CloudPartition {} version for restore: visible: {}",
                    super.getName(), visibleVersion);
        }

        return;
    }

    // Determine whether data this partition has, according to the cached visible version.
    public boolean hasDataCached() {
        // In order to determine whether a partition is empty, a get_version RPC is issued to
        // the meta service. The pruning process will be very slow when there are lots of empty
        // partitions. This option disables the empty partition prune optimization to speed SQL
        // analysis/plan phase.
        if (isEmptyPartitionPruneDisabled()) {
            return true;
        }

        // Every partition starts from version 1, version 1 has no data.
        // So as long as version is greater than 1, it can be determined that there is data here.
        return super.getVisibleVersion() > Partition.PARTITION_INIT_VERSION;
    }

    /**
     * CloudPartition always has data
     */
    @Override
    public boolean hasData() {
        // To avoid sending an RPC request, see the cached visible version here first.
        if (hasDataCached()) {
            return true;
        }

        SummaryProfile profile = getSummaryProfile();
        if (profile != null) {
            profile.incGetPartitionVersionByHasDataCount();
        }

        return getVisibleVersion() > Partition.PARTITION_INIT_VERSION;
    }

    private static boolean isEmptyPartitionPruneDisabled() {
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null && (ctx.getSessionVariable().getDisableNereidsRules().get(RuleType.valueOf(
                "PRUNE_EMPTY_PARTITION").type()) || ctx.getSessionVariable().getDisableEmptyPartitionPrune())) {
            return true;
        }
        return false;
    }

    private static SummaryProfile getSummaryProfile() {
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null) {
            StmtExecutor executor = ctx.getExecutor();
            if (executor != null) {
                return executor.getSummaryProfile();
            }
        }
        return null;
    }

    public boolean equals(Object obj) {
        if (!super.equals(obj)) {
            return false;
        }

        if (!(obj instanceof CloudPartition)) {
            return false;
        }
        CloudPartition cloudPartition = (CloudPartition) obj;
        return (dbId == cloudPartition.dbId) && (tableId == cloudPartition.tableId);
    }

    public String toString() {
        StringBuilder buffer = new StringBuilder();
        buffer.append(super.toString());
        buffer.append("dbId: ").append(this.dbId).append("; ");
        buffer.append("tableId: ").append(this.tableId).append("; ");
        return buffer.toString();
    }
}
