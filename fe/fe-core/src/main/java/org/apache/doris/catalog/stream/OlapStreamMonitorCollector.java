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

package org.apache.doris.catalog.stream;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Table;
import org.apache.doris.changelog.ChangelogMonitor;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Batch-samples registered OLAP table streams for {@link org.apache.doris.changelog.ChangelogMonitor}.
 *
 * <p>Table read locks are always acquired in ascending {@code Table::getId} order with a bounded timeout
 * so background monitoring never deadlocks against multi-table write-lock paths such as {@code DROP DATABASE}.
 * In cloud mode, partition identities are copied under short read locks and authoritative states are fetched
 * in lock-free bounded batch RPCs, short-circuiting service outages/rate limits with round-robin rotation.
 */
public final class OlapStreamMonitorCollector {
    private static final Logger LOG = LogManager.getLogger(OlapStreamMonitorCollector.class);
    static final long LOCK_TIMEOUT_MS = 500L;

    private static final Set<Cloud.MetaServiceCode> SERVICE_OUTAGE_CODES = EnumSet.of(
            Cloud.MetaServiceCode.MAX_QPS_LIMIT,
            Cloud.MetaServiceCode.MS_TOO_BUSY,
            Cloud.MetaServiceCode.KV_TXN_CREATE_ERR,
            Cloud.MetaServiceCode.KV_TXN_GET_ERR,
            Cloud.MetaServiceCode.KV_TXN_COMMIT_ERR,
            Cloud.MetaServiceCode.KV_TXN_CONFLICT,
            Cloud.MetaServiceCode.KV_TXN_STORE_GET_RETRYABLE,
            Cloud.MetaServiceCode.KV_TXN_STORE_COMMIT_RETRYABLE,
            Cloud.MetaServiceCode.KV_TXN_STORE_CREATE_RETRYABLE,
            Cloud.MetaServiceCode.KV_TXN_TOO_OLD,
            Cloud.MetaServiceCode.KV_TXN_MAYBE_COMMITTED,
            Cloud.MetaServiceCode.KV_TXN_CONFLICT_RETRY_EXCEEDED_MAX_TIMES);

    private OlapStreamMonitorCollector() {
    }

    @FunctionalInterface
    public interface CloudStateFetcher {
        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> fetch(
                Map<Cloud.TableStreamIdentityPB, Set<Long>> requestedPartitions) throws UserException;
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            BooleanSupplier cancelled) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId,
                CloudTableStreamReadStateHelper::getReadStates, cancelled);
    }

    public static List<StreamHealth> collect(Env env, long sampleTimeMs, StreamPendingAgeTracker tracker,
            Map<Long, StreamHealth> previousByStreamId, CloudStateFetcher cloudFetcher) {
        long sampleTimeNanos = TimeUnit.MILLISECONDS.toNanos(sampleTimeMs);
        return collect(env, () -> sampleTimeMs, () -> sampleTimeNanos, tracker, previousByStreamId,
                cloudFetcher, () -> false);
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher, BooleanSupplier cancelled) {
        boolean[] cancelledLatched = new boolean[] {false};
        BooleanSupplier isCancelled = () -> {
            if (!cancelledLatched[0] && cancelled != null && cancelled.getAsBoolean()) {
                cancelledLatched[0] = true;
            }
            return cancelledLatched[0];
        };
        if (isCancelled.getAsBoolean()) {
            return List.of();
        }
        TableStreamManager manager = env.getTableStreamManager();
        if (manager == null) {
            return List.of();
        }
        Map<Long, Set<Long>> dbStreamMap = manager.copyDbStreamMap();
        if (dbStreamMap.isEmpty()) {
            tracker.clear();
            return List.of();
        }
        StreamPendingAgeTracker.Round ageRound = tracker.beginRound();
        List<StreamHealth> results = Config.isCloudMode()
                ? collectCloud(env, dbStreamMap, wallClockMs, nanoClock, tracker, ageRound, previousByStreamId,
                        cloudFetcher, isCancelled)
                : collectLocal(env, dbStreamMap, wallClockMs, nanoClock, ageRound, previousByStreamId, isCancelled);
        if (!isCancelled.getAsBoolean()) {
            ageRound.commit();
        }
        return results;
    }

    private static Long getReferenceTso(Env env) {
        TSOService tsoService = env.getTSOService();
        if (tsoService == null) {
            return null;
        }
        TSOService.TSOStatusSnapshot status = tsoService.getStatusSnapshot();
        return status != null && status.isInitialized() ? status.getCurrentTso() : null;
    }

    private static CloudWatermarkSnapshot getCloudCaughtUpWatermark(Env env) {
        TSOService tsoService = env.getTSOService();
        if (tsoService == null) {
            return new CloudWatermarkSnapshot(null, 0L);
        }
        TSOService.TSOStatusSnapshot status = tsoService.getStatusSnapshot();
        if (status == null || !status.isInitialized() || status.getCommittedTso() <= 0) {
            return new CloudWatermarkSnapshot(null, 0L);
        }
        long committedTso = status.getCommittedTso();
        long preCurrentMs = extractTsoPhysicalTimeMs(status.getCurrentTso());
        long preCommittedMs = extractTsoPhysicalTimeMs(committedTso);
        long boundLagMs = (preCurrentMs > 0 && preCommittedMs > 0)
                ? Math.max(0L, preCurrentMs - preCommittedMs) : 0L;
        return new CloudWatermarkSnapshot(committedTso, boundLagMs);
    }

    private static long extractTsoPhysicalTimeMs(Long tso) {
        if (tso == null || tso <= 0) {
            return 0L;
        }
        long physMs = TSOTimestamp.extractPhysicalTime(tso);
        return physMs > 0 ? physMs : 0L;
    }

    private static long resolveReferenceTimeMs(Long referenceTso, long fallbackWallMs) {
        long physMs = extractTsoPhysicalTimeMs(referenceTso);
        return physMs > 0 ? physMs : fallbackWallMs;
    }

    private static List<Table> orderTablesById(OlapTableStream stream, OlapTable baseTable) {
        if (baseTable == null) {
            return List.of(stream);
        }
        return baseTable.getId() < stream.getId() ? List.of(baseTable, stream) : List.of(stream, baseTable);
    }

    private static List<StreamHealth> collectLocal(Env env, Map<Long, Set<Long>> dbStreamMap,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker.Round ageRound,
            Map<Long, StreamHealth> previousByStreamId, BooleanSupplier cancelled) {
        List<StreamHealth> results = new ArrayList<>();
        for (Map.Entry<Long, Set<Long>> entry : dbStreamMap.entrySet()) {
            if (cancelled.getAsBoolean()) {
                return results;
            }
            Optional<Database> dbOpt = env.getInternalCatalog().getDb(entry.getKey());
            if (dbOpt.isEmpty()) {
                continue;
            }
            Database db = dbOpt.get();
            String dbName = db.getFullName();
            for (Long tableId : entry.getValue()) {
                if (cancelled.getAsBoolean()) {
                    return results;
                }
                Optional<Table> tableOpt = db.getTable(tableId);
                if (tableOpt.isEmpty() || !(tableOpt.get() instanceof OlapTableStream stream)) {
                    continue;
                }
                StreamHealth health = sampleLocalStream(env, dbName, stream, wallClockMs, nanoClock,
                        ageRound, previousByStreamId);
                if (health != null) {
                    results.add(health);
                }
            }
        }
        return results;
    }

    private static StreamHealth sampleLocalStream(Env env, String dbName, OlapTableStream stream,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker.Round ageRound,
            Map<Long, StreamHealth> previousByStreamId) {
        OlapTable baseTable = stream.getBaseTableNullableQuiet();
        List<Table> tablesToLock = orderTablesById(stream, baseTable);
        if (!MetaLockUtils.tryReadLockTables(tablesToLock, LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            if (stream.isDropped) {
                return null;
            }
            return handleTransientSampleFailure(dbName, stream.getName(), stream.getId(),
                    previousByStreamId, ageRound);
        }
        String streamName;
        long streamId;
        Long caughtUpRefTso;
        List<PartitionInput> inputs;
        try {
            if (stream.isDropped) {
                return null;
            }
            streamName = stream.getName();
            streamId = stream.getId();
            OlapTable effectiveBase = (baseTable != null && !baseTable.isDropped) ? baseTable : null;
            if (effectiveBase == null || stream.isDisabled() || stream.isStale() || !effectiveBase.hasChangelog()) {
                return new StreamHealth(dbName, streamName, streamId, true,
                        wallClockMs.getAsLong(), nanoClock.getAsLong(), -1.0);
            }
            inputs = new ArrayList<>();
            for (Partition partition : effectiveBase.getPartitions()) {
                OlapTableStream.PartitionStreamState state = stream.getPartitionState(partition.getId());
                inputs.add(new PartitionInput(
                        partition.getId(),
                        partition.hasData(),
                        state == null ? null : state.getOffset(),
                        state == null ? null : state.getHistoricalTso(),
                        partition.getTso(),
                        partition.getVisibleVersionTime(),
                        partition.getCommittedVersion() > partition.getVisibleVersion(),
                        0L,
                        0L,
                        0L));
            }
            caughtUpRefTso = getReferenceTso(env);
        } finally {
            MetaLockUtils.readUnlockTables(tablesToLock);
        }
        Long postRefTso = getReferenceTso(env);
        long postWallMs = wallClockMs.getAsLong();
        long postNanos = nanoClock.getAsLong();
        long refTimeMs = resolveReferenceTimeMs(postRefTso, postWallMs);
        long caughtUpTsoTimeMs = extractTsoPhysicalTimeMs(caughtUpRefTso);
        List<PartitionInput> resolvedInputs = new ArrayList<>(inputs.size());
        for (PartitionInput input : inputs) {
            resolvedInputs.add(new PartitionInput(
                    input.partitionId, input.hasData, input.offset, input.historicalTso,
                    input.endTso, input.fallbackVisibleTimeMs, input.hasUnpublishedCommit,
                    input.hasUnpublishedCommit ? 0L : caughtUpTsoTimeMs, postNanos, 0L));
        }
        return evaluatePartitions(dbName, streamName, streamId, resolvedInputs, refTimeMs,
                postWallMs, postNanos, ageRound);
    }

    private static List<StreamHealth> collectCloud(Env env, Map<Long, Set<Long>> dbStreamMap,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker tracker,
            StreamPendingAgeTracker.Round ageRound, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher, BooleanSupplier cancelled) {
        List<StreamHealth> results = new ArrayList<>();
        Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> cloudTargets = new LinkedHashMap<>();

        for (Map.Entry<Long, Set<Long>> entry : dbStreamMap.entrySet()) {
            if (cancelled.getAsBoolean()) {
                return results;
            }
            Optional<Database> dbOpt = env.getInternalCatalog().getDb(entry.getKey());
            if (dbOpt.isEmpty()) {
                continue;
            }
            Database db = dbOpt.get();
            String dbName = db.getFullName();
            for (Long tableId : entry.getValue()) {
                if (cancelled.getAsBoolean()) {
                    return results;
                }
                Optional<Table> tableOpt = db.getTable(tableId);
                if (tableOpt.isEmpty() || !(tableOpt.get() instanceof OlapTableStream stream)) {
                    continue;
                }
                OlapTable baseTable = stream.getBaseTableNullableQuiet();
                List<Table> tablesToLock = orderTablesById(stream, baseTable);
                if (!MetaLockUtils.tryReadLockTables(tablesToLock, LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    if (!stream.isDropped) {
                        results.add(handleTransientSampleFailure(dbName, stream.getName(), stream.getId(),
                                previousByStreamId, ageRound));
                    }
                    continue;
                }
                try {
                    if (stream.isDropped) {
                        continue;
                    }
                    String streamName = stream.getName();
                    long streamId = stream.getId();
                    OlapTable effectiveBase = (baseTable != null && !baseTable.isDropped) ? baseTable : null;
                    if (effectiveBase == null || stream.isDisabled() || stream.isStale()
                            || !effectiveBase.hasChangelog()) {
                        results.add(new StreamHealth(dbName, streamName, streamId, true,
                                wallClockMs.getAsLong(), nanoClock.getAsLong(), -1.0));
                        continue;
                    }
                    Set<Long> partitionIds = new LinkedHashSet<>();
                    for (Partition partition : effectiveBase.getPartitions()) {
                        partitionIds.add(partition.getId());
                    }
                    if (partitionIds.isEmpty()) {
                        results.add(new StreamHealth(dbName, streamName, streamId, true,
                                wallClockMs.getAsLong(), nanoClock.getAsLong(), 0.0));
                        continue;
                    }
                    Cloud.TableStreamIdentityPB identity = Cloud.TableStreamIdentityPB.newBuilder()
                            .setBaseDbId(stream.getBaseTableInfo().getDbId())
                            .setBaseTableId(stream.getBaseTableInfo().getTableId())
                            .setStreamDbId(entry.getKey())
                            .setStreamId(streamId)
                            .build();
                    cloudTargets.put(identity, new CloudStreamMetadata(dbName, streamName, streamId, partitionIds));
                } finally {
                    MetaLockUtils.readUnlockTables(tablesToLock);
                }
            }
        }

        if (cancelled.getAsBoolean()) {
            return results;
        }
        if (cloudTargets.isEmpty()) {
            tracker.setCloudPartialFetches(Map.of());
            tracker.setNextCloudStreamIndex(0);
            return results;
        }

        CloudFetchOutcome fetchOutcome =
                fetchCloudStatesChunked(env, cloudTargets, tracker, wallClockMs, nanoClock, cloudFetcher, cancelled);
        if (cancelled.getAsBoolean()) {
            return results;
        }

        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry : cloudTargets.entrySet()) {
            if (cancelled.getAsBoolean()) {
                return results;
            }
            CloudStreamMetadata meta = entry.getValue();
            CloudFetchResult fetchResult = fetchOutcome.fetched.get(entry.getKey());
            if (fetchResult == null || fetchResult.states == null) {
                boolean quotaDeferred = fetchOutcome.deferredStreams.contains(entry.getKey());
                results.add(handleTransientSampleFailure(meta.dbName, meta.streamName, meta.streamId,
                        previousByStreamId, ageRound, quotaDeferred));
                continue;
            }
            List<PartitionInput> inputs = new ArrayList<>(meta.partitionIds.size());
            boolean incomplete = false;
            for (Long partId : meta.partitionIds) {
                PartitionFetchSample sample = fetchResult.states.get(partId);
                Cloud.TableStreamPartitionReadStatePB pb = sample == null ? null : sample.state;
                if (pb == null || !pb.hasOffsetState() || !pb.hasEndTso() || !pb.hasVisibleVersion()) {
                    incomplete = true;
                    break;
                }
                boolean hasData = pb.getVisibleVersion() > Partition.PARTITION_INIT_VERSION;
                Long offset = null;
                Long historicalTso = null;
                if (pb.getOffsetState()
                        == Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING) {
                    if (!pb.hasOffsetTso()) {
                        incomplete = true;
                        break;
                    }
                    historicalTso = pb.getOffsetTso();
                } else if (pb.getOffsetState() == Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED) {
                    if (!pb.hasOffsetTso()) {
                        incomplete = true;
                        break;
                    }
                    offset = pb.getOffsetTso();
                }
                inputs.add(new PartitionInput(partId, hasData, offset, historicalTso, pb.getEndTso(), 0L, false,
                        extractTsoPhysicalTimeMs(sample.preRefTso), sample.preNanos, sample.boundLagMs));
            }
            if (incomplete) {
                results.add(handleTransientSampleFailure(meta.dbName, meta.streamName, meta.streamId,
                        previousByStreamId, ageRound));
                continue;
            }
            long refTimeMs = resolveReferenceTimeMs(fetchResult.postRefTso, fetchResult.postWallMs);
            results.add(evaluatePartitions(meta.dbName, meta.streamName, meta.streamId, inputs, refTimeMs,
                    fetchResult.preWallMs, fetchResult.preNanos, ageRound));
        }
        return results;
    }

    private static CloudFetchOutcome fetchCloudStatesChunked(
            Env env, Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> targets,
            StreamPendingAgeTracker tracker, LongSupplier wallClockMs, LongSupplier nanoClock,
            CloudStateFetcher cloudFetcher, BooleanSupplier cancelled) {
        int maxPartitionsPerBatch = Math.max(1, Config.cloud_table_stream_create_partition_batch_size);
        long expireNanos = ChangelogMonitor.getSnapshotExpireNanos();
        long roundStartNanos = nanoClock.getAsLong();
        List<Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata>> orderedEntries =
                new ArrayList<>(targets.entrySet());
        int targetCount = orderedEntries.size();
        int startOffset = Math.floorMod(tracker.getNextCloudStreamIndex(), targetCount);

        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetched = new LinkedHashMap<>(targetCount * 2);
        Map<Cloud.TableStreamIdentityPB, Integer> initialFetchedSizes = new LinkedHashMap<>();
        Set<Cloud.TableStreamIdentityPB> expiredPartialStreams = new LinkedHashSet<>();
        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> savedPartials = tracker.getCloudPartialFetches();
        if (savedPartials != null && !savedPartials.isEmpty()) {
            for (Map.Entry<Cloud.TableStreamIdentityPB, CloudFetchResult> savedEntry : savedPartials.entrySet()) {
                Cloud.TableStreamIdentityPB id = savedEntry.getKey();
                CloudFetchResult saved = savedEntry.getValue();
                CloudStreamMetadata meta = targets.get(id);
                if (meta == null || saved == null) {
                    continue;
                }
                if (roundStartNanos - saved.preNanos > expireNanos) {
                    expiredPartialStreams.add(id);
                    continue;
                }
                Map<Long, PartitionFetchSample> retainedStates = new LinkedHashMap<>();
                for (Long partId : meta.partitionIds) {
                    PartitionFetchSample sample = saved.states.get(partId);
                    if (sample != null) {
                        retainedStates.put(partId, sample);
                    }
                }
                if (!retainedStates.isEmpty()) {
                    fetched.put(id, new CloudFetchResult(
                            retainedStates, saved.preWallMs, saved.preNanos,
                            saved.postWallMs, saved.postRefTso));
                    initialFetchedSizes.put(id, retainedStates.size());
                }
            }
        }
        List<Map<Cloud.TableStreamIdentityPB, Set<Long>>> chunks =
                buildBoundedChunks(orderedEntries, startOffset, maxPartitionsPerBatch, fetched);

        Set<Cloud.TableStreamIdentityPB> failedStreams = new LinkedHashSet<>();
        boolean stoppedEarly = false;
        Cloud.TableStreamIdentityPB resumeAtStream = null;
        for (Map<Cloud.TableStreamIdentityPB, Set<Long>> chunk : chunks) {
            if (cancelled.getAsBoolean()) {
                return new CloudFetchOutcome(fetched, Set.of());
            }
            if (chunk.size() == 1 && failedStreams.contains(chunk.keySet().iterator().next())) {
                continue;
            }
            if (fetchCloudChunk(env, chunk, targets, wallClockMs, nanoClock, cloudFetcher, fetched,
                    failedStreams, cancelled)) {
                stoppedEarly = true;
                for (Cloud.TableStreamIdentityPB id : chunk.keySet()) {
                    if (failedStreams.contains(id)) {
                        continue;
                    }
                    CloudFetchResult partial = fetched.get(id);
                    if (partial == null || partial.states.size() < targets.get(id).partitionIds.size()) {
                        if (resumeAtStream == null) {
                            resumeAtStream = id;
                        }
                    }
                }
                break;
            }
        }
        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> nextPartials = new LinkedHashMap<>();
        Set<Cloud.TableStreamIdentityPB> deferredStreams = new LinkedHashSet<>();
        if (stoppedEarly) {
            long nowNanos = nanoClock.getAsLong();
            Iterator<Map.Entry<Cloud.TableStreamIdentityPB, CloudFetchResult>> it = fetched.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Cloud.TableStreamIdentityPB, CloudFetchResult> entry = it.next();
                CloudStreamMetadata meta = targets.get(entry.getKey());
                if (meta != null && entry.getValue().states.size() < meta.partitionIds.size()) {
                    if (nowNanos - entry.getValue().preNanos <= expireNanos) {
                        nextPartials.put(entry.getKey(), entry.getValue());
                    }
                    it.remove();
                }
            }
            for (Cloud.TableStreamIdentityPB id : targets.keySet()) {
                if (!fetched.containsKey(id) && !failedStreams.contains(id)) {
                    deferredStreams.add(id);
                }
            }
        }
        boolean resumeMadePartialProgress = false;
        if (stoppedEarly && resumeAtStream != null && !expiredPartialStreams.contains(resumeAtStream)) {
            CloudFetchResult saved = nextPartials.get(resumeAtStream);
            if (saved != null) {
                int beforeCount = initialFetchedSizes.getOrDefault(resumeAtStream, 0);
                resumeMadePartialProgress = saved.states.size() > beforeCount;
            }
        }
        if (!cancelled.getAsBoolean()) {
            tracker.setCloudPartialFetches(nextPartials);
            if (stoppedEarly) {
                int nextOffset = (startOffset + 1) % targetCount;
                if (resumeAtStream != null) {
                    for (int i = 0; i < targetCount; i++) {
                        if (orderedEntries.get(i).getKey().equals(resumeAtStream)) {
                            nextOffset = (i == startOffset && !resumeMadePartialProgress)
                                    ? (startOffset + 1) % targetCount : i;
                            break;
                        }
                    }
                }
                tracker.setNextCloudStreamIndex(nextOffset);
            } else {
                tracker.setNextCloudStreamIndex(0);
            }
        }
        return new CloudFetchOutcome(fetched, deferredStreams);
    }

    private static List<Map<Cloud.TableStreamIdentityPB, Set<Long>>> buildBoundedChunks(
            List<Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata>> orderedEntries,
            int startOffset, int maxPartitionsPerBatch,
            Map<Cloud.TableStreamIdentityPB, CloudFetchResult> preloaded) {
        List<Map<Cloud.TableStreamIdentityPB, Set<Long>>> chunks = new ArrayList<>();
        Map<Cloud.TableStreamIdentityPB, Set<Long>> currentChunk = new LinkedHashMap<>();
        int currentPartitions = 0;
        int count = orderedEntries.size();
        for (int i = 0; i < count; i++) {
            Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry =
                    orderedEntries.get((startOffset + i) % count);
            Set<Long> partIds = entry.getValue().partitionIds;
            CloudFetchResult existing = preloaded.get(entry.getKey());
            if (existing != null) {
                Set<Long> remaining = new LinkedHashSet<>();
                for (Long partId : partIds) {
                    if (!existing.states.containsKey(partId)) {
                        remaining.add(partId);
                    }
                }
                if (remaining.isEmpty()) {
                    continue;
                }
                partIds = remaining;
            }
            if (partIds.size() > maxPartitionsPerBatch) {
                if (!currentChunk.isEmpty()) {
                    chunks.add(currentChunk);
                    currentChunk = new LinkedHashMap<>();
                    currentPartitions = 0;
                }
                Set<Long> slice = new LinkedHashSet<>(maxPartitionsPerBatch * 2);
                for (Long partId : partIds) {
                    slice.add(partId);
                    if (slice.size() == maxPartitionsPerBatch) {
                        Map<Cloud.TableStreamIdentityPB, Set<Long>> singleChunk = new LinkedHashMap<>(2);
                        singleChunk.put(entry.getKey(), slice);
                        chunks.add(singleChunk);
                        slice = new LinkedHashSet<>(maxPartitionsPerBatch * 2);
                    }
                }
                if (!slice.isEmpty()) {
                    Map<Cloud.TableStreamIdentityPB, Set<Long>> singleChunk = new LinkedHashMap<>(2);
                    singleChunk.put(entry.getKey(), slice);
                    chunks.add(singleChunk);
                }
                continue;
            }
            if (!currentChunk.isEmpty() && currentPartitions + partIds.size() > maxPartitionsPerBatch) {
                chunks.add(currentChunk);
                currentChunk = new LinkedHashMap<>();
                currentPartitions = 0;
            }
            currentChunk.put(entry.getKey(), partIds);
            currentPartitions += partIds.size();
        }
        if (!currentChunk.isEmpty()) {
            chunks.add(currentChunk);
        }
        return chunks;
    }

    /** Returns true when remaining chunks in this round should be aborted (service outage or cancellation). */
    private static boolean fetchCloudChunk(Env env, Map<Cloud.TableStreamIdentityPB, Set<Long>> chunk,
            Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> allTargets,
            LongSupplier wallClockMs, LongSupplier nanoClock, CloudStateFetcher cloudFetcher,
            Map<Cloud.TableStreamIdentityPB, CloudFetchResult> output,
            Set<Cloud.TableStreamIdentityPB> failedStreams, BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean()) {
            return true;
        }
        try {
            CloudWatermarkSnapshot preWatermark = getCloudCaughtUpWatermark(env);
            long preWallMs = wallClockMs.getAsLong();
            long preNanos = nanoClock.getAsLong();
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resp =
                    cloudFetcher.fetch(chunk);
            Long postRefTso = getReferenceTso(env);
            long postWallMs = wallClockMs.getAsLong();
            if (resp != null) {
                for (Map.Entry<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> e
                        : resp.entrySet()) {
                    if (e.getValue() != null) {
                        mergeFetchedStates(output, e.getKey(), e.getValue(),
                                preWallMs, preNanos, preWatermark.committedTso, preWatermark.boundLagMs,
                                postWallMs, postRefTso);
                    }
                }
            }
            return false;
        } catch (UserException | RuntimeException e) {
            if (isServiceOutageError(e)) {
                LOG.warn("Batch Cloud Table Stream monitoring RPC hit service outage/rate-limit error for {} streams; "
                        + "stopping round", chunk.size(), e);
                return true;
            }
            if (chunk.size() == 1) {
                Cloud.TableStreamIdentityPB id = chunk.keySet().iterator().next();
                failedStreams.add(id);
                output.remove(id);
                CloudStreamMetadata meta = allTargets.get(id);
                LOG.warn("Cloud Table Stream monitoring RPC failed for stream {}.{} (id={})",
                        meta.dbName, meta.streamName, meta.streamId, e);
                return false;
            }
            LOG.warn("Batch Cloud Table Stream monitoring RPC failed for {} streams; retrying individually",
                    chunk.size(), e);
        }
        for (Map.Entry<Cloud.TableStreamIdentityPB, Set<Long>> entry : chunk.entrySet()) {
            if (cancelled.getAsBoolean()) {
                return true;
            }
            Cloud.TableStreamIdentityPB id = entry.getKey();
            CloudStreamMetadata meta = allTargets.get(id);
            try {
                CloudWatermarkSnapshot preWatermark = getCloudCaughtUpWatermark(env);
                long preWallMs = wallClockMs.getAsLong();
                long preNanos = nanoClock.getAsLong();
                Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> single =
                        cloudFetcher.fetch(Map.of(id, entry.getValue()));
                Long postRefTso = getReferenceTso(env);
                long postWallMs = wallClockMs.getAsLong();
                Map<Long, Cloud.TableStreamPartitionReadStatePB> states = single == null ? null : single.get(id);
                if (states != null) {
                    mergeFetchedStates(output, id, states,
                            preWallMs, preNanos, preWatermark.committedTso, preWatermark.boundLagMs,
                            postWallMs, postRefTso);
                }
            } catch (UserException | RuntimeException e) {
                if (isServiceOutageError(e)) {
                    LOG.warn("Cloud Table Stream monitoring RPC hit service outage/rate-limit error on stream {}.{} "
                            + "(id={}); stopping round", meta.dbName, meta.streamName, meta.streamId, e);
                    return true;
                }
                failedStreams.add(id);
                output.remove(id);
                LOG.warn("Cloud Table Stream monitoring RPC failed for stream {}.{} (id={})",
                        meta.dbName, meta.streamName, meta.streamId, e);
            }
        }
        return false;
    }

    private static void mergeFetchedStates(Map<Cloud.TableStreamIdentityPB, CloudFetchResult> output,
            Cloud.TableStreamIdentityPB id, Map<Long, Cloud.TableStreamPartitionReadStatePB> states,
            long preWallMs, long preNanos, Long preRefTso, long boundLagMs, long postWallMs, Long postRefTso) {
        CloudFetchResult existing = output.get(id);
        if (existing == null) {
            Map<Long, PartitionFetchSample> wrapped = new LinkedHashMap<>(states.size() * 2);
            for (Map.Entry<Long, Cloud.TableStreamPartitionReadStatePB> entry : states.entrySet()) {
                wrapped.put(entry.getKey(),
                        new PartitionFetchSample(entry.getValue(), preNanos, preRefTso, boundLagMs));
            }
            output.put(id, new CloudFetchResult(wrapped, preWallMs, preNanos, postWallMs, postRefTso));
            return;
        }
        for (Map.Entry<Long, Cloud.TableStreamPartitionReadStatePB> entry : states.entrySet()) {
            existing.states.put(entry.getKey(),
                    new PartitionFetchSample(entry.getValue(), preNanos, preRefTso, boundLagMs));
        }
        boolean earlierSlice = preNanos - existing.preNanos < 0;
        output.put(id, new CloudFetchResult(existing.states,
                earlierSlice ? preWallMs : existing.preWallMs,
                earlierSlice ? preNanos : existing.preNanos,
                postWallMs, postRefTso));
    }

    static boolean isServiceOutageError(Throwable error) {
        Throwable cursor = error;
        while (cursor != null) {
            if (cursor instanceof RpcException) {
                return true;
            }
            if (cursor instanceof CloudTableStreamReadStateHelper.MetaServiceStatusException msErr
                    && msErr.getStatusCode() != null
                    && SERVICE_OUTAGE_CODES.contains(msErr.getStatusCode())) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private static StreamHealth handleTransientSampleFailure(String dbName, String streamName, long streamId,
            Map<Long, StreamHealth> previousByStreamId, StreamPendingAgeTracker.Round ageRound) {
        return handleTransientSampleFailure(dbName, streamName, streamId, previousByStreamId, ageRound, false);
    }

    private static StreamHealth handleTransientSampleFailure(String dbName, String streamName, long streamId,
            Map<Long, StreamHealth> previousByStreamId, StreamPendingAgeTracker.Round ageRound,
            boolean preserveCaughtUpAnchor) {
        if (preserveCaughtUpAnchor) {
            ageRound.retainPreviousUnchangedForStream(streamId);
        } else {
            ageRound.retainPreviousForStream(streamId);
        }
        StreamHealth previous = previousByStreamId.get(streamId);
        if (previous != null && previous.sampledSuccessfully()) {
            // Preserve the last successful sample's timestamps so expiration checks use real sample time.
            return new StreamHealth(dbName, streamName, streamId, true, previous.sampleTimeMs(),
                    previous.sampleTimeNanos(), previous.pendingAgeSeconds());
        }
        return new StreamHealth(dbName, streamName, streamId, false, 0L, 0L, -1.0);
    }

    private static StreamHealth evaluatePartitions(String dbName, String streamName, long streamId,
            List<PartitionInput> inputs, long refTimeMs, long sampleTimeMs, long sampleTimeNanos,
            StreamPendingAgeTracker.Round ageRound) {
        double maxPendingAge = 0.0;
        boolean unknownAge = false;
        for (PartitionInput input : inputs) {
            StreamPendingAgeTracker.AgeMeasurement age = ageRound.recordPartition(streamId, input.partitionId,
                    input.hasData, input.offset, input.historicalTso, input.endTso,
                    input.fallbackVisibleTimeMs, refTimeMs, input.caughtUpTsoTimeMs,
                    input.sampleTimeNanos, input.caughtUpBoundLagMs);
            if (age.pendingAgeSeconds() < 0) {
                unknownAge = true;
            } else if (!unknownAge) {
                maxPendingAge = Math.max(maxPendingAge, age.pendingAgeSeconds());
            }
        }
        return new StreamHealth(dbName, streamName, streamId, true, sampleTimeMs, sampleTimeNanos,
                unknownAge ? -1.0 : maxPendingAge);
    }

    private record CloudWatermarkSnapshot(Long committedTso, long boundLagMs) {
    }

    private record PartitionInput(long partitionId, boolean hasData, Long offset, Long historicalTso,
            long endTso, long fallbackVisibleTimeMs, boolean hasUnpublishedCommit,
            long caughtUpTsoTimeMs, long sampleTimeNanos, long caughtUpBoundLagMs) {
    }

    private record CloudStreamMetadata(String dbName, String streamName, long streamId, Set<Long> partitionIds) {
    }

    record PartitionFetchSample(Cloud.TableStreamPartitionReadStatePB state,
            long preNanos, Long preRefTso, long boundLagMs) {
    }

    record CloudFetchResult(Map<Long, PartitionFetchSample> states,
            long preWallMs, long preNanos, long postWallMs, Long postRefTso) {
    }

    private record CloudFetchOutcome(Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetched,
            Set<Cloud.TableStreamIdentityPB> deferredStreams) {
    }
}
