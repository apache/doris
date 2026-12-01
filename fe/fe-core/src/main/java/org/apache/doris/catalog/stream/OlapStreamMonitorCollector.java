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
import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.PartitionHealth;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.tso.TSOService;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Batch-samples registered OLAP table streams for {@link org.apache.doris.changelog.ChangelogMonitor}.
 *
 * <p>Table read locks are always acquired in ascending {@code Table::getId} order with a bounded timeout
 * so background monitoring can never deadlock against multi-table write-lock paths such as {@code DROP DATABASE}.
 * In cloud mode, partition identities are copied under short read locks and authoritative states are fetched
 * in bounded lock-free batch RPCs, isolating per-stream logic errors without amplifying transport/timeout outages.
 */
public final class OlapStreamMonitorCollector {
    private static final Logger LOG = LogManager.getLogger(OlapStreamMonitorCollector.class);
    static final long LOCK_TIMEOUT_MS = 500L;
    private static final long MAX_FALLBACK_BUDGET_MS = 10_000L;

    private OlapStreamMonitorCollector() {
    }

    @FunctionalInterface
    public interface CloudStateFetcher {
        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> fetch(
                Map<Cloud.TableStreamIdentityPB, Set<Long>> requestedPartitions) throws UserException;
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId,
                CloudTableStreamReadStateHelper::getReadStates);
    }

    public static List<StreamHealth> collect(Env env, long sampleTimeMs, StreamPendingAgeTracker tracker,
            Map<Long, StreamHealth> previousByStreamId, CloudStateFetcher cloudFetcher) {
        long sampleTimeNanos = TimeUnit.MILLISECONDS.toNanos(sampleTimeMs);
        return collect(env, () -> sampleTimeMs, () -> sampleTimeNanos, tracker, previousByStreamId, cloudFetcher);
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher) {
        TableStreamManager manager = env.getTableStreamManager();
        if (manager == null) {
            return List.of();
        }
        Map<Long, Set<Long>> dbStreamMap = manager.copyDbStreamMap();
        if (dbStreamMap.isEmpty()) {
            tracker.clear();
            return List.of();
        }
        Long referenceTso = getReferenceTso(env);
        StreamPendingAgeTracker.Round ageRound = tracker.beginRound();
        List<StreamHealth> results = Config.isCloudMode()
                ? collectCloud(env, dbStreamMap, referenceTso, wallClockMs, nanoClock,
                        ageRound, previousByStreamId, cloudFetcher)
                : collectLocal(env, dbStreamMap, referenceTso, wallClockMs, nanoClock,
                        ageRound, previousByStreamId);
        ageRound.commit();
        return results;
    }

    public static Long getReferenceTso(Env env) {
        TSOService tsoService = env.getTSOService();
        if (tsoService == null) {
            return null;
        }
        TSOService.TSOStatusSnapshot status = tsoService.getStatusSnapshot();
        return status != null && status.isInitialized() ? status.getCurrentTso() : null;
    }

    /** Order table locks strictly by ascending Table ID to match MetaLockUtils / InternalCatalog. */
    static List<Table> orderTablesById(OlapTableStream stream, OlapTable baseTable) {
        if (baseTable == null) {
            return List.of(stream);
        }
        return baseTable.getId() < stream.getId() ? List.of(baseTable, stream) : List.of(stream, baseTable);
    }

    private static List<StreamHealth> collectLocal(Env env, Map<Long, Set<Long>> dbStreamMap, Long referenceTso,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker.Round ageRound,
            Map<Long, StreamHealth> previousByStreamId) {
        List<StreamHealth> results = new ArrayList<>();
        for (Map.Entry<Long, Set<Long>> entry : dbStreamMap.entrySet()) {
            Optional<Database> dbOpt = env.getInternalCatalog().getDb(entry.getKey());
            if (dbOpt.isEmpty()) {
                continue;
            }
            Database db = dbOpt.get();
            String dbName = db.getFullName();
            for (Long tableId : entry.getValue()) {
                Optional<Table> tableOpt = db.getTable(tableId);
                if (tableOpt.isEmpty() || !(tableOpt.get() instanceof OlapTableStream stream)) {
                    continue;
                }
                StreamHealth health = sampleLocalStream(dbName, stream, referenceTso, wallClockMs, nanoClock,
                        ageRound, previousByStreamId);
                if (health != null) {
                    results.add(health);
                }
            }
        }
        return results;
    }

    private static StreamHealth sampleLocalStream(String dbName, OlapTableStream stream, Long referenceTso,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker.Round ageRound,
            Map<Long, StreamHealth> previousByStreamId) {
        // Resolve the immutable base table reference before locking so locks are acquired in ascending table-ID order.
        OlapTable baseTable = stream.getBaseTableNullableQuiet();
        List<Table> tablesToLock = orderTablesById(stream, baseTable);
        if (!MetaLockUtils.tryReadLockTables(tablesToLock, LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            if (stream.isDropped) {
                return null;
            }
            return handleTransientSampleFailure(dbName, stream.getName(), stream.getId(),
                    null, wallClockMs, nanoClock, previousByStreamId, ageRound);
        }
        String streamName;
        long streamId;
        long streamCreateTimeMs;
        StreamResumabilityChecker.Result streamLevelResult;
        boolean hasChangelogTtl = false;
        Long cutoffTso = null;
        List<LocalPartitionInput> partitionInputs = Collections.emptyList();
        try {
            if (stream.isDropped) {
                return null;
            }
            streamName = stream.getName();
            streamId = stream.getId();
            streamCreateTimeMs = stream.getCreateTime() > 0 ? stream.getCreateTime() * 1000L : 0L;
            OlapTable effectiveBase = (baseTable != null && !baseTable.isDropped) ? baseTable : null;
            streamLevelResult = StreamResumabilityChecker.checkStreamLevel(stream, effectiveBase);
            if (effectiveBase == null) {
                return new StreamHealth(dbName, streamName, streamId, true,
                        wallClockMs.getAsLong(), nanoClock.getAsLong(), -1.0, streamLevelResult, Map.of());
            }
            hasChangelogTtl = effectiveBase.hasChangelogTtl();
            cutoffTso = StreamResumabilityChecker.calculateCutoffTso(effectiveBase, referenceTso);
            List<LocalPartitionInput> copied = new ArrayList<>();
            for (Partition partition : effectiveBase.getPartitions()) {
                OlapTableStream.PartitionStreamState state = stream.getPartitionState(partition.getId());
                copied.add(new LocalPartitionInput(
                        partition.getId(),
                        partition.getName(),
                        partition.hasData(),
                        state == null ? null : state.getOffset(),
                        state == null ? null : state.getHistoricalTso(),
                        partition.getTso(),
                        partition.getVisibleVersionTime()));
            }
            partitionInputs = copied;
        } finally {
            MetaLockUtils.readUnlockTables(tablesToLock);
        }
        return evaluatePartitions(dbName, streamName, streamId, streamCreateTimeMs, streamLevelResult,
                hasChangelogTtl, cutoffTso, partitionInputs, wallClockMs.getAsLong(), nanoClock.getAsLong(), ageRound);
    }

    private static List<StreamHealth> collectCloud(Env env, Map<Long, Set<Long>> dbStreamMap, Long referenceTso,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker.Round ageRound,
            Map<Long, StreamHealth> previousByStreamId, CloudStateFetcher cloudFetcher) {
        List<StreamHealth> results = new ArrayList<>();
        Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> cloudTargets = new LinkedHashMap<>();

        for (Map.Entry<Long, Set<Long>> entry : dbStreamMap.entrySet()) {
            Optional<Database> dbOpt = env.getInternalCatalog().getDb(entry.getKey());
            if (dbOpt.isEmpty()) {
                continue;
            }
            Database db = dbOpt.get();
            String dbName = db.getFullName();
            for (Long tableId : entry.getValue()) {
                Optional<Table> tableOpt = db.getTable(tableId);
                if (tableOpt.isEmpty() || !(tableOpt.get() instanceof OlapTableStream stream)) {
                    continue;
                }
                OlapTable baseTable = stream.getBaseTableNullableQuiet();
                List<Table> tablesToLock = orderTablesById(stream, baseTable);
                if (!MetaLockUtils.tryReadLockTables(tablesToLock, LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    if (!stream.isDropped) {
                        results.add(handleTransientSampleFailure(dbName, stream.getName(), stream.getId(),
                                null, wallClockMs, nanoClock, previousByStreamId, ageRound));
                    }
                    continue;
                }
                try {
                    if (stream.isDropped) {
                        continue;
                    }
                    String streamName = stream.getName();
                    long streamId = stream.getId();
                    long streamCreateTimeMs = stream.getCreateTime() > 0 ? stream.getCreateTime() * 1000L : 0L;
                    OlapTable effectiveBase = (baseTable != null && !baseTable.isDropped) ? baseTable : null;
                    StreamResumabilityChecker.Result streamLevel =
                            StreamResumabilityChecker.checkStreamLevel(stream, effectiveBase);
                    // Short-circuit streams already known locally to be unresumable so they never poison
                    // healthy streams' MetaService batch RPCs or get masked on RPC failure.
                    if (effectiveBase == null
                            || streamLevel.status() == StreamResumabilityChecker.Status.CANNOT_RESUME) {
                        results.add(new StreamHealth(dbName, streamName, streamId, true,
                                wallClockMs.getAsLong(), nanoClock.getAsLong(), -1.0, streamLevel, Map.of()));
                        continue;
                    }
                    boolean hasChangelogTtl = effectiveBase.hasChangelogTtl();
                    Long cutoffTso = StreamResumabilityChecker.calculateCutoffTso(effectiveBase, referenceTso);
                    Map<Long, String> partitionNames = new LinkedHashMap<>();
                    for (Partition partition : effectiveBase.getPartitions()) {
                        partitionNames.put(partition.getId(), partition.getName());
                    }
                    if (partitionNames.isEmpty()) {
                        results.add(new StreamHealth(dbName, streamName, streamId, true,
                                wallClockMs.getAsLong(), nanoClock.getAsLong(), 0.0, streamLevel, Map.of()));
                        continue;
                    }
                    Cloud.TableStreamIdentityPB identity = Cloud.TableStreamIdentityPB.newBuilder()
                            .setBaseDbId(stream.getBaseTableInfo().getDbId())
                            .setBaseTableId(stream.getBaseTableInfo().getTableId())
                            .setStreamDbId(entry.getKey())
                            .setStreamId(streamId)
                            .build();
                    cloudTargets.put(identity, new CloudStreamMetadata(dbName, streamName, streamId,
                            streamCreateTimeMs, streamLevel, hasChangelogTtl, cutoffTso, partitionNames));
                } finally {
                    MetaLockUtils.readUnlockTables(tablesToLock);
                }
            }
        }

        if (cloudTargets.isEmpty()) {
            return results;
        }

        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetchedStates =
                fetchCloudStatesChunked(cloudTargets, wallClockMs, nanoClock, cloudFetcher);

        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry : cloudTargets.entrySet()) {
            CloudStreamMetadata meta = entry.getValue();
            CloudFetchResult fetchResult = fetchedStates.get(entry.getKey());
            if (fetchResult == null || fetchResult.partitionStates == null) {
                results.add(handleTransientSampleFailure(meta.dbName, meta.streamName, meta.streamId,
                        meta.streamLevelResult, wallClockMs, nanoClock, previousByStreamId, ageRound));
                continue;
            }
            List<LocalPartitionInput> inputs = new ArrayList<>(meta.partitionNames.size());
            boolean incomplete = false;
            for (Map.Entry<Long, String> partEntry : meta.partitionNames.entrySet()) {
                Cloud.TableStreamPartitionReadStatePB pb = fetchResult.partitionStates.get(partEntry.getKey());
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
                inputs.add(new LocalPartitionInput(partEntry.getKey(), partEntry.getValue(), hasData,
                        offset, historicalTso, pb.getEndTso(), 0L));
            }
            if (incomplete) {
                results.add(handleTransientSampleFailure(meta.dbName, meta.streamName, meta.streamId,
                        meta.streamLevelResult, wallClockMs, nanoClock, previousByStreamId, ageRound));
                continue;
            }
            results.add(evaluatePartitions(meta.dbName, meta.streamName, meta.streamId, meta.streamCreateTimeMs,
                    meta.streamLevelResult, meta.hasChangelogTtl, meta.cutoffTso, inputs,
                    fetchResult.sampleWallMs, fetchResult.sampleNanos, ageRound));
        }
        return results;
    }

    private static Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetchCloudStatesChunked(
            Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> targets,
            LongSupplier wallClockMs, LongSupplier nanoClock, CloudStateFetcher cloudFetcher) {
        int maxPartitionsPerBatch = Math.max(1, Config.cloud_table_stream_create_partition_batch_size);
        List<Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata>> chunks = new ArrayList<>();
        Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> currentChunk = new LinkedHashMap<>();
        int currentPartitions = 0;
        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry : targets.entrySet()) {
            int partCount = entry.getValue().partitionNames.size();
            if (!currentChunk.isEmpty() && currentPartitions + partCount > maxPartitionsPerBatch) {
                chunks.add(currentChunk);
                currentChunk = new LinkedHashMap<>();
                currentPartitions = 0;
            }
            currentChunk.put(entry.getKey(), entry.getValue());
            currentPartitions += partCount;
        }
        if (!currentChunk.isEmpty()) {
            chunks.add(currentChunk);
        }

        long fallbackBudgetNanos = Math.min(TimeUnit.MILLISECONDS.toNanos(MAX_FALLBACK_BUDGET_MS),
                Math.max(TimeUnit.SECONDS.toNanos(1), ChangelogMonitor.getSnapshotExpireNanos() / 3));
        long fallbackDeadlineNanos = nanoClock.getAsLong() + fallbackBudgetNanos;

        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetched = new LinkedHashMap<>(targets.size() * 2);
        for (Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> chunk : chunks) {
            boolean transportFailed = fetchCloudChunk(chunk, wallClockMs, nanoClock,
                    fallbackDeadlineNanos, cloudFetcher, fetched);
            if (transportFailed) {
                // Stop issuing further RPCs this round when MetaService transport/timeout is failing.
                break;
            }
        }
        return fetched;
    }

    /** Returns true when a MetaService transport/timeout/rate-limit error occurred. */
    private static boolean fetchCloudChunk(Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> chunk,
            LongSupplier wallClockMs, LongSupplier nanoClock, long fallbackDeadlineNanos,
            CloudStateFetcher cloudFetcher, Map<Cloud.TableStreamIdentityPB, CloudFetchResult> output) {
        Map<Cloud.TableStreamIdentityPB, Set<Long>> batchRequest = new LinkedHashMap<>();
        chunk.forEach((identity, meta) -> batchRequest.put(identity, meta.partitionNames.keySet()));
        try {
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resp =
                    cloudFetcher.fetch(batchRequest);
            long postWallMs = wallClockMs.getAsLong();
            long postNanos = nanoClock.getAsLong();
            if (resp != null) {
                for (Map.Entry<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> e
                        : resp.entrySet()) {
                    if (e.getValue() != null) {
                        output.put(e.getKey(), new CloudFetchResult(e.getValue(), postWallMs, postNanos));
                    }
                }
            }
            return false;
        } catch (UserException | RuntimeException e) {
            if (isTransportError(e)) {
                LOG.warn("Batch Cloud Table Stream monitoring RPC failed with transport/timeout error for {} streams; "
                        + "skipping per-stream fallback", chunk.size(), e);
                return true;
            }
            LOG.warn("Batch Cloud Table Stream monitoring RPC failed for {} streams; retrying individually",
                    chunk.size(), e);
        }
        if (chunk.size() == 1) {
            return false;
        }
        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry : chunk.entrySet()) {
            if (nanoClock.getAsLong() >= fallbackDeadlineNanos) {
                LOG.warn("Cloud Table Stream per-stream fallback budget exhausted; deferring remaining streams");
                break;
            }
            try {
                Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> single =
                        cloudFetcher.fetch(Map.of(entry.getKey(), entry.getValue().partitionNames.keySet()));
                long postWallMs = wallClockMs.getAsLong();
                long postNanos = nanoClock.getAsLong();
                Map<Long, Cloud.TableStreamPartitionReadStatePB> states =
                        single == null ? null : single.get(entry.getKey());
                if (states != null) {
                    output.put(entry.getKey(), new CloudFetchResult(states, postWallMs, postNanos));
                }
            } catch (UserException | RuntimeException e) {
                if (isTransportError(e)) {
                    LOG.warn("Cloud Table Stream monitoring RPC hit transport/timeout error on stream {}.{} (id={}); "
                            + "stopping fallback retries", entry.getValue().dbName, entry.getValue().streamName,
                            entry.getValue().streamId, e);
                    return true;
                }
                LOG.warn("Cloud Table Stream monitoring RPC failed for stream {}.{} (id={})",
                        entry.getValue().dbName, entry.getValue().streamName, entry.getValue().streamId, e);
            }
        }
        return false;
    }

    static boolean isTransportError(Throwable error) {
        Throwable cursor = error;
        while (cursor != null) {
            if (cursor instanceof RpcException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private static StreamHealth handleTransientSampleFailure(String dbName, String streamName, long streamId,
            StreamResumabilityChecker.Result localStreamLevel, LongSupplier wallClockMs, LongSupplier nanoClock,
            Map<Long, StreamHealth> previousByStreamId, StreamPendingAgeTracker.Round ageRound) {
        ageRound.retainPreviousForStream(streamId);
        if (localStreamLevel != null && localStreamLevel.status() == StreamResumabilityChecker.Status.CANNOT_RESUME) {
            return new StreamHealth(dbName, streamName, streamId, true,
                    wallClockMs.getAsLong(), nanoClock.getAsLong(), -1.0, localStreamLevel, Map.of());
        }
        StreamHealth previous = previousByStreamId.get(streamId);
        if (previous != null && previous.sampledSuccessfully()) {
            // Keep the last successful sample's timestamps intact so expiration checks use real sample time.
            return new StreamHealth(dbName, streamName, streamId, true, previous.sampleTimeMs(),
                    previous.sampleTimeNanos(), previous.pendingAgeSeconds(), previous.resumeResult(),
                    previous.partitions());
        }
        return new StreamHealth(dbName, streamName, streamId, false, 0L, 0L, -1.0,
                StreamResumabilityChecker.Result.unknown(StreamResumabilityChecker.Reason.STATE_UNAVAILABLE),
                Map.of());
    }

    private static StreamHealth evaluatePartitions(String dbName, String streamName, long streamId,
            long streamCreateTimeMs, StreamResumabilityChecker.Result streamLevelResult,
            boolean hasChangelogTtl, Long cutoffTso, List<LocalPartitionInput> partitionInputs,
            long sampleTimeMs, long sampleTimeNanos, StreamPendingAgeTracker.Round ageRound) {
        Map<Long, PartitionHealth> partitionHealths = new LinkedHashMap<>(partitionInputs.size());
        double maxPendingAge = 0.0;
        boolean unknownAge = false;
        StreamResumabilityChecker.Result overallResume = streamLevelResult;

        for (LocalPartitionInput input : partitionInputs) {
            StreamPendingAgeTracker.AgeMeasurement age = ageRound.recordPartition(streamId, input.partitionId,
                    input.hasData, input.offset, input.historicalTso, input.endTso,
                    input.fallbackVisibleTimeMs, sampleTimeMs);
            if (age.pendingAgeSeconds() < 0) {
                unknownAge = true;
            } else if (!unknownAge) {
                maxPendingAge = Math.max(maxPendingAge, age.pendingAgeSeconds());
            }
            StreamResumabilityChecker.Result partResume = streamLevelResult.status()
                    == StreamResumabilityChecker.Status.CANNOT_RESUME
                    ? streamLevelResult
                    : StreamResumabilityChecker.checkPartition(hasChangelogTtl, cutoffTso, input.hasData,
                            input.offset, input.historicalTso, input.endTso, streamCreateTimeMs,
                            age.oldestPendingTimeMs());
            overallResume = StreamResumabilityChecker.merge(overallResume, partResume);
            long baselineKey = StreamPendingAgeTracker.baselineKey(input.offset, input.historicalTso);
            partitionHealths.put(input.partitionId, new PartitionHealth(input.partitionId, input.partitionName,
                    baselineKey, age.pendingAgeSeconds(), age.oldestPendingTimeMs(), partResume));
        }

        double streamPendingAge = unknownAge ? -1.0 : maxPendingAge;
        return new StreamHealth(dbName, streamName, streamId, true, sampleTimeMs, sampleTimeNanos,
                streamPendingAge, overallResume, partitionHealths);
    }

    public record LivePartitionDiagnostics(double pendingAgeSeconds, StreamResumabilityChecker.Result resumeResult) {
    }

    /** Compute live partition diagnostics for {@code information_schema.table_stream_consumption}. */
    public static LivePartitionDiagnostics evaluateLivePartition(long streamId, long partitionId,
            long streamCreateTimeMs, StreamResumabilityChecker.Result streamLevelResult,
            boolean hasChangelogTtl, Long cutoffTso, boolean hasData, Long offset, Long historicalTso,
            long endTso, long fallbackVisibleTimeMs, long nowMs, ChangelogMonitorSnapshot monitorSnapshot) {
        double pendingAgeSeconds;
        long oldestPendingTimeMs = 0L;
        if (StreamPendingAgeTracker.isCaughtUp(hasData, offset, historicalTso, endTso)) {
            pendingAgeSeconds = 0.0;
        } else {
            long baselineKey = StreamPendingAgeTracker.baselineKey(offset, historicalTso);
            StreamHealth streamHealth = monitorSnapshot == null ? null : monitorSnapshot.findStreamHealth(streamId);
            PartitionHealth partHealth = streamHealth == null ? null : streamHealth.partitions().get(partitionId);
            if (partHealth != null && partHealth.baselineOffset() == baselineKey
                    && partHealth.oldestPendingTimeMs() > 0) {
                oldestPendingTimeMs = partHealth.oldestPendingTimeMs();
            } else {
                oldestPendingTimeMs = StreamPendingAgeTracker.anchorTimeMs(
                        historicalTso, endTso, fallbackVisibleTimeMs, nowMs);
            }
            pendingAgeSeconds = oldestPendingTimeMs > 0
                    ? Math.max(0.0, (nowMs - oldestPendingTimeMs) / 1000.0) : -1.0;
        }
        StreamResumabilityChecker.Result resumeResult =
                streamLevelResult.status() == StreamResumabilityChecker.Status.CANNOT_RESUME
                        ? streamLevelResult
                        : StreamResumabilityChecker.checkPartition(hasChangelogTtl, cutoffTso, hasData,
                                offset, historicalTso, endTso, streamCreateTimeMs, oldestPendingTimeMs);
        return new LivePartitionDiagnostics(pendingAgeSeconds, resumeResult);
    }

    private record LocalPartitionInput(long partitionId, String partitionName, boolean hasData,
            Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs) {
    }

    private record CloudStreamMetadata(String dbName, String streamName, long streamId, long streamCreateTimeMs,
            StreamResumabilityChecker.Result streamLevelResult, boolean hasChangelogTtl, Long cutoffTso,
            Map<Long, String> partitionNames) {
    }

    private record CloudFetchResult(Map<Long, Cloud.TableStreamPartitionReadStatePB> partitionStates,
            long sampleWallMs, long sampleNanos) {
    }
}
