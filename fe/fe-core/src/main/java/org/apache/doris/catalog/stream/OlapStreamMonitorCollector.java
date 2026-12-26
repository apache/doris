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
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Batch-samples registered OLAP table streams for {@link org.apache.doris.changelog.ChangelogMonitor}.
 *
 * <p>Table read locks are always acquired in ascending {@code Table::getId} order with a bounded timeout
 * so background monitoring can never deadlock against multi-table write-lock paths such as {@code DROP DATABASE}.
 * In cloud mode, partition identities are copied under short read locks and authoritative states are fetched
 * in bounded lock-free batch RPCs (chunked across streams and within wide streams), isolating per-stream logic
 * errors without amplifying MetaService transport/timeout, server-side rate-limit, or FDB transaction outages.
 */
public final class OlapStreamMonitorCollector {
    private static final Logger LOG = LogManager.getLogger(OlapStreamMonitorCollector.class);
    static final long LOCK_TIMEOUT_MS = 500L;
    private static final long MAX_FALLBACK_BUDGET_MS = 10_000L;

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
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId,
                CloudTableStreamReadStateHelper::getReadStates, null);
    }

    public static List<StreamHealth> collectIncremental(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            Consumer<StreamHealth> onStreamSampled) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId,
                CloudTableStreamReadStateHelper::getReadStates, onStreamSampled, () -> false);
    }

    public static List<StreamHealth> collectIncremental(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            Consumer<StreamHealth> onStreamSampled, BooleanSupplier cancelled) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId,
                CloudTableStreamReadStateHelper::getReadStates, onStreamSampled, cancelled);
    }

    public static List<StreamHealth> collect(Env env, long sampleTimeMs, StreamPendingAgeTracker tracker,
            Map<Long, StreamHealth> previousByStreamId, CloudStateFetcher cloudFetcher) {
        long sampleTimeNanos = TimeUnit.MILLISECONDS.toNanos(sampleTimeMs);
        return collect(env, () -> sampleTimeMs, () -> sampleTimeNanos, tracker, previousByStreamId,
                cloudFetcher, null);
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId, cloudFetcher, null);
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher, Consumer<StreamHealth> onStreamSampled) {
        return collect(env, wallClockMs, nanoClock, tracker, previousByStreamId,
                cloudFetcher, onStreamSampled, () -> false);
    }

    public static List<StreamHealth> collect(Env env, LongSupplier wallClockMs, LongSupplier nanoClock,
            StreamPendingAgeTracker tracker, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher, Consumer<StreamHealth> onStreamSampled, BooleanSupplier cancelled) {
        BooleanSupplier isCancelled = cancelled != null ? cancelled : () -> false;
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
                        cloudFetcher, onStreamSampled, isCancelled)
                : collectLocal(env, dbStreamMap, wallClockMs, nanoClock, ageRound, previousByStreamId,
                        onStreamSampled, isCancelled);
        if (!isCancelled.getAsBoolean()) {
            ageRound.commit();
        }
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

    /**
     * Capture per-base-table live safe read TSO watermarks from {@link TSOService} before a Cloud MetaService
     * read RPC, accounting for all in-flight Cloud commits registered in {@code TSOTransactionTracker}.
     */
    private static Map<Pair<Long, Long>, Long> getSafePreRefTsos(
            Env env, Set<Cloud.TableStreamIdentityPB> identities) {
        TSOService tsoService = env.getTSOService();
        if (tsoService == null || identities.isEmpty()) {
            return Collections.emptyMap();
        }
        Set<Pair<Long, Long>> dbTables = new HashSet<>(identities.size() * 2);
        for (Cloud.TableStreamIdentityPB id : identities) {
            dbTables.add(Pair.of(id.getBaseDbId(), id.getBaseTableId()));
        }
        Map<Pair<Long, Long>, Long> tsos = tsoService.getLiveCommittedTsos(dbTables);
        return tsos == null ? Collections.emptyMap() : tsos;
    }

    /** Extract TSO physical time in ms, or 0 when TSO is uninitialized/non-positive. */
    static long extractTsoPhysicalTimeMs(Long tso) {
        if (tso == null || tso <= 0) {
            return 0L;
        }
        long physMs = TSOTimestamp.extractPhysicalTime(tso);
        return physMs > 0 ? physMs : 0L;
    }

    /** Return reference time in the TSO physical-time domain when initialized, falling back to wall clock. */
    public static long resolveReferenceTimeMs(Long referenceTso, long fallbackWallMs) {
        long physMs = extractTsoPhysicalTimeMs(referenceTso);
        return physMs > 0 ? physMs : fallbackWallMs;
    }

    static Long calculateCutoffTso(boolean hasChangelogTtl, long changelogTtlSeconds, Long referenceTso) {
        if (!hasChangelogTtl || referenceTso == null || referenceTso <= 0) {
            return null;
        }
        return TSOTimestamp.calculateCutoff(referenceTso, changelogTtlSeconds);
    }

    /** Order table locks strictly by ascending Table ID to match MetaLockUtils / InternalCatalog. */
    static List<Table> orderTablesById(OlapTableStream stream, OlapTable baseTable) {
        if (baseTable == null) {
            return List.of(stream);
        }
        return baseTable.getId() < stream.getId() ? List.of(baseTable, stream) : List.of(stream, baseTable);
    }

    /**
     * Check whether {@code baseTableId} currently has any COMMITTED (unpublished) transaction in shared-nothing
     * mode via the O(1) lock-consistent index on {@code DatabaseTransactionMgr}. Must be called while holding
     * {@code baseTable}'s read lock, matching canonical {@code Table.rwLock -> DatabaseTransactionMgr.transactionLock}.
     */
    private static boolean hasUnpublishedCommittedTxn(Env env, long baseDbId, long baseTableId) {
        GlobalTransactionMgrIface txnMgr = env.getGlobalTransactionMgr();
        if (txnMgr == null) {
            return false;
        }
        try {
            return txnMgr.hasCommittedTxnForTable(baseDbId, baseTableId);
        } catch (AnalysisException e) {
            // Database has no transaction manager yet -> no committed transactions exist.
            return false;
        }
    }

    private static List<StreamHealth> collectLocal(Env env, Map<Long, Set<Long>> dbStreamMap,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker.Round ageRound,
            Map<Long, StreamHealth> previousByStreamId, Consumer<StreamHealth> onStreamSampled,
            BooleanSupplier cancelled) {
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
                StreamHealth health = sampleLocalStream(env, db.getId(), dbName, stream, wallClockMs, nanoClock,
                        ageRound, previousByStreamId);
                if (health != null) {
                    results.add(health);
                    if (onStreamSampled != null) {
                        onStreamSampled.accept(health);
                    }
                }
            }
        }
        return results;
    }

    private static StreamHealth sampleLocalStream(Env env, long streamDbId, String dbName, OlapTableStream stream,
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
                    previousByStreamId, ageRound);
        }
        String streamName;
        long streamId;
        StreamResumabilityChecker.Result streamLevelResult;
        boolean hasChangelogTtl = false;
        long changelogTtlSeconds = 0L;
        long priorCleanupCutoffTso = 0L;
        boolean rejectExpiredStart = true;
        boolean isIvmStream = false;
        boolean mayFilterOutWrites = false;
        Long caughtUpRefTso = null;
        List<RawPartitionInput> rawInputs = Collections.emptyList();
        try {
            if (stream.isDropped) {
                return null;
            }
            streamName = stream.getName();
            streamId = stream.getId();
            OlapTable effectiveBase = (baseTable != null && !baseTable.isDropped) ? baseTable : null;
            streamLevelResult = StreamResumabilityChecker.checkStreamLevel(stream, effectiveBase);
            // Match Cloud short-circuit semantics when stream-level prerequisites already fail.
            if (effectiveBase == null
                    || streamLevelResult.status() == StreamResumabilityChecker.Status.CANNOT_RESUME) {
                return new StreamHealth(dbName, streamName, streamId, true,
                        wallClockMs.getAsLong(), nanoClock.getAsLong(), -1.0, streamLevelResult, Map.of());
            }
            hasChangelogTtl = effectiveBase.hasChangelogTtl();
            if (hasChangelogTtl) {
                changelogTtlSeconds = effectiveBase.getChangelogConfig().getTtlSeconds();
                priorCleanupCutoffTso = effectiveBase.getChangelogConfig().getPriorCleanupCutoffTso();
            }
            isIvmStream = StreamResumabilityChecker.isIvmStream(stream, effectiveBase);
            rejectExpiredStart = StreamResumabilityChecker.rejectsExpiredStart(stream, effectiveBase);
            mayFilterOutWrites = StreamResumabilityChecker.mayFilterOutWrites(stream, effectiveBase);
            List<RawPartitionInput> copied = new ArrayList<>();
            boolean anyCaughtUp = false;
            for (Partition partition : effectiveBase.getPartitions()) {
                OlapTableStream.PartitionStreamState state = stream.getPartitionState(partition.getId());
                boolean hasData = partition.hasData();
                Long offset = state == null ? null : state.getOffset();
                Long historicalTso = state == null ? null : state.getHistoricalTso();
                long endTso = partition.getTso();
                if (!anyCaughtUp && StreamPendingAgeTracker.isCaughtUp(hasData, offset, historicalTso, endTso)) {
                    anyCaughtUp = true;
                }
                copied.add(new RawPartitionInput(
                        partition.getId(),
                        partition.getName(),
                        hasData,
                        offset,
                        historicalTso,
                        endTso,
                        partition.getVisibleVersionTime()));
            }
            rawInputs = copied;
            // Only query transaction manager and capture caughtUpRefTso when at least one partition is caught up.
            // Under baseTable.readLock no new commitTSO can be allocated and no COMMITTED txn can publish; only when
            // zero unpublished COMMITTED txns exist for baseTable does caughtUpRefTso strictly bound future writes.
            if (anyCaughtUp) {
                long baseDbId = stream.getBaseTableInfo() != null ? stream.getBaseTableInfo().getDbId() : streamDbId;
                if (!hasUnpublishedCommittedTxn(env, baseDbId, effectiveBase.getId())) {
                    caughtUpRefTso = getReferenceTso(env);
                }
            }
        } finally {
            MetaLockUtils.readUnlockTables(tablesToLock);
        }
        // Capture post-lock TSO reference and sample timestamps together right after unlocking so delayed streams
        // are always evaluated against a current TTL cutoff matching their freshness timestamp.
        Long postRefTso = getReferenceTso(env);
        long postWallMs = wallClockMs.getAsLong();
        long postNanos = nanoClock.getAsLong();
        Long cutoffTso = calculateCutoffTso(hasChangelogTtl, changelogTtlSeconds, postRefTso);
        long refTimeMs = resolveReferenceTimeMs(postRefTso, postWallMs);
        long caughtUpTsoTimeMs = extractTsoPhysicalTimeMs(caughtUpRefTso);
        List<PartitionEvalInput> evalInputs = new ArrayList<>(rawInputs.size());
        for (RawPartitionInput raw : rawInputs) {
            evalInputs.add(new PartitionEvalInput(raw.partitionId, raw.partitionName, raw.hasData, raw.offset,
                    raw.historicalTso, raw.endTso, raw.fallbackVisibleTimeMs, cutoffTso, refTimeMs,
                    caughtUpTsoTimeMs, postNanos));
        }
        return evaluatePartitions(dbName, streamName, streamId, streamLevelResult, hasChangelogTtl,
                priorCleanupCutoffTso, rejectExpiredStart, isIvmStream, mayFilterOutWrites,
                evalInputs, postWallMs, postNanos, ageRound);
    }

    private static List<StreamHealth> collectCloud(Env env, Map<Long, Set<Long>> dbStreamMap,
            LongSupplier wallClockMs, LongSupplier nanoClock, StreamPendingAgeTracker tracker,
            StreamPendingAgeTracker.Round ageRound, Map<Long, StreamHealth> previousByStreamId,
            CloudStateFetcher cloudFetcher, Consumer<StreamHealth> onStreamSampled, BooleanSupplier cancelled) {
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
                    long changelogTtlSeconds = hasChangelogTtl
                            ? effectiveBase.getChangelogConfig().getTtlSeconds() : 0L;
                    long priorCleanupCutoffTso = hasChangelogTtl
                            ? effectiveBase.getChangelogConfig().getPriorCleanupCutoffTso() : 0L;
                    boolean isIvmStream = StreamResumabilityChecker.isIvmStream(stream, effectiveBase);
                    boolean rejectExpiredStart = StreamResumabilityChecker.rejectsExpiredStart(stream, effectiveBase);
                    boolean mayFilterOutWrites = StreamResumabilityChecker.mayFilterOutWrites(stream, effectiveBase);
                    long metaSnapshotNanos = nanoClock.getAsLong();
                    Map<Long, String> partitionNames = new LinkedHashMap<>();
                    for (Partition partition : effectiveBase.getPartitions()) {
                        partitionNames.put(partition.getId(), partition.getName());
                    }
                    if (partitionNames.isEmpty()) {
                        StreamHealth emptyHealth = new StreamHealth(dbName, streamName, streamId, true,
                                wallClockMs.getAsLong(), metaSnapshotNanos, 0.0, streamLevel, Map.of());
                        results.add(emptyHealth);
                        if (onStreamSampled != null) {
                            onStreamSampled.accept(emptyHealth);
                        }
                        continue;
                    }
                    Cloud.TableStreamIdentityPB identity = Cloud.TableStreamIdentityPB.newBuilder()
                            .setBaseDbId(stream.getBaseTableInfo().getDbId())
                            .setBaseTableId(stream.getBaseTableInfo().getTableId())
                            .setStreamDbId(entry.getKey())
                            .setStreamId(streamId)
                            .build();
                    cloudTargets.put(identity, new CloudStreamMetadata(dbName, streamName, streamId,
                            streamLevel, hasChangelogTtl, changelogTtlSeconds, priorCleanupCutoffTso,
                            rejectExpiredStart, isIvmStream, mayFilterOutWrites, metaSnapshotNanos, partitionNames));
                } finally {
                    MetaLockUtils.readUnlockTables(tablesToLock);
                }
            }
        }

        if (cloudTargets.isEmpty() || cancelled.getAsBoolean()) {
            return results;
        }

        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetchedStates =
                fetchCloudStatesChunked(env, cloudTargets, tracker, wallClockMs, nanoClock, cloudFetcher, cancelled);
        if (cancelled.getAsBoolean()) {
            return results;
        }

        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry : cloudTargets.entrySet()) {
            if (cancelled.getAsBoolean()) {
                return results;
            }
            CloudStreamMetadata meta = entry.getValue();
            CloudFetchResult fetchResult = fetchedStates.get(entry.getKey());
            if (fetchResult == null || fetchResult.partitionSamples == null) {
                results.add(handleTransientSampleFailure(meta.dbName, meta.streamName, meta.streamId,
                        previousByStreamId, ageRound));
                continue;
            }
            List<PartitionEvalInput> evalInputs = new ArrayList<>(meta.partitionNames.size());
            boolean incomplete = false;
            for (Map.Entry<Long, String> partEntry : meta.partitionNames.entrySet()) {
                PartitionFetchSample sample = fetchResult.partitionSamples.get(partEntry.getKey());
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
                // Evaluate each partition using its own slice's TSOs: pre-RPC TSO bounds caught-up time
                // before MetaService read latency, while post-RPC TSO computes current age and TTL cutoff.
                Long cutoffTso = calculateCutoffTso(meta.hasChangelogTtl, meta.changelogTtlSeconds, sample.postRefTso);
                long refTimeMs = resolveReferenceTimeMs(sample.postRefTso, sample.postWallMs);
                long caughtUpTsoTimeMs = extractTsoPhysicalTimeMs(sample.preRefTso);
                evalInputs.add(new PartitionEvalInput(partEntry.getKey(), partEntry.getValue(), hasData,
                        offset, historicalTso, pb.getEndTso(), 0L, cutoffTso, refTimeMs,
                        caughtUpTsoTimeMs, sample.preNanos));
            }
            if (incomplete) {
                results.add(handleTransientSampleFailure(meta.dbName, meta.streamName, meta.streamId,
                        previousByStreamId, ageRound));
                continue;
            }
            long freshnessNanos = Math.min(meta.metaSnapshotNanos, fetchResult.sampleNanos);
            StreamHealth health = evaluatePartitions(meta.dbName, meta.streamName, meta.streamId,
                    meta.streamLevelResult, meta.hasChangelogTtl, meta.priorCleanupCutoffTso,
                    meta.rejectExpiredStart, meta.isIvmStream, meta.mayFilterOutWrites, evalInputs,
                    fetchResult.sampleWallMs, freshnessNanos, ageRound);
            results.add(health);
            if (onStreamSampled != null) {
                onStreamSampled.accept(health);
            }
        }
        return results;
    }

    private static Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetchCloudStatesChunked(
            Env env, Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> targets,
            StreamPendingAgeTracker tracker, LongSupplier wallClockMs, LongSupplier nanoClock,
            CloudStateFetcher cloudFetcher, BooleanSupplier cancelled) {
        int maxPartitionsPerBatch = Math.max(1, Config.cloud_table_stream_create_partition_batch_size);
        List<Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata>> orderedEntries =
                new ArrayList<>(targets.entrySet());
        int targetCount = orderedEntries.size();
        int startOffset = Math.floorMod(tracker.getNextCloudStreamIndex(), targetCount);
        Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> rotatedTargets;
        if (startOffset == 0) {
            rotatedTargets = targets;
        } else {
            rotatedTargets = new LinkedHashMap<>(targetCount * 2);
            for (int i = 0; i < targetCount; i++) {
                Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> e =
                        orderedEntries.get((startOffset + i) % targetCount);
                rotatedTargets.put(e.getKey(), e.getValue());
            }
        }
        List<Map<Cloud.TableStreamIdentityPB, Set<Long>>> chunks =
                buildBoundedChunks(rotatedTargets, maxPartitionsPerBatch);

        long fallbackBudgetNanos = Math.min(TimeUnit.MILLISECONDS.toNanos(MAX_FALLBACK_BUDGET_MS),
                Math.max(TimeUnit.SECONDS.toNanos(1), ChangelogMonitor.getSnapshotExpireNanos() / 3));
        // Track elapsed time spent exclusively in per-stream fallback retries so healthy batch RPCs
        // never consume the fallback budget.
        long[] fallbackElapsedNanos = {0L};
        Set<Cloud.TableStreamIdentityPB> failedStreams = new HashSet<>();

        Map<Cloud.TableStreamIdentityPB, CloudFetchResult> fetched = new LinkedHashMap<>(targetCount * 2);
        boolean stoppedEarly = false;
        Cloud.TableStreamIdentityPB resumeAtStream = null;
        for (Map<Cloud.TableStreamIdentityPB, Set<Long>> chunk : chunks) {
            if (cancelled.getAsBoolean()) {
                return fetched;
            }
            // Skip remaining slices of a wide single stream whose earlier slice already failed.
            if (chunk.size() == 1 && failedStreams.contains(chunk.keySet().iterator().next())) {
                continue;
            }
            boolean stopRound = fetchCloudChunk(env, chunk, targets, wallClockMs, nanoClock,
                    fallbackBudgetNanos, fallbackElapsedNanos, failedStreams, cloudFetcher, fetched, cancelled);
            if (stopRound) {
                stoppedEarly = true;
                for (Cloud.TableStreamIdentityPB id : chunk.keySet()) {
                    if (!fetched.containsKey(id)) {
                        resumeAtStream = id;
                        break;
                    }
                }
                break;
            }
        }
        if (!cancelled.getAsBoolean()) {
            if (stoppedEarly) {
                int nextOffset = (startOffset + 1) % targetCount;
                if (resumeAtStream != null) {
                    for (int i = 0; i < targetCount; i++) {
                        if (orderedEntries.get(i).getKey().equals(resumeAtStream)) {
                            nextOffset = (i == startOffset) ? (startOffset + 1) % targetCount : i;
                            break;
                        }
                    }
                }
                tracker.setNextCloudStreamIndex(nextOffset);
            } else {
                tracker.setNextCloudStreamIndex(0);
            }
        }
        return fetched;
    }

    /** Split targets across streams and also slice wide streams exceeding {@code maxPartitionsPerBatch}. */
    private static List<Map<Cloud.TableStreamIdentityPB, Set<Long>>> buildBoundedChunks(
            Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> targets, int maxPartitionsPerBatch) {
        List<Map<Cloud.TableStreamIdentityPB, Set<Long>>> chunks = new ArrayList<>();
        Map<Cloud.TableStreamIdentityPB, Set<Long>> currentChunk = new LinkedHashMap<>();
        int currentPartitions = 0;

        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamMetadata> entry : targets.entrySet()) {
            Cloud.TableStreamIdentityPB identity = entry.getKey();
            Set<Long> allPartIds = entry.getValue().partitionNames.keySet();
            if (allPartIds.size() <= maxPartitionsPerBatch) {
                if (!currentChunk.isEmpty() && currentPartitions + allPartIds.size() > maxPartitionsPerBatch) {
                    chunks.add(currentChunk);
                    currentChunk = new LinkedHashMap<>();
                    currentPartitions = 0;
                }
                currentChunk.put(identity, allPartIds);
                currentPartitions += allPartIds.size();
            } else {
                if (!currentChunk.isEmpty()) {
                    chunks.add(currentChunk);
                    currentChunk = new LinkedHashMap<>();
                    currentPartitions = 0;
                }
                Set<Long> slice = new LinkedHashSet<>(maxPartitionsPerBatch);
                for (Long partId : allPartIds) {
                    slice.add(partId);
                    if (slice.size() == maxPartitionsPerBatch) {
                        chunks.add(Map.of(identity, slice));
                        slice = new LinkedHashSet<>(maxPartitionsPerBatch);
                    }
                }
                if (!slice.isEmpty()) {
                    chunks.add(Map.of(identity, slice));
                }
            }
        }
        if (!currentChunk.isEmpty()) {
            chunks.add(currentChunk);
        }
        return chunks;
    }

    private static void mergeFetchedStates(Map<Cloud.TableStreamIdentityPB, CloudFetchResult> output,
            Cloud.TableStreamIdentityPB identity, Map<Long, Cloud.TableStreamPartitionReadStatePB> states,
            long preWallMs, long preNanos, Long preRefTso, long postWallMs, Long postRefTso) {
        CloudFetchResult existing = output.get(identity);
        Map<Long, PartitionFetchSample> targetMap = existing == null
                ? new LinkedHashMap<>(states.size() * 2) : existing.partitionSamples;
        for (Map.Entry<Long, Cloud.TableStreamPartitionReadStatePB> entry : states.entrySet()) {
            targetMap.put(entry.getKey(), new PartitionFetchSample(
                    entry.getValue(), preNanos, preRefTso, postWallMs, postRefTso));
        }
        if (existing == null) {
            output.put(identity, new CloudFetchResult(targetMap, preWallMs, preNanos));
        } else {
            // Keep the earliest slice freshness timestamp using wrap-safe signed nanoTime difference.
            boolean earlier = preNanos - existing.sampleNanos < 0;
            long earliestWallMs = earlier ? preWallMs : existing.sampleWallMs;
            long earliestNanos = earlier ? preNanos : existing.sampleNanos;
            output.put(identity, new CloudFetchResult(targetMap, earliestWallMs, earliestNanos));
        }
    }

    /** Returns true when remaining chunks in this round should be aborted (service outage, budget, or cancellation). */
    private static boolean fetchCloudChunk(Env env, Map<Cloud.TableStreamIdentityPB, Set<Long>> chunk,
            Map<Cloud.TableStreamIdentityPB, CloudStreamMetadata> allTargets,
            LongSupplier wallClockMs, LongSupplier nanoClock,
            long fallbackBudgetNanos, long[] fallbackElapsedNanos,
            Set<Cloud.TableStreamIdentityPB> failedStreams,
            CloudStateFetcher cloudFetcher, Map<Cloud.TableStreamIdentityPB, CloudFetchResult> output,
            BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean()) {
            return true;
        }
        try {
            Map<Pair<Long, Long>, Long> preRefTsos = getSafePreRefTsos(env, chunk.keySet());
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
                        Cloud.TableStreamIdentityPB id = e.getKey();
                        Long preRefTso = preRefTsos.get(Pair.of(id.getBaseDbId(), id.getBaseTableId()));
                        mergeFetchedStates(output, id, e.getValue(),
                                preWallMs, preNanos, preRefTso, postWallMs, postRefTso);
                    }
                }
            }
            return false;
        } catch (UserException | RuntimeException e) {
            if (isServiceOutageError(e)) {
                LOG.warn("Batch Cloud Table Stream monitoring RPC hit service outage/rate-limit error for {} streams; "
                        + "stopping round without per-stream fallback", chunk.size(), e);
                return true;
            }
            if (chunk.size() == 1) {
                Cloud.TableStreamIdentityPB identity = chunk.keySet().iterator().next();
                CloudStreamMetadata meta = allTargets.get(identity);
                LOG.warn("Cloud Table Stream monitoring RPC failed for stream {}.{} (id={})",
                        meta.dbName, meta.streamName, meta.streamId, e);
                failedStreams.add(identity);
                output.remove(identity);
                return false;
            }
            LOG.warn("Batch Cloud Table Stream monitoring RPC failed for {} streams; retrying individually",
                    chunk.size(), e);
        }
        for (Map.Entry<Cloud.TableStreamIdentityPB, Set<Long>> entry : chunk.entrySet()) {
            if (cancelled.getAsBoolean()) {
                return true;
            }
            if (fallbackElapsedNanos[0] >= fallbackBudgetNanos) {
                LOG.warn("Cloud Table Stream per-stream fallback budget exhausted; stopping remaining chunks");
                return true;
            }
            Cloud.TableStreamIdentityPB id = entry.getKey();
            CloudStreamMetadata meta = allTargets.get(id);
            Long preRefTso = getSafePreRefTsos(env, Set.of(id))
                    .get(Pair.of(id.getBaseDbId(), id.getBaseTableId()));
            long preWallMs = wallClockMs.getAsLong();
            long singleStartNanos = nanoClock.getAsLong();
            try {
                Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> single =
                        cloudFetcher.fetch(Map.of(id, entry.getValue()));
                Long postRefTso = getReferenceTso(env);
                long postWallMs = wallClockMs.getAsLong();
                long postNanos = nanoClock.getAsLong();
                fallbackElapsedNanos[0] += Math.max(0L, postNanos - singleStartNanos);
                Map<Long, Cloud.TableStreamPartitionReadStatePB> states =
                        single == null ? null : single.get(id);
                if (states != null) {
                    mergeFetchedStates(output, id, states,
                            preWallMs, singleStartNanos, preRefTso, postWallMs, postRefTso);
                }
            } catch (UserException | RuntimeException e) {
                fallbackElapsedNanos[0] += Math.max(0L, nanoClock.getAsLong() - singleStartNanos);
                if (isServiceOutageError(e)) {
                    LOG.warn("Cloud Table Stream monitoring RPC hit service outage/rate-limit error on stream {}.{} "
                            + "(id={}); stopping remaining fallback retries",
                            meta.dbName, meta.streamName, meta.streamId, e);
                    return true;
                }
                LOG.warn("Cloud Table Stream monitoring RPC failed for stream {}.{} (id={})",
                        meta.dbName, meta.streamName, meta.streamId, e);
            }
        }
        if (fallbackElapsedNanos[0] >= fallbackBudgetNanos) {
            LOG.warn("Cloud Table Stream per-stream fallback budget exhausted; stopping remaining chunks");
            return true;
        }
        return false;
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

    /**
     * Strip caught-up flags from a retained prior stream snapshot so a monitoring gap cannot pin a stale
     * caught-up observation in live SQL while already-lagging anchors remain reusable.
     */
    public static StreamHealth clearCaughtUpForRetainedStream(StreamHealth previous) {
        if (previous.partitions().isEmpty()) {
            return previous;
        }
        Map<Long, PartitionHealth> sanitized = new LinkedHashMap<>(previous.partitions().size() * 2);
        for (Map.Entry<Long, PartitionHealth> entry : previous.partitions().entrySet()) {
            PartitionHealth p = entry.getValue();
            if (p.caughtUp()) {
                sanitized.put(entry.getKey(), new PartitionHealth(p.partitionId(), p.partitionName(),
                        p.baselineOffset(), false, 0L, p.pendingAgeSeconds(), p.oldestPendingTimeMs(),
                        p.provenOldestWriteTimeMs(), p.resumeResult()));
            } else {
                sanitized.put(entry.getKey(), p);
            }
        }
        return new StreamHealth(previous.dbName(), previous.streamName(), previous.streamId(),
                previous.sampledSuccessfully(), previous.sampleTimeMs(), previous.sampleTimeNanos(),
                previous.pendingAgeSeconds(), previous.resumeResult(), sanitized);
    }

    private static StreamHealth handleTransientSampleFailure(String dbName, String streamName, long streamId,
            Map<Long, StreamHealth> previousByStreamId, StreamPendingAgeTracker.Round ageRound) {
        ageRound.retainPreviousForStream(streamId);
        StreamHealth previous = previousByStreamId.get(streamId);
        if (previous != null && previous.sampledSuccessfully()) {
            StreamHealth sanitized = clearCaughtUpForRetainedStream(previous);
            // Keep the last successful sample's timestamps intact so expiration checks use real sample time.
            return new StreamHealth(dbName, streamName, streamId, true, sanitized.sampleTimeMs(),
                    sanitized.sampleTimeNanos(), sanitized.pendingAgeSeconds(), sanitized.resumeResult(),
                    sanitized.partitions());
        }
        return new StreamHealth(dbName, streamName, streamId, false, 0L, 0L, -1.0,
                StreamResumabilityChecker.Result.unknown(StreamResumabilityChecker.Reason.STATE_UNAVAILABLE),
                Map.of());
    }

    private static StreamHealth evaluatePartitions(String dbName, String streamName, long streamId,
            StreamResumabilityChecker.Result streamLevelResult, boolean hasChangelogTtl,
            long priorCleanupCutoffTso, boolean rejectExpiredStart, boolean isIvmStream,
            boolean mayFilterOutWrites,
            List<PartitionEvalInput> partitionInputs, long sampleTimeMs, long sampleTimeNanos,
            StreamPendingAgeTracker.Round ageRound) {
        Map<Long, PartitionHealth> partitionHealths = new LinkedHashMap<>(partitionInputs.size());
        double maxPendingAge = 0.0;
        boolean unknownAge = false;
        StreamResumabilityChecker.Result overallResume = streamLevelResult;

        for (PartitionEvalInput input : partitionInputs) {
            StreamPendingAgeTracker.AgeMeasurement age = ageRound.recordPartition(streamId, input.partitionId,
                    input.hasData, input.offset, input.historicalTso, input.endTso,
                    input.fallbackVisibleTimeMs, input.referenceTimeMs, input.caughtUpTsoTimeMs,
                    input.sampleTimeNanos);
            if (age.pendingAgeSeconds() < 0) {
                unknownAge = true;
            } else if (!unknownAge) {
                maxPendingAge = Math.max(maxPendingAge, age.pendingAgeSeconds());
            }
            StreamResumabilityChecker.Result partResume = streamLevelResult.status()
                    == StreamResumabilityChecker.Status.CANNOT_RESUME
                    ? streamLevelResult
                    : StreamResumabilityChecker.checkPartition(hasChangelogTtl, input.cutoffTso,
                            priorCleanupCutoffTso, rejectExpiredStart, isIvmStream, mayFilterOutWrites,
                            input.hasData, input.offset, input.historicalTso, input.endTso,
                            age.oldestPendingTimeMs(), age.provenOldestWriteTimeMs());
            overallResume = StreamResumabilityChecker.merge(overallResume, partResume);
            long baselineKey = StreamPendingAgeTracker.baselineKey(input.offset, input.historicalTso);
            partitionHealths.put(input.partitionId, new PartitionHealth(input.partitionId, input.partitionName,
                    baselineKey, age.caughtUp(), age.caughtUpTimeMs(), age.pendingAgeSeconds(),
                    age.oldestPendingTimeMs(), age.provenOldestWriteTimeMs(), partResume));
        }

        double streamPendingAge = unknownAge ? -1.0 : maxPendingAge;
        return new StreamHealth(dbName, streamName, streamId, true, sampleTimeMs, sampleTimeNanos,
                streamPendingAge, overallResume, partitionHealths);
    }

    public record LivePartitionDiagnostics(double pendingAgeSeconds, StreamResumabilityChecker.Result resumeResult) {
    }

    /** Compute live partition diagnostics for {@code information_schema.table_stream_consumption}. */
    public static LivePartitionDiagnostics evaluateLivePartition(long streamId, long partitionId,
            StreamResumabilityChecker.Result streamLevelResult, boolean hasChangelogTtl, Long cutoffTso,
            boolean hasData, Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs,
            long referenceTimeMs, long nowNanos, long expireNanos, ChangelogMonitorSnapshot monitorSnapshot) {
        return evaluateLivePartition(streamId, partitionId, streamLevelResult, hasChangelogTtl, cutoffTso,
                0L, true, false, false, hasData, offset, historicalTso, endTso, fallbackVisibleTimeMs,
                referenceTimeMs, nowNanos, expireNanos, monitorSnapshot);
    }

    /** Compute live partition diagnostics for {@code information_schema.table_stream_consumption}. */
    public static LivePartitionDiagnostics evaluateLivePartition(long streamId, long partitionId,
            StreamResumabilityChecker.Result streamLevelResult, boolean hasChangelogTtl, Long cutoffTso,
            long priorCleanupCutoffTso, boolean rejectExpiredStart, boolean isIvmStream,
            boolean mayFilterOutWrites,
            boolean hasData, Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs,
            long referenceTimeMs, long nowNanos, long expireNanos, ChangelogMonitorSnapshot monitorSnapshot) {
        double pendingAgeSeconds;
        long oldestPendingTimeMs = 0L;
        long provenOldestWriteTimeMs = 0L;
        if (StreamPendingAgeTracker.isCaughtUp(hasData, offset, historicalTso, endTso)) {
            pendingAgeSeconds = 0.0;
        } else {
            long observedWriteTimeMs = StreamPendingAgeTracker.tsoTimeMs(endTso, fallbackVisibleTimeMs);
            provenOldestWriteTimeMs = observedWriteTimeMs;
            if (historicalTso != null && historicalTso > 0) {
                long histTimeMs = StreamPendingAgeTracker.tsoTimeMs(historicalTso, 0L);
                oldestPendingTimeMs = histTimeMs;
                provenOldestWriteTimeMs = histTimeMs;
            } else {
                long baselineKey = StreamPendingAgeTracker.baselineKey(offset, historicalTso);
                StreamHealth streamHealth = monitorSnapshot == null ? null : monitorSnapshot.findStreamHealth(streamId);
                PartitionHealth partHealth = streamHealth == null ? null : streamHealth.partitions().get(partitionId);
                if (partHealth != null && partHealth.baselineOffset() == baselineKey) {
                    if (partHealth.provenOldestWriteTimeMs() > 0) {
                        provenOldestWriteTimeMs = observedWriteTimeMs > 0
                                ? Math.min(partHealth.provenOldestWriteTimeMs(), observedWriteTimeMs)
                                : partHealth.provenOldestWriteTimeMs();
                    }
                    if (partHealth.oldestPendingTimeMs() > 0) {
                        oldestPendingTimeMs = partHealth.oldestPendingTimeMs();
                    } else if (partHealth.caughtUp() && partHealth.caughtUpTimeMs() > 0
                            && streamHealth.isFreshAt(nowNanos, expireNanos)) {
                        oldestPendingTimeMs = observedWriteTimeMs > 0
                                ? Math.min(partHealth.caughtUpTimeMs(), observedWriteTimeMs)
                                : partHealth.caughtUpTimeMs();
                    }
                }
            }
            pendingAgeSeconds = oldestPendingTimeMs > 0
                    ? Math.max(0.0, (referenceTimeMs - oldestPendingTimeMs) / 1000.0) : -1.0;
        }
        StreamResumabilityChecker.Result resumeResult =
                streamLevelResult.status() == StreamResumabilityChecker.Status.CANNOT_RESUME
                        ? streamLevelResult
                        : StreamResumabilityChecker.checkPartition(hasChangelogTtl, cutoffTso,
                                priorCleanupCutoffTso, rejectExpiredStart, isIvmStream, mayFilterOutWrites,
                                hasData, offset, historicalTso, endTso, oldestPendingTimeMs, provenOldestWriteTimeMs);
        return new LivePartitionDiagnostics(pendingAgeSeconds, resumeResult);
    }

    private record RawPartitionInput(long partitionId, String partitionName, boolean hasData,
            Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs) {
    }

    private record PartitionEvalInput(long partitionId, String partitionName, boolean hasData,
            Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs,
            Long cutoffTso, long referenceTimeMs, long caughtUpTsoTimeMs, long sampleTimeNanos) {
    }

    private record CloudStreamMetadata(String dbName, String streamName, long streamId,
            StreamResumabilityChecker.Result streamLevelResult, boolean hasChangelogTtl, long changelogTtlSeconds,
            long priorCleanupCutoffTso, boolean rejectExpiredStart, boolean isIvmStream,
            boolean mayFilterOutWrites, long metaSnapshotNanos, Map<Long, String> partitionNames) {
    }

    private record PartitionFetchSample(Cloud.TableStreamPartitionReadStatePB state,
            long preNanos, Long preRefTso, long postWallMs, Long postRefTso) {
    }

    private record CloudFetchResult(Map<Long, PartitionFetchSample> partitionSamples,
            long sampleWallMs, long sampleNanos) {
    }
}
