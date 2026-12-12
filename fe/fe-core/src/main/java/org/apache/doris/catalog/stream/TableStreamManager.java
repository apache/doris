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
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.OlapTableStreamUpdate.PartitionUpdate;
import org.apache.doris.changelog.ChangelogMonitor;
import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.lock.MonitoredReentrantReadWriteLock;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.common.util.MetaLockUtils;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.TableStreamCleanupInfo;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TRow;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

public class TableStreamManager extends MasterDaemon implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(TableStreamManager.class);
    private static final String BASE_TABLE_NOT_FOUND_STALE_REASON = "Base table does not exist";

    @FunctionalInterface
    public interface StreamConsumptionSelector {
        // unit is null while selecting a stream, and is set after its base-table partitions are known.
        boolean test(String dbName, String streamName, long streamId, String unit);

        // Callers override this to skip partition snapshots when no UNIT predicate exists.
        default boolean hasUnitFilter() {
            return true;
        }
    }

    @SerializedName(value = "dbStreamMap")
    private Map<Long, Set<Long>> dbStreamMap;
    protected MonitoredReentrantReadWriteLock rwLock;

    public TableStreamManager() {
        super("table-stream-manager", Config.table_stream_partition_offset_cleanup_interval_second * 1000L);
        this.rwLock = new MonitoredReentrantReadWriteLock(true);
        this.dbStreamMap = new HashMap<>();
    }

    @Override
    protected void runAfterCatalogReady() {
        if (Config.enable_table_stream) {
            cleanupStalePartitionOffsets();
        }
    }

    public void addTableStream(BaseTableStream stream) {
        rwLock.writeLock().lock();
        try {
            dbStreamMap.computeIfAbsent(stream.getDatabase().getId(), k -> new HashSet<>()).add(stream.getId());
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void removeTableStream(BaseTableStream stream) {
        rwLock.writeLock().lock();
        try {
            Optional.ofNullable(dbStreamMap.get(stream.getDatabase().getId()))
                    .ifPresent(set -> set.remove(stream.getId()));
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void removeStaleDbAndStream(List<Long> staleDbIds, List<Pair<Long, Long>> staleStreamIds) {
        if (staleStreamIds.isEmpty() && staleDbIds.isEmpty()) {
            return;
        }
        rwLock.writeLock().lock();
        try {
            staleDbIds.forEach(dbId -> dbStreamMap.remove(dbId));
            staleStreamIds.forEach(
                    pair -> Optional.ofNullable(dbStreamMap.get(pair.first))
                            .ifPresent(set -> set.remove(pair.second))
            );
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public void write(DataOutput out) throws IOException {
        String json = GsonUtils.GSON.toJson(this);
        Text.writeString(out, json);
    }

    public static TableStreamManager read(DataInput in) throws IOException {
        String json = Text.readString(in);
        return GsonUtils.GSON.fromJson(json, TableStreamManager.class);
    }

    public Set<Long> getTableStreamIds(DatabaseIf db) {
        Set<Long> result = new HashSet<>();
        rwLock.readLock().lock();
        try {
            result.addAll(dbStreamMap.getOrDefault(db.getId(), new HashSet<>()));
        } finally {
            rwLock.readLock().unlock();
        }
        return result;
    }

    public List<Cloud.TableStreamIdentityPB> getCloudTableStreamsForBaseTable(
            long baseDbId, long baseTableId) {
        List<Cloud.TableStreamIdentityPB> identities = new ArrayList<>();
        for (Map.Entry<Long, Set<Long>> entry : copyDbStreamMap().entrySet()) {
            Optional<Database> streamDb = Env.getCurrentInternalCatalog().getDb(entry.getKey());
            if (!streamDb.isPresent()) {
                continue;
            }
            for (Long streamId : entry.getValue()) {
                Optional<Table> table = streamDb.get().getTable(streamId);
                if (!table.isPresent() || !(table.get() instanceof OlapTableStream)) {
                    continue;
                }
                OlapTableStream stream = (OlapTableStream) table.get();
                if (stream.getBaseTableInfo().getDbId() == baseDbId
                        && stream.getBaseTableInfo().getTableId() == baseTableId) {
                    identities.add(Cloud.TableStreamIdentityPB.newBuilder()
                            .setBaseDbId(baseDbId)
                            .setBaseTableId(baseTableId)
                            .setStreamDbId(entry.getKey())
                            .setStreamId(streamId)
                            .build());
                }
            }
        }
        identities.sort((left, right) -> Long.compare(left.getStreamId(), right.getStreamId()));
        return identities;
    }

    public void cleanupStalePartitionOffsets() {
        List<Long> staleDbIds = new ArrayList<>();
        List<Pair<Long, Long>> staleStreamIds = new ArrayList<>();
        List<EditLogItem> editLogItems = new ArrayList<>();
        for (Map.Entry<Long, Set<Long>> entry : copyDbStreamMap().entrySet()) {
            Optional<Database> db = Env.getCurrentInternalCatalog().getDb(entry.getKey());
            if (!db.isPresent()) {
                staleDbIds.add(entry.getKey());
                continue;
            }
            for (Long tableId : entry.getValue()) {
                Optional<Table> table = db.get().getTable(tableId);
                if (!table.isPresent()) {
                    staleStreamIds.add(Pair.of(db.get().getId(), tableId));
                    continue;
                }
                if (!(table.get() instanceof OlapTableStream)) {
                    staleStreamIds.add(Pair.of(db.get().getId(), tableId));
                    continue;
                }
                cleanupStalePartitionOffsets((OlapTableStream) table.get()).ifPresent(editLogItems::add);
            }
        }
        removeStaleDbAndStream(staleDbIds, staleStreamIds);
        if (!staleDbIds.isEmpty() || !staleStreamIds.isEmpty()) {
            editLogItems.add(Env.getCurrentEnv().getEditLog().logTableStreamCleanup(
                    new TableStreamCleanupInfo(Collections.emptyList(), staleDbIds, staleStreamIds)));
        }
        editLogItems.forEach(EditLogItem::await);
    }

    private Optional<EditLogItem> cleanupStalePartitionOffsets(OlapTableStream stream) {
        if (!stream.tryReadLock(Table.TRY_LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("skip cleaning stream {} because stream read lock is busy", stream.getName());
            }
            return Optional.empty();
        }
        // stream read lock is held
        OlapTable baseTable;
        try {
            if (stream.isDisabled() || stream.isStale()) {
                return Optional.empty();
            }
            baseTable = stream.getBaseTableNullable();
            if (baseTable == null) {
                return Optional.empty();
            }
        } finally {
            stream.readUnlock();
        }
        // stream read lock is released
        if (!baseTable.tryReadLock(Table.TRY_LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("skip cleaning stream {} because base table {} read lock is busy",
                        stream.getName(), baseTable.getName());
            }
            return Optional.empty();
        }
        Set<Long> stalePartitionIds;
        EditLogItem editLogItem;
        try {
            if (baseTable.isDropped) {
                return Optional.empty();
            }
            Set<Long> validPartitionIds = new HashSet<>(baseTable.getPartitionIds());
            while (DebugPointUtil.getDebugParamOrDefault(
                    "TableStreamManager.cleanupStalePartitionOffsets.blockAfterPartitionSnapshot", -1L)
                    == stream.getId()) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            }
            if (!stream.tryWriteLockIfExist(Table.TRY_LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("skip cleaning stream {} because it is busy or dropped", stream.getName());
                }
                return Optional.empty();
            }
            try {
                if (stream.isDisabled() || stream.isStale()) {
                    return Optional.empty();
                }
                stalePartitionIds = stream.unprotectedCollectStalePartitionOffsetIds(validPartitionIds);
                if (stalePartitionIds.isEmpty()) {
                    return Optional.empty();
                }
                stream.unprotectedPrunePartitionOffsets(stalePartitionIds);
                TableStreamCleanupInfo.PartitionOffsetPruneEntry pruneEntry =
                        new TableStreamCleanupInfo.PartitionOffsetPruneEntry(
                                stream.getDatabase().getId(), stream.getId(), stalePartitionIds);
                editLogItem = Env.getCurrentEnv().getEditLog().logTableStreamCleanup(
                        new TableStreamCleanupInfo(Collections.singletonList(pruneEntry)));
            } finally {
                stream.writeUnlock();
            }
        } finally {
            baseTable.readUnlock();
        }
        LOG.info("cleaned {} stale partition offset entries from stream {}.{} ({})",
                stalePartitionIds.size(), stream.getDatabase().getFullName(), stream.getName(), stream.getId());
        return Optional.of(editLogItem);
    }

    public void replayTableStreamCleanup(TableStreamCleanupInfo info) {
        if (info == null) {
            return;
        }
        for (TableStreamCleanupInfo.PartitionOffsetPruneEntry entry : info.getEntries()) {
            replayPrunePartitionOffset(entry);
        }
        removeStaleDbAndStream(info.getStaleDbIds(), info.getStaleStreamIds());
    }

    private void replayPrunePartitionOffset(TableStreamCleanupInfo.PartitionOffsetPruneEntry entry) {
        if (entry == null || entry.getPartitionIds() == null || entry.getPartitionIds().isEmpty()) {
            return;
        }
        Optional<Database> db = Env.getCurrentInternalCatalog().getDb(entry.getDbId());
        if (!db.isPresent()) {
            LOG.info("skip replay pruning partition offsets because db {} does not exist", entry.getDbId());
            return;
        }
        Optional<Table> table = db.get().getTable(entry.getStreamId());
        if (!table.isPresent()) {
            LOG.info("skip replay pruning partition offsets because stream {}.{} does not exist",
                    entry.getDbId(), entry.getStreamId());
            return;
        }
        if (!(table.get() instanceof OlapTableStream)) {
            LOG.info("skip replay pruning partition offsets because table {}.{} is not an olap table stream",
                    entry.getDbId(), entry.getStreamId());
            return;
        }
        OlapTableStream stream = (OlapTableStream) table.get();
        if (!stream.writeLockIfExist()) {
            LOG.warn("stream {}.{} write lock acquire failed", db.get().getFullName(), stream.getName());
            return;
        }
        try {
            stream.unprotectedPrunePartitionOffsets(entry.getPartitionIds());
        } finally {
            stream.writeUnlock();
        }
    }

    /** The pending update owns the complete offset/count tuple before the Cloud commit RPC. */
    public OlapTableStreamUpdate prepareStreamUpdate(long dbId, long streamId, Map<Long, Long> offsets) {
        Map<Long, PartitionUpdate> partitions = Maps.newHashMapWithExpectedSize(offsets.size());
        offsets.forEach((id, offset) ->
                partitions.put(id, new PartitionUpdate(null, PartitionStreamState.initial().atOffset(offset))));
        OlapTableStreamUpdate update = new OlapTableStreamUpdate(partitions);
        OlapTableStream stream = findOlapTableStream(dbId, streamId);
        if (stream != null) {
            stream.unprotectedPrepareStreamUpdate(update);
        }
        return update;
    }

    private OlapTableStream findOlapTableStream(long dbId, long streamId) {
        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbId);
        Table table = db == null ? null : db.getTableNullable(streamId);
        return table instanceof OlapTableStream ? (OlapTableStream) table : null;
    }

    public Map<Long, Set<Long>> copyDbStreamMap() {
        Map<Long, Set<Long>> copiedMap = new HashMap<>();
        rwLock.readLock().lock();
        try {
            for (Map.Entry<Long, Set<Long>> e : dbStreamMap.entrySet()) {
                copiedMap.put(e.getKey(), new HashSet<>(e.getValue()));
            }
        } finally {
            rwLock.readLock().unlock();
        }
        return copiedMap;
    }

    public void fillTableStreamValuesMetadataResult(List<TRow> dataBatch) {
        for (Map.Entry<Long, Set<Long>> entry : copyDbStreamMap().entrySet()) {
            Optional<Database> db = Env.getCurrentInternalCatalog().getDb(entry.getKey());
            if (db.isPresent()) {
                for (Long tableId : entry.getValue()) {
                    Optional<Table> table = db.get().getTable(tableId);
                    if (!table.isPresent()) {
                        if (LOG.isDebugEnabled()) {
                            LOG.warn("invalid stream id: {}, db: {}", tableId, db.get().getFullName());
                        }
                        continue;
                    }
                    if (!(table.get() instanceof BaseTableStream)) {
                        LOG.warn("invalid not table stream type table: {}", table.get().getName());
                        continue;
                    }
                    BaseTableStream stream = (BaseTableStream) table.get();
                    if (stream.readLockIfExist()) {
                        try {
                            TRow trow = new TRow();
                            // DB_NAME
                            trow.addToColumnValue(new TCell().setStringVal(stream.getDatabase().getFullName()));
                            // STREAM_NAME
                            trow.addToColumnValue(new TCell().setStringVal(stream.getName()));
                            // STREAM_ID
                            trow.addToColumnValue(new TCell().setLongVal(stream.getId()));
                            // STREAM_TYPE
                            trow.addToColumnValue(new TCell().setStringVal(stream.getTableStreamType()));
                            // CONSUME_TYPE
                            trow.addToColumnValue(new TCell().setStringVal(stream.getScanTypeString()));
                            // STREAM_COMMENT
                            trow.addToColumnValue(new TCell().setStringVal(stream.getComment()));
                            TableIf baseTable = stream.getBaseTableNullable();
                            boolean baseTableExists = baseTable != null;
                            if (!baseTableExists) {
                                // BASE_TABLE_NAME
                                trow.addToColumnValue(new TCell().setStringVal("N/A"));
                                // BASE_TABLE_DB
                                trow.addToColumnValue(new TCell().setStringVal("N/A"));
                                // BASE_TABLE_CTL
                                trow.addToColumnValue(new TCell().setStringVal("N/A"));
                                // BASE_TABLE_TYPE
                                trow.addToColumnValue(new TCell().setStringVal("N/A"));
                            } else {
                                List<String> baseTableQualifiers = baseTable.getFullQualifiers();
                                // BASE_TABLE_NAME
                                trow.addToColumnValue(new TCell().setStringVal(baseTableQualifiers.get(2)));
                                // BASE_TABLE_DB
                                trow.addToColumnValue(new TCell().setStringVal(baseTableQualifiers.get(1)));
                                // BASE_TABLE_CTL
                                trow.addToColumnValue(new TCell().setStringVal(baseTableQualifiers.get(0)));
                                // BASE_TABLE_TYPE
                                trow.addToColumnValue(new TCell().setStringVal(baseTable.getType().name()));
                            }
                            // ENABLED
                            trow.addToColumnValue(
                                    new TCell().setBoolVal(baseTableExists && !stream.isDisabled()));
                            // IS_STALE
                            trow.addToColumnValue(new TCell().setBoolVal(!baseTableExists || stream.isStale()));
                            // STALE_REASON
                            trow.addToColumnValue(new TCell().setStringVal(baseTableExists
                                    ? stream.getStaleReason() : BASE_TABLE_NOT_FOUND_STALE_REASON));
                            dataBatch.add(trow);
                        } finally {
                            stream.readUnlock();
                        }
                    }
                }
            }
        }
    }

    public void fillStreamConsumptionValuesMetadataResult(List<TRow> dataBatch) throws UserException {
        fillStreamConsumptionValuesMetadataResult(dataBatch, null, false);
    }

    public void fillStreamConsumptionValuesMetadataResult(List<TRow> dataBatch,
            StreamConsumptionSelector selector) throws UserException {
        fillStreamConsumptionValuesMetadataResult(dataBatch, selector, false);
    }

    public void fillStreamConsumptionValuesMetadataResult(List<TRow> dataBatch,
            StreamConsumptionSelector selector, boolean includeMonitoringColumns) throws UserException {
        if (Config.isCloudMode()) {
            fillCloudStreamConsumptionValuesMetadataResult(dataBatch, selector, includeMonitoringColumns);
            return;
        }
        fillLocalStreamConsumptionValuesMetadataResult(dataBatch, selector, includeMonitoringColumns);
    }

    private void fillLocalStreamConsumptionValuesMetadataResult(List<TRow> dataBatch,
            StreamConsumptionSelector selector, boolean includeMonitoringColumns) {
        Env env = Env.getCurrentEnv();
        long expireNanos = includeMonitoringColumns ? ChangelogMonitor.getSnapshotExpireNanos() : 0L;
        // Resolve registered streams and apply stream-level predicates before taking metadata locks.
        for (Map.Entry<Long, Set<Long>> entry : copyDbStreamMap().entrySet()) {
            Optional<Database> db = Env.getCurrentInternalCatalog().getDb(entry.getKey());
            if (db.isPresent()) {
                for (Long tableId : entry.getValue()) {
                    Optional<Table> table = db.get().getTable(tableId);
                    if (!table.isPresent()) {
                        if (LOG.isDebugEnabled()) {
                            LOG.warn("invalid stream id: {}, db: {}", tableId, db.get().getFullName());
                        }
                        continue;
                    }
                    Preconditions.checkArgument(table.get() instanceof OlapTableStream);
                    OlapTableStream stream = (OlapTableStream) table.get();
                    String dbName = db.get().getFullName();
                    String streamName = stream.getName();
                    long streamId = stream.getId();
                    if (selector != null && !selector.test(dbName, streamName, streamId, null)) {
                        continue;
                    }
                    OlapTableStream.LocalStreamConsumptionSnapshot snapshot =
                            stream.snapshotLocalStreamConsumption(includeMonitoringColumns);
                    if (snapshot != null) {
                        // Refresh TSO, clocks, and monitor snapshot after releasing per-stream metadata locks
                        // so lock contention on prior streams never produces stale cutoffs or bypassed freshness.
                        Long referenceTso = includeMonitoringColumns
                                ? OlapStreamMonitorCollector.getReferenceTso(env) : null;
                        long referenceTimeMs = includeMonitoringColumns
                                ? OlapStreamMonitorCollector.resolveReferenceTimeMs(
                                        referenceTso, System.currentTimeMillis()) : 0L;
                        long nowNanos = includeMonitoringColumns ? System.nanoTime() : 0L;
                        ChangelogMonitorSnapshot monitorSnapshot = includeMonitoringColumns
                                && env.getChangelogMonitor() != null
                                ? env.getChangelogMonitor().getSnapshot() : null;
                        snapshot.appendRows(dataBatch, dbName, streamName, selector, includeMonitoringColumns,
                                referenceTso, referenceTimeMs, nowNanos, expireNanos, monitorSnapshot);
                    }
                }
            }
        }
    }

    private void fillCloudStreamConsumptionValuesMetadataResult(List<TRow> dataBatch,
            StreamConsumptionSelector selector, boolean includeMonitoringColumns) throws UserException {
        Map<Cloud.TableStreamIdentityPB, CloudStreamConsumptionSnapshot> snapshots = new LinkedHashMap<>();
        // Resolve registered streams and apply stream-level predicates before taking metadata locks.
        for (Map.Entry<Long, Set<Long>> entry : copyDbStreamMap().entrySet()) {
            Optional<Database> db = Env.getCurrentInternalCatalog().getDb(entry.getKey());
            if (!db.isPresent()) {
                continue;
            }
            for (Long tableId : entry.getValue()) {
                Optional<Table> table = db.get().getTable(tableId);
                if (!table.isPresent()) {
                    continue;
                }
                Preconditions.checkArgument(table.get() instanceof OlapTableStream);
                OlapTableStream stream = (OlapTableStream) table.get();
                if (selector != null
                        && !selector.test(db.get().getFullName(), stream.getName(), stream.getId(), null)) {
                    continue;
                }
                OlapTable baseTable = stream.getBaseTableNullable();
                if (baseTable == null) {
                    continue;
                }
                List<Table> tablesToLock = OlapStreamMonitorCollector.orderTablesById(stream, baseTable);
                MetaLockUtils.readLockTables(tablesToLock);
                Cloud.TableStreamIdentityPB identity;
                CloudStreamConsumptionSnapshot snapshot;
                try {
                    if (stream.isDropped || baseTable.isDropped) {
                        continue;
                    }
                    // Snapshot partition identities under lock; authoritative consumption state lives in MetaService.
                    Map<Long, String> partitionNames = new LinkedHashMap<>();
                    baseTable.getPartitions().stream()
                            .forEach(partition -> partitionNames.put(partition.getId(), partition.getName()));
                    if (partitionNames.isEmpty()) {
                        continue;
                    }
                    identity = Cloud.TableStreamIdentityPB.newBuilder()
                            .setBaseDbId(stream.getBaseTableInfo().getDbId())
                            .setBaseTableId(stream.getBaseTableInfo().getTableId())
                            .setStreamDbId(entry.getKey())
                            .setStreamId(stream.getId())
                            .build();
                    StreamResumabilityChecker.Result streamLevel = includeMonitoringColumns
                            ? StreamResumabilityChecker.checkStreamLevel(stream, baseTable)
                            : StreamResumabilityChecker.Result.resumable();
                    boolean hasChangelogTtl = includeMonitoringColumns && baseTable.hasChangelogTtl();
                    long changelogTtlSeconds = hasChangelogTtl
                            ? baseTable.getChangelogConfig().getTtlSeconds() : 0L;
                    long priorCleanupCutoffTso = hasChangelogTtl
                            ? baseTable.getChangelogConfig().getPriorCleanupCutoffTso() : 0L;
                    long changelogConfigVersion = includeMonitoringColumns
                            ? baseTable.getChangelogConfig().getConfigVersion() : 0L;
                    boolean isIvmStream = includeMonitoringColumns
                            && StreamResumabilityChecker.isIvmStream(stream, baseTable);
                    boolean rejectExpiredStart = !includeMonitoringColumns
                            || StreamResumabilityChecker.rejectsExpiredStart(stream, baseTable);
                    boolean mayFilterOutWrites = includeMonitoringColumns
                            && StreamResumabilityChecker.mayFilterOutWrites(stream, baseTable);
                    snapshot = new CloudStreamConsumptionSnapshot(db.get().getFullName(), stream.getName(),
                            stream.getId(), baseTable, streamLevel, hasChangelogTtl, changelogTtlSeconds,
                            priorCleanupCutoffTso, changelogConfigVersion, rejectExpiredStart, isIvmStream,
                            mayFilterOutWrites, partitionNames);
                } finally {
                    MetaLockUtils.readUnlockTables(tablesToLock);
                }
                // Evaluate UNIT expressions after unlocking, then retain only selected units in the global map.
                if (selector != null && selector.hasUnitFilter()) {
                    snapshot = snapshot.selectUnits(selector);
                    if (snapshot == null) {
                        continue;
                    }
                }
                CloudStreamConsumptionSnapshot previous = snapshots.put(identity, snapshot);
                Preconditions.checkState(previous == null,
                        "Duplicate Cloud Table Stream identity %s", identity);
            }
        }
        if (snapshots.isEmpty()) {
            return;
        }

        // Fetch authoritative states for selected units in one batch, then materialize the result rows.
        Map<Cloud.TableStreamIdentityPB, Set<Long>> requestedPartitions = new LinkedHashMap<>();
        snapshots.forEach((identity, snapshot) ->
                requestedPartitions.put(identity, snapshot.partitionNames.keySet()));
        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> readStates =
                CloudTableStreamReadStateHelper.getReadStates(requestedPartitions);
        Long referenceTso = includeMonitoringColumns
                ? OlapStreamMonitorCollector.getReferenceTso(Env.getCurrentEnv()) : null;
        long referenceTimeMs = includeMonitoringColumns
                ? OlapStreamMonitorCollector.resolveReferenceTimeMs(referenceTso, System.currentTimeMillis()) : 0L;
        long nowNanos = includeMonitoringColumns ? System.nanoTime() : 0L;
        long expireNanos = includeMonitoringColumns ? ChangelogMonitor.getSnapshotExpireNanos() : 0L;
        ChangelogMonitorSnapshot monitorSnapshot = includeMonitoringColumns
                && Env.getCurrentEnv().getChangelogMonitor() != null
                ? Env.getCurrentEnv().getChangelogMonitor().getSnapshot() : null;
        for (Map.Entry<Cloud.TableStreamIdentityPB, CloudStreamConsumptionSnapshot> entry
                : snapshots.entrySet()) {
            entry.getValue().fillRows(readStates.get(entry.getKey()), dataBatch,
                    includeMonitoringColumns, referenceTso, referenceTimeMs, nowNanos, expireNanos, monitorSnapshot);
        }
    }

    private static class CloudStreamConsumptionSnapshot {
        private final String dbName;
        private final String streamName;
        private final long streamId;
        private final OlapTable baseTable;
        private final StreamResumabilityChecker.Result streamLevel;
        private final boolean hasChangelogTtl;
        private final long changelogTtlSeconds;
        private final long priorCleanupCutoffTso;
        private final long changelogConfigVersion;
        private final boolean rejectExpiredStart;
        private final boolean isIvmStream;
        private final boolean mayFilterOutWrites;
        private final Map<Long, String> partitionNames;

        private CloudStreamConsumptionSnapshot(String dbName, String streamName, long streamId,
                OlapTable baseTable, StreamResumabilityChecker.Result streamLevel, boolean hasChangelogTtl,
                long changelogTtlSeconds, long priorCleanupCutoffTso, long changelogConfigVersion,
                boolean rejectExpiredStart, boolean isIvmStream, boolean mayFilterOutWrites,
                Map<Long, String> partitionNames) {
            this.dbName = dbName;
            this.streamName = streamName;
            this.streamId = streamId;
            this.baseTable = baseTable;
            this.streamLevel = streamLevel;
            this.hasChangelogTtl = hasChangelogTtl;
            this.changelogTtlSeconds = changelogTtlSeconds;
            this.priorCleanupCutoffTso = priorCleanupCutoffTso;
            this.changelogConfigVersion = changelogConfigVersion;
            this.rejectExpiredStart = rejectExpiredStart;
            this.isIvmStream = isIvmStream;
            this.mayFilterOutWrites = mayFilterOutWrites;
            this.partitionNames = Collections.unmodifiableMap(partitionNames);
        }

        private CloudStreamConsumptionSnapshot selectUnits(StreamConsumptionSelector selector) {
            Map<Long, String> selectedPartitions = new LinkedHashMap<>();
            for (Map.Entry<Long, String> entry : partitionNames.entrySet()) {
                if (selector.test(dbName, streamName, streamId, entry.getValue())) {
                    selectedPartitions.put(entry.getKey(), entry.getValue());
                }
            }
            return selectedPartitions.isEmpty()
                    ? null
                    : new CloudStreamConsumptionSnapshot(dbName, streamName, streamId, baseTable,
                            streamLevel, hasChangelogTtl, changelogTtlSeconds, priorCleanupCutoffTso,
                            changelogConfigVersion, rejectExpiredStart, isIvmStream, mayFilterOutWrites,
                            selectedPartitions);
        }

        private void fillRows(Map<Long, Cloud.TableStreamPartitionReadStatePB> partitionStates,
                List<TRow> dataBatch, boolean includeMonitoringColumns, Long referenceTso, long nowMs,
                long nowNanos, long expireNanos, ChangelogMonitorSnapshot monitorSnapshot) throws UserException {
            boolean ttlMetadataChanged = includeMonitoringColumns && (baseTable == null || baseTable.isDropped
                    || baseTable.getChangelogConfig().getConfigVersion() != changelogConfigVersion);
            Long cutoffTso = includeMonitoringColumns && !ttlMetadataChanged
                    ? OlapStreamMonitorCollector.calculateCutoffTso(hasChangelogTtl, changelogTtlSeconds, referenceTso)
                    : null;
            for (Map.Entry<Long, String> entry : partitionNames.entrySet()) {
                Cloud.TableStreamPartitionReadStatePB state = partitionStates.get(entry.getKey());
                if (!state.hasOffsetState() || !state.hasEndTso() || !state.hasVisibleVersion()) {
                    throw new UserException("MetaService returned incomplete Cloud Table Stream partition state");
                }
                TRow row = new TRow();
                row.addToColumnValue(new TCell().setStringVal(dbName));
                row.addToColumnValue(new TCell().setStringVal(streamName));
                row.addToColumnValue(new TCell().setLongVal(streamId));
                row.addToColumnValue(new TCell().setStringVal(entry.getValue()));
                Long offset = null;
                Long historicalTso = null;
                boolean hasData = state.getVisibleVersion() > Partition.PARTITION_INIT_VERSION;
                if (state.getOffsetState()
                        == Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN) {
                    row.addToColumnValue(new TCell().setStringVal("N/A"));
                    row.addToColumnValue(new TCell().setStringVal(hasData ? "N/A" : "0"));
                    row.addToColumnValue(new TCell().setLongVal(-1));
                } else {
                    if (!state.hasOffsetTso()) {
                        throw new UserException("MetaService returned a Cloud Table Stream state without Offset TSO");
                    }
                    if (state.getOffsetState()
                            == Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING) {
                        historicalTso = state.getOffsetTso();
                    } else {
                        offset = state.getOffsetTso();
                    }
                    row.addToColumnValue(new TCell().setStringVal(String.valueOf(state.getOffsetTso())));
                    row.addToColumnValue(new TCell().setStringVal(
                            String.valueOf(state.getEndTso() - state.getOffsetTso())));
                    row.addToColumnValue(new TCell().setLongVal(
                            state.hasLastConsumptionTimeMs() ? state.getLastConsumptionTimeMs() : -1));
                }
                if (includeMonitoringColumns) {
                    OlapStreamMonitorCollector.LivePartitionDiagnostics diagnostics =
                            OlapStreamMonitorCollector.evaluateLivePartition(streamId, entry.getKey(),
                                    streamLevel, hasChangelogTtl, cutoffTso, priorCleanupCutoffTso,
                                    rejectExpiredStart, isIvmStream, mayFilterOutWrites, hasData,
                                    offset, historicalTso, state.getEndTso(), 0L, nowMs, nowNanos, expireNanos,
                                    monitorSnapshot);
                    StreamResumabilityChecker.Result resumeResult = ttlMetadataChanged
                            ? StreamResumabilityChecker.Result.unknown(
                                    StreamResumabilityChecker.Reason.STATE_UNAVAILABLE)
                            : diagnostics.resumeResult();
                    row.addToColumnValue(new TCell().setDoubleVal(diagnostics.pendingAgeSeconds()));
                    row.addToColumnValue(new TCell().setLongVal(resumeResult.status().code()));
                    row.addToColumnValue(new TCell().setStringVal(resumeResult.reason().code()));
                }
                dataBatch.add(row);
            }
        }
    }

    @Override
    public void gsonPostProcess() throws IOException {
        this.rwLock = new MonitoredReentrantReadWriteLock(true);
        this.intervalMs = Config.table_stream_partition_offset_cleanup_interval_second * 1000L;
    }
}
