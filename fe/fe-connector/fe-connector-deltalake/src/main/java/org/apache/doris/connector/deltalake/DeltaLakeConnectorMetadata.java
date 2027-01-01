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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.NamedColumnHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.thrift.THiveTable;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import io.delta.kernel.Snapshot;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;

final class DeltaLakeConnectorMetadata implements ConnectorMetadata {
    static final String READ_MODE = "deltalake.read-mode";
    static final String TABLE_ID = "deltalake.table-id";
    static final String SNAPSHOT_TABLE_ID = "deltalake.snapshot-table-id";
    private final DeltaLakeRuntime runtime;
    private final DeltaLakeCatalogProperties properties;
    private final DeltaLakeSnapshotCache snapshots;
    private final DeltaLakeStatisticsCache statistics;
    private final DeltaLakePartitionFreshness freshness;
    private final CatalogMetaCache metaCache;
    private DeltaLakeCreation createdByStatement;

    DeltaLakeConnectorMetadata(DeltaLakeRuntime runtime, DeltaLakeCatalogProperties properties,
            DeltaLakeSnapshotCache snapshots, DeltaLakeStatisticsCache statistics,
            DeltaLakePartitionFreshness freshness, CatalogMetaCache metaCache) {
        this.runtime = runtime;
        this.properties = properties;
        this.snapshots = snapshots;
        this.statistics = statistics;
        this.freshness = freshness;
        this.metaCache = metaCache;
    }

    @Override
    public boolean supportsCastPredicatePushdown(ConnectorSession session) {
        // CAST(123.45 AS BIGINT) matches 123. The unwrapped decimal predicate would skip its file.
        return false;
    }

    @Override
    public List<String> listDatabaseNames(ConnectorSession session) {
        return runtime.execute(runtime.resolver::listDatabases);
    }

    @Override
    public boolean databaseExists(ConnectorSession session, String database) {
        return listDatabaseNames(session).contains(database);
    }

    @Override
    public ConnectorTransaction beginTransaction(ConnectorSession session) {
        DeltaLakeConnectorTransaction txn = new DeltaLakeConnectorTransaction(
                session.allocateTransactionId(), runtime, session.getQueryId());
        DeltaOptimizePlanner.consumeStashedPlan(session).ifPresent(plan -> {
            var storage = runtime.execute(() -> runtime.writeStorage(plan.table().reference()));
            txn.beginOptimize(plan, storage,
                    () -> metaCache.invalidateTable(plan.table().getDatabase(), plan.table().getTable()));
        });
        return txn;
    }

    @Override
    public void validateRowLevelDmlMode(ConnectorSession session, ConnectorTableHandle handle,
            WriteOperation operation) {
        rowChangeSnapshot(session, (DeltaLakeTableHandle) handle, operation);
    }

    private Snapshot rowChangeSnapshot(ConnectorSession session, DeltaLakeTableHandle table,
            WriteOperation operation) {
        if (!DeltaLakeWritePlanProvider.isRowChange(operation)) {
            throw new DorisConnectorException("Unsupported Delta Lake row operation: " + operation);
        }
        if (table.kind() != DeltaLakeTableKind.DATA || table.isTimeTravel()) {
            throw new DorisConnectorException("Delta Lake only supports " + operation + " on a current data table");
        }
        var registration = runtime.resolver instanceof DeltaLakeGlueCatalog glue
                ? runtime.execute(() -> glue.registrationForDelete(table)) : null;
        Snapshot base = DeltaLakeWritePlanProvider.pinnedSnapshot(session, table, runtime, metaCache);
        DeltaKernelCompat.validateRowChange(base, properties.getCatalogType(), operation);
        var scan = DeltaLakeStatementScope.beginRowChange(session, table, runtime, base, operation);
        if (registration != null) {
            scan.checkRegistration(registration);
        }
        return base;
    }

    @Override
    public OptionalLong deleteUsingMetadata(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> predicate, String boundWriteMetadataIdentity, BooleanSupplier isCancelled) {
        if (predicate.isEmpty()) {
            return OptionalLong.empty();
        }
        var table = (DeltaLakeTableHandle) handle;
        Snapshot base = rowChangeSnapshot(session, table, WriteOperation.DELETE);
        DeltaLakeWritePlanProvider.verifyBinding(table, base, boundWriteMetadataIdentity);
        var proof = new DeltaLakeMetadataDelete(base, DeltaLakePartitionValues.sessionZone(session), predicate.get());
        var scan = DeltaLakeStatementScope.deleteScan(session, table, runtime);
        scan.recordPredicate(proof);
        var selection = runtime.execute(() -> DeltaKernelCompat.metadataDelete(runtime.engine(table.reference()),
                base, proof, isCancelled));
        if (selection.isEmpty()) {
            return OptionalLong.empty();
        }
        var removals = selection.get();
        removals.checkCancelled();
        if (removals.isEmpty()) {
            return OptionalLong.of(0);
        }
        // This statement has no coordinator or BE transaction. Once publication starts even an
        // unknown result must propagate to the caller, never trigger a second row-level DELETE.
        try (var txn = new DeltaLakeConnectorTransaction(0, runtime, session.getQueryId())) {
            var storage = runtime.execute(() -> runtime.writeStorage(table.reference()));
            txn.beginMetadataDelete(base, removals, table, storage, scan,
                    DeltaLakeStatementScope.readFence(session, table, runtime),
                    () -> metaCache.invalidateTable(table.getDatabase(), table.getTable()));
            txn.commit();
            return OptionalLong.of(txn.getUpdateCnt());
        }
    }

    @Override
    public void validateStaticPartitionColumns(ConnectorSession session, ConnectorTableHandle handle,
            List<String> names) {
        Snapshot snapshot = DeltaLakeWritePlanProvider.pinnedSnapshot(session, (DeltaLakeTableHandle) handle,
                runtime, metaCache);
        names.forEach(name -> DeltaLakeWritePlanProvider.partitionColumn(snapshot, name));
    }

    @Override
    public void validateWritePartitionNames(ConnectorSession session, ConnectorTableHandle handle,
            List<String> names) {
        if (!names.isEmpty()) {
            throw new DorisConnectorException("Delta Lake INSERT requires partition column values");
        }
    }

    @Override
    public void createDatabase(ConnectorSession session, String database, Map<String, String> databaseProperties) {
        ddl("CREATE DATABASE", () -> runtime.resolver.createDatabase(database, databaseProperties));
        metaCache.invalidateDatabase(database);
    }

    @Override
    public void dropDatabase(ConnectorSession session, String database, boolean ifExists, boolean force) {
        ddl("DROP DATABASE", () -> runtime.resolver.dropDatabase(database, ifExists, force));
        metaCache.invalidateDatabase(database);
    }

    @Override
    public void createTable(ConnectorSession session, ConnectorCreateTableRequest request) {
        createdByStatement = null;
        if (!properties.useBinaryCollation()
                && request.getProperties().keySet().stream().anyMatch(DeltaLakeCollations::isProperty)) {
            throw new DorisConnectorException("Creating collated Delta strings requires "
                    + DeltaLakeCatalogProperties.COLLATION_MODE + "=utf8_binary");
        }
        ddl("CREATE TABLE", () -> createdByStatement = runtime.resolver.createTable(runtime.engine, request)
                .orElse(null));
        metaCache.invalidateTable(request.getDbName(), request.getTableName());
    }

    @Override
    public Optional<ConnectorTableHandle> getTableHandleForDdl(ConnectorSession session, String database,
            String table) {
        if (createdByStatement != null && createdByStatement.database().equals(database)
                && createdByStatement.table().equals(table)) {
            return Optional.of(createdByStatement);
        }
        return getTableHandle(session, database, table);
    }

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
        if (handle instanceof DeltaLakeCreation receipt) {
            Throwable failure = null;
            try {
                ddl("roll back CREATE TABLE AS SELECT", () -> runtime.resolver.rollbackCreate(runtime.engine, receipt));
            } catch (RuntimeException | Error original) {
                failure = original;
                throw original;
            } finally {
                try {
                    metaCache.invalidateTable(receipt.database(), receipt.table());
                } catch (RuntimeException invalidation) {
                    if (failure == null) {
                        throw invalidation;
                    }
                    failure.addSuppressed(invalidation);
                }
            }
            return;
        }
        DeltaLakeTableHandle table = dataTable(handle);
        ddl("DROP TABLE", () -> runtime.resolver.dropTable(runtime.engine, table));
        metaCache.invalidateTable(table.getDatabase(), table.getTable());
    }

    @Override
    public String getTableComment(ConnectorSession session, String database, String table) {
        return getTableHandle(session, database, table)
                .map(handle -> runtime.execute(() -> DeltaKernelCompat.tableDescription(
                        ((DeltaLakeTableHandle) handle).snapshot(runtime)))).orElse("");
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle handle, ConnectorColumn column,
            ConnectorColumnPosition position) {
        DeltaLakeTableHandle table = dataTable(handle);
        alter(table, target -> DeltaLakeAlterTable.addColumns(target, List.of(column), position));
    }

    @Override
    public void addColumns(ConnectorSession session, ConnectorTableHandle handle, List<ConnectorColumn> columns) {
        DeltaLakeTableHandle table = dataTable(handle);
        alter(table, target -> DeltaLakeAlterTable.addColumns(target, columns, null));
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle handle, String oldName, String newName) {
        DeltaLakeTableHandle table = dataTable(handle);
        alter(table, target -> DeltaLakeAlterTable.renameColumn(target, oldName, newName));
    }

    @Override
    public void modifyColumnComment(ConnectorSession session, ConnectorTableHandle handle, ConnectorColumnPath column,
            String comment) {
        DeltaLakeTableHandle table = dataTable(handle);
        alter(table, target -> DeltaLakeAlterTable.modifyColumnComment(target, column, comment));
    }

    @Override
    public void setTableProperties(ConnectorSession session, ConnectorTableHandle handle, Map<String, String> values) {
        DeltaLakeTableHandle table = dataTable(handle);
        alter(table, target -> DeltaLakeAlterTable.setTableProperties(target, values));
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle handle,
            String name) {
        dropNestedColumn(session, handle, ConnectorColumnPath.of(name));
    }

    @Override
    public void modifyColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumn column, ConnectorColumnPosition position) {
        modifyNestedColumn(session, handle, ConnectorColumnPath.of(column.getName()), column, position);
    }

    @Override
    public void reorderColumns(ConnectorSession session, ConnectorTableHandle handle,
            List<String> newOrder) {
        alter(dataTable(handle), target -> DeltaLakeAlterTable.reorderColumns(target, newOrder));
    }

    @Override
    public void addNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, ConnectorColumn column, ConnectorColumnPosition position) {
        alter(dataTable(handle), target -> DeltaLakeAlterTable.addNestedColumn(target, path, column, position));
    }

    @Override
    public void dropNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path) {
        alter(dataTable(handle), target -> DeltaLakeAlterTable.dropColumn(target, path));
    }

    @Override
    public void renameNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, String newName) {
        alter(dataTable(handle), target -> DeltaLakeAlterTable.renameColumn(target, path, newName));
    }

    @Override
    public void modifyNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, ConnectorColumn column, ConnectorColumnPosition position) {
        alter(dataTable(handle), target -> DeltaLakeAlterTable.modifyColumn(target, path, column, position));
    }

    @Override
    public void renameTable(ConnectorSession session, ConnectorTableHandle handle,
            String newName) {
        throw unsupported("RENAME TABLE");
    }

    @Override
    public void truncateTable(ConnectorSession session, ConnectorTableHandle handle,
            List<String> partitions) {
        throw unsupported("TRUNCATE TABLE");
    }

    private static DorisConnectorException unsupported(String operation) {
        return new DorisConnectorException(operation + " is not supported for Delta Lake yet");
    }

    private static DeltaLakeTableHandle dataTable(ConnectorTableHandle handle) {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) handle;
        if (table.kind() != DeltaLakeTableKind.DATA) {
            throw new DorisConnectorException("DDL is not supported for Delta Lake system tables");
        }
        return table;
    }

    private void alter(DeltaLakeTableHandle table, Consumer<DeltaKernelCompat.AlterTarget> update) {
        try {
            ddl("ALTER TABLE", () -> {
                String path = runtime.resolver.writableTablePath(table);
                var storage = runtime.writeStorage(table.reference());
                update.accept(new DeltaKernelCompat.AlterTarget(storage.engine(), path, table.getTableId(), () -> {
                    runtime.resolver.writableTablePath(table);
                    Snapshot pinned = table.reference().load(storage.engine(), runtime.resolver, table.getDatabase(),
                            table.getTable(), Optional.empty());
                    DeltaLakeCollations.checkAccess(pinned, properties);
                    return pinned;
                }, properties.getCatalogType(), table.reference().managed,
                        runtime.resolver.commitSource(table.getDatabase(), table.getTable(), table.reference())));
                runtime.resolver.afterAlter(storage.engine(), table);
            });
        } finally {
            // A storage error may arrive after the commit has become visible.
            metaCache.invalidateTable(table.getDatabase(), table.getTable());
        }
    }

    @FunctionalInterface
    private interface DdlOperation {
        void run() throws IOException;
    }

    private void ddl(String operation, DdlOperation action) {
        runtime.execute(() -> {
            try {
                action.run();
            } catch (DorisConnectorException e) {
                throw e;
            } catch (IOException | RuntimeException e) {
                throw new DorisConnectorException("Delta Lake " + operation + " failed: " + e.getMessage(), e);
            }
            return null;
        });
    }

    @Override
    public List<String> listTableNames(ConnectorSession session, String database) {
        return runtime.execute(() -> runtime.resolver.listTables(database));
    }

    @Override
    public Optional<ConnectorTableHandle> getTableHandle(ConnectorSession session, String database, String table) {
        return DeltaLakeStatementScope.resolve(session, database, table, () -> runtime.execute(() -> {
            Optional<DeltaLakeTableReference> location = runtime.resolver.tableLocation(database, table);
            if (location.isEmpty()) {
                return Optional.empty();
            }
            Snapshot snapshot = snapshots.latest(session, database, table, location.get(), runtime);
            return Optional.of(new DeltaLakeTableHandle(database, table, location.get(), snapshot));
        })).map(handle -> handle);
    }

    @Override
    public List<String> listSupportedSysTables(ConnectorSession session, ConnectorTableHandle baseTableHandle) {
        return DeltaLakeTableKind.systemTableNames();
    }

    @Override
    public Optional<ConnectorTableHandle> getSysTableHandle(ConnectorSession session,
            ConnectorTableHandle baseTableHandle, String sysName) {
        return DeltaLakeTableKind.systemTableNamed(sysName)
                .map(((DeltaLakeTableHandle) baseTableHandle)::asSystemTable);
    }

    @Override
    public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (delta.kind().systemTable != null) {
            return runtime.execute(() -> delta.kind().systemTable.schema(runtime, delta));
        }
        return runtime.execute(() -> {
            Snapshot snapshot = session != null
                    && session.getCurrentTransaction().orElse(null) instanceof DeltaLakeConnectorTransaction tx
                    && tx.isOptimize()
                    ? tx.pinnedSnapshot()
                    : delta.snapshot(runtime);
            return DeltaLakeSchemaBuilder.build(delta.getTable(), snapshot, properties,
                    DeltaLakeWritePlanProvider.identity(snapshot, delta.reference()));
        });
    }

    @Override
    public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        return getTableSchema(session, applySnapshot(session, handle, snapshot));
    }

    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(
            ConnectorSession session, ConnectorTableHandle handle) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        return delta.kind() != DeltaLakeTableKind.DATA ? Optional.empty()
                : runtime.execute(() -> statistics.get(session, delta, runtime));
    }

    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        return getTableStatistics(session, applySnapshot(session, handle, snapshot));
    }

    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle handle) {
        Map<String, ConnectorColumnHandle> columns = new LinkedHashMap<>();
        for (ConnectorColumn column : getTableSchema(session, handle).getColumns()) {
            columns.put(column.getName(), new NamedColumnHandle(column.getName()));
        }
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) handle;
        DeltaLakeDeleteScan scan = DeltaLakeStatementScope.deleteScan(session, table, runtime);
        if (scan != null && scan.owns(session, table)) {
            columns.put(DeltaLakeDeleteScan.ROW_ID, DeltaLakeDeleteScan.Locator.INSTANCE);
        }
        return columns;
    }

    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        return getColumnHandles(session, applySnapshot(session, handle, snapshot));
    }

    @Override
    public boolean supportsColumnHandleSnapshotPin(ConnectorSession session) {
        return true;
    }

    @Override
    public List<String> listPartitionNames(ConnectorSession session, ConnectorTableHandle handle) {
        return listPartitions(session, handle, Optional.empty()).stream()
                .map(ConnectorPartitionInfo::getPartitionName).collect(Collectors.toList());
    }

    @Override
    public List<ConnectorPartitionInfo> listPartitions(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> filter) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (delta.kind() != DeltaLakeTableKind.DATA) {
            return List.of();
        }
        return runtime.execute(() -> {
            Snapshot snapshot = delta.snapshot(runtime);
            List<String> columns = snapshot.getPartitionColumnNames();
            if (columns.isEmpty()) {
                return Collections.emptyList();
            }
            ZoneId zone = DeltaLakePartitionValues.sessionZone(session);
            LongConsumer fileCountObserver = statistics.fileCountObserver(session, delta, runtime);
            DeltaLakePartitionFreshness.State state = freshness.atSnapshot(session, delta, runtime, snapshot, zone,
                    () -> DeltaLakePartitionFreshness.Partitions.collect(snapshot, runtime.engine(delta.reference()),
                            zone));
            var partitions = state.partitions();
            runtime.recordNormalizedPartitionColumns(snapshot, partitions.normalizedColumns());
            DeltaLakeStatementScope.fileCount(session, delta).value = partitions.fileCount();
            fileCountObserver.accept(partitions.fileCount());
            List<ConnectorPartitionInfo> result = new ArrayList<>(partitions.values().size());
            partitions.values().forEach((name, values) -> result.add(new ConnectorPartitionInfo(name, values, Map.of(),
                    ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, state.lastChanged(name),
                    ConnectorPartitionInfo.UNKNOWN, values.values().stream().map(value -> value == null ? "" : value)
                            .collect(Collectors.toList()),
                    values.values().stream().map(value -> value == null).collect(Collectors.toList()))));
            return result;
        });
    }

    @Override
    public boolean listsPartitionsAtSnapshot(ConnectorSession session, ConnectorTableHandle handle) {
        return true;
    }

    @Override
    public boolean supportsNativePartitionPlanning(ConnectorSession session, ConnectorTableHandle handle) {
        // Each AddFile carries its partition values, so ordinary scans can filter while enumerating files.
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        return delta.kind() == DeltaLakeTableKind.DATA
                && runtime.execute(() -> !delta.snapshot(runtime).getPartitionColumnNames().isEmpty());
    }

    @Override
    public Optional<ConnectorMvccPartitionView> getMvccPartitionView(
            ConnectorSession session, ConnectorTableHandle handle) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (delta.kind() != DeltaLakeTableKind.DATA) {
            return Optional.of(ConnectorMvccPartitionView.unpartitioned());
        }
        return runtime.execute(() -> {
            Snapshot snapshot = delta.snapshot(runtime);
            // FE LIST keys distinguish signed zeros and can narrow DOUBLE to FLOAT. Other types
            // can expose their normal LIST view to consumers such as partitioned materialized views.
            boolean hasFloatingPartition = DeltaLakePartitionValues.fields(snapshot).stream()
                    .map(field -> field.getDataType())
                    .anyMatch(type -> type instanceof FloatType || type instanceof DoubleType);
            return hasFloatingPartition ? Optional.of(ConnectorMvccPartitionView.unpartitioned()) : Optional.empty();
        });
    }

    @Override
    public Optional<ConnectorSqlCacheVersion> getSqlCacheVersion(
            ConnectorSession session, ConnectorTableHandle handle) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (delta.kind() != DeltaLakeTableKind.DATA) {
            return Optional.empty();
        }
        // The identity covers data, schema and recreation. The quiet window only needs the pinned commit's
        // wall-clock time, even when the newest changed partition was subsequently removed.
        return runtime.execute(() -> Optional.of(new ConnectorSqlCacheVersion(
                String.join("\0", delta.getPath(), Objects.toString(delta.reference().registrationId, ""),
                        delta.getTableId(), Long.toString(delta.getVersion())),
                delta.snapshot(runtime).getTimestamp(runtime.engine(delta.reference())))));
    }

    @Override
    public Optional<ConnectorMvccSnapshot> beginQuerySnapshot(ConnectorSession session, ConnectorTableHandle handle) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (delta.kind() == DeltaLakeTableKind.DATA) {
            try {
                Snapshot snapshot = DeltaLakeStatementScope.dataSnapshot(session, delta, runtime,
                        () -> runtime.execute(() -> delta.snapshot(runtime)));
                DeltaLakeTableHandle aligned = delta.withSnapshot(snapshot);
                if (snapshot.getVersion() != delta.getVersion()) {
                    metaCache.invalidateTable(delta.getDatabase(), delta.getTable());
                }
                // Register after the shared load has completed: statement-scope loaders cannot nest.
                DeltaLakeTableHandle pinned = DeltaLakeStatementScope.atVersion(session, aligned,
                        aligned.getVersion(), () -> aligned);
                pinned.verifySnapshotTableId(aligned.getSnapshotTableId());
                DeltaLakeStatementScope.recordRead(session, pinned.withTimeTravel(false), runtime);
                return pinSnapshot(pinned, false);
            } catch (RuntimeException failure) {
                metaCache.invalidateTable(delta.getDatabase(), delta.getTable());
                throw failure;
            }
        }
        DeltaLakeStatementScope.recordRead(session, delta.withTimeTravel(false), runtime);
        return pinSnapshot(delta, false);
    }

    private static Optional<ConnectorMvccSnapshot> pinSnapshot(DeltaLakeTableHandle delta, boolean timeTravel) {
        return Optional.of(ConnectorMvccSnapshot.builder().snapshotId(delta.getVersion())
                .schemaId(delta.getVersion()).retainSchema(true)
                .property(TABLE_ID, delta.getTableId())
                .property(SNAPSHOT_TABLE_ID, delta.getSnapshotTableId())
                .property(READ_MODE, timeTravel ? "time-travel" : "ordinary").build());
    }

    @Override
    public Optional<ConnectorMvccSnapshot> resolveTimeTravel(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorTimeTravelSpec spec) {
        if (spec.getKind() == ConnectorTimeTravelSpec.Kind.INCREMENTAL) {
            DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
            return Optional.of(runtime.execute(() -> DeltaLakeCdfRange.resolve(session, runtime, delta,
                    spec.getIncrementalParams())));
        }
        if (spec.getKind() == ConnectorTimeTravelSpec.Kind.VERSION_REF) {
            throw invalidVersion(spec.getStringValue());
        }
        long coordinate;
        if (spec.getKind() == ConnectorTimeTravelSpec.Kind.TIMESTAMP) {
            coordinate = DeltaLakeTimeTravel.parseTimestampMillis(session, spec);
        } else if (spec.getKind() == ConnectorTimeTravelSpec.Kind.SNAPSHOT_ID) {
            coordinate = parseVersion(spec.getStringValue());
        } else {
            return Optional.empty();
        }
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        DeltaLakeTableHandle resolved = DeltaLakeStatementScope.timeTravel(session, delta, spec.getKind(), coordinate,
                () -> runtime.execute(() -> delta.timeTravel(runtime, spec.getKind(), coordinate)));
        // applySnapshot reuses the admitted version without re-reading the log or rechecking the clock.
        DeltaLakeTableHandle pinned = DeltaLakeStatementScope.atVersion(session, delta, resolved.getVersion(),
                () -> resolved);
        pinned.verifySnapshotTableId(resolved.getSnapshotTableId());
        return pinSnapshot(pinned, true);
    }

    private static long parseVersion(String value) {
        long version;
        try {
            version = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw invalidVersion(value);
        }
        if (version < 0) {
            throw invalidVersion(value);
        }
        return version;
    }

    private static DorisConnectorException invalidVersion(String value) {
        return new DorisConnectorException("Delta Lake FOR VERSION AS OF requires a non-negative 64-bit integer: "
                + value);
    }

    @Override
    public ConnectorTableHandle applySnapshot(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (!delta.getTableId().equals(snapshot.getProperties().get(TABLE_ID))) {
            throw new DorisConnectorException("Delta snapshot belongs to another table: " + delta.getPath());
        }
        boolean incremental = snapshot.getProperties().containsKey(DeltaLakeCdfRange.START);
        if (incremental && delta.kind() != DeltaLakeTableKind.CHANGES) {
            throw new DorisConnectorException("Delta Lake data tables do not support @incr; use table_changes");
        }
        long version = incremental ? snapshot.getSchemaId() : snapshot.getSnapshotId();
        DeltaLakeTableHandle pinned = delta.getVersion() == version ? delta : loadVersion(session, delta, version);
        pinned.verifySnapshotTableId(snapshot.getProperties().getOrDefault(SNAPSHOT_TABLE_ID, delta.getTableId()));
        DeltaLakeTableHandle result = DeltaLakeStatementScope.handleView(session, pinned,
                "time-travel".equals(snapshot.getProperties().get(READ_MODE)),
                incremental ? DeltaLakeCdfRange.fromPin(snapshot) : null);
        DeltaLakeStatementScope.recordRead(session, result, runtime);
        return result;
    }

    private DeltaLakeTableHandle loadVersion(ConnectorSession session, DeltaLakeTableHandle delta, long version) {
        return DeltaLakeStatementScope.atVersion(session, delta, version,
                () -> runtime.execute(() -> delta.atVersion(runtime, version)));
    }

    @Override
    public ConnectorTableHandle applyRewriteFileScope(ConnectorSession session, ConnectorTableHandle handle,
            Set<String> rawDataFilePaths) {
        if (rawDataFilePaths == null || rawDataFilePaths.isEmpty()) {
            return handle;
        }
        DeltaLakeTableHandle delta = (DeltaLakeTableHandle) handle;
        if (session != null
                && session.getCurrentTransaction().orElse(null) instanceof DeltaLakeConnectorTransaction tx
                && tx.isOptimize()) {
            return delta.withRewriteScope(tx.pinnedSnapshot(), rawDataFilePaths, tx.optimizeRowTracking());
        }
        Snapshot snapshot = runtime.execute(() -> delta.snapshot(runtime));
        return delta.withRewriteScope(snapshot, rawDataFilePaths, DeltaKernelCompat.rowTrackingEnabled(snapshot));
    }

    @Override
    public TTableDescriptor buildTableDescriptor(ConnectorSession session, long tableId,
            String tableName, String database, String remoteName, int columns, long catalogId) {
        TTableDescriptor descriptor = new TTableDescriptor(
                tableId, TTableType.HIVE_TABLE, columns, 0, tableName, database);
        descriptor.setHiveTable(new THiveTable(database, tableName, Collections.emptyMap()));
        return descriptor;
    }
}
