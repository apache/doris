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
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.write.ConnectorRowChangeStyle;
import org.apache.doris.connector.spi.write.ConnectorSinkPlan;
import org.apache.doris.connector.spi.write.ConnectorWritePartitionField;
import org.apache.doris.connector.spi.write.ConnectorWritePartitionSpec;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TDeltaLakeTableSink;
import org.apache.doris.thrift.TDeltaLakeWriteMode;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TNetworkAddress;

import com.google.common.hash.Hashing;
import io.delta.kernel.Snapshot;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Binds Delta write analysis, the native sink and the Kernel transaction to one snapshot. */
final class DeltaLakeWritePlanProvider implements ConnectorWritePlanProvider {
    private static final ConnectorColumn OPTIMIZE_ROW_ID_COLUMN = new ConnectorColumn(
            DeltaLakeScanPlanProvider.OPTIMIZE_ROW_ID_COL, ConnectorType.of("BIGINT"),
            "Delta Lake preserved row ID", true, null, false).invisible().reservedPassthrough();
    private static final ConnectorColumn OPTIMIZE_ROW_VERSION_COLUMN = new ConnectorColumn(
            DeltaLakeScanPlanProvider.OPTIMIZE_ROW_VERSION_COL, ConnectorType.of("BIGINT"),
            "Delta Lake preserved row commit version", true, null, false).invisible().reservedPassthrough();

    private final DeltaLakeRuntime runtime;
    private final CatalogMetaCache cache;

    DeltaLakeWritePlanProvider(DeltaLakeRuntime runtime, CatalogMetaCache cache) {
        this.runtime = runtime;
        this.cache = cache;
    }

    @Override
    public Set<WriteOperation> supportedOperations() {
        return EnumSet.of(WriteOperation.INSERT, WriteOperation.OVERWRITE, WriteOperation.REWRITE,
                WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE);
    }

    static boolean isRowChange(WriteOperation operation) {
        return operation == WriteOperation.DELETE || operation == WriteOperation.UPDATE
                || operation == WriteOperation.MERGE;
    }

    @Override
    public ConnectorWritePartitionSpec getWritePartitioning(ConnectorSession session, ConnectorTableHandle handle) {
        var table = (DeltaLakeTableHandle) handle;
        Snapshot snapshot = DeltaLakeStatementScope.dataSnapshot(session, table, runtime,
                () -> runtime.execute(() -> table.snapshot(runtime)));
        if (snapshot.getPartitionColumnNames().isEmpty()) {
            return null;
        }
        // Delta partitions are top-level identity columns. Bind by logical name, including
        // on mapped tables. Delta has no partition spec ID or Iceberg source field IDs.
        var fields = DeltaLakePartitionValues.fields(snapshot).stream()
                .map(field -> new ConnectorWritePartitionField("identity", null,
                        field.getName(), field.getName(), -1))
                .toList();
        return new ConnectorWritePartitionSpec(0, fields);
    }

    @Override
    public ConnectorRowChangeStyle getRowChangeStyle() {
        return ConnectorRowChangeStyle.POSITION_DELETE;
    }

    @Override
    public List<ConnectorColumn> getSyntheticWriteColumns(ConnectorSession session, ConnectorTableHandle handle) {
        if (handle instanceof DeltaLakeCreation) {
            return List.of();
        }
        if (session != null
                && session.getCurrentTransaction().orElse(null) instanceof DeltaLakeConnectorTransaction tx
                && tx.isOptimize()) {
            return tx.optimizeRowTracking()
                    ? List.of(OPTIMIZE_ROW_ID_COLUMN, OPTIMIZE_ROW_VERSION_COLUMN)
                    : List.of();
        }
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) handle;
        DeltaLakeDeleteScan scan = DeltaLakeStatementScope.deleteScan(session, table, runtime);
        return scan != null && scan.owns(session, table) ? List.of(scan.locatorColumn()) : List.of();
    }

    @Override
    public Set<String> getRowLevelWriteConstraintExcludedColumns() {
        return Set.of(DeltaLakeDeleteScan.ROW_ID);
    }

    @Override
    public String getRowLevelDmlLabelPrefix(WriteOperation operation) {
        return "deltalake_" + operation.name().toLowerCase(Locale.ROOT);
    }

    @Override
    public boolean requiresParallelWrite() {
        return true;
    }

    @Override
    public boolean requiresFullSchemaWriteOrder() {
        return true;
    }

    @Override
    public boolean requiresPartitionHashWrite() {
        return true;
    }

    @Override
    public boolean requiresMaterializeStaticPartitionValues() {
        return true;
    }

    static Snapshot pinnedSnapshot(ConnectorSession session, DeltaLakeTableHandle table, DeltaLakeRuntime runtime,
            CatalogMetaCache cache) {
        if (table.kind() != DeltaLakeTableKind.DATA) {
            throw new DorisConnectorException("Cannot INSERT into a Delta Lake system table");
        }
        if (session != null
                && session.getCurrentTransaction().orElse(null) instanceof DeltaLakeConnectorTransaction tx
                && tx.isOptimize()) {
            Snapshot pinned = tx.pinnedSnapshot();
            if (!table.getTableId().equals(DeltaKernelCompat.tableId(pinned))) {
                throw new DorisConnectorException("Delta Lake OPTIMIZE target was replaced; retry the statement");
            }
            DeltaLakeCollations.checkAccess(pinned, runtime.properties);
            return pinned;
        }
        try {
            // The shared snapshot may have been chosen by a read, which never validates write registration.
            runtime.execute(() -> writablePath(table, runtime));
            Snapshot snapshot = DeltaLakeStatementScope.dataSnapshot(session, table, runtime,
                    () -> runtime.execute(() -> table.reference().load(runtime.engine(table.reference()),
                            runtime.resolver, table.getDatabase(), table.getTable(), Optional.empty())));
            if (!table.getTableId().equals(DeltaKernelCompat.tableId(snapshot))) {
                throw new DorisConnectorException("Delta Lake write target was replaced; retry the statement");
            }
            if (snapshot.getVersion() != table.getVersion()) {
                cache.invalidateTable(table.getDatabase(), table.getTable());
            }
            DeltaLakeCollations.checkAccess(snapshot, runtime.properties);
            return snapshot;
        } catch (RuntimeException failure) {
            cache.invalidateTable(table.getDatabase(), table.getTable());
            throw failure;
        }
    }

    private static String writablePath(DeltaLakeTableHandle table, DeltaLakeRuntime runtime) throws IOException {
        String path = runtime.resolver.writableTablePath(table);
        if (!new Path(path).equals(new Path(table.getPath()))) {
            throw new DorisConnectorException("Delta Lake write path differs from the resolved table");
        }
        return path;
    }

    private static Snapshot latest(DeltaLakeTableHandle table, DeltaLakeRuntime runtime) throws IOException {
        writablePath(table, runtime);
        return table.reference().load(runtime.engine(table.reference()), runtime.resolver,
                table.getDatabase(), table.getTable(), Optional.empty());
    }

    private static void rejectBranch(Optional<String> branch) {
        if (branch.isPresent()) {
            throw new DorisConnectorException("Delta Lake INSERT does not support a write branch");
        }
    }

    @Override
    public Optional<List<ConnectorColumn>> getWriteColumns(ConnectorSession session, ConnectorTableHandle handle,
            Optional<String> branchName) {
        rejectBranch(branchName);
        var table = (DeltaLakeTableHandle) handle;
        Snapshot snapshot = pinnedSnapshot(session, table, runtime, cache);
        DeltaKernelCompat.validateAppend(snapshot, runtime.properties.getCatalogType());
        var scan = DeltaLakeStatementScope.deleteScan(session, table, runtime);
        if (scan != null && scan.operation() == WriteOperation.MERGE && scan.owns(session, table)) {
            return Optional.of(DeltaLakeSchemaBuilder.writeColumns(snapshot).stream()
                    .map(column -> column.isNullable() && column.getDefaultValueSql() == null
                            ? column.withDefaultValueSql("NULL") : column)
                    .toList());
        }
        return Optional.of(DeltaLakeSchemaBuilder.writeColumns(snapshot));
    }

    @Override
    public Optional<ConnectorWriteRules> getWriteRules(ConnectorSession session, ConnectorTableHandle handle,
            Optional<String> branchName) {
        rejectBranch(branchName);
        var table = (DeltaLakeTableHandle) handle;
        // getWriteColumns has already checked the registration. Only read the pinned metadata here.
        Snapshot snapshot = DeltaLakeStatementScope.pinnedDataSnapshot(session, table)
                .orElseGet(() -> pinnedSnapshot(session, table, runtime, cache));
        return DeltaLakeWriteRules.resolve(session, table, snapshot);
    }

    @Override
    public String getWriteMetadataIdentity(ConnectorSession session, ConnectorTableHandle handle) {
        if (handle instanceof DeltaLakeCreation created) {
            return identity(created.id(), 0, created.writeFingerprint(), created.reference());
        }
        Snapshot snapshot = pinnedSnapshot(session, (DeltaLakeTableHandle) handle, runtime, cache);
        return identity(DeltaKernelCompat.tableId(snapshot), snapshot.getVersion(),
                DeltaKernelCompat.writeFingerprint(snapshot), ((DeltaLakeTableHandle) handle).reference());
    }

    static String identity(Snapshot snapshot, DeltaLakeTableReference reference) {
        return identity(DeltaKernelCompat.tableId(snapshot), snapshot.getVersion(),
                DeltaKernelCompat.writeFingerprint(snapshot), reference);
    }

    private static String identity(String id, long version, String fingerprint, DeltaLakeTableReference reference) {
        Path path = new Path(reference.path);
        if ("s3a".equalsIgnoreCase(path.toUri().getScheme())) {
            path = new Path("s3", path.toUri().getAuthority(), path.toUri().getPath());
        }
        byte[] location = new Path(path.toUri().normalize()).toString().getBytes(StandardCharsets.UTF_8);
        byte[] registration = (reference.registrationId == null ? "" : reference.registrationId)
                .getBytes(StandardCharsets.UTF_8);
        String target = Hashing.sha256().newHasher().putInt(location.length).putBytes(location)
                .putInt(registration.length).putBytes(registration).putBoolean(reference.managed).hash().toString();
        return id + ":" + version + ":" + fingerprint + ":" + target;
    }

    static String verifyBinding(DeltaLakeTableHandle table, Snapshot base, String boundIdentity) {
        String fingerprint = DeltaKernelCompat.writeFingerprint(base);
        if (!identity(DeltaKernelCompat.tableId(base), base.getVersion(), fingerprint,
                table.reference()).equals(boundIdentity)) {
            throw new DorisConnectorException("Delta Lake write metadata changed after binding; retry the statement");
        }
        return fingerprint;
    }

    static String verifyOptimizeBinding(DeltaLakeTableHandle table, Snapshot base, String boundIdentity) {
        String fingerprint = DeltaKernelCompat.writeFingerprint(base);
        String id = DeltaKernelCompat.tableId(base);
        String expected = identity(id, base.getVersion(), fingerprint, table.reference());
        if (expected.equals(boundIdentity)) {
            return fingerprint;
        }
        // RewriteTableCommand binds from FE's ExternalSchemaCache (without pinConnectorWriteSchema).
        // Accept a cached generation from an earlier version when table ID, write fingerprint, and
        // catalog target are identical (i.e. only data-only commits occurred since schema caching).
        String prefix = id + ":";
        String suffix = expected.substring((id + ":" + base.getVersion()).length());
        if (boundIdentity != null && boundIdentity.startsWith(prefix) && boundIdentity.endsWith(suffix)
                && boundIdentity.length() > prefix.length() + suffix.length()) {
            String verText = boundIdentity.substring(prefix.length(), boundIdentity.length() - suffix.length());
            try {
                long cachedVersion = Long.parseLong(verText);
                if (cachedVersion >= 0L && cachedVersion <= base.getVersion()) {
                    return fingerprint;
                }
            } catch (NumberFormatException ignored) {
                // Fall through to fail-closed error below.
            }
        }
        throw new DorisConnectorException("Delta Lake write metadata changed after binding; retry the statement");
    }

    @Override
    public ConnectorSinkPlan planWrite(ConnectorSession session, ConnectorWriteHandle handle) {
        rejectBranch(handle.getBranchName());
        WriteOperation operation = handle.getWriteOperation();
        if (isRowChange(operation)) {
            return planRowChange(session, handle);
        }
        if (operation == WriteOperation.REWRITE) {
            return planOptimizeWrite(session, handle);
        }
        if (operation != WriteOperation.INSERT && operation != WriteOperation.OVERWRITE) {
            throw new DorisConnectorException("Unsupported Delta Lake write operation: " + handle.getWriteOperation());
        }
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) handle.getTableHandle();
        Snapshot base = pinnedSnapshot(session, table, runtime, cache);
        DeltaKernelCompat.validateAppend(base, runtime.properties.getCatalogType());
        DeltaLakeWriteRules.requireBound(session, table, base);
        boolean overwrite = isOverwrite(handle);
        if (overwrite) {
            DeltaKernelCompat.checkAppendOnly(base.getMetadata(), true);
        }
        // An append can rebase across data-only commits. It cannot reuse expressions bound
        // before a change to schema, logical/physical column mapping, partitioning or protocol.
        try {
            String fingerprint = verifyBinding(table, base, handle.getBoundWriteMetadataIdentity());
            Snapshot current = runtime.execute(() -> latest(table, runtime));
            if (current.getVersion() != table.getVersion()) {
                cache.invalidateTable(table.getDatabase(), table.getTable());
            }
            if (!fingerprint.equals(DeltaKernelCompat.writeFingerprint(current))) {
                throw new DorisConnectorException(
                        "Delta Lake write metadata changed after binding; retry the statement");
            }
        } catch (RuntimeException failure) {
            cache.invalidateTable(table.getDatabase(), table.getTable());
            throw failure;
        }

        TDeltaLakeTableSink sink = new TDeltaLakeTableSink().setDbName(table.getDatabase()).setTbName(table.getTable());
        DeltaLakeWriteSchema binding = configureFiles(base, sink);
        staticPartitions(handle, base, sink);
        DeltaLakeOverwrite scope = overwrite ? DeltaLakeOverwrite.from(session, base, sink) : null;
        String location = base.getPath();
        var storage = runtime.execute(() -> runtime.writeStorage(table.reference()));
        configureStorage(sink, location, runtime.storageContext.getStorageContext(), storage.backendProperties());
        DeltaLakeConnectorTransaction transaction = (DeltaLakeConnectorTransaction) session.getCurrentTransaction()
                .orElseThrow(() -> new DorisConnectorException("Delta Lake INSERT requires a bound transaction"));
        transaction.beginWrite(base, binding, location, scope, table, storage,
                DeltaLakeStatementScope.readFence(session, table, runtime),
                () -> cache.invalidateTable(table.getDatabase(), table.getTable()));
        return new ConnectorSinkPlan(new TDataSink(TDataSinkType.DELTALAKE_TABLE_SINK).setDeltalakeTableSink(sink));
    }

    private ConnectorSinkPlan planOptimizeWrite(ConnectorSession session, ConnectorWriteHandle handle) {
        DeltaLakeConnectorTransaction transaction = (DeltaLakeConnectorTransaction) session.getCurrentTransaction()
                .orElseThrow(() -> new DorisConnectorException("Delta Lake OPTIMIZE requires a shared transaction"));
        if (!transaction.isOptimize() || handle.isOverwrite()
                || !handle.getStaticPartitionSpec().isEmpty()
                || !handle.getStaticPartitionNullKeys().isEmpty()) {
            throw new DorisConnectorException("Invalid Delta Lake OPTIMIZE write binding");
        }
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) handle.getTableHandle();
        Snapshot base = transaction.pinnedSnapshot();
        DeltaLakeCollations.checkAccess(base, runtime.properties);
        verifyOptimizeBinding(table, base, handle.getBoundWriteMetadataIdentity());
        DeltaKernelCompat.validateAppend(base, runtime.properties.getCatalogType());

        long boundTrackingCols = handle.getBoundTargetColumns().stream()
                .filter(ConnectorColumn::isReservedPassthrough).count();
        long expectedTrackingCols = transaction.optimizeRowTracking() ? 2L : 0L;
        if (boundTrackingCols != expectedTrackingCols) {
            throw new DorisConnectorException("Delta Lake OPTIMIZE row tracking arity mismatch");
        }

        TDeltaLakeTableSink sink = new TDeltaLakeTableSink()
                .setDbName(table.getDatabase())
                .setTbName(table.getTable())
                .setWriteMode(TDeltaLakeWriteMode.APPEND);
        DeltaLakeWriteSchema binding = configureFiles(base, sink);
        sink.setTargetFileSizeBytes(transaction.optimizeTargetFileSizeBytes());
        if (transaction.optimizeRowTracking()) {
            DeltaKernelCompat.configureRowTracking(base, sink);
            DeltaLakeSchemaBuilder.appendTrackingFields(base, sink);
        }
        var storage = runtime.execute(() -> runtime.writeStorage(table.reference()));
        configureStorage(sink, base.getPath(), runtime.storageContext.getStorageContext(),
                storage.backendProperties());
        String groupId = null;
        if (session.getStatementScope() != ConnectorStatementScope.NONE) {
            Object rawGroupId = session.getStatementScope().computeIfAbsent(
                    ConnectorRewriteGroup.REWRITE_GROUP_ID_SCOPE_KEY, () -> "");
            if (rawGroupId instanceof String s && !s.isEmpty()) {
                groupId = s;
            }
        }
        transaction.registerOptimizeGroupExecution(groupId, session.getQueryId(), binding, storage);
        return new ConnectorSinkPlan(new TDataSink(TDataSinkType.DELTALAKE_TABLE_SINK).setDeltalakeTableSink(sink));
    }

    private static DeltaLakeWriteSchema configureFiles(Snapshot base, TDeltaLakeTableSink sink) {
        DeltaLakeWriteSchema binding = DeltaLakeWriteSchema.from(base);
        binding.configure(sink);
        sink.setEnableVariantShredding(base.getTableProperties().entrySet().stream()
                .anyMatch(entry -> "delta.enableVariantShredding".equalsIgnoreCase(entry.getKey())
                        && "true".equalsIgnoreCase(entry.getValue())));
        sink.setCompressionType(compression(base));
        sink.setTargetFileSizeBytes(targetFileSize(base));
        return binding;
    }

    private static TDeltaLakeWriteMode rowMode(WriteOperation operation, boolean vectors) {
        if (operation == WriteOperation.DELETE) {
            return vectors ? TDeltaLakeWriteMode.DELETE_DV : TDeltaLakeWriteMode.DELETE_COW;
        }
        return vectors ? TDeltaLakeWriteMode.MERGE_DV : TDeltaLakeWriteMode.MERGE_COW;
    }

    private ConnectorSinkPlan planRowChange(ConnectorSession session, ConnectorWriteHandle handle) {
        WriteOperation operation = handle.getWriteOperation();
        // Row-level DELETE needs one writer per source file. With strict consistency disabled,
        // the planner may omit the exchange that groups matching positions by file.
        if (operation == WriteOperation.DELETE
                && !"true".equalsIgnoreCase(session.getSessionProperties().get("enable_strict_consistency_dml"))) {
            throw new DorisConnectorException("Delta Lake row-level DELETE requires enable_strict_consistency_dml=true"
                    + " to route all matching rows of each file to one writer");
        }
        var table = (DeltaLakeTableHandle) handle.getTableHandle();
        var scan = DeltaLakeStatementScope.deleteScan(session, table, runtime);
        if (scan == null || scan.operation() != operation || handle.isOverwrite()
                || !handle.getStaticPartitionSpec().isEmpty()
                || !handle.getStaticPartitionNullKeys().isEmpty()) {
            throw new DorisConnectorException("Missing or invalid Delta " + operation + " target binding");
        }
        Snapshot base = pinnedSnapshot(session, table, runtime, cache);
        scan.verify(session, table, base.getVersion());
        if (runtime.resolver instanceof DeltaLakeGlueCatalog glue) {
            scan.checkRegistration(runtime.execute(() -> glue.registrationForDelete(table)));
        }
        DeltaKernelCompat.validateRowChange(base, runtime.properties.getCatalogType(), operation);
        verifyBinding(table, base, handle.getBoundWriteMetadataIdentity());
        if (operation != WriteOperation.DELETE && handle.isWritesDataFiles()) {
            DeltaLakeWriteRules.requireBound(session, table, base);
        }
        var targets = scan.candidates(handle.isWritesDataFiles());
        boolean vectors = DeltaKernelCompat.writesDeletionVectors(base);
        boolean images = operation != WriteOperation.DELETE;
        var sink = new TDeltaLakeTableSink().setDbName(table.getDatabase()).setTbName(table.getTable())
                .setDeleteTargetFiles(targets).setWriteMode(rowMode(operation, vectors));
        DeltaLakeWriteSchema rewrite = null;
        if (vectors) {
            sink.setTargetFileSizeBytes(targetFileSize(base))
                    .setDvRandomPrefixLength(DeltaKernelCompat.vectorPrefixLength(base));
        }
        if (!vectors || images) {
            boolean cdf = DeltaKernelCompat.changeDataFeedEnabled(base);
            boolean tracking = DeltaKernelCompat.rowTrackingEnabled(base);
            if (tracking) {
                DeltaKernelCompat.configureRowTracking(base, sink);
                for (var file : targets.values()) {
                    if (!file.isSetBaseRowId() || !file.isSetDefaultRowCommitVersion()
                            || file.getBaseRowId() < 0 || file.getDefaultRowCommitVersion() < 0) {
                        throw new DorisConnectorException("Missing Delta row identity for "
                                + file.getOriginalFilePath());
                    }
                }
            }
            rewrite = configureFiles(base, sink);
            if (tracking) {
                DeltaLakeSchemaBuilder.appendTrackingFields(base, sink);
            }
            // Leave the append schema unset so an append writer rejects the row locator.
            sink.setCowWriteSchema(sink.getWriteSchema());
            sink.unsetWriteSchema();
            var params = new TFileScanRangeParams();
            if (DeltaKernelCompat.hasColumnMapping(base)) {
                params.setCurrentSchemaId(DeltaLakeSchemaBuilder.TABLE_SCHEMA_ID);
                params.setHistorySchemaInfo(List.of(
                        DeltaLakeSchemaBuilder.mappingSchema(base.getSchema(), false),
                        DeltaLakeSchemaBuilder.mappingSchema(base.getSchema(), true)));
            }
            sink.setCowScanParams(params).setChangeDataFeedEnabled(cdf);
        }
        var storage = runtime.execute(() -> runtime.writeStorage(table.reference()));
        configureStorage(sink, base.getPath(), runtime.storageContext.getStorageContext(), storage.backendProperties());
        var txn = (DeltaLakeConnectorTransaction) session.getCurrentTransaction()
                .orElseThrow(() -> new DorisConnectorException("Delta Lake " + operation
                        + " requires a bound transaction"));
        txn.beginRowChange(base, table, storage, scan, DeltaLakeStatementScope.readFence(session, table, runtime),
                new DeltaLakeRowChangeReports(base.getPath(), session.getQueryId(), targets,
                        sink.getDvRandomPrefixLength(), rewrite, sink.isChangeDataFeedEnabled(), operation, vectors),
                () -> cache.invalidateTable(table.getDatabase(), table.getTable()));
        return new ConnectorSinkPlan(new TDataSink(TDataSinkType.DELTALAKE_TABLE_SINK)
                .setDeltalakeTableSink(sink));
    }

    static void configureStorage(TDeltaLakeTableSink sink, String location, ConnectorStorageContext storage,
            Map<String, String> backendProperties) {
        TFileType fileType = TFileType.valueOf(storage.getBackendFileType(location, Map.of()));
        String output = storage.normalizeStorageUri(location);
        if (output == null || !new Path(output).isAbsolute()) {
            throw new DorisConnectorException("Delta Lake requires an absolute output path");
        }
        sink.setOriginalOutputPath(location).setOutputPath(output).setFileType(fileType);
        sink.setHadoopConfig(backendProperties);
        if (fileType == TFileType.FILE_BROKER) {
            List<TNetworkAddress> addresses = storage.getBrokerAddresses().stream()
                    .map(a -> new TNetworkAddress(a.getHost(), a.getPort())).toList();
            if (addresses.isEmpty()) {
                throw new DorisConnectorException("No alive broker for the Delta Lake write");
            }
            sink.setBrokerAddresses(addresses);
        }
    }

    private static TFileCompressType compression(Snapshot snapshot) {
        String codec = snapshot.getTableProperties().getOrDefault("delta.parquet.compression.codec", "snappy");
        return switch (codec.toLowerCase(Locale.ROOT)) {
            case "uncompressed", "none" -> TFileCompressType.PLAIN;
            case "snappy" -> TFileCompressType.SNAPPYBLOCK;
            case "zstd" -> TFileCompressType.ZSTD;
            case "gzip" -> TFileCompressType.GZ;
            case "lz4" -> TFileCompressType.LZ4BLOCK;
            default -> throw new DorisConnectorException("Unsupported Delta Lake Parquet compression: " + codec);
        };
    }

    static long targetFileSize(Snapshot snapshot) {
        String value = snapshot.getTableProperties().get("delta.targetFileSize");
        if (value == null) {
            return 128L << 20;
        }
        try {
            long bytes = Long.parseLong(value);
            if (bytes > 0) {
                return bytes;
            }
        } catch (NumberFormatException ignored) {
            // Use the same diagnostic for malformed, overflowing and nonpositive file sizes.
        }
        throw new DorisConnectorException("delta.targetFileSize must be a positive byte count: " + value);
    }

    static StructField partitionColumn(Snapshot snapshot, String name) {
        return DeltaLakePartitionValues.fields(snapshot).stream()
                .filter(field -> name.equalsIgnoreCase(field.getName())).findFirst()
                .orElseThrow(() -> new DorisConnectorException("Not a Delta Lake partition column: " + name));
    }

    private static void staticPartitions(ConnectorWriteHandle handle, Snapshot snapshot, TDeltaLakeTableSink sink) {
        Map<String, String> spec = new HashMap<>(handle.getCastStaticPartitionSpec());
        handle.getStaticPartitionNullKeys().forEach(name -> spec.put(name, null));
        Map<String, String> values = new HashMap<>();
        Set<String> nulls = new HashSet<>();
        for (Map.Entry<String, String> entry : spec.entrySet()) {
            StructField field = partitionColumn(snapshot, entry.getKey());
            String name = field.getName();
            if (values.containsKey(name) || nulls.contains(name)) {
                throw new DorisConnectorException("Duplicate Delta Lake partition column: " + name);
            }
            String value = entry.getValue();
            if (value != null && field.getDataType() instanceof BinaryType) {
                value = binaryPartition(value);
            }
            if (value == null || (value.isEmpty() && (field.getDataType() instanceof StringType
                    || field.getDataType() instanceof BinaryType))) {
                if (!field.isNullable()) {
                    throw new DorisConnectorException("NULL static value for required Delta Lake partition " + name);
                }
                nulls.add(name);
            } else {
                if (field.getDataType() instanceof StringType) {
                    // Thrift would replace an unpaired UTF-16 surrogate with '?' in the partition key.
                    try {
                        StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
                                .onUnmappableCharacter(CodingErrorAction.REPORT).encode(CharBuffer.wrap(value));
                    } catch (CharacterCodingException e) {
                        throw new DorisConnectorException("Invalid UTF-8 static STRING partition column " + name, e);
                    }
                }
                values.put(name, value);
            }
        }
        sink.setStaticPartitionValues(values).setStaticPartitionNullKeys(nulls);
    }

    private static String binaryPartition(String literal) {
        // The engine's static binary literal is hex; the Delta partition string must round-trip through UTF-8.
        try {
            if (literal.startsWith("0x")) {
                return StandardCharsets.UTF_8.newDecoder().decode(
                        ByteBuffer.wrap(HexFormat.of().parseHex(literal, 2, literal.length()))).toString();
            }
        } catch (IllegalArgumentException | CharacterCodingException e) {
            throw new DorisConnectorException("Invalid UTF-8 Delta Lake binary partition literal", e);
        }
        throw new DorisConnectorException("Expected a hex binary partition literal for Delta Lake");
    }

    @Override
    public void appendExplainInfo(StringBuilder output, String prefix, ConnectorSession session,
            ConnectorWriteHandle handle) {
        DeltaLakeTableHandle table = (DeltaLakeTableHandle) handle.getTableHandle();
        Snapshot snapshot = pinnedSnapshot(session, table, runtime, cache);
        String operation = handle.getWriteOperation().name();
        if (isOverwrite(handle)) {
            boolean explicit = !handle.getStaticPartitionSpec().isEmpty()
                    || !handle.getStaticPartitionNullKeys().isEmpty();
            operation = "OVERWRITE " + DeltaLakeOverwrite.mode(session, snapshot, explicit);
        }
        output.append(prefix).append("  DELTA LAKE ").append(operation).append(": ")
                .append(table.getDatabase()).append('.')
                .append(table.getTable());
        if (isRowChange(handle.getWriteOperation())) {
            // Whole-file proof runs only at execution. EXPLAIN describes the planned row path.
            output.append(", rowMode=").append(rowMode(handle.getWriteOperation(),
                    DeltaKernelCompat.writesDeletionVectors(snapshot)));
        } else {
            output.append(", compression=").append(compression(snapshot));
        }
        output.append(", columnMapping=").append(DeltaLakeSchemaBuilder.columnMappingMode(snapshot))
                .append(", partitions=").append(snapshot.getPartitionColumnNames()).append('\n');
    }

    private static boolean isOverwrite(ConnectorWriteHandle handle) {
        return handle.getWriteOperation() == WriteOperation.OVERWRITE || handle.isOverwrite();
    }
}
