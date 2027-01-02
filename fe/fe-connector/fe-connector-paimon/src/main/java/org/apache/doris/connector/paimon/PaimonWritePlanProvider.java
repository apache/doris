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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.write.ConnectorChangelogMode;
import org.apache.doris.connector.spi.write.ConnectorRowChangeStyle;
import org.apache.doris.connector.spi.write.ConnectorRowLevelDmlRequest;
import org.apache.doris.connector.spi.write.ConnectorSinkPlan;
import org.apache.doris.connector.spi.write.ConnectorWriteDistribution;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TPaimonTableSink;
import org.apache.doris.thrift.TPaimonWriteBackendType;
import org.apache.doris.thrift.TPaimonWriteMode;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;

import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Selects the Paimon write backend and binds the sink to the active connector transaction. */
public class PaimonWritePlanProvider implements ConnectorWritePlanProvider {
    // Keep in sync with Config.PAIMON_WRITE_MIN_BE_EXEC_VERSION. Connector modules cannot depend
    // on fe-common, so the wire-protocol boundary is repeated at the provider admission gate.
    static final int MIN_BE_EXEC_VERSION = 16;

    private static final String LEGACY_BE_REJECTION_MARKER = "Paimon table descriptor required: upgrade the BE";
    static final String ENABLE_RUST_WRITER = "enable_paimon_rust_writer";
    // Must match paimon-rust's upstream CommitMessage serializer.
    static final int RUST_COMMIT_VERSION = 14;

    static final String ROW_KIND_COLUMN = "__DORIS_PAIMON_ROW_KIND__";
    static final byte INSERT_OPERATION = 0;
    static final byte UPDATE_OPERATION = 1;
    static final byte DELETE_OPERATION = 2;
    // The session variable, read by its name: a connector cannot import the fe-core SessionVariable constant.
    static final String ENABLE_CHAR_PADDING = "enable_paimon_write_char_padding";

    private final PaimonCatalogProperties catalogProperties;
    private final PaimonCatalogOps catalogOps;
    private final ConnectorContext context;

    PaimonWritePlanProvider(PaimonCatalogProperties catalogProperties,
            PaimonCatalogOps catalogOps, ConnectorContext context) {
        this.catalogProperties = catalogProperties;
        this.catalogOps = catalogOps;
        this.context = context;
    }

    @Override
    public Optional<List<ConnectorColumn>> getWriteColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle, Optional<String> branchName) {
        FileStoreTable table = resolveTable((PaimonTableHandle) tableHandle);
        PaimonTypeMapping.Options options = new PaimonTypeMapping.Options(
                catalogProperties.isEnableMappingVarbinary(),
                catalogProperties.isEnableMappingTimestampTz());
        return Optional.of(mapWriteColumns(table.schema().fields(), table.primaryKeys(), options));
    }

    static List<ConnectorColumn> mapWriteColumns(List<DataField> fields, List<String> primaryKeys,
            PaimonTypeMapping.Options options) {
        Set<String> keyNames = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        keyNames.addAll(primaryKeys);
        List<ConnectorColumn> columns = new ArrayList<>(fields.size());
        for (DataField field : fields) {
            ConnectorColumn column = new ConnectorColumn(
                    field.name(), PaimonTypeMapping.toConnectorType(field.type(), options),
                    field.description(), field.type().isNullable(), field.defaultValue(),
                    keyNames.contains(field.name())).withUniqueId(field.id());
            if (field.defaultValue() != null) {
                column = column.withDefaultValueSql(toDorisDefaultValueSql(field));
            }
            if (field.type().getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
                column = column.withTimeZone();
            }
            columns.add(column);
        }
        return Collections.unmodifiableList(columns);
    }

    private static String toDorisDefaultValueSql(DataField field) {
        String value = field.defaultValue();
        switch (field.type().getTypeRoot()) {
            case CHAR:
            case VARCHAR:
            case BINARY:
            case VARBINARY:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case VARIANT:
            case BLOB:
                if ((value.startsWith("'") && value.endsWith("'"))
                        || (value.startsWith("\"") && value.endsWith("\""))) {
                    return value;
                }
                return "'" + value.replace("'", "''") + "'";
            default:
                return value;
        }
    }

    @Override
    public ConnectorSinkPlan planWrite(ConnectorSession session, ConnectorWriteHandle handle) {
        requireBeExecVersion(handle.getBeExecVersion());
        PaimonTableHandle tableHandle = (PaimonTableHandle) handle.getTableHandle();
        FileStoreTable table = resolveTable(tableHandle);
        validateWriteSafety(table);
        WriteOperation operation = handle.getWriteOperation();
        if (operation == WriteOperation.INSERT || operation == WriteOperation.OVERWRITE) {
            validateWriteColumnsForMergeEngine(
                    handle.getColumns().size() + handle.getStaticPartitionSpec().size(),
                    table.rowType().getFieldCount(), !table.primaryKeys().isEmpty(),
                    CoreOptions.fromMap(table.options()).mergeEngine());
        }
        PaimonConnectorTransaction transaction = currentTransaction(session);
        PaimonWriteBinding binding = PaimonWriteBinding.create(
                tableHandle, table, buildHadoopConfig(), handle, charPaddingEnabled(session));
        transaction.bind(binding);

        TPaimonTableSink sink = new TPaimonTableSink();
        List<String> columns = outputColumnNames(handle);
        Map<String, String> storageOptions = new LinkedHashMap<>(binding.getHadoopConfig());
        List<String> providers = new ArrayList<>();
        for (StorageProperties storage : context.getStorageContext().getStorageProperties()) {
            providers.add(storage.providerName());
            storage.toBackendProperties().ifPresent(properties -> storageOptions.putAll(properties.toMap()));
        }
        storageOptions.putAll(table.options());
        TPaimonWriteMode mode = writeMode(handle);
        Optional<String> fallbackReason = rustWriterFallbackReason(
                session, table, columns, storageOptions, mode, providers);
        boolean rust = fallbackReason.isEmpty();
        sink.setSerializedTable(LEGACY_BE_REJECTION_MARKER);
        sink.setTableDesc(binding.getTableDescriptor(storageOptions, rust));
        sink.setCommitMessageVersion(rust ? RUST_COMMIT_VERSION : new CommitMessageSerializer().getVersion());
        sink.setBackendSelectionReason(fallbackReason.orElse(
                mode == TPaimonWriteMode.OVERWRITE ? "supported_overwrite" : "supported_append"));
        sink.setHadoopConfig(binding.getHadoopConfig());
        sink.setColumnNames(columns);
        sink.setBackendType(rust ? TPaimonWriteBackendType.FFI : TPaimonWriteBackendType.JNI);
        sink.setWriteMode(mode);
        sink.setTransactionId(transaction.getTransactionId());
        sink.setCommitUser(transaction.getCommitUser());

        TDataSink dataSink = new TDataSink(TDataSinkType.PAIMON_TABLE_SINK);
        dataSink.setPaimonTableSink(sink);
        return new ConnectorSinkPlan(dataSink);
    }

    static Optional<String> rustWriterFallbackReason(ConnectorSession session, FileStoreTable table,
            List<String> columns, Map<String, String> storageOptions, TPaimonWriteMode mode, List<String> providers) {
        if (Boolean.FALSE.equals(session.getProperty(ENABLE_RUST_WRITER, Boolean.class))) {
            return Optional.of("rust_writer_disabled");
        }
        if (mode == TPaimonWriteMode.CHANGELOG) {
            return Optional.of("changelog_write");
        }
        if (charPaddingEnabled(session) && table.schema().fields().stream()
                .anyMatch(field -> field.type().getTypeRoot() == DataTypeRoot.CHAR)) {
            return Optional.of("char_padding");
        }
        Optional<String> reason = PaimonRustWriteSupport.unsupportedReason(table, columns, storageOptions);
        // Only the bound provider reliably identifies OSS-HDFS behind a custom endpoint.
        if (reason.isEmpty() && providers.contains("OSS_HDFS") && "oss".equals(table.location().toUri().getScheme())) {
            return Optional.of("oss_hdfs");
        }
        // Overwrite starts a new sequence and does not scan the current manifests.
        if (reason.isEmpty() && mode != TPaimonWriteMode.OVERWRITE
                && !PaimonRustWriteSupport.canRestoreSequences(table)) {
            return Optional.of("sequence_restore");
        }
        return reason;
    }

    /**
     * Reads the enable_paimon_write_char_padding session variable (default true), which ConnectorSessionBuilder
     * passes on with every other session variable: whether a write pads CHAR values with spaces to the column
     * length, as Spark and Flink do when they write a Paimon table.
     */
    static boolean charPaddingEnabled(ConnectorSession session) {
        Boolean enabled = session.getProperty(ENABLE_CHAR_PADDING, Boolean.class);
        return enabled == null || enabled;
    }

    static void requireBeExecVersion(int version) {
        if (version < MIN_BE_EXEC_VERSION) {
            throw new DorisConnectorException("Paimon writes require BE execution version "
                    + MIN_BE_EXEC_VERSION + " or newer; actual " + version);
        }
    }

    @Override
    public Set<WriteOperation> supportedOperations() {
        return EnumSet.of(WriteOperation.INSERT, WriteOperation.OVERWRITE,
                WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE);
    }

    @Override
    public ConnectorRowChangeStyle getRowChangeStyle() {
        return ConnectorRowChangeStyle.CHANGELOG;
    }

    @Override
    public Optional<ConnectorChangelogMode> getChangelogMode() {
        return Optional.of(new ConnectorChangelogMode(
                ROW_KIND_COLUMN, INSERT_OPERATION, UPDATE_OPERATION, DELETE_OPERATION));
    }

    @Override
    public List<String> getRowLevelPrimaryKeyColumns(ConnectorSession session,
            ConnectorTableHandle connectorHandle) {
        return resolveTable((PaimonTableHandle) connectorHandle).primaryKeys();
    }

    @Override
    public void validateRowLevelDml(ConnectorSession session, ConnectorTableHandle connectorHandle,
            ConnectorRowLevelDmlRequest request) {
        FileStoreTable table = resolveTable((PaimonTableHandle) connectorHandle);
        requirePrimaryKey(table, request.getOperation());
        CoreOptions options = CoreOptions.fromMap(table.options());
        if (options.rowkindField().isPresent()) {
            throw new DorisConnectorException("Paimon " + request.getOperation()
                    + " is not supported when rowkind.field is configured because it overrides "
                    + "the row-change operation");
        }
        if (table.bucketMode() == BucketMode.KEY_DYNAMIC
                && options.crossPartitionUpsertIndexTtl() != null) {
            throw new DorisConnectorException("Paimon " + request.getOperation()
                    + " is not supported when cross-partition-upsert.index-ttl is configured "
                    + "because row-change DML requires a complete key-dynamic index");
        }
        if (request.containsUpdate()) {
            validateUpdate(table, options, request.getUpdatedColumns());
        }
        if (request.containsDelete()) {
            validateDelete(table);
        }
    }

    private void requirePrimaryKey(FileStoreTable table, WriteOperation operation) {
        if (table.primaryKeys().isEmpty()) {
            throw new DorisConnectorException("Paimon " + operation + " requires a primary-key table");
        }
    }

    private void validateUpdate(FileStoreTable table, CoreOptions options, Set<String> updatedColumns) {
        if (options.changelogProducer() == CoreOptions.ChangelogProducer.INPUT) {
            throw new DorisConnectorException("Paimon UPDATE is not supported when "
                    + "changelog-producer=input because both UPDATE_BEFORE and UPDATE_AFTER "
                    + "records are required");
        }
        Set<String> primaryKeys = caseInsensitiveSet(table.primaryKeys());
        Set<String> partitionKeys = caseInsensitiveSet(table.partitionKeys());
        Set<String> sequenceFields = caseInsensitiveSet(options.sequenceField());
        for (String column : updatedColumns) {
            if (primaryKeys.contains(column)) {
                throw new DorisConnectorException(
                        "Paimon UPDATE cannot modify primary-key column '" + column + "'");
            }
            if (sequenceFields.contains(column)) {
                throw new DorisConnectorException(
                        "Paimon UPDATE cannot modify sequence-field column '" + column + "'");
            }
            if (partitionKeys.contains(column)) {
                if (options.bucket() != -1) {
                    throw new DorisConnectorException("Paimon UPDATE cannot modify partition column '"
                            + column + "' unless bucket=-1 because the old partition row cannot be "
                            + "removed without an UPDATE_BEFORE record");
                }
                if (options.ignoreDelete()) {
                    throw new DorisConnectorException("Paimon UPDATE cannot modify partition column '"
                            + column + "' when ignore-delete=true because removing the old "
                            + "partition row requires a delete record");
                }
            }
        }
        if (options.mergeEngine() != CoreOptions.MergeEngine.DEDUPLICATE) {
            throw new DorisConnectorException("Paimon UPDATE only supports merge-engine=deduplicate; "
                    + "merge-engine=" + options.mergeEngine() + " cannot preserve SQL UPDATE semantics");
        }
    }

    private void validateDelete(FileStoreTable table) {
        Options options = Options.fromMap(table.options());
        if (options.get(CoreOptions.IGNORE_DELETE)) {
            throw new DorisConnectorException("Paimon DELETE is not supported when ignore-delete=true "
                    + "because the delete record would be ignored");
        }
        CoreOptions.MergeEngine engine = options.get(CoreOptions.MERGE_ENGINE);
        switch (engine) {
            case DEDUPLICATE:
                return;
            case PARTIAL_UPDATE:
                if (options.get(CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE)) {
                    return;
                }
                throw new DorisConnectorException("Paimon DELETE on merge-engine=partial-update requires "
                        + "partial-update.remove-record-on-delete=true because "
                        + "partial-update.remove-record-on-sequence-group does not guarantee "
                        + "whole-row deletion");
            case AGGREGATE:
                if (options.get(CoreOptions.AGGREGATION_REMOVE_RECORD_ON_DELETE)) {
                    return;
                }
                break;
            default:
                break;
        }
        throw new DorisConnectorException("Paimon DELETE does not support merge-engine=" + engine
                + " with the current table options");
    }

    private Set<String> caseInsensitiveSet(List<String> values) {
        Set<String> result = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        result.addAll(values);
        return result;
    }

    static void validateWriteColumnsForMergeEngine(int writeColumnCount, int tableColumnCount,
            boolean primaryKeyTable, CoreOptions.MergeEngine mergeEngine) {
        if (writeColumnCount == tableColumnCount || !primaryKeyTable) {
            return;
        }
        if (mergeEngine != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            throw new DorisConnectorException(
                    "Paimon primary-key partial-column write requires "
                            + "merge-engine=partial-update, but table uses merge-engine="
                            + mergeEngine);
        }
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
    public boolean requiresMaterializeStaticPartitionValues() {
        return true;
    }

    @Override
    public ConnectorWriteDistribution getWriteDistribution(ConnectorSession session,
            ConnectorTableHandle connectorHandle) {
        FileStoreTable table = resolveTable((PaimonTableHandle) connectorHandle);
        ConnectorWriteDistribution fixedBucket = fixedBucketDistribution(table, charPaddingEnabled(session));
        if (fixedBucket != null) {
            return fixedBucket;
        }
        if (table.bucketMode() == BucketMode.BUCKET_UNAWARE) {
            return ConnectorWriteDistribution.simple(
                    ConnectorWriteDistribution.Mode.EXECUTION_ANY);
        }
        if (requiresSingleWriter(table)) {
            return ConnectorWriteDistribution.simple(ConnectorWriteDistribution.Mode.GATHER);
        }
        if (!table.primaryKeys().isEmpty()) {
            return ConnectorWriteDistribution.hash(table.primaryKeys());
        }
        return ConnectorWriteDistribution.simple(
                ConnectorWriteDistribution.Mode.EXTERNAL_UNPARTITIONED);
    }

    /**
     * Routes each row to the writer that owns its partition and bucket, which BE computes from the row's routing
     * values. The writer pads the CHAR values of the fields {@link PaimonWriteBinding#charPaddedFields} names before
     * Paimon computes the partition and the bucket of the row, while BE would hash the unpadded values, and several
     * writers would write and compact the same bucket. Such a routing field cannot be routed natively: this returns
     * null, and the table gets the distribution of a table whose routing fields BE cannot hash, a single writer for
     * a primary-key table. A CHAR field that the writer leaves alone, the table's rowkind.field, is routed natively.
     */
    private ConnectorWriteDistribution fixedBucketDistribution(FileStoreTable table, boolean charPadding) {
        if (table.bucketMode() != BucketMode.HASH_FIXED) {
            return null;
        }
        TableSchema schema = table.schema();
        CoreOptions options = CoreOptions.fromMap(schema.options());
        if (options.bucketFunctionType() != CoreOptions.BucketFunctionType.DEFAULT
                || schema.numBuckets() <= 0 || schema.bucketKeys().isEmpty()) {
            return null;
        }
        Map<String, DataField> fields = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (DataField field : schema.fields()) {
            fields.put(field.name(), field);
        }
        List<String> routeColumns = new ArrayList<>();
        Map<String, Integer> routeIndexes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Predicate<String> charPaddedFields = PaimonWriteBinding.charPaddedFields(schema, charPadding);
        List<Integer> partitionIndexes = appendRouteFields(
                schema.partitionKeys(), fields, routeColumns, routeIndexes, charPaddedFields);
        List<Integer> bucketIndexes = appendRouteFields(
                schema.bucketKeys(), fields, routeColumns, routeIndexes, charPaddedFields);
        if (partitionIndexes == null || bucketIndexes == null || bucketIndexes.isEmpty()) {
            return null;
        }
        Map<String, String> functionOptions = new LinkedHashMap<>();
        functionOptions.put("num_buckets", Integer.toString(schema.numBuckets()));
        functionOptions.put("partition_field_indexes", joinIndexes(partitionIndexes));
        functionOptions.put("bucket_field_indexes", joinIndexes(bucketIndexes));
        return ConnectorWriteDistribution.externalHash(routeColumns, "paimon_fixed_bucket",
                functionOptions, ConnectorWriteDistribution.WriterAssignment.IDENTITY);
    }

    private String joinIndexes(List<Integer> indexes) {
        return indexes.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    private List<Integer> appendRouteFields(List<String> fieldNames,
            Map<String, DataField> fields, List<String> routeColumns,
            Map<String, Integer> routeIndexes, Predicate<String> charPaddedFields) {
        List<Integer> indexes = new ArrayList<>();
        for (String fieldName : fieldNames) {
            DataField field = fields.get(fieldName);
            if (field == null || field.defaultValue() != null
                    || !supportsNativeRouting(field.type().getTypeRoot(), charPaddedFields.test(field.name()))) {
                return null;
            }
            Integer index = routeIndexes.get(fieldName);
            if (index == null) {
                index = routeColumns.size();
                routeColumns.add(field.name());
                routeIndexes.put(field.name(), index);
            }
            indexes.add(index);
        }
        return indexes;
    }

    private boolean supportsNativeRouting(DataTypeRoot type, boolean charPadded) {
        switch (type) {
            case CHAR:
                return !charPadded;
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case VARCHAR:
            case BINARY:
            case VARBINARY:
                return true;
            default:
                return false;
        }
    }

    private boolean requiresSingleWriter(FileStoreTable table) {
        BucketMode bucketMode = table.bucketMode();
        CoreOptions options = CoreOptions.fromMap(table.options());
        if (bucketMode == BucketMode.HASH_DYNAMIC || bucketMode == BucketMode.KEY_DYNAMIC
                || (bucketMode == BucketMode.HASH_FIXED
                        && (!table.primaryKeys().isEmpty() || !options.writeOnly()))) {
            return true;
        }
        return !options.writeOnly()
                && (options.needLookup()
                        || options.changelogProducer() == CoreOptions.ChangelogProducer.FULL_COMPACTION);
    }

    private FileStoreTable resolveTable(PaimonTableHandle handle) {
        if (handle.isSystemTable()) {
            throw new DorisConnectorException("Cannot write to a Paimon system table");
        }
        Table table = handle.getPaimonTable();
        if (table == null) {
            try {
                table = context.executeAuthenticated(() -> catalogOps.getTable(
                        Identifier.create(handle.getDatabaseName(), handle.getTableName())));
            } catch (Catalog.TableNotExistException e) {
                throw new DorisConnectorException("Paimon table does not exist: "
                        + handle.getDatabaseName() + "." + handle.getTableName(), e);
            } catch (Exception e) {
                throw new DorisConnectorException("Failed to load Paimon write table: "
                        + handle.getDatabaseName() + "." + handle.getTableName(), e);
            }
        }
        if (!(table instanceof FileStoreTable)) {
            throw new DorisConnectorException("Paimon table does not support file-store writes: "
                    + handle.getDatabaseName() + "." + handle.getTableName());
        }
        return (FileStoreTable) table;
    }

    private void validateWriteSafety(FileStoreTable table) {
        try {
            // ResolvingFileIO may initialize the actual SDK FileIO. Keep that discovery inside
            // the connector's authenticated, TCCL-pinned boundary just like table loading.
            context.executeAuthenticated(() -> {
                PaimonWriteSafety.validate(table, catalogProperties);
                return null;
            });
        } catch (DorisConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to check snapshot publication for Paimon table "
                    + table.name(), e);
        }
    }

    private PaimonConnectorTransaction currentTransaction(ConnectorSession session) {
        Optional<ConnectorTransaction> current = session.getCurrentTransaction();
        if (!current.isPresent()) {
            throw new DorisConnectorException(
                    "Paimon write requires an active connector transaction bound to the session");
        }
        if (!(current.get() instanceof PaimonConnectorTransaction)) {
            throw new DorisConnectorException("Active connector transaction is not a Paimon transaction");
        }
        return (PaimonConnectorTransaction) current.get();
    }

    static List<String> outputColumnNames(ConnectorWriteHandle handle) {
        List<String> names = new ArrayList<>();
        WriteOperation operation = handle.getWriteOperation();
        if (operation == WriteOperation.DELETE
                || operation == WriteOperation.UPDATE
                || operation == WriteOperation.MERGE) {
            names.add(ROW_KIND_COLUMN);
        }
        // Paimon declares requiresFullSchemaWriteOrder(), so BindSink projects every data block in
        // bound-target-schema order. getColumns() instead retains the explicit INSERT list order and
        // can also omit columns. The JNI Arrow schema is positional and must follow the projected block.
        for (ConnectorColumn column : handle.getBoundTargetColumns()) {
            names.add(column.getName());
        }
        return names;
    }

    private TPaimonWriteMode writeMode(ConnectorWriteHandle handle) {
        WriteOperation operation = handle.getWriteOperation();
        if (operation == WriteOperation.DELETE
                || operation == WriteOperation.UPDATE
                || operation == WriteOperation.MERGE) {
            return TPaimonWriteMode.CHANGELOG;
        }
        return handle.isOverwrite() ? TPaimonWriteMode.OVERWRITE : TPaimonWriteMode.APPEND;
    }

    private Map<String, String> buildHadoopConfig() {
        Map<String, String> config = new LinkedHashMap<>();
        for (StorageProperties storage : context.getStorageContext().getStorageProperties()) {
            storage.toHadoopProperties()
                    .ifPresent(properties -> config.putAll(properties.toHadoopConfigurationMap()));
        }
        for (Map.Entry<String, String> entry : catalogProperties.getRaw().entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("hadoop.") || key.startsWith("dfs.")
                    || key.startsWith("fs.") || key.startsWith("ipc.")) {
                config.put(key, entry.getValue());
            }
        }
        String warehouse = catalogProperties.getRaw().get(CatalogOptions.WAREHOUSE.key());
        if (warehouse != null) {
            URI uri = URI.create(warehouse);
            if (uri.getScheme() != null && uri.getAuthority() != null
                    && !config.containsKey("fs.defaultFS")) {
                config.put("fs.defaultFS", uri.getScheme() + "://" + uri.getAuthority());
            }
        }
        String user = config.getOrDefault("hadoop.username",
                config.getOrDefault("hadoop.user.name", "hadoop"));
        config.put("hadoop.username", user);
        config.put("hadoop.user.name", user);
        return config;
    }
}
