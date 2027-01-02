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

import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;
import org.apache.doris.thrift.TDeltaLakeDeletionVectorDesc;
import org.apache.doris.thrift.TDeltaLakeTableSink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.hash.Hashing;
import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder.CommitBoundary;
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.commit.CatalogCommitter;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.CommitMetadata;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.defaults.internal.data.DefaultRowBasedColumnarBatch;
import io.delta.kernel.defaults.internal.data.vector.DefaultGenericVector;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException;
import io.delta.kernel.exceptions.TableAlreadyExistsException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.expressions.PredicateEvaluator;
import io.delta.kernel.hook.PostCommitHook;
import io.delta.kernel.internal.CreateTableTransactionBuilderImpl;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.TableConfig;
import io.delta.kernel.internal.TransactionImpl;
import io.delta.kernel.internal.actions.AddCDCFile;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.CommitInfo;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.actions.RemoveFile;
import io.delta.kernel.internal.actions.SetTransaction;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.internal.checkpoints.CheckpointMetadataAction;
import io.delta.kernel.internal.checkpoints.Checkpointer;
import io.delta.kernel.internal.checkpoints.SidecarFile;
import io.delta.kernel.internal.checksum.CRCInfo;
import io.delta.kernel.internal.commit.DefaultFileSystemManagedTableOnlyCommitter;
import io.delta.kernel.internal.data.DelegateRow;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.hook.CheckpointHook;
import io.delta.kernel.internal.hook.ChecksumFullHook;
import io.delta.kernel.internal.icebergcompat.IcebergCompatV2MetadataValidatorAndUpdater;
import io.delta.kernel.internal.icebergcompat.IcebergCompatV3MetadataValidatorAndUpdater;
import io.delta.kernel.internal.icebergcompat.IcebergUniversalFormatMetadataValidatorAndUpdater;
import io.delta.kernel.internal.icebergcompat.IcebergWriterCompatV1MetadataValidatorAndUpdater;
import io.delta.kernel.internal.icebergcompat.IcebergWriterCompatV3MetadataValidatorAndUpdater;
import io.delta.kernel.internal.lang.Lazy;
import io.delta.kernel.internal.metrics.SnapshotQueryContext;
import io.delta.kernel.internal.replay.ActionWrapper;
import io.delta.kernel.internal.replay.ActionsIterator;
import io.delta.kernel.internal.replay.CreateCheckpointIterator;
import io.delta.kernel.internal.replay.LogReplay;
import io.delta.kernel.internal.replay.LogReplayUtils;
import io.delta.kernel.internal.replay.LogReplayUtils.UniqueFileActionTuple;
import io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.internal.tablefeatures.TableFeature;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.internal.types.TypeWideningChecker;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode;
import io.delta.kernel.internal.util.FileNames;
import io.delta.kernel.internal.util.IntervalParserUtils;
import io.delta.kernel.internal.util.PartitionUtils;
import io.delta.kernel.internal.util.SchemaIterable;
import io.delta.kernel.internal.util.SchemaUtils;
import io.delta.kernel.internal.util.TimestampUtils;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.TypeChange;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.utils.FileStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** The only production class coupled to Kernel internal APIs; pinned to Kernel 4.4.1. */
final class DeltaKernelCompat {
    private static final Pattern CALENDAR_TERM = Pattern.compile(
            "(?<=\\p{javaWhitespace})((?:[+-]\\p{javaWhitespace}*)?)([0-9]+)(\\p{javaWhitespace}+)(year|month)s?\\b");

    private static final StructType OVERWRITE_CHANGES = new StructType()
            .add("add", AddFile.FULL_SCHEMA).add("remove", RemoveFile.FULL_SCHEMA)
            .add("protocol", Protocol.FULL_SCHEMA).add("metaData", Metadata.FULL_SCHEMA);
    // Kernel 4.4.1 declares cdc as an empty struct in SingleAction. Its JSON writer uses the
    // parent's schema, so a populated child alone would publish {"cdc":{}}.
    private static final StructType CDC_FILE = AddCDCFile.FULL_SCHEMA.add("dataChange", BooleanType.BOOLEAN, false);
    private static final StructType CDC_ACTION = new StructType().add("cdc", CDC_FILE);
    private static final StructType FILE_REFERENCE = new StructType().add("path", StringType.STRING)
            .add("deletionVector", DeletionVectorDescriptor.READ_SCHEMA);
    private static final StructType REFERENCES = new StructType().add("add", FILE_REFERENCE)
            .add("remove", FILE_REFERENCE).add("cdc", new StructType().add("path", StringType.STRING));
    private static final StructType LITE_VACUUM_REFERENCES = new StructType().add("remove", FILE_REFERENCE)
            .add("cdc", new StructType().add("path", StringType.STRING));
    private static final StructType VACUUM_CDC_REFERENCES = new StructType()
            .add("cdc", new StructType().add("path", StringType.STRING));
    private static final Logger LOG = LogManager.getLogger(DeltaKernelCompat.class);
    static final String ENGINE_INFO = "Apache Doris";
    private static final String GLOBAL_ROW_ID_PREFIX = "__DORIS_GLOBAL_ROWID_COL__";
    static final String PROTECTION_BOUNDARY = "delta.requireCheckpointProtectionBeforeVersion";
    private static final int MAX_ALTER_RETRIES = 3;
    private static final Pattern INVALID_UNMAPPED_NAME = Pattern.compile("[\\p{javaWhitespace},;{}()=]");

    record CreateResult(String id, String writeFingerprint) {
    }

    static CreateResult createTable(Engine engine, String tablePath, StructType schema, DataLayoutSpec layout,
            Map<String, String> properties, String description) {
        return createTable(engine, tablePath, TableManager.buildCreateTableTransaction(tablePath, schema, ENGINE_INFO),
                layout, properties, description, DeltaLakeCatalogType.FILESYSTEM);
    }

    static CreateResult createTable(Engine engine, String tablePath, CreateTableTransactionBuilder builder,
            DataLayoutSpec layout, Map<String, String> properties, String description, DeltaLakeCatalogType catalog) {
        return createTable(engine, tablePath, builder, layout, properties, description, catalog,
                filesystemCommitSource(tablePath));
    }

    static CreateResult createTable(Engine engine, String tablePath, CreateTableTransactionBuilder builder,
            DataLayoutSpec layout, Map<String, String> properties, String description, DeltaLakeCatalogType catalog,
            DeltaLakeCommitReceipt.Source source) {
        return createTable(engine, tablePath, builder, layout, properties, description, catalog, source, Map.of());
    }

    static CreateResult createTable(Engine engine, String tablePath, CreateTableTransactionBuilder builder,
            DataLayoutSpec layout, Map<String, String> properties, String description, DeltaLakeCatalogType catalog,
            DeltaLakeCommitReceipt.Source source, Map<String, FieldMetadata> columnMetadata) {
        var guard = new DeltaLakeCommitReceipt.Guard(source, true);
        Committer delegate = ((CreateTableTransactionBuilderImpl) builder).getCommitterOpt()
                .orElse(DefaultFileSystemManagedTableOnlyCommitter.INSTANCE);
        builder.withCommitter(guard.wrap(delegate));
        Map<String, String> tableProperties = new LinkedHashMap<>(properties);
        String enable = tableProperties.remove(DeltaLakeColumnDefaults.PROPERTY);
        if (enable != null && !"supported".equalsIgnoreCase(enable)) {
            throw new DorisConnectorException("Expected supported for " + DeltaLakeColumnDefaults.PROPERTY);
        }
        TransactionImpl transaction = (TransactionImpl) builder.withDataLayoutSpec(layout)
                .withTableProperties(tableProperties).withMaxRetries(0).build(engine);
        Metadata metadata = preparedMetadata(transaction, description);
        if (enable != null || !columnMetadata.isEmpty()) {
            // Kernel's default validator requires Iceberg V3. The native sink receives fully materialized
            // columns. Attach expressions to the mapped fields in the same version-zero commit.
            List<StructField> fields = new ArrayList<>();
            for (StructField field : metadata.getSchema().fields()) {
                FieldMetadata extra = columnMetadata.get(field.getName());
                fields.add(extra == null ? field : field.withNewMetadata(FieldMetadata.builder()
                        .fromMetadata(field.getMetadata()).fromMetadata(extra).build()));
            }
            metadata = metadata.withNewSchema(new StructType(fields));
            Protocol protocol = upgradeProtocol(transaction.getProtocol(), metadata,
                    enable != null || DeltaLakeColumnDefaults.present(metadata.getSchema()))
                    .orElse(transaction.getProtocol());
            transaction = new TransactionImpl(true, transaction.getDataPath(), Optional.empty(), ENGINE_INFO,
                    Operation.CREATE_TABLE, Optional.of(protocol), Optional.of(metadata), transaction.getCommitter(),
                    Optional.empty(), transaction.getEffectiveClusteringColumns(), Optional.of(0), 0,
                    System::currentTimeMillis);
        }
        validateDdl(tablePath, transaction.getProtocol(), metadata, catalog);
        validateClusteringPolicy(transaction, metadata);
        try {
            commitDdl(engine, transaction, guard);
            Metadata committed = preparedMetadata(transaction, null);
            return new CreateResult(committed.getId(), writeFingerprint(committed, transaction.getProtocol()));
        } catch (MaxCommitRetryLimitReachedException e) {
            if (!versionConflict(e)) {
                throw e;
            }
            TableAlreadyExistsException exists = new TableAlreadyExistsException(tablePath);
            exists.initCause(e);
            throw exists;
        }
    }

    record AlterTarget(Engine engine, String path, String id, SnapshotLoader load,
            DeltaLakeCatalogType catalog, boolean managed, DeltaLakeCommitReceipt.Source source) {
        AlterTarget(Engine engine, String path, String id, SnapshotLoader load,
                DeltaLakeCatalogType catalog, boolean managed) {
            this(engine, path, id, load, catalog, managed, managed ? (e, v) -> {
                throw new IOException("A managed Delta commit needs a ratified receipt source");
            } : filesystemCommitSource(path));
        }

        static AlterTarget filesystem(Engine engine, String path, String id) {
            return new AlterTarget(engine, path, id, () -> TableManager.loadSnapshot(path).build(engine),
                    DeltaLakeCatalogType.FILESYSTEM, false);
        }
    }

    @FunctionalInterface
    interface SnapshotLoader {
        Snapshot load() throws IOException;
    }

    static void updateSchema(Engine engine, String path, String id, Function<Snapshot, StructType> evolve) {
        updateSchema(AlterTarget.filesystem(engine, path, id), evolve);
    }

    static void updateSchema(AlterTarget target, Function<Snapshot, StructType> evolve) {
        updateSchema(target, evolve, false);
    }

    static void editExistingSchema(AlterTarget target, Function<Snapshot, StructType> evolve) {
        updateSchema(target, evolve, true);
    }

    private static void updateSchema(AlterTarget target, Function<Snapshot, StructType> evolve,
            boolean requireSameSchema) {
        alterTable(target, requireSameSchema, snapshot -> {
            StructType updated = evolve.apply(snapshot);
            if (ColumnMapping.getColumnMappingMode(snapshot.getTableProperties()) == ColumnMappingMode.NONE) {
                return updateUnmappedSchema((SnapshotImpl) snapshot, updated);
            }
            // Kernel otherwise uses the logical name as the physical name for additions to an existing table.
            // After a rename or drop that name can still identify a different column in older Parquet files.
            Metadata proposed = snapshot.getMetadata().withNewSchema(updated);
            Metadata mapped = ColumnMapping.updateColumnMappingMetadataIfNeeded(proposed, true).orElse(proposed);
            DeltaLakeIcebergCompat.validateMapKeys(snapshot.getSchema(), mapped.getSchema(),
                    snapshot.getTableProperties());
            if (snapshot.getProtocol().supportsFeature(TableFeatures.ALLOW_COLUMN_DEFAULTS_W_FEATURE)
                    || DeltaLakeColumnDefaults.present(updated) || DeltaLakeWriteRules.required(snapshot)) {
                return updateMappedSchema((SnapshotImpl) snapshot, mapped);
            }
            return (TransactionImpl) snapshot.buildUpdateTableTransaction(ENGINE_INFO, Operation.MANUAL_UPDATE)
                    .withUpdatedSchema(mapped.getSchema()).withMaxRetries(0).build(target.engine());
        });
    }

    static void updateProperties(Engine engine, String path, String id, Map<String, String> properties) {
        updateProperties(AlterTarget.filesystem(engine, path, id), properties);
    }

    static void updateProperties(AlterTarget target, Map<String, String> properties) {
        alterTable(target, false, snapshot -> {
            // A property change cannot install missing IDs or partition values in old Parquet files.
            properties.forEach((key, value) -> {
                for (String property : List.of(DeltaLakeIcebergCompat.V2, DeltaLakeIcebergCompat.V3,
                        DeltaLakeIcebergCompat.WRITER_V1, DeltaLakeIcebergCompat.WRITER_V3)) {
                    if (key.equalsIgnoreCase(property) && Boolean.parseBoolean(value)
                            != Boolean.parseBoolean(snapshot.getTableProperties().get(property))) {
                        throw new DorisConnectorException("Changing " + property + " requires a table rewrite");
                    }
                }
            });
            if (!DeltaLakeWriteRules.required(snapshot)) {
                return prepareProperties(target.engine(), snapshot, properties);
            }
            // Kernel checks writer support in the builder constructor. Hide only the expressions
            // implemented by Doris, only for property preparation. Never commit this temporary view.
            Metadata original = snapshot.getMetadata();
            Map<String, String> checks = DeltaLakeWriteRules.checks(original.getConfiguration());
            List<String> keys = List.of(DeltaLakeWriteRules.GENERATION, DeltaLakeWriteRules.INVARIANT);
            StructType schema = original.getSchema();
            List<StructField> stripped = new ArrayList<>();
            for (StructField field : schema.fields()) {
                var attributes = FieldMetadata.builder().fromMetadata(field.getMetadata());
                keys.forEach(attributes::remove);
                stripped.add(field.withNewMetadata(attributes.build()));
            }
            Metadata temporary = original.withConfigurationKeysUnset(checks.keySet())
                    .withNewSchema(new StructType(stripped));
            Snapshot view = ddlView(target.engine(), snapshot, snapshot.getCommitter(), temporary);
            TransactionImpl prepared = prepareProperties(target.engine(), view, properties);
            // Retain the builder's new mapping IDs, physical names and type history. Restore
            // the exact property keys, SQL and invariant JSON from this attempt's original snapshot.
            Metadata metadata = preparedMetadata(prepared, null).withMergedConfiguration(checks);
            List<StructField> fields = new ArrayList<>();
            for (StructField field : metadata.getSchema().fields()) {
                FieldMetadata previous = schema.get(field.getName()).getMetadata();
                var attributes = FieldMetadata.builder().fromMetadata(field.getMetadata());
                for (String key : keys) {
                    if (previous.contains(key)) {
                        attributes.putString(key, previous.getString(key));
                    }
                }
                fields.add(field.withNewMetadata(attributes.build()));
            }
            // Preserve implicit legacy features when the property change upgrades the protocol.
            Protocol protocol = mergeRestoreProtocol(snapshot.getProtocol(), prepared.getProtocol());
            return schemaTransaction((SnapshotImpl) snapshot, metadata.withNewSchema(new StructType(fields)), protocol);
        });
    }

    private static TransactionImpl prepareProperties(Engine engine, Snapshot snapshot, Map<String, String> properties) {
        return (TransactionImpl) snapshot.buildUpdateTableTransaction(ENGINE_INFO, Operation.MANUAL_UPDATE)
                .withTablePropertiesAdded(properties).withMaxRetries(0).build(engine);
    }

    private static void validateClusteringPolicy(TransactionImpl transaction, Metadata metadata) {
        List<Column> keys = transaction.getEffectiveClusteringColumns().orElse(List.of());
        if (!keys.isEmpty()) {
            // Clustering and partitioning are mutually exclusive. Validate the post-DDL schema and
            // configuration together, including a reorder that moves a key beyond the indexed prefix.
            Map<String, String> properties = metadata.getConfiguration();
            new DeltaLakeWriteSchema(metadata.getSchema(), DeltaLakeSchemaBuilder.columnMappingMode(properties),
                    List.of(), false, properties).requireClusteringStats(keys);
        }
    }

    private static List<Column> physicalClusteringKeys(Snapshot snapshot) {
        return snapshot.getClusteringColumnInfos().orElse(List.of()).stream()
                .map(info -> info.getPhysicalColumn()).toList();
    }

    private static JsonNode statistic(JsonNode stats, String kind, Column key) {
        JsonNode value = stats.path(kind);
        for (String part : key.getNames()) {
            value = value.path(part);
        }
        return value;
    }

    private static boolean hasBound(JsonNode value) {
        return value.isValueNode() && !value.isNull();
    }

    private static void requireClusteringStats(AddFile add, List<Column> keys) {
        JsonNode stats;
        try {
            stats = WRITE_METADATA_JSON.readTree(add.getStatsJson().orElse("{}"));
        } catch (JsonProcessingException e) {
            throw new DorisConnectorException("Invalid Delta file statistics for " + add.getPath(), e);
        }
        JsonNode records = stats.path("numRecords");
        long deleted = add.getDeletionVector().map(DeletionVectorDescriptor::getCardinality).orElse(0L);
        if (!records.isIntegralNumber() || !records.canConvertToLong() || records.longValue() < deleted) {
            throw new DorisConnectorException("Missing Delta clustering statistics for " + add.getPath()
                    + ": invalid or absent numRecords");
        }
        // Wide bounds count physical rows. Tight bounds count only records surviving the deletion vector.
        long count = records.longValue() - (stats.path("tightBounds").asBoolean(false) ? deleted : 0);
        for (Column key : keys) {
            JsonNode nulls = statistic(stats, "nullCount", key);
            // All-null columns do not have lower and upper bounds.
            boolean covered = nulls.isIntegralNumber() && nulls.canConvertToLong()
                    && nulls.longValue() >= 0 && nulls.longValue() <= count
                    && (nulls.longValue() == count || (hasBound(statistic(stats, "minValues", key))
                    && hasBound(statistic(stats, "maxValues", key))));
            if (!covered) {
                throw new DorisConnectorException("Missing Delta clustering statistics for " + key
                        + " in " + add.getPath());
            }
        }
    }

    private static void alterTable(AlterTarget target, boolean requireSameSchema,
            Function<Snapshot, TransactionImpl> prepare) {
        StructType initialSchema = null;
        String tablePath = target.path();
        Engine engine = target.engine();
        for (int retries = 0; ; retries++) {
            Snapshot snapshot;
            try {
                snapshot = target.load().load();
            } catch (IOException e) {
                throw new DorisConnectorException("Could not reload Delta ALTER TABLE target", e);
            }
            if (!target.id().equals(tableId(snapshot))) {
                throw new DorisConnectorException("Delta table was replaced during ALTER TABLE: " + tablePath);
            }
            // A concurrent DROP + ADD can bind the same logical path to a new physical field.
            // Do not replay a destructive edit on that field. Independent top-level additions can rebase.
            if (requireSameSchema && initialSchema != null && !initialSchema.equals(snapshot.getSchema())) {
                throw new DorisConnectorException("Delta schema changed during ALTER TABLE, retry the statement");
            }
            initialSchema = snapshot.getSchema();
            validateAppend(snapshot, target.catalog());
            var guard = new DeltaLakeCommitReceipt.Guard(target.source(), false);
            Snapshot wrapped = ddlView(engine, snapshot, guard.wrap(snapshot.getCommitter()), snapshot.getMetadata());
            TransactionImpl transaction = prepare.apply(wrapped);
            Metadata metadata = preparedMetadata(transaction, null);
            validateDdl(tablePath, transaction.getProtocol(), metadata, target.catalog());
            validateClusteringPolicy(transaction, metadata);
            try {
                TransactionCommitResult result = transaction.commit(engine, CloseableIterable.emptyIterable());
                if (!target.managed() || publishAlter(target, result.getVersion())) {
                    runCommitHooks(engine, tablePath, transaction.getProtocol(), result, false);
                }
                return;
            } catch (Throwable problem) {
                if (guard.confirmedWinner >= 0) {
                    try {
                        recoveredDdl(engine, transaction, guard.confirmedWinner,
                                !target.managed() || publishAlter(target, guard.confirmedWinner));
                    } catch (Throwable hook) {
                        LOG.warn("Failed publication after recovered Delta ALTER version {}",
                                guard.confirmedWinner, hook);
                    }
                    return;
                }
                if (guard.unknown != null) {
                    throw ddlUnknown(tablePath, guard.unknown, problem);
                }
                // Once the delegate failure is known, reporting must not change its classification.
                if (guard.otherFailure != null) {
                    if (!guard.other) {
                        throw ddlFailure("Delta ALTER TABLE failed for " + tablePath, guard.otherFailure, problem);
                    }
                } else {
                    if (problem instanceof Error error) {
                        throw error;
                    }
                    if (problem instanceof CommitStateUnknownException) {
                        throw ddlUnknown(tablePath, problem, problem);
                    }
                    if (!(problem instanceof ConcurrentWriteException)
                            && !(problem instanceof MaxCommitRetryLimitReachedException limit
                                    && versionConflict(limit))) {
                        throw (RuntimeException) problem;
                    }
                }
                if (retries == MAX_ALTER_RETRIES) {
                    throw ddlFailure("Concurrent Delta ALTER TABLE failed after " + retries
                            + " retries for " + tablePath,
                            guard.otherFailure == null ? problem : guard.otherFailure, problem);
                }
                // The next attempt must re-run the caller's validation and changes on the winning metadata.
            }
        }
    }

    private static boolean publishAlter(AlterTarget target, long version) {
        try {
            return publishIfNeeded(target.engine(), target.load().load(), version);
        } catch (IOException | RuntimeException e) {
            LOG.warn("Could not reload committed Unity Catalog ALTER version {} ({})",
                    version, e.getClass().getSimpleName());
            return false;
        }
    }

    static boolean versionConflict(MaxCommitRetryLimitReachedException e) {
        return e.getCause() instanceof CommitFailedException && ((CommitFailedException) e.getCause()).isConflict();
    }

    private static void validateDdl(String tablePath, Protocol protocol, Metadata metadata,
            DeltaLakeCatalogType catalogType) {
        checkWriterFeatures(protocol, metadata, catalogType);
        Set<String> features = new HashSet<>(readerFeatures(protocol));
        if (catalogType == DeltaLakeCatalogType.UC) {
            features.remove("catalogManaged");
        }
        DeltaLakeFeatureCheck.check(tablePath, features);
        DeltaLakeFeatureCheck.checkWidening(metadata.getSchema(), tablePath);
    }

    private static Metadata preparedMetadata(TransactionImpl transaction, String description) {
        // 4.4.1 exposes neither the prepared Metadata action nor a CREATE description setter. Keep the
        // builder's UUID, mapping assignments, clustering domains and tracking state in the same transaction.
        try {
            Field field = TransactionImpl.class.getDeclaredField("metadata");
            field.setAccessible(true);
            Metadata metadata = (Metadata) field.get(transaction);
            if (description != null && !description.isEmpty()) {
                metadata = new Metadata(metadata.getId(), metadata.getName(), Optional.of(description),
                        metadata.getFormat(), metadata.getSchemaString(), metadata.getSchema(),
                        metadata.getPartitionColumns(), metadata.getCreatedTime(), metadata.getConfigurationMapValue());
                field.set(transaction, metadata); // CREATE already emits this action, including in the v0 checksum.
            }
            return metadata;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot access Delta Kernel 4.4.1 transaction metadata", e);
        }
    }

    private static TransactionImpl updateUnmappedSchema(SnapshotImpl snapshot, StructType updated) {
        // Kernel's withUpdatedSchema requires field IDs. An unmapped field is identified by its exact
        // name in its parent. Match siblings by name, never by ordinal, even after a reorder.
        updated = evolveUnmapped(snapshot, snapshot.getSchema(), updated);
        Metadata metadata = snapshot.getMetadata().withNewSchema(updated);
        // Kernel matches whole flattened paths using dots that cannot span multiple line breaks.
        new SchemaIterable(updated).stream().map(element -> element.getField().getName())
                .filter(name -> INVALID_UNMAPPED_NAME.matcher(name).find()).findFirst().ifPresent(name -> {
                    throw new DorisConnectorException("Invalid Delta column name without column mapping: " + name);
                });
        SchemaUtils.validateSchema(DeltaLakeColumnDefaults.withoutDefaults(updated), false, false, false);
        return schemaTransaction(snapshot, metadata);
    }

    private static TransactionImpl updateMappedSchema(SnapshotImpl snapshot, Metadata mapped) {
        // Use the same by-ID validation and history builder as Kernel's mapped schema update.
        // The native writer handles column expressions on the final typed row.
        StructType schema = mapped.getSchema();
        SchemaUtils.validateSchema(DeltaLakeColumnDefaults.withoutDefaults(schema), true, false,
                TableConfig.ICEBERG_COMPAT_V3_ENABLED.fromMetadata(mapped));
        SchemaUtils.validatePartitionColumns(schema, snapshot.getPartitionColumnNames());
        Set<String> clustering = new HashSet<>();
        for (Column column : snapshot.getPhysicalClusteringColumns().orElse(List.of())) {
            String[] parts = column.getNames();
            clustering.add(parts[parts.length - 1]);
        }
        var widened = SchemaUtils.validateSchemaEvolutionById(snapshot.getSchema(), schema, clustering,
                Math.toIntExact(TableConfig.COLUMN_MAPPING_MAX_COLUMN_ID.fromMetadata(snapshot.getMetadata())),
                false, TableConfig.ICEBERG_WRITER_COMPAT_V1_ENABLED.fromMetadata(mapped),
                TableConfig.TYPE_WIDENING_ENABLED.fromMetadata(mapped));
        return schemaTransaction(snapshot, widened.map(mapped::withNewSchema).orElse(mapped));
    }

    private static Optional<Protocol> upgradeProtocol(Protocol current, Metadata metadata, boolean enableDefaults) {
        Set<TableFeature> features = enableDefaults ? Set.of(TableFeatures.ALLOW_COLUMN_DEFAULTS_W_FEATURE) : Set.of();
        return TableFeatures.autoUpgradeProtocolBasedOnMetadata(metadata, features, current)
                .map(result -> mergeRestoreProtocol(current, result._1));
    }

    private static TransactionImpl schemaTransaction(SnapshotImpl snapshot, Metadata metadata) {
        Protocol protocol = upgradeProtocol(snapshot.getProtocol(), metadata,
                DeltaLakeColumnDefaults.present(metadata.getSchema())).orElse(snapshot.getProtocol());
        return schemaTransaction(snapshot, metadata, protocol);
    }

    private static TransactionImpl schemaTransaction(SnapshotImpl snapshot, Metadata metadata, Protocol protocol) {
        MaterializedRowTrackingColumn.throwIfColumnNamesConflictWithSchema(metadata);
        validateNativeWriter(protocol, metadata, snapshot.getPath());
        Optional<Protocol> upgrade = Optional.of(protocol).filter(p -> !p.equals(snapshot.getProtocol()));
        return new TransactionImpl(false, snapshot.getDataPath(), Optional.of(snapshot), ENGINE_INFO,
                Operation.MANUAL_UPDATE, upgrade, Optional.of(metadata), snapshot.getCommitter(), Optional.empty(),
                Optional.empty(), Optional.of(0), 0, System::currentTimeMillis);
    }

    static void validateWidening(Snapshot snapshot, String name, DataType from, DataType to) {
        Protocol protocol = snapshot.getProtocol();
        if (!TableConfig.TYPE_WIDENING_ENABLED.fromMetadata(snapshot.getMetadata())
                || !protocol.supportsFeature(TableFeatures.TYPE_WIDENING_RW_FEATURE)) {
            throw new DorisConnectorException("Changing Delta Lake column " + name
                    + " requires stable typeWidening and delta.enableTypeWidening=true");
        }
        if (!TypeWideningChecker.isWideningSupported(from, to)
                || !DeltaLakeFeatureCheck.supportedWidening(from, to)) {
            throw new DorisConnectorException("Unsupported Delta Lake type widening for " + name
                    + ": " + from + " -> " + to);
        }
    }

    private static StructType evolveUnmapped(Snapshot snapshot, StructType previous, StructType updated) {
        Map<String, StructField> remaining = new HashMap<>();
        previous.fields().forEach(field -> remaining.put(field.getName(), field));
        List<StructField> fields = new ArrayList<>(updated.length());
        for (StructField field : updated.fields()) {
            StructField old = remaining.remove(field.getName());
            if (old == null) {
                if (!field.isNullable()) {
                    throw new DorisConnectorException("Cannot add required Delta Lake column " + field.getName());
                }
                fields.add(field);
            } else {
                fields.add(evolveUnmappedField(snapshot, old, field));
            }
        }
        if (!remaining.isEmpty()) {
            throw new DorisConnectorException("Unmapped Delta schema changes must preserve existing columns: "
                    + remaining.keySet());
        }
        return new StructType(fields);
    }

    private static StructField evolveUnmappedField(Snapshot snapshot, StructField old, StructField field) {
        if (old.equals(field)) {
            return old;
        }
        if ((old.isNullable() && !field.isNullable()) || !old.getTypeChanges().equals(field.getTypeChanges())
                || !old.getMetadata().equalsIgnoreKeys(field.getMetadata(), Set.of("comment",
                        DeltaLakeColumnDefaults.KEY))) {
            throw new DorisConnectorException("Invalid unmapped Delta schema change at " + old.getName());
        }
        DataType from = old.getDataType();
        DataType to = field.getDataType();
        if (from.equals(to)) {
            return field;
        }
        if (from instanceof StructType a && to instanceof StructType b) {
            return field.withDataType(evolveUnmapped(snapshot, a, b));
        }
        if (from instanceof ArrayType a && to instanceof ArrayType b) {
            return field.withDataType(new ArrayType(evolveUnmappedField(snapshot, a.getElementField(),
                    b.getElementField())));
        }
        if (from instanceof MapType a && to instanceof MapType b) {
            return field.withDataType(new MapType(evolveUnmappedField(snapshot, a.getKeyField(), b.getKeyField()),
                    evolveUnmappedField(snapshot, a.getValueField(), b.getValueField())));
        }
        validateWidening(snapshot, field.getName(), from, to);
        List<TypeChange> changes = new ArrayList<>(old.getTypeChanges());
        changes.add(new TypeChange(from, to));
        return field.withTypeChanges(changes);
    }

    private static void commitDdl(Engine engine, TransactionImpl transaction, DeltaLakeCommitReceipt.Guard guard) {
        try {
            TransactionCommitResult result = transaction.commit(engine, CloseableIterable.emptyIterable());
            runCommitHooks(engine, transaction.getDataPath().toString(), transaction.getProtocol(), result, false);
        } catch (Throwable problem) {
            if (guard.confirmedWinner >= 0) {
                // UC CREATE has been ratified by the receipt source; publish/checksum remain post-commit work.
                recoveredDdl(engine, transaction, guard.confirmedWinner, true);
                return;
            }
            if (guard.unknown != null) {
                throw ddlUnknown(transaction.getDataPath().toString(), guard.unknown, problem);
            }
            if (guard.otherFailure != null) {
                if (!guard.other) {
                    throw ddlFailure("Delta CREATE TABLE failed for " + transaction.getDataPath(),
                            guard.otherFailure, problem);
                }
                TableAlreadyExistsException exists =
                        new TableAlreadyExistsException(transaction.getDataPath().toString());
                exists.initCause(guard.otherFailure);
                if (problem != guard.otherFailure) {
                    exists.addSuppressed(problem);
                }
                throw exists;
            }
            if (problem instanceof Error error) {
                throw error;
            }
            throw (RuntimeException) problem;
        }
    }

    private static DorisConnectorException ddlUnknown(String path, Throwable cause, Throwable observed) {
        String message = "Delta DDL commit state is unknown for " + path + "; verify $history before retrying";
        var evidence = new java.sql.SQLException(message, "08007", cause);
        if (observed != cause) {
            evidence.addSuppressed(observed);
        }
        return new DorisConnectorException(message, evidence);
    }

    private static DorisConnectorException ddlFailure(String message, Throwable original, Throwable observed) {
        // Attach the wrapper to a fresh root, never back onto its own cause (which would create a cycle).
        var evidence = new DorisConnectorException(message, original);
        if (observed != original) {
            evidence.addSuppressed(observed);
        }
        return evidence;
    }

    private static void recoveredDdl(Engine engine, TransactionImpl transaction, long version, boolean published) {
        try {
            if (published) {
                recoveredCommitHooks(engine, transaction.getDataPath().toString(),
                        transaction.getProtocol(), preparedMetadata(transaction, null), version);
            }
        } catch (Throwable hook) {
            LOG.warn("Failed post-commit work for recovered Delta DDL version {}", version, hook);
        }
    }

    private static Snapshot ddlView(Engine engine, Snapshot snapshot, Committer committer, Metadata metadata) {
        SnapshotImpl source = (SnapshotImpl) snapshot;
        // Pure in-memory DDL view. Reuse the original lazy state, including ratified UC log segments.
        return new SnapshotImpl(source.getDataPath(), source.getVersion(), source.getLazyLogSegment(),
                new LogReplay(engine, source.getDataPath(), source.getLazyLogSegment(),
                        new Lazy<>(source::getCurrentCrcInfo)), source.getProtocol(), metadata, committer,
                SnapshotQueryContext.forVersionSnapshot(source.getPath(), source.getVersion()), Optional.empty()) {
            @Override
            public Optional<CRCInfo> getCurrentCrcInfo() {
                return source.getCurrentCrcInfo();
            }

            @Override
            public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
                return source.getActiveDomainMetadataMap();
            }

            @Override
            public Optional<List<Column>> getPhysicalClusteringColumns() {
                return source.getPhysicalClusteringColumns();
            }

            @Override
            public Optional<List<io.delta.kernel.clustering.ClusteringColumnInfo>> getClusteringColumnInfos() {
                return source.getClusteringColumnInfos();
            }

            @Override
            public long getTimestamp(Engine caller) {
                return source.getTimestamp(caller);
            }

            @Override
            public boolean wasBuiltAsLatest() {
                return source.wasBuiltAsLatest();
            }

            @Override
            public io.delta.kernel.metrics.SnapshotReport getSnapshotReport() {
                return source.getSnapshotReport();
            }

            @Override
            public io.delta.kernel.statistics.SnapshotStatistics getStatistics() {
                return source.getStatistics();
            }

            @Override
            public Optional<String> getDomainMetadata(String domain) {
                return source.getDomainMetadata(domain);
            }

            @Override
            public Optional<Long> getLatestTransactionVersion(Engine caller, String application) {
                return source.getLatestTransactionVersion(caller, application);
            }
        };
    }

    private static final ObjectMapper WRITE_METADATA_JSON = new ObjectMapper();

    static void validateAppend(Snapshot snapshot) {
        validateAppend(snapshot, DeltaLakeCatalogType.FILESYSTEM);
    }

    static void validateAppend(Snapshot snapshot, DeltaLakeCatalogType type) {
        validateDdl(snapshot.getPath(), snapshot.getProtocol(), snapshot.getMetadata(), type);
    }

    static void validateRowChange(Snapshot snapshot, DeltaLakeCatalogType type, WriteOperation operation) {
        checkAppendOnly(snapshot.getMetadata(), true);
        validateAppend(snapshot, type);
        String isolation = snapshot.getTableProperties().getOrDefault("delta.isolationLevel", "Serializable");
        if (!"Serializable".equalsIgnoreCase(isolation)) {
            throw new DorisConnectorException("Unsupported Delta " + operation + " isolation level: " + isolation);
        }
        // Kernel 4.4.1 always assigns ranges when the protocol supports row tracking.
        // Spark can suspend range assignment while removing the feature.
        if (Boolean.parseBoolean(snapshot.getTableProperties().get("delta.rowTrackingSuspended"))) {
            throw new DorisConnectorException("Cannot " + operation + " while Delta row tracking is suspended");
        }
        if (rowTrackingEnabled(snapshot)) {
            if (!supportsRowTracking(snapshot)) {
                throw new DorisConnectorException("Delta row tracking is enabled without protocol support");
            }
            MaterializedRowTrackingColumn.validateRowTrackingConfigsNotMissing(
                    snapshot.getMetadata(), snapshot.getPath());
            MaterializedRowTrackingColumn.throwIfColumnNamesConflictWithSchema(snapshot.getMetadata());
        }
        validateGlobalRowIdNames(snapshot.getSchema());
        if (snapshot.getSchema().fieldNames().stream().anyMatch(DeltaLakeDeleteScan.ROW_ID::equalsIgnoreCase)) {
            throw new DorisConnectorException("Delta " + operation + " row locator conflicts with an existing column: "
                    + DeltaLakeDeleteScan.ROW_ID);
        }
    }

    static StructType withCollations(StructType schema, Map<String, StringType> requested) {
        SchemaIterable columns = new SchemaIterable(schema);
        var iterator = columns.newMutableIterator();
        while (iterator.hasNext()) {
            var element = iterator.next();
            StringType collated = requested.remove(element.getNamePath());
            if (collated != null) {
                StructField field = element.getField();
                if (!(field.getDataType() instanceof StringType)) {
                    throw new DorisConnectorException("Expected a Delta string field at " + element.getNamePath());
                }
                element.updateField(field.withDataType(collated));
            }
        }
        if (!requested.isEmpty()) {
            throw new DorisConnectorException("Unknown Delta collation columns " + requested.keySet());
        }
        return columns.getSchema();
    }

    static void visitCollations(StructType schema, java.util.function.BiConsumer<String, StringType> visit) {
        for (var element : new SchemaIterable(schema)) {
            DataType type = element.getField().getDataType();
            if (DeltaLakeCollations.nonBinary(type)) {
                visit.accept(element.getNamePath(), (StringType) type);
            }
        }
    }

    static void validateGlobalRowIdNames(StructType schema) {
        // PluginDrivenScanNode recognizes the logical prefix, and TableColumnMapper checks physical
        // names before field IDs. A collision can change a predicate or replace data during a rewrite.
        for (var element : new SchemaIterable(schema)) {
            StructField field = element.getField();
            if (field.getName().startsWith(GLOBAL_ROW_ID_PREFIX)
                    || ColumnMapping.getPhysicalName(field).startsWith(GLOBAL_ROW_ID_PREFIX)) {
                throw new DorisConnectorException("Delta column " + element.getNamePath()
                        + " conflicts with the Doris global row ID");
            }
        }
    }

    static boolean writesDeletionVectors(Snapshot base) {
        return base.getProtocol().supportsFeature(TableFeatures.DELETION_VECTORS_RW_FEATURE)
                && TableConfig.DELETION_VECTORS_CREATION_ENABLED.fromMetadata(base.getMetadata());
    }

    static boolean supportsRowTracking(Snapshot base) {
        return TableFeatures.isRowTrackingSupported(base.getProtocol());
    }

    static boolean rowTrackingEnabled(Snapshot base) {
        return TableConfig.ROW_TRACKING_ENABLED.fromMetadata(base.getMetadata());
    }

    record RowTrackingColumns(String id, String version) {
    }

    static RowTrackingColumns rowTrackingColumns(Snapshot base) {
        Map<String, String> config = base.getMetadata().getConfiguration();
        String id = MaterializedRowTrackingColumn.MATERIALIZED_ROW_ID.getPhysicalColumnName(config);
        String version = MaterializedRowTrackingColumn.MATERIALIZED_ROW_COMMIT_VERSION.getPhysicalColumnName(config);
        if (id.isBlank() || version.isBlank() || id.equalsIgnoreCase(version)) {
            throw new DorisConnectorException("Invalid Delta materialized row tracking column names");
        }
        return new RowTrackingColumns(id, version);
    }

    static void configureRowTracking(Snapshot base, TDeltaLakeTableSink sink) {
        RowTrackingColumns columns = rowTrackingColumns(base);
        sink.setMaterializedRowIdColumnName(columns.id()).setMaterializedRowCommitVersionColumnName(columns.version());
    }

    static int vectorPrefixLength(Snapshot base) {
        Map<String, String> properties = base.getTableProperties();
        if (!Boolean.parseBoolean(properties.getOrDefault("delta.randomizeFilePrefixes", "false"))) {
            return 0;
        }
        String value = properties.getOrDefault("delta.randomPrefixLength", "2");
        try {
            int length = Integer.parseInt(value);
            if (length >= 0 && length <= 255) {
                return length;
            }
        } catch (NumberFormatException ignored) {
            // The directory component and the writer both require a bounded integral length.
        }
        throw new DorisConnectorException("Invalid Delta randomPrefixLength: " + value);
    }

    static UUID vectorUuid(String encoded) {
        try {
            UUID uuid = Base85Codec.decodeUUID(encoded);
            if (encoded.equals(Base85Codec.encodeUUID(uuid))) {
                return uuid;
            }
        } catch (RuntimeException e) {
            throw new DorisConnectorException("Invalid Delta deletion vector UUID", e);
        }
        throw new DorisConnectorException("Noncanonical Delta deletion vector UUID");
    }

    static String writeFingerprint(Snapshot snapshot) {
        return writeFingerprint(snapshot.getMetadata(), snapshot.getProtocol());
    }

    private static String writeFingerprint(Metadata metadata, Protocol protocol) {
        try {
            byte[] contract = WRITE_METADATA_JSON.writeValueAsBytes(List.of(metadata.getId(),
                    metadata.getSchemaString(), VectorUtils.toJavaList(metadata.getPartitionColumns()),
                    new TreeMap<>(metadata.getConfiguration()), protocol.getMinReaderVersion(),
                    protocol.getMinWriterVersion(), new TreeSet<>(protocol.getReaderFeatures()),
                    new TreeSet<>(protocol.getWriterFeatures())));
            return Hashing.sha256().hashBytes(contract).toString();
        } catch (JsonProcessingException e) {
            throw new DorisConnectorException("Cannot identify Delta Lake write metadata", e);
        }
    }

    static boolean materializesPartitionColumns(Snapshot snapshot) {
        return snapshot.getProtocol().supportsFeature(TableFeatures.MATERIALIZE_PARTITION_COLUMNS_W_FEATURE)
                || DeltaLakeIcebergCompat.active(snapshot.getTableProperties());
    }

    static boolean hasColumnMapping(Snapshot snapshot) {
        return ColumnMapping.getColumnMappingMode(snapshot.getTableProperties()) != ColumnMappingMode.NONE;
    }

    static String appendPath(String relative) {
        // BE reports a filesystem name. A literal Hive %2F directory contains the three characters
        // '%', '2', 'F'. Encode that name exactly once for the log's URI path.
        return new Path(relative).toUri().toString();
    }

    /** Visit only live logical files. A callback can stop a metadata DELETE before any mutation. */
    static boolean visitFiles(Engine engine, Snapshot snapshot, java.util.function.Predicate<AddFile> select,
            java.util.function.Predicate<AddFile> visit) throws IOException {
        Map<UniqueFileActionTuple, Row> missing = new LinkedHashMap<>();
        boolean hasCheckpoint = snapshot.getLogSegment().getCheckpointVersionOpt().isPresent();
        try (CreateCheckpointIterator batches = new CreateCheckpointIterator(
                engine, snapshot.getLogSegment(), Long.MIN_VALUE)) {
            while (batches.hasNext()) {
                FilteredColumnarBatch batch = batches.next();
                int add = batch.getData().getSchema().indexOf("add");
                try (CloseableIterator<Row> rows = batch.getRows()) {
                    while (rows.hasNext()) {
                        Row row = rows.next();
                        if (row.isNullAt(add)) {
                            continue;
                        }
                        AddFile file = new AddFile(row.getStruct(add));
                        if (!select.test(file)) {
                            continue;
                        }
                        if (hasCheckpoint && file.getStatsJson().isEmpty()) {
                            missing.put(LogReplayUtils.getUniqueFileAction(file), copyFileStruct(file.toRow()));
                        } else if (!visit.test(file)) {
                            return false;
                        }
                    }
                }
            }
        }
        return missing.isEmpty() || readFileExtras(engine, snapshot, missing, visit, null);
    }

    // Spark may store only add.stats_parsed. Walk newest first: a later re-add with absent stats
    // must not inherit a previous file's bounds. Use the checkpoint schema, including physical names.
    private static boolean readFileExtras(Engine engine, Snapshot snapshot,
            Map<UniqueFileActionTuple, Row> missing, java.util.function.Predicate<AddFile> visit,
            Map<String, String> providers) throws IOException {
        LogSegment segment = snapshot.getLogSegment();

        StructType file = new StructType().add("path", StringType.STRING)
                .add("deletionVector", DeletionVectorDescriptor.READ_SCHEMA);
        if (providers == null) {
            long version = segment.getCheckpointVersionOpt().get();
            StructType schema = version == snapshot.getVersion() ? snapshot.getSchema()
                    : checkpointSchema(engine, segment);
            file = file.add("stats_parsed", checkpointStatsSchema(schema));
        } else {
            file = file.add("clusteringProvider", StringType.STRING);
        }
        StructType projection = new StructType().add("add", file);
        try (ActionsIterator batches = new ActionsIterator(engine, segment.allLogFilesReversed(),
                projection, Optional.empty())) {
            while (!missing.isEmpty() && batches.hasNext()) {
                ActionWrapper batch = batches.next();
                ColumnVector add = batch.getColumnarBatch().getColumnVector(0);
                for (int i = 0; i < add.getSize(); i++) {
                    if (add.isNullAt(i)) {
                        continue;
                    }
                    var key = LogReplayUtils.getUniqueFileAction(add.getChild(0), add.getChild(1), i);
                    Row active = missing.remove(key);
                    if (active == null) {
                        continue;
                    }
                    if (providers != null) {
                        if (!add.getChild(2).isNullAt(i)) {
                            providers.put(new AddFile(active).getPath(), add.getChild(2).getString(i));
                        }
                        continue;
                    }
                    if (batch.isFromCheckpoint() && !add.getChild(2).isNullAt(i)) {
                        String json = WRITE_METADATA_JSON.writeValueAsString(statsObject(add.getChild(2), i));
                        active = new DelegateRow(active, Map.of(AddFile.FULL_SCHEMA.indexOf("stats"), json));
                    }
                    if (!visit.test(new AddFile(active))) {
                        return false;
                    }
                }
            }
        }
        return providers != null || missing.values().stream().map(AddFile::new).allMatch(visit);
    }

    private static StructType checkpointSchema(Engine engine, LogSegment segment) throws IOException {
        StructType projection = new StructType().add("metaData", Metadata.FULL_SCHEMA);
        // The segment already identifies the ratified checkpoint. Loading a new snapshot here loses
        // UC's maxCatalogVersion. Metadata-only reads also avoid opening V2 data sidecars.
        try (ActionsIterator batches = new ActionsIterator(engine, segment.getCheckpoints(),
                projection, Optional.empty())) {
            while (batches.hasNext()) {
                ActionWrapper batch = batches.next();
                if (!batch.isFromCheckpoint()) {
                    continue;
                }
                try (CloseableIterator<Row> rows = batch.getColumnarBatch().getRows()) {
                    while (rows.hasNext()) {
                        Row row = rows.next();
                        if (!row.isNullAt(0)) {
                            return Metadata.fromRow(row.getStruct(0)).getSchema();
                        }
                    }
                }
            }
        }
        throw new DorisConnectorException("Delta checkpoint " + segment.getCheckpointVersionOpt().orElse(-1L)
                + " has no metadata schema");
    }

    static final StructType RESTORE_RECEIPT = new StructType()
            .add("add", FILE_REFERENCE.add("dataChange", BooleanType.BOOLEAN))
            .add("remove", new StructType().add("path", StringType.STRING).add("deletionTimestamp", LongType.LONG)
                    .add("deletionVector", DeletionVectorDescriptor.READ_SCHEMA).add("dataChange", BooleanType.BOOLEAN))
            .add("commitInfo", new StructType().add("txnId", StringType.STRING).add("operation", StringType.STRING))
            .add("metaData", Metadata.FULL_SCHEMA).add("protocol", Protocol.FULL_SCHEMA)
            .add("domainMetadata", DomainMetadata.FULL_SCHEMA).add("cdc", FILE_REFERENCE);

    static DeltaLakeCommitReceipt.LogicalFile restoreRemoval(Row row) {
        return logicalFile(row.getStruct(SingleAction.REMOVE_FILE_ORDINAL));
    }

    static boolean matchesRestoreMetadata(CommitMetadata commit, Row row) {
        Metadata logged = Metadata.fromRow(row);
        return commit.getNewMetadataOpt().filter(m -> m.equals(logged)
                && m.getSchemaString().equals(logged.getSchemaString())
                && VectorUtils.toJavaList(m.getPartitionColumns())
                        .equals(VectorUtils.toJavaList(logged.getPartitionColumns()))).isPresent();
    }

    static boolean matchesRestoreProtocol(CommitMetadata commit, Row row) {
        return commit.getNewProtocolOpt().equals(Optional.of(Protocol.fromRow(row)));
    }

    static boolean matchesRestoreDomain(CommitMetadata commit, Row row, Set<String> seen) {
        DomainMetadata domain = DomainMetadata.fromRow(row);
        return seen.add(domain.getDomain()) && commit.getCommitDomainMetadatas().contains(domain);
    }

    static void validateRestore(Snapshot snapshot, DeltaLakeCatalogType type, boolean latest) {
        validateAppend(snapshot, type);
        if (latest && TableConfig.APPEND_ONLY_ENABLED.fromMetadata(snapshot.getMetadata())) {
            throw new DorisConnectorException("Cannot RESTORE a Delta table with delta.appendOnly=true. "
                    + "First disable append-only mode (SET PROPERTIES). In Doris use "
                    + "ALTER TABLE ... SET ('delta.appendOnly' = 'false')");
        }
        if (Boolean.parseBoolean(snapshot.getTableProperties().get("delta.rowTrackingSuspended"))) {
            throw new DorisConnectorException("Cannot RESTORE while Delta row tracking is suspended");
        }
    }

    static Protocol mergeRestoreProtocol(Protocol latest, Protocol target) {
        int reader = Math.max(latest.getMinReaderVersion(), target.getMinReaderVersion());
        int writer = Math.max(latest.getMinWriterVersion(), target.getMinWriterVersion());
        if (latest.getMinReaderVersion() == reader && latest.getMinWriterVersion() == writer
                && target.canUpgradeTo(latest)) {
            return latest;
        }
        // Protocol.merge normalizes even an explicit (1,7) into legacy (1,2). Use the version
        // floor and promote legacy capabilities to explicit features when the protocol requires it.
        Protocol merged = new Protocol(reader, writer)
                .withFeatures(latest.getImplicitlyAndExplicitlySupportedFeatures())
                .withFeatures(target.getImplicitlyAndExplicitlySupportedFeatures());
        if (!latest.canUpgradeTo(merged) || !target.canUpgradeTo(merged)) {
            throw new DorisConnectorException("Cannot preserve all Delta RESTORE protocol features");
        }
        return merged;
    }

    static Metadata restoreMetadata(Snapshot latest, Snapshot target, Protocol protocol) {
        // An empty clustering domain still leaves the clustering writer feature enabled.
        // RESTORE preserves that feature and cannot reintroduce partition columns alongside it.
        if (TableFeatures.isClusteringTableFeatureSupported(protocol) && !target.getPartitionColumnNames().isEmpty()) {
            throw new DorisConnectorException("Cannot RESTORE Delta table " + latest.getPath() + " to version "
                    + target.getVersion() + ": partition columns conflict with the clustering writer feature");
        }
        Map<String, String> previous = latest.getMetadata().getConfiguration();
        Map<String, String> config = new HashMap<>(target.getMetadata().getConfiguration());
        String maxId = ColumnMapping.COLUMN_MAPPING_MAX_COLUMN_ID_KEY;
        if (previous.containsKey(maxId) || config.containsKey(maxId)) {
            config.put(maxId, Long.toString(Math.max(Long.parseLong(previous.getOrDefault(maxId, "0")),
                    Long.parseLong(config.getOrDefault(maxId, "0")))));
        }
        if (previous.containsKey(PROTECTION_BOUNDARY)) {
            config.put(PROTECTION_BOUNDARY, Long.toString(Math.max(Long.parseLong(previous.get(PROTECTION_BOUNDARY)),
                    Long.parseLong(config.getOrDefault(PROTECTION_BOUNDARY, "0")))));
        }
        if (TableConfig.IN_COMMIT_TIMESTAMPS_ENABLED.fromMetadata(latest.getMetadata())) {
            for (String key : List.of(TableConfig.IN_COMMIT_TIMESTAMPS_ENABLED.getKey(),
                    TableConfig.IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION.getKey(),
                    TableConfig.IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP.getKey())) {
                config.remove(key);
                if (previous.containsKey(key)) {
                    config.put(key, previous.get(key));
                }
            }
        }
        if (TableFeatures.isRowTrackingSupported(protocol)) {
            for (var column : List.of(MaterializedRowTrackingColumn.MATERIALIZED_ROW_ID,
                    MaterializedRowTrackingColumn.MATERIALIZED_ROW_COMMIT_VERSION)) {
                String key = column.getMaterializedColumnNameProperty();
                if (previous.containsKey(key)) {
                    config.putIfAbsent(key, previous.get(key));
                }
            }
        }
        if (latest.getCommitter() instanceof CatalogCommitter catalog) {
            config.putAll(catalog.getRequiredTableProperties());
        }
        if (DeltaLakeIcebergCompat.active(previous) || DeltaLakeIcebergCompat.active(config)) {
            for (String key : List.of(DeltaLakeIcebergCompat.V2, DeltaLakeIcebergCompat.V3,
                    DeltaLakeIcebergCompat.WRITER_V1, DeltaLakeIcebergCompat.WRITER_V3)) {
                if (Boolean.parseBoolean(previous.get(key)) != Boolean.parseBoolean(config.get(key))) {
                    throw new DorisConnectorException("Cannot RESTORE across an Iceberg compatibility change: " + key);
                }
            }
            if (!latest.getPartitionColumnNames().equals(target.getPartitionColumnNames())) {
                throw new DorisConnectorException("Cannot RESTORE a different Iceberg partition specification");
            }
        }
        Metadata metadata = target.getMetadata().withReplacedConfiguration(config);
        MaterializedRowTrackingColumn.validateRowTrackingConfigsNotMissing(metadata, latest.getPath());
        MaterializedRowTrackingColumn.throwIfColumnNamesConflictWithSchema(metadata);
        return metadata;
    }

    static void collectRestorePaths(String root, Row row, Set<String> paths) {
        AddFile add = new AddFile(row);
        paths.add(dataPath(root, add.getPath()));
        add.getDeletionVector().filter(dv -> !dv.isInline())
                .ifPresent(dv -> paths.add(dv.getAbsolutePath(root)));
    }

    static void restoreProviders(Engine engine, Snapshot target, Collection<Row> additions,
            Map<String, String> providers) throws IOException {
        if (additions.isEmpty() || !TableFeatures.isClusteringTableFeatureSupported(target.getProtocol())) {
            return;
        }
        Map<UniqueFileActionTuple, Row> pending = new HashMap<>();
        additions.forEach(row -> pending.put(LogReplayUtils.getUniqueFileAction(new AddFile(row)), row));
        readFileExtras(engine, target, pending, null, providers);
    }

    private static final StructType CLUSTERED_FILE = AddFile.FULL_SCHEMA.add("clusteringProvider", StringType.STRING);
    private static final StructType CLUSTERED_ACTION = new StructType().add("add", CLUSTERED_FILE);

    // Kernel 4.4.1 writes the replay batches directly to the checkpoint. Its AddFile schema
    // omits clusteringProvider, so include it on both JSON and previous checkpoint inputs.
    static StructType checkpointProjection(StructType schema) {
        if (!schema.equals(SingleAction.CHECKPOINT_SCHEMA)
                && !schema.equals(LogReplay.withSidecarFileSchema(SingleAction.CHECKPOINT_SCHEMA))) {
            return schema;
        }
        List<StructField> fields = new ArrayList<>(schema.fields());
        int add = schema.indexOf("add");
        fields.set(add, fields.get(add).withDataType(CLUSTERED_FILE));
        return new StructType(fields);
    }

    private static Row publishRestore(Row action, DeltaLakeRestorePlan plan) {
        if (!action.isNullAt(SingleAction.COMMIT_INFO_ORDINAL)) {
            var fields = copyFields(action.getStruct(SingleAction.COMMIT_INFO_ORDINAL));
            StructType info = RowChanges.INFO;
            fields.put(info.indexOf("operation"), "RESTORE");
            fields.put(info.indexOf("readVersion"), plan.latest.getVersion());
            fields.put(info.indexOf("operationParameters"), VectorUtils.stringStringMapValue(plan.parameters));
            fields.put(info.indexOf("operationMetrics"), VectorUtils.stringStringMapValue(plan.metrics()));
            fields.put(info.indexOf("isolationLevel"), "Serializable");
            fields.put(info.indexOf("isBlindAppend"), false);
            return new GenericRow(RowChanges.COMMIT, Map.of(0, new GenericRow(info, fields)));
        }
        if (!action.isNullAt(SingleAction.ADD_FILE_ORDINAL) && !plan.providers.isEmpty()) {
            Row file = action.getStruct(SingleAction.ADD_FILE_ORDINAL);
            String provider = plan.providers.get(new AddFile(file).getPath());
            if (provider != null) {
                var fields = copyFields(file);
                fields.put(CLUSTERED_FILE.indexOf("clusteringProvider"), provider);
                return new GenericRow(CLUSTERED_ACTION, Map.of(0, new GenericRow(CLUSTERED_FILE, fields)));
            }
        }
        return action;
    }

    private static List<Row> restoreActions(Engine engine, DeltaLakeRestorePlan plan, Protocol protocol,
            boolean maskRemovals) throws IOException {
        List<Row> actions = new ArrayList<>(plan.removals.actions.size() + plan.additions().size());
        for (Row removal : plan.removals.actions) {
            actions.add(maskRemovals ? new CdfOverwriteRemoval(removal) : removal);
        }
        boolean tracking = TableFeatures.isRowTrackingSupported(protocol);
        long watermark = tracking ? DeltaLakeDeleteConflictChecker.highWatermark(plan.latest) : -1;
        long next = watermark;
        for (Row source : plan.additions()) {
            AddFile file = new AddFile(source);
            Map<Integer, Object> fields = new HashMap<>();
            fields.put(AddFile.FULL_SCHEMA.indexOf("dataChange"), true);
            if (tracking && file.getBaseRowId().isPresent() && file.getBaseRowId().get() > watermark) {
                throw new DorisConnectorException("Delta RESTORE baseRowId exceeds current high watermark for "
                        + file.getPath());
            }
            if (tracking && file.getBaseRowId().isEmpty()) {
                Optional<Long> count = file.getNumRecords();
                long records = count.orElseGet(() -> footerRows(engine, plan.target, file));
                if (records < 0) {
                    throw new DorisConnectorException("Negative Delta RESTORE row count for " + file.getPath());
                }
                if (count.isEmpty()) {
                    var stats = WRITE_METADATA_JSON.readTree(file.getStatsJson().orElse("{}"));
                    if (!stats.isObject()) {
                        throw new DorisConnectorException("Invalid Delta RESTORE stats for " + file.getPath());
                    }
                    ((ObjectNode) stats).put("numRecords", records);
                    fields.put(AddFile.FULL_SCHEMA.indexOf("stats"), stats.toString());
                }
                try {
                    Math.incrementExact(next);
                    next = Math.addExact(next, records);
                } catch (ArithmeticException overflow) {
                    throw new DorisConnectorException("Delta RESTORE row ID allocation overflow", overflow);
                }
            }
            actions.add(SingleAction.createAddFileSingleAction(new DelegateRow(source, fields)));
        }
        return actions;
    }

    /** Returns whether the catalog's display metadata needs refreshing. */
    static boolean commitRestore(AlterTarget destination, DeltaLakeRestorePlan plan) throws IOException {
        SnapshotImpl latest = (SnapshotImpl) plan.latest;
        Engine engine = destination.engine();
        Protocol protocol = mergeRestoreProtocol(latest.getProtocol(), plan.target.getProtocol());
        Metadata metadata = restoreMetadata(latest, plan.target, protocol);
        validateDdl(destination.path(), protocol, metadata, destination.catalog());
        validateNativeWriter(protocol, metadata, destination.path());
        // Kernel checks the resulting metadata. The old state permits removals even when the
        // restore re-enables appendOnly. Always publish the original dataChange=true actions.
        boolean mask = !plan.removals.isEmpty() && (TableConfig.APPEND_ONLY_ENABLED.fromMetadata(metadata)
                || !plan.additions().isEmpty() && TableConfig.CHANGE_DATA_FEED_ENABLED.fromMetadata(metadata));
        List<Row> actions = restoreActions(engine, plan, protocol, mask);
        var guard = new DeltaLakeCommitReceipt.Guard(destination.source(), plan);
        Committer delegate = latest.getCommitter();
        Committer publisher = (e, rows, commit) -> {
            var unmasked = mask ? rows.map(CdfOverwriteRemoval::forPublication) : rows;
            return delegate.commit(e, unmasked.map(row -> publishRestore(row, plan)), commit);
        };
        boolean metadataChanged = !metadata.equals(latest.getMetadata())
                || !metadata.getSchemaString().equals(latest.getMetadata().getSchemaString())
                || !latest.getPartitionColumnNames().equals(plan.target.getPartitionColumnNames());
        var txn = new TransactionImpl(false, latest.getDataPath(), Optional.of(latest), ENGINE_INFO,
                Operation.MANUAL_UPDATE, Optional.of(protocol).filter(p -> !p.equals(latest.getProtocol())),
                Optional.of(metadata).filter(m -> metadataChanged), guard.wrap(publisher), Optional.empty(),
                Optional.empty(), Optional.of(0), 0, System::currentTimeMillis);
        if (TableFeatures.isClusteringTableFeatureSupported(protocol)) {
            String domain = "delta.clustering";
            String config = plan.target.getDomainMetadata(domain).orElse("{\"clusteringColumns\":[]}");
            if (!latest.getDomainMetadata(domain).equals(Optional.of(config))) {
                txn.addDomainMetadataInternal(domain, config);
            }
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new DorisConnectorException("Delta RESTORE interrupted before commit");
        }
        Snapshot head = destination.load().load();
        if (head.getVersion() != latest.getVersion() || !destination.id().equals(tableId(head))) {
            throw new DorisConnectorException("Concurrent Delta RESTORE conflict. Retry the statement");
        }
        try (var pending = CloseableIterable.inMemoryIterable(Utils.toCloseableIterator(actions.iterator()))) {
            TransactionCommitResult result = txn.commit(engine, pending);
            if (!destination.managed() || publishAlter(destination, result.getVersion())) {
                runCommitHooks(engine, destination.path(), txn.getProtocol(), result, true);
            }
        } catch (Throwable failure) {
            if (guard.confirmedWinner >= 0) {
                recoveredDdl(engine, txn, guard.confirmedWinner,
                        !destination.managed() || publishAlter(destination, guard.confirmedWinner));
            } else if (guard.unknown != null || failure instanceof CommitStateUnknownException) {
                String message = "Delta RESTORE commit state is unknown for " + destination.path()
                        + "; verify $history before retrying";
                var cause = new java.sql.SQLException(message, "08007",
                        guard.unknown == null ? failure : guard.unknown);
                throw new DorisConnectorException(message, cause);
            } else if (guard.otherFailure != null) {
                throw ddlFailure("Concurrent Delta RESTORE conflict. Retry the statement", guard.otherFailure, failure);
            } else {
                throw failure;
            }
        }
        return metadataChanged;
    }

    static class FileRemovals {
        final long timestamp = System.currentTimeMillis();
        final List<Row> actions = new ArrayList<>();

        void remove(AddFile file) {
            remove(file, true);
        }

        void remove(AddFile file, boolean dataChange) {
            actions.add(SingleAction.createRemoveFileSingleAction(
                    copyFileStruct(file.toRemoveFileRow(dataChange, Optional.of(timestamp)))));
        }

        boolean isEmpty() {
            return actions.isEmpty();
        }

        String probePath() {
            return new RemoveFile(actions.get(0).getStruct(SingleAction.REMOVE_FILE_ORDINAL)).getPath();
        }
    }

    record OptimizeSourceFile(
            String rawPath,
            long sizeBytes,
            Map<String, String> physicalPartitionValues,
            OptionalLong numRecords,
            long modificationTime,
            DeletionVectorDescriptor deletionVector,
            OptionalLong baseRowId,
            OptionalLong defaultRowCommitVersion) {
        boolean hasDv() {
            return deletionVector != null;
        }

        long dvCardinality() {
            return hasDv() ? deletionVector.getCardinality() : 0L;
        }

        String dvUniqueId() {
            return hasDv() ? deletionVector.getUniqueId() : null;
        }

        Optional<TDeltaLakeDeletionVectorDesc> scanVector(String tablePath) {
            return encodeDeletionVector(deletionVector, tablePath);
        }
    }

    record FileRowTracking(long baseRowId, long defaultRowCommitVersion) {
    }

    static Optional<FileRowTracking> optimizeFileTracking(Row scanRow) {
        Optional<Long> baseId = InternalScanFileUtils.getBaseRowId(scanRow);
        Optional<Long> defaultVer = InternalScanFileUtils.getDefaultRowCommitVersion(scanRow);
        if (baseId.isEmpty() || defaultVer.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new FileRowTracking(baseId.get(), defaultVer.get()));
    }

    static List<OptimizeSourceFile> collectActiveOptimizeFiles(Engine engine, Snapshot snapshot,
            boolean needExactCountsForAll) throws IOException {
        List<OptimizeSourceFile> result = new ArrayList<>();
        visitFiles(engine, snapshot, add -> true, add -> {
            Optional<DeletionVectorDescriptor> dvOpt = add.getDeletionVector();
            boolean hasDv = dvOpt.isPresent() && dvOpt.get().getCardinality() > 0L;
            Optional<Long> statsRecords = add.getNumRecords();
            OptionalLong numRecords;
            if (statsRecords.isPresent()) {
                numRecords = OptionalLong.of(statsRecords.get());
            } else if (hasDv || needExactCountsForAll) {
                numRecords = OptionalLong.of(footerRows(engine, snapshot, add));
            } else {
                numRecords = OptionalLong.empty();
            }
            OptionalLong baseRowId = add.getBaseRowId().map(OptionalLong::of).orElseGet(OptionalLong::empty);
            OptionalLong defaultVer = add.getDefaultRowCommitVersion()
                    .map(OptionalLong::of).orElseGet(OptionalLong::empty);
            result.add(new OptimizeSourceFile(
                    add.getPath(),
                    add.getSize(),
                    Collections.unmodifiableMap(new LinkedHashMap<>(stringMap(add.getPartitionValues()))),
                    numRecords,
                    add.getModificationTime(),
                    hasDv ? dvOpt.get() : null,
                    baseRowId,
                    defaultVer));
            return true;
        });
        return result;
    }

    static final class OptimizeFiles extends FileRemovals {
        private static final StructType INFO = CommitInfo.FULL_SCHEMA
                .add("readVersion", LongType.LONG)
                .add("isolationLevel", StringType.STRING)
                .add("tags", new MapType(StringType.STRING, StringType.STRING, true));
        private static final StructType COMMIT = new StructType().add("commitInfo", INFO);

        private final Path root;
        private final String tablePath;
        private final long readVersion;
        private final boolean trackRows;
        private final DeltaOptimizePlanner.OptimizePlan plan;
        private final Set<URI> sourceUris = new HashSet<>();
        private final Set<URI> outputs = new HashSet<>();
        private final Set<String> newData = new HashSet<>();
        private final Map<String, Map<String, String>> groupSourcePartitions = new HashMap<>();
        private final Map<String, String> encodedPathToGroupId = new HashMap<>();
        private final long bytesAdded;
        private final long bytesRemoved;
        private final long partitionsOptimized;
        private final long numDeletionVectorsRemoved;
        private final long numDeletedRowsRemoved;
        private final Map<String, String> operationParameters;
        private final Map<String, String> operationMetrics;

        OptimizeFiles(Engine engine, Snapshot attempt, DeltaOptimizePlanner.OptimizePlan plan,
                Map<String, TDeltaLakeCommitData> outputFiles, Map<String, String> relativePathToGroupId)
                throws IOException {
            this.plan = plan;
            this.tablePath = attempt.getPath();
            this.root = new Path(tablePath);
            this.readVersion = attempt.getVersion();
            this.trackRows = rowTrackingEnabled(attempt);

            long addedBytes = 0L;
            long minFileSize = Long.MAX_VALUE;
            long maxFileSize = 0L;
            for (var entry : outputFiles.entrySet()) {
                String encoded = appendPath(entry.getKey());
                TDeltaLakeCommitData data = entry.getValue();
                newData.add(encoded);
                outputs.add(outputKey(new Path(data.getFilePath()).toUri()));
                String groupId = relativePathToGroupId.get(entry.getKey());
                if (groupId != null) {
                    encodedPathToGroupId.put(encoded, groupId);
                }
                addedBytes = Math.addExact(addedBytes, data.getFileSize());
                minFileSize = Math.min(minFileSize, data.getFileSize());
                maxFileSize = Math.max(maxFileSize, data.getFileSize());
            }
            this.bytesAdded = addedBytes;

            for (DeltaOptimizePlanner.PlannedGroup group : plan.groups()) {
                groupSourcePartitions.put(group.groupId(), group.physicalPartitionValues());
            }

            Set<String> pendingRaw = new HashSet<>(plan.sourceFilesByRawPath().keySet());
            long[] removedTotals = {0L, 0L, 0L};
            Set<Map<String, String>> touchedPartitions = new HashSet<>();
            visitFiles(engine, attempt, add -> {
                if (referencesOutput(add.toRow())) {
                    throw new DorisConnectorException("Delta OPTIMIZE output already belongs to an active file: "
                            + add.getPath());
                }
                return plan.sourceFilesByRawPath().containsKey(add.getPath());
            }, add -> {
                String rawPath = add.getPath();
                OptimizeSourceFile expected = plan.sourceFilesByRawPath().get(rawPath);
                var dvOpt = add.getDeletionVector();
                boolean hasDv = dvOpt.isPresent() && dvOpt.get().getCardinality() > 0L;
                String dvId = hasDv ? dvOpt.get().getUniqueId() : null;
                long dvCard = hasDv ? dvOpt.get().getCardinality() : 0L;
                if (!pendingRaw.remove(rawPath)
                        || add.getSize() != expected.sizeBytes()
                        || hasDv != expected.hasDv()
                        || dvCard != expected.dvCardinality()
                        || !java.util.Objects.equals(dvId, expected.dvUniqueId())) {
                    throw new DorisConnectorException(
                            "Concurrent Delta commit modified OPTIMIZE source file: " + rawPath);
                }
                sourceUris.add(fileUri(rawPath));
                remove(add, false);
                removedTotals[0] = Math.addExact(removedTotals[0], add.getSize());
                if (hasDv) {
                    removedTotals[1]++;
                    removedTotals[2] = Math.addExact(removedTotals[2], dvCard);
                }
                touchedPartitions.add(expected.physicalPartitionValues());
                return true;
            });
            if (!pendingRaw.isEmpty()) {
                throw new DorisConnectorException("Concurrent Delta commit removed OPTIMIZE source file: "
                        + pendingRaw.iterator().next());
            }
            this.bytesRemoved = removedTotals[0];
            this.numDeletionVectorsRemoved = removedTotals[1];
            this.numDeletedRowsRemoved = removedTotals[2];
            this.partitionsOptimized = attempt.getPartitionColumnNames().isEmpty()
                    ? (actions.isEmpty() ? 0L : 1L) : touchedPartitions.size();
            this.operationParameters = Map.of("predicate", plan.predicateText(), "auto", "false");

            Map<String, String> metrics = new LinkedHashMap<>();
            metrics.put("numAddedFiles", Long.toString(outputFiles.size()));
            metrics.put("numRemovedFiles", Long.toString(actions.size()));
            metrics.put("numAddedBytes", Long.toString(this.bytesAdded));
            metrics.put("numRemovedBytes", Long.toString(this.bytesRemoved));
            metrics.put("minFileSize", Long.toString(outputFiles.isEmpty() ? 0L : minFileSize));
            metrics.put("maxFileSize", Long.toString(outputFiles.isEmpty() ? 0L : maxFileSize));
            metrics.put("partitionsOptimized", Long.toString(this.partitionsOptimized));
            metrics.put("numDeletionVectorsRemoved", Long.toString(this.numDeletionVectorsRemoved));
            metrics.put("numDeletedRowsRemoved", Long.toString(this.numDeletedRowsRemoved));
            this.operationMetrics = Map.copyOf(metrics);
        }

        private URI fileUri(String path) {
            return outputKey(new Path(root, new Path(URI.create(path))).toUri());
        }

        long numDeletionVectorsRemoved() {
            return numDeletionVectorsRemoved;
        }

        DeltaOptimizePlanner.OptimizeMetrics toMetrics(int numAddedFiles) {
            return new DeltaOptimizePlanner.OptimizeMetrics(
                    plan.qualifiedPath(),
                    numAddedFiles,
                    actions.size(),
                    bytesAdded,
                    bytesRemoved,
                    partitionsOptimized,
                    numDeletionVectorsRemoved,
                    numDeletedRowsRemoved);
        }

        Set<DeltaLakeCommitReceipt.LogicalFile> expectedRemovals() {
            Set<DeltaLakeCommitReceipt.LogicalFile> files = new HashSet<>();
            for (Row row : actions) {
                files.add(logicalFile(row.getStruct(SingleAction.REMOVE_FILE_ORDINAL)));
            }
            return files;
        }

        Set<DeltaLakeCommitReceipt.LogicalFile> expectedAdditions() {
            Set<DeltaLakeCommitReceipt.LogicalFile> files = new HashSet<>();
            for (String path : newData) {
                files.add(new DeltaLakeCommitReceipt.LogicalFile(path, null, 0, 0));
            }
            return files;
        }

        boolean referencesOutput(Row action) {
            if (outputs.isEmpty()) {
                return false;
            }
            String path = action.getString(action.getSchema().indexOf("path"));
            URI data = new Path(new Path(tablePath), new Path(URI.create(path))).toUri();
            return outputs.contains(outputKey(data)) || outputs.contains(diskVector(action, tablePath));
        }

        void checkInterveningCommits(Engine engine, CommitRange range) throws IOException {
            for (FileStatus file : range.getDeltaFiles()) {
                boolean nonempty = false;
                try (CloseableIterator<ColumnarBatch> batches = engine.getJsonHandler().readJsonFiles(
                        singleLogFile(file), OVERWRITE_CHANGES, Optional.empty())) {
                    while (batches.hasNext()) {
                        try (CloseableIterator<Row> rows = batches.next().getRows()) {
                            while (rows.hasNext()) {
                                nonempty = true;
                                Row row = rows.next();
                                if (!row.isNullAt(OVERWRITE_CHANGES.indexOf("protocol"))
                                        || !row.isNullAt(OVERWRITE_CHANGES.indexOf("metaData"))) {
                                    throw new DorisConnectorException(
                                            "Concurrent Delta metadata change conflicts with OPTIMIZE: "
                                                    + file.getPath());
                                }
                                int remIdx = OVERWRITE_CHANGES.indexOf("remove");
                                if (!row.isNullAt(remIdx)) {
                                    RemoveFile rem = new RemoveFile(row.getStruct(remIdx));
                                    if (sourceUris.contains(fileUri(rem.getPath()))) {
                                        throw new DorisConnectorException(
                                                "Concurrent Delta commit removed or modified an OPTIMIZE source file: "
                                                        + rem.getPath());
                                    }
                                }
                            }
                        }
                    }
                }
                if (!nonempty) {
                    throw new IOException("Empty Delta commit in OPTIMIZE conflict check: " + file.getPath());
                }
            }
        }

        Row prepareAddAction(Row generated, String relativePath) {
            Row addStruct = generated.getStruct(SingleAction.ADD_FILE_ORDINAL);
            Map<Integer, Object> overrides = new HashMap<>();
            overrides.put(AddFile.FULL_SCHEMA.indexOf("dataChange"), false);
            String groupId = encodedPathToGroupId.get(appendPath(relativePath));
            if (groupId == null && plan.groups().size() == 1) {
                groupId = plan.groups().get(0).groupId();
            }
            Map<String, String> sourcePartition = groupId == null ? null : groupSourcePartitions.get(groupId);
            if (sourcePartition != null) {
                overrides.put(AddFile.FULL_SCHEMA.indexOf("partitionValues"),
                        VectorUtils.stringStringMapValue(sourcePartition));
            }
            return SingleAction.createAddFileSingleAction(new DelegateRow(addStruct, overrides));
        }

        Row forPublication(Row action) {
            if (!action.isNullAt(SingleAction.ADD_FILE_ORDINAL)) {
                Row add = action.getStruct(SingleAction.ADD_FILE_ORDINAL);
                int dcIdx = AddFile.FULL_SCHEMA.indexOf("dataChange");
                if (add.isNullAt(dcIdx) || add.getBoolean(dcIdx)) {
                    return SingleAction.createAddFileSingleAction(
                            new DelegateRow(add, Map.of(dcIdx, false)));
                }
                return action;
            }
            if (action.isNullAt(SingleAction.COMMIT_INFO_ORDINAL)) {
                return action;
            }
            Row original = action.getStruct(SingleAction.COMMIT_INFO_ORDINAL);
            Map<Integer, Object> fields = copyFields(original);
            fields.put(INFO.indexOf("operation"), "OPTIMIZE");
            fields.put(INFO.indexOf("isBlindAppend"), false);
            fields.put(INFO.indexOf("readVersion"), readVersion);
            fields.put(INFO.indexOf("isolationLevel"), "WriteSerializable");
            fields.put(INFO.indexOf("operationParameters"),
                    VectorUtils.stringStringMapValue(operationParameters));
            fields.put(INFO.indexOf("operationMetrics"),
                    VectorUtils.stringStringMapValue(operationMetrics));
            if (trackRows) {
                fields.put(INFO.indexOf("tags"), VectorUtils.stringStringMapValue(
                        Map.of("delta.rowTracking.preserved", "true")));
            }
            return new GenericRow(COMMIT, Map.of(0, new GenericRow(INFO, fields)));
        }
    }

    /** File removals and path membership reflect exactly one snapshot. Rebuild both after a disjoint commit. */
    static final class OverwriteFiles extends FileRemovals {
        private final Path root;
        private final boolean wholeTable;
        private final java.util.function.Predicate<Map<String, String>> target;
        private final Set<URI> replaced = new HashSet<>();
        private final Set<URI> retained = new HashSet<>();

        OverwriteFiles(Snapshot snapshot, boolean wholeTable,
                java.util.function.Predicate<Map<String, String>> target) {
            this.root = new Path(snapshot.getPath());
            this.wholeTable = wholeTable;
            this.target = target;
        }

        void collect(Engine engine, Snapshot snapshot, Set<URI> newFiles) throws IOException {
            visitFiles(engine, snapshot, add -> {
                URI path = fileUri(add.getPath());
                if (newFiles.contains(path)) {
                    throw new DorisConnectorException("Delta OVERWRITE output already belongs to an active file: "
                            + path);
                }
                if (wholeTable) {
                    return true;
                }
                boolean selected = target.test(stringMap(add.getPartitionValues()));
                (selected ? replaced : retained).add(path);
                return selected;
            }, add -> {
                remove(add);
                return true;
            });
        }

        private URI fileUri(String path) {
            return new Path(root, new Path(URI.create(path))).toUri();
        }

        void checkInterveningCommits(Engine engine, CommitRange range) throws IOException {
            // Kernel validates that both endpoints and all intermediate versions exist. Read every
            // action, including dataChange=false rewrites that move files without changing rows.
            for (FileStatus file : range.getDeltaFiles()) {
                boolean nonempty = false;
                try (CloseableIterator<ColumnarBatch> batches = engine.getJsonHandler().readJsonFiles(
                        singleLogFile(file), OVERWRITE_CHANGES, Optional.empty())) {
                    while (batches.hasNext()) {
                        try (CloseableIterator<Row> rows = batches.next().getRows()) {
                            while (rows.hasNext()) {
                                nonempty = true;
                                if (intersects(rows.next())) {
                                    throw new DorisConnectorException(
                                            "Concurrent Delta commit conflicts with OVERWRITE: " + file.getPath());
                                }
                            }
                        }
                    }
                }
                if (!nonempty) {
                    throw new IOException("Empty Delta commit in overwrite conflict check: " + file.getPath());
                }
            }
        }

        private boolean intersects(Row row) {
            if (!row.isNullAt(OVERWRITE_CHANGES.indexOf("protocol"))
                    || !row.isNullAt(OVERWRITE_CHANGES.indexOf("metaData"))) {
                return true; // even if a later commit changes the metadata back
            }
            int add = OVERWRITE_CHANGES.indexOf("add");
            if (!row.isNullAt(add)) {
                return wholeTable || target.test(stringMap(new AddFile(row.getStruct(add)).getPartitionValues()));
            }
            int index = OVERWRITE_CHANGES.indexOf("remove");
            if (row.isNullAt(index)) {
                return false;
            }
            RemoveFile remove = new RemoveFile(row.getStruct(index));
            URI path = fileUri(remove.getPath());
            if (wholeTable || replaced.contains(path)) {
                return true;
            }
            Optional<MapValue> values = remove.getPartitionValues();
            if (values.isPresent() && values.get().getSize() > 0) {
                return target.test(stringMap(values.get()));
            }
            // A non-extended remove is disjoint only if the attempt snapshot proves it.
            return !retained.contains(path);
        }
    }

    static final class RowChanges extends FileRemovals {
        private static final StructType INFO = CommitInfo.FULL_SCHEMA
                .add("readVersion", LongType.LONG)
                .add("isolationLevel", StringType.STRING)
                .add("tags", new MapType(StringType.STRING, StringType.STRING, true));
        private static final StructType COMMIT = new StructType().add("commitInfo", INFO);
        private final BooleanSupplier cancelled;
        private final List<Row> replacements = new ArrayList<>();
        private final Map<String, Map<String, String>> sourcePartitions = new HashMap<>();
        private final Set<String> newData = new HashSet<>();
        private final List<DeltaLakeCommitReceipt.ChangeFile> changes = new ArrayList<>();
        private final Set<URI> outputs = new HashSet<>();
        final String tablePath;
        final WriteOperation operation;
        private final long readVersion;
        private final boolean trackRows;
        private Map<String, String> metrics;
        private long rows;

        RowChanges(Snapshot base, BooleanSupplier cancelled, WriteOperation operation) {
            this.cancelled = cancelled;
            this.operation = operation;
            tablePath = base.getPath();
            readVersion = base.getVersion();
            trackRows = rowTrackingEnabled(base);
        }

        long affectedRows() {
            return rows;
        }

        // Allocate the set only on outcome recovery. A path alone cannot identify an old DV.
        Set<DeltaLakeCommitReceipt.LogicalFile> expectedRemovals() {
            Set<DeltaLakeCommitReceipt.LogicalFile> files = new HashSet<>();
            for (Row row : actions) {
                files.add(logicalFile(row.getStruct(SingleAction.REMOVE_FILE_ORDINAL)));
            }
            return files;
        }

        Set<DeltaLakeCommitReceipt.LogicalFile> expectedAdditions() {
            Set<DeltaLakeCommitReceipt.LogicalFile> files = new HashSet<>();
            for (String path : newData) {
                files.add(new DeltaLakeCommitReceipt.LogicalFile(path, null, 0, 0));
            }
            for (Row row : replacements) {
                files.add(logicalFile(row.getStruct(SingleAction.ADD_FILE_ORDINAL)));
            }
            return files;
        }

        boolean referencesOutput(Row action) {
            if (outputs.isEmpty()) {
                return false;
            }
            String path = action.getString(action.getSchema().indexOf("path"));
            URI data = new Path(new Path(tablePath), new Path(URI.create(path))).toUri();
            return outputs.contains(outputKey(data)) || outputs.contains(diskVector(action, tablePath));
        }

        Set<DeltaLakeCommitReceipt.ChangeFile> expectedChanges() {
            return new HashSet<>(changes);
        }

        private void updateVector(AddFile source, TDeltaLakeCommitData file) throws IOException {
            var updated = new DeletionVectorDescriptor("u", file.getDvUuidEncoded(), Optional.of(file.getDvOffset()),
                    file.getDvSizeInBytes(), file.getDvCardinality());
            long old = source.getDeletionVector().map(DeletionVectorDescriptor::getCardinality).orElse(0L);
            String stats = DeltaLakeRowChangeReports.widenStats(source.getStatsJson().orElse(null),
                    file.getSourceNumRecords(), old);
            // Keep physical keys, tags, mtime, baseRowId and defaultRowCommitVersion unchanged.
            Row copy = copyFileStruct(source.toRow());
            var replacement = new DelegateRow(copy, Map.of(
                    AddFile.FULL_SCHEMA.indexOf("dataChange"), true,
                    AddFile.FULL_SCHEMA.indexOf("deletionVector"), updated.toRow(),
                    AddFile.FULL_SCHEMA.indexOf("stats"), stats));
            replacements.add(SingleAction.createAddFileSingleAction(replacement));
        }

        private Row inheritPartition(Row generated, String source) {
            // The Kernel writer can canonicalize partition literals. A rewrite must preserve
            // the exact physical partition map that the old log entry carried.
            var partitions = VectorUtils.stringStringMapValue(sourcePartitions.get(source));
            Row file = new DelegateRow(generated.getStruct(SingleAction.ADD_FILE_ORDINAL),
                    Map.of(AddFile.FULL_SCHEMA.indexOf("partitionValues"), partitions));
            return SingleAction.createAddFileSingleAction(file);
        }

        void checkCancelled() {
            if (cancelled.getAsBoolean()) {
                throw new DorisConnectorException("Delta " + operation + " cancelled before publication");
            }
        }

        private Row forPublication(Row action) {
            if (action.isNullAt(SingleAction.COMMIT_INFO_ORDINAL)) {
                return action;
            }
            // Operation.WRITE is only the Kernel transaction builder's operation. Preserve the
            // generated txnId and both timestamps when publishing the original SQL operation.
            Row original = action.getStruct(SingleAction.COMMIT_INFO_ORDINAL);
            Map<Integer, Object> fields = copyFields(original);
            fields.put(INFO.indexOf("operation"), operation.name());
            fields.put(INFO.indexOf("isBlindAppend"), false);
            fields.put(INFO.indexOf("readVersion"), readVersion);
            fields.put(INFO.indexOf("isolationLevel"), "Serializable");
            fields.put(INFO.indexOf("operationMetrics"), VectorUtils.stringStringMapValue(metrics));
            if (trackRows) {
                fields.put(INFO.indexOf("tags"), VectorUtils.stringStringMapValue(
                        Map.of("delta.rowTracking.preserved", "true")));
            }
            return new GenericRow(COMMIT, Map.of(0, new GenericRow(INFO, fields)));
        }
    }

    // Open through the snapshot engine so UC reads retain their table-scoped credentials.
    // A footer-only read sums physical row groups without applying an existing deletion vector.
    private static long footerRows(Engine engine, Snapshot base, AddFile add) {
        if (!(engine instanceof DeltaLakeEngine delta)) {
            throw new DorisConnectorException("Delta requires FileIO to verify the physical row count");
        }
        String path = dataPath(base.getPath(), add.getPath());
        try (var reader = ParquetFileReader.open(parquetInput(delta.fileIO(), path, add.getSize()))) {
            return reader.getRecordCount();
        } catch (IOException e) {
            throw new DorisConnectorException("Cannot verify Delta physical row count for " + add.getPath(), e);
        }
    }

    static void verifyIcebergTracking(DeltaLakeFileIO io, Snapshot snapshot, TDeltaLakeCommitData file,
            boolean includesVersion) throws IOException {
        // A mixed-version worker may understand row tracking but omit the two Iceberg field IDs.
        // Do not commit that output, even when a worker reports the expected row count.
        RowTrackingColumns tracking = rowTrackingColumns(snapshot);
        try (var reader = ParquetFileReader.open(parquetInput(io, file.getFilePath(), file.getFileSize()))) {
            var schema = reader.getFooter().getFileMetaData().getSchema();
            requireTrackingField(schema, tracking.id(), DeltaLakeIcebergCompat.ROW_ID);
            if (includesVersion) {
                requireTrackingField(schema, tracking.version(), DeltaLakeIcebergCompat.ROW_VERSION);
            }
        }
    }

    private static void requireTrackingField(org.apache.parquet.schema.MessageType schema, String name, int expected) {
        if (!schema.containsField(name) || schema.getType(name).getId() == null
                || schema.getType(name).getId().intValue() != expected) {
            throw new DorisConnectorException("icebergCompatV3 requires field ID " + expected + " for " + name);
        }
    }

    private static InputFile parquetInput(DeltaLakeFileIO io, String path, long size) {
        var source = io.newInputFile(path, size);
        return new InputFile() {
            @Override
            public long getLength() throws IOException {
                return source.length();
            }

            @Override
            public SeekableInputStream newStream() throws IOException {
                var stream = source.newStream();
                return new DelegatingSeekableInputStream(stream) {
                    @Override
                    public long getPos() throws IOException {
                        return stream.getPos();
                    }

                    @Override
                    public void seek(long position) throws IOException {
                        stream.seek(position);
                    }
                };
            }
        };
    }

    static Optional<RowChanges> metadataDelete(Engine engine, Snapshot base, DeltaLakeMetadataDelete predicate,
            BooleanSupplier cancelled) throws IOException {
        RowChanges removed = new RowChanges(base, cancelled, WriteOperation.DELETE);
        removed.checkCancelled();
        boolean complete = visitFiles(engine, base, add -> {
            removed.checkCancelled();
            return true;
        }, add -> {
            OptionalLong matches = predicate.deletedRows(stringMap(add.getPartitionValues()),
                    add.getStatsJson().orElse(null),
                    add.getDeletionVector().map(DeletionVectorDescriptor::getCardinality).orElse(0L),
                    () -> footerRows(engine, base, add));
            if (matches.isEmpty()) {
                return false;
            }
            if (matches.getAsLong() > 0) {
                removed.remove(add);
                removed.rows = Math.addExact(removed.rows, matches.getAsLong());
            }
            return true;
        });
        removed.metrics = Map.of("numDeletedRows", Long.toString(removed.rows));
        return complete ? Optional.of(removed) : Optional.empty();
    }

    static RowChanges rowChanges(Engine engine, Snapshot base, DeltaLakeRowChangeReports reports,
            Map<String, TDeltaLakeCommitData> files, Map<String, TDeltaLakeCommitData> changeFiles,
            Function<String, String> normalize, BooleanSupplier cancelled) throws IOException {
        var result = new RowChanges(base, cancelled, reports.operation());
        result.checkCancelled();
        result.rows = reports.affectedRows();
        result.metrics = reports.operationMetrics();
        reports.vectors().keySet().forEach(path -> result.outputs.add(outputKey(new Path(path).toUri())));
        files.forEach((relative, file) -> {
            result.newData.add(appendPath(relative));
            result.outputs.add(outputKey(new Path(file.getFilePath()).toUri()));
        });
        changeFiles.values().forEach(file -> result.outputs.add(outputKey(new Path(file.getFilePath()).toUri())));
        boolean validateRowIds = reports.writesVectors() ? supportsRowTracking(base) : rowTrackingEnabled(base);
        long watermark = validateRowIds ? DeltaLakeDeleteConflictChecker.highWatermark(base) : -1;
        var pending = new HashSet<>(reports.changes().keySet());
        visitFiles(engine, base, add -> {
            result.checkCancelled();
            if (result.referencesOutput(add.toRow())) {
                throw new DorisConnectorException("Delta " + result.operation
                        + " output already belongs to a live file: " + add.getPath());
            }
            return reports.changes().containsKey(add.getPath());
        }, add -> {
            String path = add.getPath();
            var target = reports.target(path);
            var change = reports.changes().get(path);
            var old = add.getDeletionVector().orElse(null);
            var descriptor = encodeDeletionVector(old, base.getPath()).orElse(null);
            if (descriptor != null && descriptor.isSetPath()) {
                descriptor.setPath(normalize.apply(descriptor.getPath()));
            }
            if (!pending.remove(path) || !java.util.Objects.equals(descriptor, target.getExistingDeletionVector())
                    || target.getFileSize() != add.getSize()
                    || add.getNumRecords().orElse(change.getSourceNumRecords()) != change.getSourceNumRecords()) {
                throw new DorisConnectorException("Delta " + result.operation
                        + " source differs from its scan: " + path);
            }
            // Both DV and CoW survivors can retain the last physical row ID, even with an old DV.
            long live = change.getSourceNumRecords() - (old == null ? 0 : old.getCardinality());
            // An UPDATE retains the old ID even when no row survives in the original file.
            if (validateRowIds && (change.getAffectedRows() < live || change.getUpdatedRows() > 0)) {
                long first = add.getBaseRowId().orElse(-1L);
                if (first < 0 || add.getDefaultRowCommitVersion().orElse(-1L) < 0
                        || change.getSourceNumRecords() - 1 > watermark - first) {
                    throw new DorisConnectorException("Invalid Delta row identity for " + result.operation
                            + ": " + path);
                }
            }
            result.remove(add);
            if (reports.writeSchema() != null) {
                result.sourcePartitions.put(path, stringMap(add.getPartitionValues()));
            }
            if (change.isSetDvUuidEncoded()) {
                try {
                    result.updateVector(add, change);
                } catch (IOException e) {
                    throw new DorisConnectorException("Invalid Delta source statistics: " + path, e);
                }
            }
            return true;
        });
        if (!pending.isEmpty()) {
            throw new DorisConnectorException("Inactive Delta " + result.operation + " target: "
                    + pending.iterator().next());
        }
        changeFiles.forEach((relative, file) -> {
            // A preimage retains the exact old log key. A postimage can move partitions:
            // serialize the new value with the same physical names and codec as AddFile.
            var partitions = file.isSetReferencedDataFilePath()
                    ? result.sourcePartitions.get(file.getReferencedDataFilePath())
                    : stringMap(PartitionUtils.serializePartitionMap(PartitionUtils.toPhysicalPartitionValues(
                            base.getSchema(), reports.writeSchema().partitionValues(file),
                            ColumnMapping.getColumnMappingMode(base.getTableProperties()))));
            result.changes.add(new DeltaLakeCommitReceipt.ChangeFile(appendPath(relative),
                    file.getFileSize(), partitions));
        });
        return result;
    }

    static final StructType V2_MANIFEST = new StructType()
            .add("checkpointMetadata", CheckpointMetadataAction.FULL_SCHEMA)
            .add("protocol", Protocol.FULL_SCHEMA)
            .add("metaData", Metadata.FULL_SCHEMA)
            .add("txn", SetTransaction.FULL_SCHEMA)
            .add("domainMetadata", DomainMetadata.FULL_SCHEMA)
            .add("sidecar", SidecarFile.READ_SCHEMA);
    private static final StructType LAST_CHECKPOINT = new StructType()
            .add("version", LongType.LONG).add("size", LongType.LONG).add("sizeInBytes", LongType.LONG)
            .add("numOfAddFiles", LongType.LONG).add("v2Checkpoint", SidecarFile.READ_SCHEMA);

    static void writeCheckpointManifest(Engine engine, String path, ColumnarBatch manifest, CheckpointInput input)
            throws IOException {
        // Spark inspects the top-level Parquet add schema when choosing a stats decoder, even
        // with sidecars. Keep both file columns typed but null here. Only sidecars hold files.
        StructType schema = V2_MANIFEST.add(input.output.get("add")).add(input.output.get("remove"));
        ColumnarBatch projected = projectCheckpoint(manifest, schema);
        engine.getParquetHandler().writeParquetFileAtomically(path,
                Utils.singletonCloseableIterator(new FilteredColumnarBatch(projected, Optional.empty())));
    }

    private static ColumnarBatch projectCheckpoint(ColumnarBatch data, StructType schema) {
        ColumnVector[] vectors = new ColumnVector[schema.length()];
        for (int i = 0; i < schema.length(); i++) {
            StructField field = schema.at(i);
            int index = data.getSchema().indexOf(field.getName());
            vectors[i] = index < 0
                    ? DefaultGenericVector.fromArray(field.getDataType(), new Object[data.getSize()])
                    : data.getColumnVector(index);
        }
        return new DefaultColumnarBatch(data.getSize(), schema, vectors);
    }

    static void validateCheckpoint(Snapshot snapshot, boolean v2) {
        Protocol protocol = snapshot.getProtocol();
        TableFeatures.validateKernelCanReadTheTable(protocol, snapshot.getPath());
        // Validate the exact checkpoint version, including when another writer has since dropped a feature.
        validateDdl(snapshot.getPath(), protocol, snapshot.getMetadata(), TableFeatures.isCatalogManagedSupported(
                protocol) ? DeltaLakeCatalogType.UC : DeltaLakeCatalogType.FILESYSTEM);
        if (v2 && (!protocol.getReaderFeatures().contains("v2Checkpoint")
                || !protocol.getWriterFeatures().contains("v2Checkpoint")
                || protocol.getMinReaderVersion() != 3 || protocol.getMinWriterVersion() != 7)) {
            throw new DorisConnectorException("Delta V2 requires the v2Checkpoint reader and writer feature");
        }
    }

    static Row checkpointAction(String name, Row action) {
        return new GenericRow(V2_MANIFEST, Map.of(V2_MANIFEST.indexOf(name), action));
    }

    static Row sidecarReference(String name, FileStatus file) {
        return new SidecarFile(name, file.getSize(), file.getModificationTime()).toRow();
    }

    static Row checkpointMetadata(long version, long files, long bytes, long adds) {
        return checkpointAction("checkpointMetadata", new CheckpointMetadataAction(version, Map.of(
                "sidecarNumActions", Long.toString(files), "sidecarSizeInBytes", Long.toString(bytes),
                "numOfAddFiles", Long.toString(adds))).toRow());
    }

    static void publishCheckpointPointer(Engine engine, Snapshot snapshot, String name,
            FileStatus manifest, long actions, long bytes, long adds) throws IOException {
        Path log = snapshot.getLogPath();
        var pointer = new Checkpointer(log).readLastCheckpointFile(engine);
        if (pointer.isPresent() && pointer.get().version >= snapshot.getVersion()) {
            return;
        }
        Map<Integer, Object> fields = new HashMap<>();
        fields.put(0, snapshot.getVersion());
        fields.put(1, actions);
        fields.put(2, Math.addExact(manifest.getSize(), bytes));
        fields.put(3, adds);
        if (name != null) {
            fields.put(4, sidecarReference(name, manifest));
        }
        Row row = new GenericRow(LAST_CHECKPOINT, fields);
        engine.getJsonHandler().writeJsonFileAtomically(new Path(log, "_last_checkpoint").toString(),
                Utils.singletonCloseableIterator(row), true);
    }

    /** Reconcile the log newest first. Only the suffix after the preceding checkpoint needs a file set. */
    static final class CheckpointInput implements CloseableIterator<FilteredColumnarBatch> {
        private static final StructType REMOVE = new StructType(RemoveFile.FULL_SCHEMA.fields().stream()
                .filter(field -> !"stats".equals(field.getName()) && !"tags".equals(field.getName())).toList());
        private final ActionsIterator actions;
        private final long minDeletionTime;
        private final Optional<Long> minTransactionTime;
        private final Set<String> transactions = new HashSet<>();
        private final Set<UniqueFileActionTuple> changed = new HashSet<>();
        private final DeltaLakeCheckpointStats stats;
        private final StructType output;
        private final List<Row> manifest;
        private FilteredColumnarBatch pending;
        private int selected;
        private long adds;
        private long files;

        CheckpointInput(Engine engine, Snapshot snapshot, List<Row> manifest) throws IOException {
            this.manifest = manifest;
            Metadata metadata = snapshot.getMetadata();
            long now = System.currentTimeMillis();
            minDeletionTime = now - deletedFileRetentionMillis(snapshot.getTableProperties());
            minTransactionTime = TableConfig.SET_TRANSACTION_RETENTION.fromMetadata(metadata)
                    .map(retention -> now - retention);
            manifest.add(checkpointAction("protocol", snapshot.getProtocol().toRow()));
            manifest.add(checkpointAction("metaData", metadata.toRow()));
            ((SnapshotImpl) snapshot).getActiveDomainMetadataMap().values().stream()
                    .filter(domain -> !domain.isRemoved())
                    .forEach(domain -> manifest.add(checkpointAction("domainMetadata", domain.toRow())));

            LogSegment segment = snapshot.getLogSegment();
            StructType add = CLUSTERED_FILE;
            boolean json = TableConfig.CHECKPOINT_WRITE_STATS_AS_JSON.fromMetadata(metadata);
            boolean structured = TableConfig.CHECKPOINT_WRITE_STATS_AS_STRUCT.fromMetadata(metadata);
            if ((json || structured) && segment.getCheckpointVersionOpt().isPresent()) {
                // Read stats_parsed using the old physical types, then reproject it to the current schema.
                add = add.add("stats_parsed", checkpointStatsSchema(checkpointSchema(engine, segment)));
            }
            stats = new DeltaLakeCheckpointStats(snapshot, add, json, structured);
            output = new StructType().add("add", stats.schema()).add("remove", REMOVE);
            StructType projection = new StructType().add("add", add).add("remove", REMOVE)
                    .add("txn", SetTransaction.FULL_SCHEMA);
            actions = new ActionsIterator(engine, segment.allLogFilesReversed(), projection, Optional.empty());
        }

        long addCount() {
            return adds;
        }

        long fileCount() {
            return files;
        }

        @Override
        public boolean hasNext() {
            while (pending == null && actions.hasNext()) {
                filter(actions.next());
            }
            return pending != null;
        }

        private void filter(ActionWrapper action) {
            ColumnarBatch batch = action.getColumnarBatch();
            ColumnVector add = batch.getColumnVector(0);
            ColumnVector remove = batch.getColumnVector(1);
            ColumnVector txn = batch.getColumnVector(2);
            ColumnVector addPath = add.getChild(CLUSTERED_FILE.indexOf("path"));
            ColumnVector addDv = add.getChild(CLUSTERED_FILE.indexOf("deletionVector"));
            ColumnVector removePath = remove.getChild(REMOVE.indexOf("path"));
            ColumnVector removeDv = remove.getChild(REMOVE.indexOf("deletionVector"));
            ColumnVector removedAt = remove.getChild(REMOVE.indexOf("deletionTimestamp"));
            int size = batch.getSize();
            Object[] keep = new Object[size];
            selected = 0;
            for (int i = 0; i < size; i++) {
                keep[i] = false;
                if (!txn.isNullAt(i)) {
                    SetTransaction id = SetTransaction.fromColumnVector(txn, i);
                    if (transactions.add(id.getAppId()) && (minTransactionTime.isEmpty()
                            || id.getLastUpdated().orElse(Long.MIN_VALUE) >= minTransactionTime.get())) {
                        manifest.add(checkpointAction("txn", id.toRow()));
                    }
                    continue;
                }
                boolean adding = !add.isNullAt(i);
                if (!adding && remove.isNullAt(i)) {
                    continue;
                }
                UniqueFileActionTuple key = adding ? LogReplayUtils.getUniqueFileAction(addPath, addDv, i)
                        : LogReplayUtils.getUniqueFileAction(removePath, removeDv, i);
                // Even an expired tombstone must suppress the matching older AddFile.
                if (action.isFromCheckpoint() ? changed.contains(key) : !changed.add(key)) {
                    continue;
                }
                if (adding) {
                    adds++;
                } else if (!removedAt.isNullAt(i) && removedAt.getLong(i) <= minDeletionTime) {
                    continue;
                }
                keep[i] = true;
                selected++;
            }
            if (selected != 0) {
                ColumnVector selection = DefaultGenericVector.fromArray(BooleanType.BOOLEAN, keep);
                ColumnVector[] data = {stats.project(add, selection), remove};
                pending = new FilteredColumnarBatch(new DefaultColumnarBatch(size, output, data),
                        Optional.of(selection));
            }
        }

        @Override
        public FilteredColumnarBatch next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            FilteredColumnarBatch result = pending;
            pending = null;
            files += selected;
            return result;
        }

        @Override
        public void close() throws IOException {
            actions.close();
        }
    }

    // Classic policy still applies to tables with engine-validated row expressions. Kernel's ordinary
    // checkpoint path rejects these writer features even though no new data rows are produced.
    static void writeClassicCheckpoint(Engine engine, Snapshot snapshot) throws IOException {
        validateCheckpoint(snapshot, false);
        String path = FileNames.checkpointFileSingular(snapshot.getLogPath(), snapshot.getVersion()).toString();
        List<Row> metadata = new ArrayList<>();
        CheckpointInput input = new CheckpointInput(engine, snapshot, metadata);
        StructType schema = input.output.add("protocol", Protocol.FULL_SCHEMA).add("metaData", Metadata.FULL_SCHEMA)
                .add("txn", SetTransaction.FULL_SCHEMA).add("domainMetadata", DomainMetadata.FULL_SCHEMA);
        try (var batches = new CloseableIterator<FilteredColumnarBatch>() {
            private boolean finished;

            @Override
            public boolean hasNext() {
                return !finished;
            }

            @Override
            public FilteredColumnarBatch next() {
                if (finished) {
                    throw new NoSuchElementException();
                }
                FilteredColumnarBatch batch;
                if (input.hasNext()) {
                    batch = input.next();
                } else {
                    batch = new FilteredColumnarBatch(new DefaultRowBasedColumnarBatch(V2_MANIFEST, metadata),
                            Optional.empty());
                    finished = true;
                }
                return new FilteredColumnarBatch(projectCheckpoint(batch.getData(), schema),
                        batch.getSelectionVector());
            }

            @Override
            public void close() throws IOException {
                input.close();
            }
        }) {
            engine.getParquetHandler().writeParquetFileAtomically(path, batches);
        }
        publishCheckpointPointer(engine, snapshot, null, engine.getFileSystemClient().getFileStatus(path),
                input.fileCount() + metadata.size(), 0, input.addCount());
    }

    static StructType checkpointStatsSchema(StructType schema) {
        StructType bounds = checkpointStatsFields(schema, false);
        StructType stats = new StructType().add("numRecords", LongType.LONG);
        if (bounds.length() > 0) {
            stats = stats.add("minValues", bounds).add("maxValues", bounds);
        }
        return stats.add("nullCount", checkpointStatsFields(schema, true)).add("tightBounds", BooleanType.BOOLEAN);
    }

    private static StructType checkpointStatsFields(StructType schema, boolean nullCounts) {
        StructType fields = new StructType();
        for (StructField field : schema.fields()) {
            DataType type = field.getDataType();
            if (type instanceof StructType nested) {
                type = checkpointStatsFields(nested, nullCounts);
                if (((StructType) type).length() == 0) {
                    continue;
                }
            } else if (nullCounts) {
                type = LongType.LONG;
            } else if (type instanceof ArrayType || type instanceof MapType || type instanceof BinaryType
                    || type instanceof VariantType || DeltaLakeCollations.nonBinary(type)) {
                continue;
            }
            fields = fields.add(ColumnMapping.getPhysicalName(field), type);
        }
        return fields;
    }

    static Map<String, Object> statsObject(ColumnVector vector, int row) {
        Map<String, Object> values = new LinkedHashMap<>();
        StructType schema = (StructType) vector.getDataType();
        for (int i = 0; i < schema.length(); i++) {
            ColumnVector child = vector.getChild(i);
            if (child.isNullAt(row)) {
                continue;
            }
            DataType type = child.getDataType();
            Object value;
            if (type instanceof StructType) {
                value = statsObject(child, row);
            } else if (type instanceof DateType) {
                value = LocalDate.ofEpochDay(child.getInt(row)).toString();
            } else if (type instanceof TimestampType) {
                value = TimestampUtils.instantFromEpochMicros(child.getLong(row)).toString();
            } else if (type instanceof TimestampNTZType) {
                value = LocalDateTime.ofInstant(TimestampUtils.instantFromEpochMicros(child.getLong(row)),
                        ZoneOffset.UTC).format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            } else if (type instanceof DecimalType) {
                value = child.getDecimal(row);
            } else {
                value = VectorUtils.getValueAsObject(child, type, row);
            }
            values.put(schema.at(i).getName(), value);
        }
        return values;
    }

    /**
     * Kernel 4.4.1 rejects mixed data-changing Add/Remove actions on CDF tables because it cannot
     * infer row updates. A filesystem overwrite replaces whole logical files with distinct new
     * files: their visible old rows are deletes and their new rows are inserts, as in Spark.
     * Project the remove flag only for Kernel's validation. Kernel still sees every file for its
     * metrics/CRC, assigns the new row IDs, and checks protocol and metadata. The committer must
     * publish the original extended removal; an unexpected action representation fails closed.
     */
    private static final class CdfOverwriteRemoval extends DelegateRow {
        private final Row original;

        CdfOverwriteRemoval(Row original) {
            super(original, Map.of(SingleAction.REMOVE_FILE_ORDINAL,
                    new DelegateRow(original.getStruct(SingleAction.REMOVE_FILE_ORDINAL),
                            Map.of(RemoveFile.FULL_SCHEMA.indexOf("dataChange"), false))));
            this.original = original;
        }

        static Row forPublication(Row action) {
            if (action.isNullAt(SingleAction.REMOVE_FILE_ORDINAL)) {
                return action;
            }
            if (action instanceof CdfOverwriteRemoval removal) {
                return removal.original;
            }
            throw new IllegalStateException("Unrecognized Delta Kernel CDF overwrite removal");
        }
    }

    static CommitRange filesystemCommitRange(Engine engine, String path, long from, long through) {
        return TableManager.loadCommitRange(path, CommitBoundary.atVersion(from))
                .withEndBoundary(CommitBoundary.atVersion(through)).build(engine);
    }

    static Row cdcAction(String path, Map<String, String> partitionValues, long size) {
        Row file = new GenericRow(CDC_FILE, Map.of(
                CDC_FILE.indexOf("path"), path,
                CDC_FILE.indexOf("partitionValues"), VectorUtils.stringStringMapValue(partitionValues),
                CDC_FILE.indexOf("size"), size,
                CDC_FILE.indexOf("dataChange"), false));
        return new GenericRow(CDC_ACTION, Map.of(0, file));
    }

    static WriteAttempt prepareWrite(Engine engine, Snapshot base, Committer committer,
            Collection<TDeltaLakeCommitData> files, FileRemovals removals,
            DeltaLakeUnityCatalog catalog, DeltaLakeTableHandle table) {
        boolean isOptimize = removals instanceof OptimizeFiles;
        boolean hasAdd = !files.isEmpty() || removals instanceof RowChanges changes && !changes.replacements.isEmpty();
        boolean mixedCdf = !isOptimize && removals != null && !removals.isEmpty() && hasAdd
                && TableConfig.CHANGE_DATA_FEED_ENABLED.fromMetadata(base.getMetadata());
        Committer publisher = (e, actions, metadata) -> {
            // Restore SingleAction rows before projecting the row change's standalone commitInfo schema.
            var outgoing = mixedCdf ? actions.map(CdfOverwriteRemoval::forPublication) : actions;
            if (removals instanceof OptimizeFiles optimize) {
                outgoing = outgoing.map(optimize::forPublication);
            } else if (removals instanceof RowChanges change) {
                change.checkCancelled();
                outgoing = outgoing.map(change::forPublication);
                if (!change.changes.isEmpty()) {
                    // Kernel 4.4.1's SingleAction has an empty cdc struct. Append standalone,
                    // complete CDC actions only after all SingleAction projections, before atomic publication.
                    outgoing = outgoing.combine(Utils.toCloseableIterator(change.changes.iterator())
                            .map(file -> cdcAction(file.path(), file.partitions(), file.size())));
                }
            }
            return committer.commit(e, outgoing, metadata);
        };
        Snapshot pinned;
        if (catalog != null) {
            pinned = catalog.managedWriteSnapshot(engine, table.getDatabase(), table.getTable(), table.reference(),
                    Optional.empty(), ignored -> publisher);
        } else {
            // The latest head prevents an overwrite from recreating a version lost to retention.
            var builder = TableManager.loadSnapshot(base.getPath()).withCommitter(publisher);
            pinned = removals == null ? builder.atVersion(base.getVersion()).build(engine) : builder.build(engine);
        }
        if (!tableId(base).equals(tableId(pinned))) {
            throw new DorisConnectorException("Delta table was replaced before INSERT: " + base.getPath());
        }
        return new WriteAttempt(pinned, mixedCdf, catalog != null);
    }

    private static void validateNativeWriter(Protocol protocol, Metadata metadata, String path) {
        TableFeatures.validateKernelCanReadTheTable(protocol, path);
        for (TableFeature feature : protocol.getImplicitlyAndExplicitlySupportedFeatures()) {
            if (feature != TableFeatures.GENERATED_COLUMNS_W_FEATURE
                    && feature != TableFeatures.CONSTRAINTS_W_FEATURE
                    && feature != TableFeatures.INVARIANTS_W_FEATURE
                    && !feature.hasKernelWriteSupport(metadata)) {
                throw new DorisConnectorException("Unsupported Delta Lake writer feature: " + feature.featureName());
            }
        }
    }

    private static Transaction dataTransaction(Engine engine, Snapshot snapshot, int retries) {
        if (!DeltaLakeWriteRules.required(snapshot)) {
            return snapshot.buildUpdateTableTransaction(ENGINE_INFO, Operation.WRITE).withMaxRetries(retries)
                    .build(engine);
        }
        // The engine binds projections and assertions for every new row before planning the sink.
        // Deletes and physical rewrites only preserve existing rows or remove them.
        // Keep the snapshot, committer, protocol, OCC and all unrelated writer feature checks intact.
        validateNativeWriter(snapshot.getProtocol(), snapshot.getMetadata(), snapshot.getPath());
        return new TransactionImpl(false, snapshot.getDataPath(), Optional.of((SnapshotImpl) snapshot), ENGINE_INFO,
                Operation.WRITE, Optional.empty(), Optional.empty(), snapshot.getCommitter(), Optional.empty(),
                Optional.empty(), Optional.of(retries), 0, System::currentTimeMillis);
    }

    record WriteAttempt(Snapshot snapshot, boolean mixedCdf, boolean managed) {
        TransactionCommitResult commit(Engine engine, DeltaLakeWriteSchema schema,
                Collection<TDeltaLakeCommitData> files, FileRemovals removals, boolean selfRead) throws IOException {
            return commit(engine, schema, files, Map.of(), removals, selfRead);
        }

        TransactionCommitResult commit(Engine engine, DeltaLakeWriteSchema schema,
                Collection<TDeltaLakeCommitData> files, Map<String, String> filePathToRelative,
                FileRemovals removals, boolean selfRead) throws IOException {
            boolean isOptimize = removals instanceof OptimizeFiles;
            if (removals != null && !isOptimize) {
                checkAppendOnly(snapshot.getMetadata(), true);
            }
            if ((removals instanceof RowChanges || isOptimize) && !files.isEmpty()
                    && supportsRowTracking(snapshot)) {
                // Kernel allocates a fresh default range for each new data file, even with materialized
                // row IDs. Verify no 64-bit high-watermark overflow before publication.
                long watermark = DeltaLakeDeleteConflictChecker.highWatermark(snapshot);
                try {
                    for (TDeltaLakeCommitData file : files) {
                        watermark = Math.addExact(watermark, file.getRowCount());
                    }
                } catch (ArithmeticException e) {
                    String opName = removals instanceof RowChanges rc ? rc.operation.name() : "OPTIMIZE";
                    throw new DorisConnectorException("Delta " + opName + " row ID allocation overflow", e);
                }
            }
            Transaction txn = dataTransaction(engine, snapshot, removals == null && !managed && !selfRead ? 10 : 0);
            Row state = txn.getTransactionState(engine);
            List<Row> actions = new ArrayList<>(files.size() + (removals == null ? 0 : removals.actions.size()));
            if (removals != null) {
                for (Row remove : removals.actions) {
                    actions.add(mixedCdf ? new CdfOverwriteRemoval(remove) : remove);
                }
            }
            if (removals instanceof RowChanges change) {
                actions.addAll(change.replacements);
            }
            List<Column> clustering = physicalClusteringKeys(snapshot);
            for (TDeltaLakeCommitData file : files) {
                DataFileStatus status = new DataFileStatus(file.getFilePath(), file.getFileSize(),
                        file.getModificationTime(), Optional.of(schema.statistics(file)));
                boolean survivor = removals instanceof RowChanges && file.isSetReferencedDataFilePath();
                DataWriteContext context = Transaction.getWriteContext(engine, state,
                        schema.partitionValues(file, survivor || isOptimize));
                try (CloseableIterator<Row> rows = Transaction.generateAppendActions(engine, state,
                        Utils.singletonCloseableIterator(status), context)) {
                    Row generated = rows.next();
                    if (!clustering.isEmpty()) {
                        requireClusteringStats(new AddFile(generated.getStruct(SingleAction.ADD_FILE_ORDINAL)),
                                clustering);
                    }
                    if (isOptimize) {
                        String rel = filePathToRelative.get(file.getFilePath());
                        actions.add(((OptimizeFiles) removals).prepareAddAction(generated, rel));
                    } else {
                        actions.add(survivor ? ((RowChanges) removals).inheritPartition(generated,
                                file.getReferencedDataFilePath()) : generated);
                    }
                }
            }
            try (CloseableIterable<Row> pending = CloseableIterable.inMemoryIterable(
                    Utils.toCloseableIterator(actions.iterator()))) {
                return txn.commit(engine, pending);
            }
        }
    }

    static DeltaLakeCommitReceipt.Probe commitProbe(String addPath, FileRemovals removals, Set<String> outputs) {
        if (removals instanceof OptimizeFiles optimize) {
            return new DeltaLakeCommitReceipt.Probe(null, optimize.isEmpty() ? null : optimize.probePath(),
                    optimize.timestamp, false, Set::of, null, optimize);
        }
        if (removals instanceof RowChanges change) {
            // A MERGE with only unmatched source rows still needs an exact receipt for
            // every add and change file, even though there is no remove to probe.
            return new DeltaLakeCommitReceipt.Probe(null, change.isEmpty() ? null : change.probePath(),
                    change.timestamp, false, Set::of, change);
        }
        return addPath != null ? new DeltaLakeCommitReceipt.Probe(addPath, null, -1, false,
                () -> outputs.stream().map(DeltaKernelCompat::appendPath).collect(Collectors.toUnmodifiableSet()))
                : removals != null && !removals.isEmpty()
                ? new DeltaLakeCommitReceipt.Probe(null, removals.probePath(), removals.timestamp, false)
                : DeltaLakeCommitReceipt.Probe.metadata(false);
    }

    static DeltaLakeCommitReceipt.Source filesystemCommitSource(String path) {
        return (engine, version) -> {
            Snapshot latest = TableManager.loadSnapshot(path).build(engine);
            Snapshot target = latest.getVersion() == version ? latest
                    : TableManager.loadSnapshot(path).atVersion(version).build(engine);
            if (!tableId(latest).equals(tableId(target))) {
                throw new IOException("Delta table incarnation changed during commit receipt lookup");
            }
            return new DeltaLakeCommitReceipt.Located(publishedCommit(engine, path, version), tableId(target));
        };
    }

    static FileStatus exactCommit(CommitRange range, long version) throws IOException {
        List<FileStatus> files = range.getDeltaFiles();
        if (files.size() != 1
                || !new Path(files.get(0).getPath()).getName().startsWith(String.format("%020d", version))) {
            throw new IOException("Cannot locate the exact ratified Delta commit version " + version);
        }
        return files.get(0);
    }

    static void excludeReferencedFiles(Engine engine, Snapshot snapshot, Set<URI> candidates) throws IOException {
        Path table = new Path(snapshot.getPath());
        // The checkpoint replay includes active files and tombstones. Keep every remove still
        // available in the log segment, even if its deletion timestamp would normally age it out.
        try (CreateCheckpointIterator batches = new CreateCheckpointIterator(
                engine, snapshot.getLogSegment(), Long.MIN_VALUE)) {
            while (!candidates.isEmpty() && batches.hasNext()) {
                FilteredColumnarBatch batch = batches.next();
                StructType schema = batch.getData().getSchema();
                int add = schema.indexOf("add");
                int remove = schema.indexOf("remove");
                try (CloseableIterator<Row> rows = batch.getRows()) {
                    while (!candidates.isEmpty() && rows.hasNext()) {
                        Row row = rows.next();
                        int ordinal = row.isNullAt(add) ? remove : add;
                        if (!row.isNullAt(ordinal)) {
                            excludeFile(table, row.getStruct(ordinal), candidates);
                        }
                    }
                }
            }
        }
    }

    private static void excludeFile(Path table, Row action, Set<URI> candidates) {
        URI stored = URI.create(action.getString(action.getSchema().indexOf("path")));
        candidates.remove(new Path(table, new Path(stored)).toUri());
        URI vector = diskVector(action, table.toString());
        if (vector != null) {
            candidates.remove(vector);
            if ("s3".equalsIgnoreCase(vector.getScheme())) {
                candidates.remove(URI.create("s3a:" + vector.getRawSchemeSpecificPart()));
            }
        }
    }

    static void excludeHistoricalFiles(Engine engine, String path, CommitRange history, long first, long latest,
            Set<URI> candidates) throws IOException {
        Path table = new Path(path);
        long expected = first;
        for (FileStatus file : history.getDeltaFiles()) {
            if (candidates.isEmpty()) {
                return;
            }
            if (commitVersion(file) != expected++) {
                throw new IOException("Incomplete Delta history while checking file references");
            }
            boolean nonempty = false;
            try (var batches = engine.getJsonHandler().readJsonFiles(singleLogFile(file),
                    REFERENCES, Optional.empty())) {
                while (batches.hasNext() && !candidates.isEmpty()) {
                    try (var rows = batches.next().getRows()) {
                        while (rows.hasNext() && !candidates.isEmpty()) {
                            Row row = rows.next();
                            nonempty = true;
                            for (int i = 0; i < REFERENCES.length(); i++) {
                                if (!row.isNullAt(i)) {
                                    excludeFile(table, row.getStruct(i), candidates);
                                }
                            }
                        }
                    }
                }
            }
            if (!nonempty) {
                throw new IOException("Empty Delta commit while checking file references: " + file.getPath());
            }
        }
        if (!candidates.isEmpty() && expected != latest + 1) {
            throw new IOException("Incomplete Delta history through version " + latest);
        }
    }

    static FileStatus publishedCommit(Engine engine, String table, long version) throws IOException {
        return engine.getFileSystemClient().getFileStatus(FileNames.deltaFile(new Path(table, "_delta_log"), version));
    }

    static boolean publishIfNeeded(Engine engine, Snapshot snapshot, long version) {
        try {
            var staged = snapshot.getLogSegment().getAllCatalogCommits();
            if (staged.isEmpty()) {
                return true;
            }
            int interval = TableConfig.CHECKPOINT_INTERVAL.fromMetadata(snapshot.getMetadata());
            if (staged.size() >= 4 || (version > 0 && version % interval == 0)) {
                snapshot.publish(engine);
                return true;
            }
        } catch (Exception e) {
            LOG.warn("Could not publish Delta version {} of {} ({})",
                    version, snapshot.getPath(), e.getClass().getSimpleName());
        }
        return false;
    }

    static CloseableIterator<Row> jsonWriteRows(String path, CloseableIterator<Row> rows) {
        return FileNames.isChecksumFile(path) ? rows.map(DeltaKernelCompat::checksumForJson) : rows;
    }

    private static Row checksumForJson(Row checksum) {
        int files = CRCInfo.CRC_FILE_SCHEMA.indexOf("allFiles");
        if (checksum.isNullAt(files)) {
            return checksum;
        }
        // Kernel 4.4.1 expands a nested struct across the entire array in GenericColumnVector.getChild.
        // A null DV on any sibling then breaks JSON serialization of a non-null DV. Omit the optional
        // allFiles cache only for mixed arrays, retaining the full checksum including both DV metrics.
        ColumnVector vectors = checksum.getArray(files).getElements()
                .getChild(AddFile.FULL_SCHEMA.indexOf("deletionVector"));
        for (int i = 1; i < vectors.getSize(); i++) {
            if (vectors.isNullAt(i) != vectors.isNullAt(0)) {
                return new DelegateRow(checksum, Collections.singletonMap(files, null));
            }
        }
        return checksum;
    }

    static void recoveredCommitHooks(Engine engine, Snapshot base, long version) {
        recoveredCommitHooks(engine, base.getPath(), base.getProtocol(), base.getMetadata(), version);
    }

    private static void recoveredCommitHooks(Engine engine, String path, Protocol protocol, Metadata metadata,
            long version) {
        Path tablePath = new Path(path);
        int interval = TableConfig.CHECKPOINT_INTERVAL.fromMetadata(metadata);
        if (version > 0 && version % interval == 0) {
            runHook(engine, new CheckpointHook(tablePath, version), version, tablePath, protocol);
        }
        runHook(engine, new ChecksumFullHook(tablePath, version), version, tablePath, protocol);
    }

    static void runCommitHooks(Engine engine, String path, Protocol protocol, TransactionCommitResult result,
            boolean forceFullChecksum) {
        for (PostCommitHook hook : result.getPostCommitHooks()) {
            if (forceFullChecksum && (hook.getType() == PostCommitHook.PostCommitHookType.CHECKSUM_SIMPLE
                    || hook.getType() == PostCommitHook.PostCommitHookType.CHECKSUM_FULL)) {
                continue;
            }
            runHook(engine, hook, result.getVersion(), new Path(path), protocol);
        }
        if (forceFullChecksum) {
            // A DV replacement changes deleted-record metrics even when file count and bytes are unchanged.
            Path table = new Path(path);
            runHook(engine, new ChecksumFullHook(table, result.getVersion()), result.getVersion(), table, protocol);
        }
    }

    private static void runHook(Engine engine, PostCommitHook hook, long version, Path path, Protocol protocol) {
        try {
            if (hook instanceof CheckpointHook) {
                var builder = TableManager.loadSnapshot(path.toString()).atVersion(version);
                // Managed hooks run only after ratification and publication through this version.
                // atVersion selects a snapshot, but does not supply Kernel's required catalog fence.
                if (TableFeatures.isCatalogManagedSupported(protocol)) {
                    builder.withMaxCatalogVersion(version);
                }
                Snapshot snapshot = builder.build(engine);
                if (snapshot.getLogSegment().getCheckpointVersionOpt().orElse(-1L) == version) {
                    return;
                }
                if ("v2".equals(TableConfig.CHECKPOINT_POLICY.fromMetadata(snapshot.getMetadata()))) {
                    DeltaLakeV2Checkpoint.write(engine, snapshot);
                } else if (DeltaLakeWriteRules.required(snapshot)
                        || TableConfig.CHECKPOINT_WRITE_STATS_AS_STRUCT.fromMetadata(snapshot.getMetadata())
                        || !TableConfig.CHECKPOINT_WRITE_STATS_AS_JSON.fromMetadata(snapshot.getMetadata())) {
                    writeClassicCheckpoint(engine, snapshot);
                } else {
                    validateCheckpoint(snapshot, false);
                    // Kernel replays the projected AddFile schema directly into classic checkpoints.
                    Checkpointer.checkpoint(new DeltaCheckpointEngine(engine),
                            System::currentTimeMillis, (SnapshotImpl) snapshot);
                }
            } else {
                hook.threadSafeInvoke(engine);
            }
        } catch (IOException | RuntimeException e) {
            LOG.warn("Delta {} hook failed after committing version {} of {}", hook.getType(), version, path, e);
        }
    }

    private DeltaKernelCompat() {
    }

    static String effectiveTableId(CommitMetadata metadata) {
        return metadata.getEffectiveMetadata().getId();
    }

    static String transactionId(CommitMetadata metadata) {
        return metadata.getCommitInfo().getTxnId().orElse(null);
    }

    static String tableId(Snapshot snapshot) {
        return snapshot.getMetadata().getId();
    }

    static long deletedFileRetentionMillis(Map<String, String> properties) {
        TableConfig<Long> retention = TableConfig.TOMBSTONE_RETENTION;
        String value = properties.get(retention.getKey());
        if (value == null) {
            return retention.fromMetadata(properties);
        }
        String interval = value.trim().toLowerCase(Locale.ROOT);
        if (!interval.startsWith("interval ")) {
            interval = "interval " + interval;
        }
        long micros = IntervalParserUtils.parseIntervalAsMicros(withoutCalendarMonths(interval));
        if (micros < 0) {
            throw new IllegalArgumentException(retention.getKey() + " must be non-negative: " + value);
        }
        return TimeUnit.MICROSECONDS.toMillis(micros);
    }

    // Spark accepts a zero total calendar-month component. Kernel 4.4.1 rejects month and year tokens outright.
    private static String withoutCalendarMonths(String interval) {
        Matcher term = CALENDAR_TERM.matcher(interval);
        if (!term.find()) {
            return interval;
        }
        int months = 0;
        StringBuilder fixed = new StringBuilder(interval.length());
        do {
            String sign = term.group(1);
            try {
                long quantity = Long.parseLong(term.group(2));
                if (sign.startsWith("-")) {
                    quantity = -quantity;
                }
                if ("year".equals(term.group(4))) {
                    months = Math.toIntExact(Math.addExact(months, Math.multiplyExact(quantity, 12L)));
                } else {
                    months = Math.addExact(months, Math.toIntExact(quantity));
                }
            } catch (ArithmeticException | NumberFormatException e) {
                throw new IllegalArgumentException("Calendar months out of range in Delta retention: " + interval, e);
            }
            // Keep the sign and separators so malformed tokens still fail Kernel's syntax checks.
            term.appendReplacement(fixed, sign + "0" + term.group(3) + "days");
        } while (term.find());
        if (months != 0) {
            throw new IllegalArgumentException("Delta retention requires zero total calendar months: " + interval);
        }
        return term.appendTail(fixed).toString();
    }

    static long commitVersion(FileStatus file) {
        return FileNames.deltaVersion(file.getPath());
    }

    static Map<String, String> stringMap(MapValue values) {
        return VectorUtils.toJavaMap(values);
    }

    // Detach a projected CDF file action from the JSON batch before its iterator closes. Keep optional
    // fields and DV encodings intact; the scan interprets only the CDC or inferred actions it actually uses.
    static Row fileActionRow(StructType projection, int ordinal, Row file) {
        return new GenericRow(projection, Map.of(ordinal, copyFileStruct(file)));
    }

    static Row copyFileStruct(Row row) {
        return new GenericRow(row.getSchema(), copyFields(row));
    }

    private static Map<Integer, Object> copyFields(Row row) {
        StructType schema = row.getSchema();
        Map<Integer, Object> fields = new HashMap<>();
        for (int i = 0; i < schema.length(); i++) {
            if (row.isNullAt(i)) {
                continue;
            }
            DataType type = schema.at(i).getDataType();
            if (type instanceof StringType) {
                fields.put(i, row.getString(i));
            } else if (type instanceof BooleanType) {
                fields.put(i, row.getBoolean(i));
            } else if (type instanceof LongType) {
                fields.put(i, row.getLong(i));
            } else if (type instanceof IntegerType) {
                fields.put(i, row.getInt(i));
            } else if (type instanceof MapType) {
                fields.put(i, VectorUtils.stringStringMapValue(stringMap(row.getMap(i))));
            } else if (type instanceof StructType) {
                fields.put(i, copyFileStruct(row.getStruct(i)));
            } else {
                throw new IllegalArgumentException("Unexpected Delta file action field type " + type);
            }
        }
        return fields;
    }

    static long monotonicMtime(long previous, long mtime) {
        return mtime <= previous ? Math.incrementExact(previous) : mtime;
    }

    static long earliestRecreatableVersion(Engine engine, Snapshot snapshot) {
        Optional<Long> staged = snapshot.getLogSegment().getAllCatalogCommits().stream()
                .map(commit -> commit.getVersion()).min(Long::compareTo);
        return DeltaHistoryManager.getEarliestRecreatableCommit(engine, new Path(snapshot.getPath(), "_delta_log"),
                staged);
    }

    static OptionalLong earliestHistoryVersion(Engine engine, Snapshot snapshot) throws IOException {
        OptionalLong staged = snapshot.getLogSegment().getAllCatalogCommits().stream()
                .mapToLong(commit -> commit.getVersion()).min();
        if (staged.orElse(-1) == 0) {
            // UC can ratify v0 before any numbered JSON exists in _delta_log.
            return staged;
        }
        Path logPath = new Path(snapshot.getPath(), "_delta_log");
        try (CloseableIterator<FileStatus> files = engine.getFileSystemClient()
                .listFrom(FileNames.listingPrefix(logPath, 0))) {
            while (files.hasNext()) {
                String path = files.next().getPath();
                if (FileNames.isPublishedDeltaFile(path)) {
                    long published = FileNames.deltaVersion(path);
                    return OptionalLong.of(Math.min(published, staged.orElse(published)));
                }
            }
        }
        return staged;
    }

    static boolean changeDataFeedEnabled(Snapshot snapshot) {
        return TableConfig.CHANGE_DATA_FEED_ENABLED.fromMetadata(snapshot.getMetadata());
    }

    static OptionalLong ictEnablementTimestamp(Snapshot snapshot) {
        Optional<Long> timestamp = TableConfig.IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP
                .fromMetadata(snapshot.getMetadata());
        return timestamp.isPresent() ? OptionalLong.of(timestamp.get()) : OptionalLong.empty();
    }

    static OptionalLong historyIctStart(Snapshot snapshot) {
        var metadata = snapshot.getMetadata();
        if (!TableConfig.IN_COMMIT_TIMESTAMPS_ENABLED.fromMetadata(metadata)) {
            return OptionalLong.empty();
        }
        Optional<Long> version = TableConfig.IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION.fromMetadata(metadata);
        Optional<Long> timestamp = TableConfig.IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP.fromMetadata(metadata);
        if (version.isPresent() != timestamp.isPresent()) {
            throw new IllegalStateException("Incomplete Delta in-commit timestamp enablement metadata");
        }
        return OptionalLong.of(version.orElse(0L));
    }

    static CloseableIterator<FileStatus> singleLogFile(FileStatus file) {
        return Utils.toCloseableIterator(List.of(file).iterator());
    }

    record FileTotals(long files, long bytes) {
    }

    static Optional<FileTotals> fileTotals(Snapshot snapshot) {
        return snapshot.getCurrentCrcInfo().map(crc -> new FileTotals(crc.getNumFiles(), crc.getTableSizeBytes()));
    }

    static String tableDescription(Snapshot snapshot) {
        return snapshot.getMetadata().getDescription().orElse(null);
    }

    static Optional<Long> createdTime(Snapshot snapshot) {
        return snapshot.getMetadata().getCreatedTime();
    }

    static int minReaderVersion(Snapshot snapshot) {
        return snapshot.getProtocol().getMinReaderVersion();
    }

    static int minWriterVersion(Snapshot snapshot) {
        return snapshot.getProtocol().getMinWriterVersion();
    }

    static List<String> tableFeatures(Snapshot snapshot) {
        return snapshot.getProtocol().getReaderAndWriterFeatures().stream().sorted().toList();
    }

    static OptionalLong fileCount(Snapshot snapshot) {
        return snapshot.getCurrentCrcInfo().map(crc -> OptionalLong.of(crc.getNumFiles()))
                .orElseGet(OptionalLong::empty);
    }

    static Optional<ConnectorTableStatistics> tableStatistics(Snapshot snapshot) {
        // A version checksum has no total row count. Only an empty active-file set proves zero rows.
        return snapshot.getCurrentCrcInfo().map(crc -> new ConnectorTableStatistics(
                crc.getNumFiles() == 0 ? 0 : -1, crc.getTableSizeBytes()));
    }

    static void prepareForConcurrentReads(Snapshot snapshot) {
        // Kernel's Lazy is not synchronized. Materialize read-side metadata before sharing a snapshot.
        snapshot.getSchema();
        snapshot.getTableProperties();
        snapshot.getMetadata().getDataSchema();
        snapshot.getScanBuilder();
        snapshot.getCurrentCrcInfo();
        snapshot.getLogSegment().allFilesWithCompactionsReversed();
    }

    static long snapshotRetainedBytes(Snapshot snapshot) {
        prepareForConcurrentReads(snapshot);
        LogSegment segment = snapshot.getLogSegment();
        // Kernel 4.4.1 retains metadata/schema copies, lazy lookup maps and log FileStatus lists.
        // Charge a conservative expansion of schema JSON and CRC bytes, including optional allFiles
        // embedded in a CRC. The catalog's shared Engine/FileIO service graph is not entry-owned.
        long bytes = 16384L + 32L * snapshot.getMetadata().getSchemaString().length();
        for (Map.Entry<String, String> property : snapshot.getTableProperties().entrySet()) {
            bytes = JvmSizeUtils.saturatedAdd(bytes,
                    128L + 4L * (property.getKey().length() + property.getValue().length()));
        }
        for (FileStatus file : segment.allLogFilesReversed()) {
            bytes = JvmSizeUtils.saturatedAdd(bytes, 256L + 4L * file.getPath().length());
        }
        for (FileStatus file : segment.getCompactions()) {
            bytes = JvmSizeUtils.saturatedAdd(bytes, 256L + 4L * file.getPath().length());
        }
        if (segment.getLastSeenChecksum().isPresent()) {
            long size = segment.getLastSeenChecksum().get().getSize();
            bytes = JvmSizeUtils.saturatedAdd(bytes, size > Long.MAX_VALUE / 32 ? Long.MAX_VALUE : size * 32);
        }
        return bytes;
    }

    static FileStatus fileStatus(Row file) {
        return InternalScanFileUtils.getAddFileStatus(file);
    }

    static String originalFilePath(Row row) {
        return InternalScanFileUtils.getFilePath(row);
    }

    static void fillDeleteTarget(Row row, TDeltaLakeDeleteTargetFile target) {
        long deleted = deletionCardinality(row);
        OptionalLong count = numRecords(row);
        if (deleted < 0 || count.isPresent() && deleted > count.getAsLong()) {
            throw new DorisConnectorException("Invalid Delta file statistics: " + target.getOriginalFilePath());
        }
        count.ifPresent(target::setNumRecords);
        InternalScanFileUtils.getBaseRowId(row).ifPresent(target::setBaseRowId);
        InternalScanFileUtils.getDefaultRowCommitVersion(row).ifPresent(target::setDefaultRowCommitVersion);
    }

    static Map<String, String> partitionValues(Row file) {
        return InternalScanFileUtils.getPartitionValues(file);
    }

    static Object partitionLiteral(DataType type, String value) {
        return PartitionUtils.literalForPartitionValue(type, value).getValue();
    }

    static java.util.function.Predicate<Map<String, String>> normalizedPartitionFilter(
            Engine engine, StructType schema, Predicate predicate) {
        PredicateEvaluator evaluator = engine.getExpressionHandler().getPredicateEvaluator(schema, predicate);
        // A single split producer owns this one-row batch. Consume the selection before updating the next row.
        Object[][] values = new Object[schema.length()][1];
        ColumnVector[] columns = new ColumnVector[schema.length()];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = DefaultGenericVector.fromArray(schema.at(i).getDataType(), values[i]);
        }
        DefaultColumnarBatch batch = new DefaultColumnarBatch(1, schema, columns);
        return partitions -> {
            for (int i = 0; i < columns.length; i++) {
                StructField field = schema.at(i);
                values[i][0] = normalizedPartitionLiteral(field.getDataType(), partitions.get(field.getName()));
            }
            try (ColumnVector keep = evaluator.eval(batch, Optional.empty())) {
                return !keep.isNullAt(0) && keep.getBoolean(0);
            }
        };
    }

    static Object normalizedPartitionLiteral(DataType type, String value) {
        if (value == null) {
            return null;
        }
        if (type instanceof DateType) {
            return Math.toIntExact(LocalDate.parse(value).toEpochDay());
        }
        if (type instanceof TimestampNTZType) {
            // Normalized NTZ values are ISO local times. Kernel represents them as wall-clock microseconds.
            return PartitionUtils.tryParseTimestamp(value + "Z");
        }
        if (type instanceof BinaryType) {
            return value.getBytes(StandardCharsets.UTF_8);
        }
        return partitionLiteral(type, value);
    }

    static OptionalLong numRecords(Row file) {
        Row add = file.getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL);
        int ordinal = InternalScanFileUtils.ADD_FILE_STATS_ORDINAL;
        if (add.isNullAt(ordinal)) {
            return OptionalLong.empty();
        }
        Optional<Long> count = DataFileStatistics.getNumRecords(add.getString(ordinal));
        return count.isPresent() ? OptionalLong.of(count.get()) : OptionalLong.empty();
    }

    static long deletionCardinality(Row file) {
        DeletionVectorDescriptor dv = InternalScanFileUtils.getDeletionVectorDescriptorFromRow(file);
        return dv == null ? 0 : dv.getCardinality();
    }

    record FileDeletionVector(String storageType, String path, long cardinality) {
    }

    static FileDeletionVector fileDeletionVector(Row row, String tablePath, boolean needPath) {
        DeletionVectorDescriptor dv = InternalScanFileUtils.getDeletionVectorDescriptorFromRow(row);
        if (dv == null) {
            return null;
        }
        String path = needPath && !dv.isInline() ? dv.getAbsolutePath(tablePath) : null;
        return new FileDeletionVector(dv.getStorageType(), path, dv.getCardinality());
    }

    static Optional<TDeltaLakeDeletionVectorDesc> deletionVector(Row file, String tablePath) {
        DeletionVectorDescriptor dv = InternalScanFileUtils.getDeletionVectorDescriptorFromRow(file);
        return encodeDeletionVector(dv, tablePath);
    }

    static Optional<TDeltaLakeDeletionVectorDesc> actionDeletionVector(Row row, String tablePath) {
        return encodeDeletionVector(DeletionVectorDescriptor.fromRow(row), tablePath);
    }

    static StructType deletionVectorSchema() {
        return DeletionVectorDescriptor.READ_SCHEMA;
    }

    static DeltaLakeCommitReceipt.LogicalFile logicalFile(Row action) {
        int dv = action.getSchema().indexOf("deletionVector");
        String path = action.getString(action.getSchema().indexOf("path"));
        if (action.isNullAt(dv)) {
            return new DeltaLakeCommitReceipt.LogicalFile(path, null, 0, 0);
        }
        var descriptor = DeletionVectorDescriptor.fromRow(action.getStruct(dv));
        return new DeltaLakeCommitReceipt.LogicalFile(path, descriptor.getUniqueId(),
                descriptor.getSizeInBytes(), descriptor.getCardinality());
    }

    private static URI diskVector(Row action, String root) {
        int dv = action.getSchema().indexOf("deletionVector");
        if (dv < 0 || action.isNullAt(dv)) {
            return null;
        }
        var descriptor = DeletionVectorDescriptor.fromRow(action.getStruct(dv));
        return descriptor.isInline() ? null : outputKey(new Path(descriptor.getAbsolutePath(root)).toUri());
    }

    private static URI outputKey(URI path) {
        // Compare log and Hadoop storage spellings without interpreting percent escapes twice.
        return "s3a".equalsIgnoreCase(path.getScheme())
                ? URI.create("s3:" + path.getRawSchemeSpecificPart()).normalize() : path.normalize();
    }

    static URI logicalFileUri(String root, String path) {
        return outputKey(new Path(new Path(root), new Path(URI.create(path))).toUri());
    }

    static String dataPath(String tablePath, String encodedPath) {
        return new Path(new Path(tablePath), new Path(java.net.URI.create(encodedPath))).toString();
    }

    private static Optional<TDeltaLakeDeletionVectorDesc> encodeDeletionVector(DeletionVectorDescriptor dv,
            String tablePath) {
        if (dv == null || dv.getCardinality() == 0) {
            return Optional.empty();
        }
        TDeltaLakeDeletionVectorDesc result = new TDeltaLakeDeletionVectorDesc();
        result.setSizeInBytes(dv.getSizeInBytes());
        result.setCardinality(dv.getCardinality());
        if (dv.isInline()) {
            result.setInlineData(dv.inlineData());
        } else {
            result.setPath(dv.getAbsolutePath(tablePath));
            result.setOffset(dv.getOffset().orElse(0));
        }
        return Optional.of(result);
    }

    private static void validateIcebergCompat(Protocol protocol, Metadata metadata) {
        Map<String, String> options = metadata.getConfiguration();
        DeltaLakeIcebergCompat.validateProtocol(protocol.getMinWriterVersion(), protocol.getWriterFeatures(), options);
        IcebergUniversalFormatMetadataValidatorAndUpdater.validate(metadata);
        if (!DeltaLakeIcebergCompat.active(options)) {
            return;
        }
        visitCollations(metadata.getSchema(), (name, type) -> {
            throw new DorisConnectorException("Iceberg cannot preserve Delta collation "
                    + type.getCollationIdentifier() + " on " + name);
        });
        // Validate the final metadata even on connector-prepared transactions (defaults, CHECK and RESTORE).
        // A validator proposing to repair missing IDs on an existing snapshot is not permission to use them.
        try {
            DeltaLakeIcebergCompat.validateMapping(metadata.getSchema(), options);
            Optional<Metadata> changes;
            Optional<Protocol> previous = Optional.of(protocol);
            if (TableConfig.ICEBERG_WRITER_COMPAT_V1_ENABLED.fromMetadata(metadata)) {
                changes = IcebergWriterCompatV1MetadataValidatorAndUpdater
                        .validateAndUpdateIcebergWriterCompatV1Metadata(false, metadata, protocol, previous);
            } else if (TableConfig.ICEBERG_WRITER_COMPAT_V3_ENABLED.fromMetadata(metadata)) {
                changes = IcebergWriterCompatV3MetadataValidatorAndUpdater
                        .validateAndUpdateIcebergWriterCompatV3Metadata(false, metadata, protocol, previous);
            } else if (TableConfig.ICEBERG_COMPAT_V3_ENABLED.fromMetadata(metadata)) {
                changes = IcebergCompatV3MetadataValidatorAndUpdater
                        .validateAndUpdateIcebergCompatV3Metadata(false, metadata, protocol, previous);
            } else {
                changes = IcebergCompatV2MetadataValidatorAndUpdater
                        .validateAndUpdateIcebergCompatV2Metadata(false, metadata, protocol, previous);
            }
            if (changes.isPresent() && !metadata.equals(changes.get())) {
                throw new DorisConnectorException("Incomplete Delta Lake Iceberg compatibility metadata");
            }
            if (TableConfig.ICEBERG_COMPAT_V3_ENABLED.fromMetadata(metadata)) {
                MaterializedRowTrackingColumn.validateRowTrackingConfigsNotMissing(metadata, metadata.getId());
                MaterializedRowTrackingColumn.throwIfColumnNamesConflictWithSchema(metadata);
                if (Boolean.parseBoolean(options.get("delta.rowTrackingSuspended"))) {
                    throw new DorisConnectorException("icebergCompatV3 requires active row tracking");
                }
            }
        } catch (IllegalArgumentException | io.delta.kernel.exceptions.KernelException error) {
            throw new DorisConnectorException("Invalid Delta Iceberg compatibility metadata: " + error.getMessage(),
                    error);
        }
    }

    static void checkWriterFeatures(Protocol protocol, Metadata metadata, DeltaLakeCatalogType catalogType) {
        String boundary = metadata.getConfiguration().get(PROTECTION_BOUNDARY);
        if (boundary != null) {
            try {
                if (Long.parseLong(boundary) < 0 || protocol.getMinWriterVersion() != 7
                        || !protocol.getWriterFeatures().contains("checkpointProtection")) {
                    throw new DorisConnectorException("Invalid Delta checkpointProtection boundary for "
                            + metadata.getId());
                }
            } catch (NumberFormatException e) {
                throw new DorisConnectorException("Invalid Delta checkpointProtection boundary for "
                        + metadata.getId(), e);
            }
        }
        // Read raw feature names so future features reach the connector's fail-closed diagnostic.
        boolean hasChecks = !DeltaLakeWriteRules.checks(metadata.getConfiguration()).isEmpty();
        DeltaLakeWriterFeatureCheck.check(metadata.getId(), catalogType, protocol.getMinWriterVersion(),
                protocol.getWriterFeatures(), hasChecks,
                new SchemaIterable(metadata.getSchema()).stream().map(SchemaIterable.SchemaElement::getField));
        validateIcebergCompat(protocol, metadata);
        DeltaLakeCollations.checkWrite(protocol.getMinWriterVersion(), protocol.getWriterFeatures(),
                metadata.getSchema(), metadata.getPartitionColNames(), hasChecks);
        for (var element : new SchemaIterable(metadata.getSchema())) {
            StructField field = element.getField();
            FieldMetadata attributes = field.getMetadata();
            boolean root = element.isStructField() && element.getParentStructFieldAndPath().isEmpty();
            if (attributes.contains(DeltaLakeWriteRules.INVARIANT)) {
                if (!root) {
                    throw new DorisConnectorException("Unsupported nested delta.invariants on column "
                            + field.getName());
                }
                DeltaLakeWriteRules.invariant(field);
            }
            if (attributes.contains(DeltaLakeWriteRules.GENERATION)
                    && (!root || !(attributes.get(DeltaLakeWriteRules.GENERATION) instanceof String sql)
                            || sql.isBlank() || attributes.contains(DeltaLakeColumnDefaults.KEY))) {
                throw new DorisConnectorException("Invalid Delta generatedColumns field: " + element.getNamePath());
            }
            if (attributes.contains(DeltaLakeColumnDefaults.KEY)) {
                if (!root || !protocol.supportsFeature(TableFeatures.ALLOW_COLUMN_DEFAULTS_W_FEATURE)) {
                    throw new DorisConnectorException("Delta Lake CURRENT_DEFAULT requires allowColumnDefaults "
                            + "and a top-level column: " + element.getNamePath());
                }
                DeltaLakeColumnDefaults.forWrite(field);
            }
        }
    }

    static void checkAppendOnly(Metadata metadata, boolean isOverwrite) {
        DeltaLakeWriterFeatureCheck.checkAppendOnly(metadata.getId(),
                TableConfig.APPEND_ONLY_ENABLED.fromMetadata(metadata), isOverwrite);
    }

    static Set<String> readerFeatures(Snapshot snapshot) {
        return readerFeatures(snapshot.getProtocol());
    }

    static Set<String> readerFeatures(Protocol protocol) {
        // Kernel 4.4.1's legacy-protocol branch also selects writer-only features (reader version 0).
        // Those do not require reader support and must not reject an otherwise readable table.
        return protocol.getImplicitlyAndExplicitlySupportedReaderWriterFeatures().stream()
                .filter(feature -> feature.minReaderVersion() > 0)
                .map(TableFeature::featureName).collect(Collectors.toSet());
    }

    record VacuumReferences(Set<String> actionPaths, Set<String> diskVectorPaths,
            OptionalLong latestVersionOutsideRetention, OptionalLong earliestAvailableVersion) {
    }

    record IcebergDataFile(String path, long size, long records, Map<String, String> partitions,
            FileRowTracking tracking, TDeltaLakeDeletionVectorDesc vector) {
    }

    @FunctionalInterface
    interface IcebergFileConsumer {
        void accept(IcebergDataFile file) throws IOException;
    }

    static void exportFiles(Engine engine, DeltaLakeFileIO io, Snapshot snapshot, boolean v3,
            IcebergFileConsumer consumer) throws IOException {
        long high = v3 ? DeltaLakeDeleteConflictChecker.highWatermark(snapshot) : -1;
        try {
            visitFiles(engine, snapshot, file -> true, file -> {
                try {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new IOException("Delta Iceberg export interrupted");
                    }
                    String raw = file.getPath();
                    URI relative = URI.create(raw);
                    if (raw.isEmpty() || relative.isAbsolute() || relative.getAuthority() != null
                            || relative.getPath().startsWith("/")
                            || relative.getQuery() != null || relative.getFragment() != null
                            || List.of(relative.getPath().split("/")).contains("..")) {
                        throw new DorisConnectorException("Iceberg export requires relative Delta data paths");
                    }
                    String path = dataPath(snapshot.getPath(), raw);
                    long records;
                    try (var reader = ParquetFileReader.open(parquetInput(io, path, file.getSize()))) {
                        records = reader.getRecordCount();
                        if (records < 0 || file.getNumRecords().filter(n -> n != records).isPresent()) {
                            throw new DorisConnectorException("Inconsistent Delta record count for " + raw);
                        }
                        var physical = reader.getFooter().getFileMetaData().getSchema();
                        DeltaLakeIcebergSchema.validateFile(snapshot, physical);
                        if (v3) {
                            RowTrackingColumns tracking = rowTrackingColumns(snapshot);
                            if (physical.containsField(tracking.id())) {
                                requireTrackingField(physical, tracking.id(), DeltaLakeIcebergCompat.ROW_ID);
                            }
                            if (physical.containsField(tracking.version())) {
                                requireTrackingField(physical, tracking.version(), DeltaLakeIcebergCompat.ROW_VERSION);
                            }
                        }
                    }
                    FileRowTracking tracking = null;
                    if (v3) {
                        long first = file.getBaseRowId().orElseThrow(() ->
                                new DorisConnectorException("Missing Iceberg V3 base row ID for " + raw));
                        if (first < 0 || first > Long.MAX_VALUE - records || first + records - 1 > high) {
                            throw new DorisConnectorException("Invalid Iceberg V3 base row ID for " + raw);
                        }
                        long version = file.getDefaultRowCommitVersion().orElse(-1L);
                        if (version < 0 || version > snapshot.getVersion()) {
                            throw new DorisConnectorException("Invalid Iceberg V3 row commit version for " + raw);
                        }
                        tracking = new FileRowTracking(first, version);
                    }
                    TDeltaLakeDeletionVectorDesc vector = null;
                    if (file.getDeletionVector().isPresent()) {
                        if (!v3) {
                            throw new DorisConnectorException("Iceberg V2 cannot expose active deletion vectors");
                        }
                        DeletionVectorDescriptor descriptor = file.getDeletionVector().get();
                        long deletedCount = descriptor.getCardinality();
                        if (deletedCount < 0 || deletedCount > records || descriptor.getSizeInBytes() < 0) {
                            throw new DorisConnectorException("Invalid Delta deletion vector for " + raw);
                        }
                        if (descriptor.isOnDisk()) {
                            URI root = new Path(snapshot.getPath()).toUri().normalize();
                            URI dv = new Path(descriptor.getAbsolutePath(snapshot.getPath())).toUri().normalize();
                            if (!java.util.Objects.equals(root.getScheme(), dv.getScheme())
                                    || !java.util.Objects.equals(root.getAuthority(), dv.getAuthority())
                                    || !dv.getPath().startsWith(root.getPath().replaceFirst("/+$", "") + "/")) {
                                throw new DorisConnectorException("Iceberg export requires table-local vectors");
                            }
                        }
                        vector = encodeDeletionVector(descriptor, snapshot.getPath()).orElse(null);
                    }
                    consumer.accept(new IcebergDataFile(path, file.getSize(), records,
                            stringMap(file.getPartitionValues()), tracking, vector));
                    return true;
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
        } catch (java.io.UncheckedIOException e) {
            throw e.getCause();
        }
    }

    static void publishIcebergMetadata(DeltaLakeFileIO io, String path, String json) throws IOException {
        io.newOutputFile(path).writeAtomically(Utils.singletonCloseableIterator(json), false);
    }

    static boolean icebergUniformEnabled(Snapshot snapshot) {
        String formats = snapshot.getTableProperties().get("delta.universalFormat.enabledFormats");
        if (formats == null || formats.isBlank()) {
            return false;
        }
        for (String part : formats.split(",")) {
            if ("iceberg".equalsIgnoreCase(part.trim())) {
                return true;
            }
        }
        return false;
    }

    static Set<String> partitionDirPrefixes(Snapshot snapshot) {
        Set<String> prefixes = new HashSet<>();
        boolean mapped = hasColumnMapping(snapshot);
        for (StructField field : DeltaLakePartitionValues.fields(snapshot)) {
            addPartitionPrefix(prefixes, field.getName());
            if (mapped) {
                addPartitionPrefix(prefixes, ColumnMapping.getPhysicalName(field));
            }
        }
        return Set.copyOf(prefixes);
    }

    private static void addPartitionPrefix(Set<String> prefixes, String columnName) {
        prefixes.add(columnName + "=");
        prefixes.add(appendPath(columnName) + "=");
    }

    static VacuumReferences collectVacuumReferences(DeltaLakeRuntime runtime, DeltaLakeTableHandle table,
            Engine engine, Snapshot latest, String tablePath, long cutoffMillis,
            List<FileStatus> extraStagedLogFiles) throws IOException {
        Set<String> actionPaths = new HashSet<>();
        Set<String> diskVectors = new HashSet<>();
        try (CreateCheckpointIterator batches = new CreateCheckpointIterator(
                engine, latest.getLogSegment(), Long.MIN_VALUE)) {
            while (batches.hasNext()) {
                FilteredColumnarBatch batch = batches.next();
                StructType schema = batch.getData().getSchema();
                int add = schema.indexOf("add");
                int remove = schema.indexOf("remove");
                try (CloseableIterator<Row> rows = batch.getRows()) {
                    while (rows.hasNext()) {
                        Row row = rows.next();
                        if (!row.isNullAt(add)) {
                            recordVacuumFileAction(tablePath, row.getStruct(add), actionPaths, diskVectors);
                        } else if (!row.isNullAt(remove)) {
                            Row rem = row.getStruct(remove);
                            int tsOrdinal = rem.getSchema().indexOf("deletionTimestamp");
                            if (rem.isNullAt(tsOrdinal) || rem.getLong(tsOrdinal) >= cutoffMillis) {
                                recordVacuumFileAction(tablePath, rem, actionPaths, diskVectors);
                            }
                        }
                    }
                }
            }
        }
        OptionalLong earliestOpt = earliestHistoryVersion(engine, latest);
        OptionalLong latestOutside = OptionalLong.empty();
        if (earliestOpt.isPresent() && earliestOpt.getAsLong() <= latest.getVersion()) {
            long first = earliestOpt.getAsLong();
            List<FileStatus> deltaFiles = table.commitRange(runtime, engine, first, latest.getVersion())
                    .getDeltaFiles();
            long expected = first;
            for (FileStatus file : deltaFiles) {
                if (commitVersion(file) != expected++) {
                    throw new IOException("Incomplete Delta commit history while planning VACUUM at version "
                            + (expected - 1));
                }
            }
            if (expected != latest.getVersion() + 1) {
                throw new IOException("Incomplete Delta commit history through version " + latest.getVersion());
            }
            DeltaLakeCdfLog log = new DeltaLakeCdfLog(engine, deltaFiles, latest);
            int retainedStart = log.firstIndexAtOrAfter(cutoffMillis);
            if (retainedStart > 0) {
                latestOutside = OptionalLong.of(log.versionAt(retainedStart - 1));
            }
            // A remove can be prepared before the cutoff but committed after it. Inferred CDF
            // reads the removed file and DV by commit version, even when its tombstone has expired.
            for (int i = retainedStart; i < log.size(); i++) {
                readVacuumCommitReferences(engine, tablePath, log.fileAt(i), REFERENCES, actionPaths, diskVectors);
            }
            // Always protect CDC files produced by the latest commit even when retain_hours = 0
            // puts cutoffMillis past latest's commit timestamp, without shielding expired tombstones.
            if (log.size() > 0 && retainedStart >= log.size()) {
                readVacuumCommitReferences(engine, tablePath, log.fileAt(log.size() - 1),
                        VACUUM_CDC_REFERENCES, actionPaths, diskVectors);
            }
        }
        for (FileStatus staged : extraStagedLogFiles) {
            readVacuumCommitReferences(engine, tablePath, staged, REFERENCES, actionPaths, diskVectors);
        }
        return new VacuumReferences(actionPaths, diskVectors, latestOutside, earliestOpt);
    }

    private static void readVacuumCommitReferences(Engine engine, String tablePath, FileStatus logFile,
            StructType projection, Set<String> actionPaths, Set<String> diskVectors) throws IOException {
        DeltaLakeCdfRange.readActions(engine, logFile, projection, row -> {
            for (int i = 0; i < projection.length(); i++) {
                if (!row.isNullAt(i)) {
                    recordVacuumFileAction(tablePath, row.getStruct(i), actionPaths, diskVectors);
                }
            }
        });
    }

    static void collectLiteVacuumCandidates(DeltaLakeRuntime runtime, DeltaLakeTableHandle table,
            Engine engine, String tablePath, long startVersion, long endVersion,
            Set<String> candidateActionPaths, Set<String> candidateDiskVectors) throws IOException {
        List<FileStatus> files = table.commitRange(runtime, engine, startVersion, endVersion).getDeltaFiles();
        long expected = startVersion;
        for (FileStatus file : files) {
            if (commitVersion(file) != expected++) {
                throw new DorisConnectorException("Delta VACUUM LITE cannot run because commit logs in ["
                        + startVersion + ", " + endVersion + "] are incomplete; run VACUUM with \"mode\" = \"FULL\"");
            }
        }
        if (expected != endVersion + 1) {
            throw new DorisConnectorException("Delta VACUUM LITE cannot run because commit logs through version "
                    + endVersion + " are incomplete; run VACUUM with \"mode\" = \"FULL\"");
        }
        for (FileStatus file : files) {
            readVacuumCommitReferences(engine, tablePath, file, LITE_VACUUM_REFERENCES,
                    candidateActionPaths, candidateDiskVectors);
        }
    }

    private static void recordVacuumFileAction(String tablePath, Row action,
            Set<String> actionPaths, Set<String> diskVectors) {
        StructType schema = action.getSchema();
        int pathOrdinal = schema.indexOf("path");
        if (pathOrdinal >= 0 && !action.isNullAt(pathOrdinal)) {
            actionPaths.add(action.getString(pathOrdinal));
        }
        int dvOrdinal = schema.indexOf("deletionVector");
        if (dvOrdinal >= 0 && !action.isNullAt(dvOrdinal)) {
            DeletionVectorDescriptor dv = DeletionVectorDescriptor.fromRow(action.getStruct(dvOrdinal));
            if (!dv.isInline()) {
                diskVectors.add(dv.getAbsolutePath(tablePath));
            }
        }
    }
}
