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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Checks physical files and historical schemas before native reads. */
final class PaimonNativeReadChecks {
    private final PaimonScanTableResolver tables;
    private final Table table;
    private final Supplier<Table> schemaTable;
    private final boolean hasTimestamp;
    private final PaimonScanProjection projection;
    private final boolean requiresPaimonSdkReader;
    final boolean nativeBlob;
    final List<Integer> blobDescriptorIds;
    private final Map<FileStoreTable, Map<Long, Boolean>> orcSchemas = new IdentityHashMap<>();
    private final Map<FileStoreTable, Map<Long, Boolean>> timestampSchemas = new IdentityHashMap<>();

    PaimonNativeReadChecks(PaimonScanTableResolver tables, Table table, PaimonTableHandle handle,
            PaimonScanProjection projection, boolean forceJniScanner) {
        this.projection = projection;
        requiresPaimonSdkReader = handle.requiresPaimonSdkReader();
        nativeBlob = projection.hasBlob && !requiresPaimonSdkReader && !forceJniScanner
                && !PaimonScanUtils.usesFallbackRead(table, handle);
        blobDescriptorIds = nativeBlob ? PaimonBlobScanPlanner.descriptorFieldIds(table, projection.projectedNames)
                : Collections.emptyList();
        this.tables = tables;
        this.table = table;
        this.schemaTable = com.google.common.base.Suppliers.memoize(() -> tables.resolveSchemaDictTable(table, handle));
        this.hasTimestamp = PaimonScanTableResolver.containsTimestampType(table.rowType());
    }

    boolean canReadRawFiles(Optional<List<RawFile>> files, Set<Long> variantSchemas) {
        // System-table row kinds and nanosecond precision require a logical reader.
        if (requiresPaimonSdkReader || projection.needsNanosecondReader) {
            return false;
        }
        // Only raw Parquet or ORC files qualify. ORC cannot decode a physical Variant field.
        if (!supportsRawFiles(files, projection.hasVariant, variantSchemas)) {
            return false;
        }
        // Raw BLOB reads require Parquet files with descriptor columns.
        return !projection.hasBlob || (!blobDescriptorIds.isEmpty()
                && files.get().stream().allMatch(file -> file.path().endsWith(".parquet")));
    }

    Table schemaTable() {
        return schemaTable.get();
    }

    boolean requiresTimestampReader(DataSplit split, Optional<List<RawFile>> files, Set<Integer> readFieldIds) {
        if (!hasTimestamp) {
            return false;
        }
        FileStoreTable source = legacyOrcSplitTable(
                (FileStoreTable) schemaTable.get(), split);
        Set<Integer> fields = branchReadFieldIds(
                table.rowType(), source.rowType(), readFieldIds);
        return tables.withSchemaHistoryAuthentication(() ->
                requiresCrossFamilyTimestampReader(source, files, fields,
                        timestampSchemas.computeIfAbsent(source, ignored -> new HashMap<>()))
                || requiresOrcTimestampReader(source, files, fields,
                        orcSchemas.computeIfAbsent(source, ignored -> new HashMap<>())));
    }

    boolean supportsBlobAnchor(FileStoreTable table, RowType readType, DataFileMeta anchor) {
        Map<Long, Boolean> schemaTimestamps = timestampSchemas.computeIfAbsent(table, ignored -> new HashMap<>());
        // Companion-file planning bypasses convertToRawFiles. Preserve the same timestamp fallback
        // as ordinary native files when a historical timestamp changes family and narrows precision.
        return !PaimonScanTableResolver.containsTimestampType(readType)
                || !schemaTimestamps.computeIfAbsent(anchor.schemaId(), id ->
                        PaimonScanTableResolver.hasTimestampPrecisionNarrowing(
                                table.schemaManager().schema(id).logicalRowType(), readType, 0, true));
    }

    boolean supportsJniPhysicalMetadata(DataSplit split) {
        if (!split.rawConvertible() || split.isStreaming()) {
            return false;
        }
        // Match Paimon's PrimaryKeyTableRawFileSplitReadProvider eligibility, not convertToRawFiles().
        return schemaTable.get().primaryKeys().isEmpty()
                || split.dataFiles().stream().allMatch(file -> file.deleteRowCount().isPresent());
    }

    static boolean supportsRawFiles(Optional<List<RawFile>> files, boolean hasVariantProjection,
            Set<Long> physicalVariantSchemaIds) {
        // An ORC schema that predates the projected Variant field needs no schema override.
        return hasVariantProjection
                ? supportNativeVariantReader(files, physicalVariantSchemaIds)
                : supportNativeReader(files);
    }

    Set<Long> physicalVariantSchemaIds(Table table, PaimonTableHandle handle,
            RowType currentRowType, List<ConnectorColumnHandle> columns, List<DataSplit> dataSplits) {
        Set<Integer> projectedVariantFieldIds = columns.stream()
                .filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .map(column -> currentRowType.getFields().stream()
                        .filter(field -> field.name().equalsIgnoreCase(column.getName()))
                        .findFirst().orElse(null))
                .filter(Objects::nonNull)
                .filter(field -> PaimonScanProjection.containsVariant(field.type()))
                .map(DataField::id)
                .collect(Collectors.toSet());
        if (projectedVariantFieldIds.isEmpty()) {
            return Collections.emptySet();
        }

        Set<Long> rawSchemaIds = new HashSet<>();
        for (DataSplit split : dataSplits) {
            split.convertToRawFiles()
                    .ifPresent(files -> files.forEach(file -> rawSchemaIds.add(file.schemaId())));
        }
        // $ro wraps the pinned base FileStoreTable but reads that base table's schema ids. Using the
        // wrapper here would conservatively label every historical ORC schema as physical Variant.
        Table physicalSchemaTable = tables.resolveSchemaDictTable(table, handle);
        if (!(physicalSchemaTable instanceof FileStoreTable)) {
            return rawSchemaIds;
        }

        Set<Long> physicalVariantSchemaIds = new HashSet<>();
        SchemaManager schemaManager = ((FileStoreTable) physicalSchemaTable).schemaManager();
        for (long schemaId : rawSchemaIds) {
            TableSchema physicalSchema = schemaManager.schema(schemaId);
            if (physicalSchema == null || physicalSchema.fields().stream()
                    .anyMatch(field -> projectedVariantFieldIds.contains(field.id())
                            && PaimonScanProjection.containsVariant(field.type()))) {
                physicalVariantSchemaIds.add(schemaId);
            }
        }
        return physicalVariantSchemaIds;
    }

    static Set<Integer> branchReadFieldIds(RowType scanType, RowType branchType, Set<Integer> readFieldIds) {
        // Fallback schemas agree positionally, but field IDs and names may evolve independently.
        Set<Integer> branchIds = new HashSet<>();
        for (int i = 0; i < scanType.getFieldCount(); i++) {
            if (readFieldIds.contains(scanType.getFields().get(i).id())) {
                branchIds.add(branchType.getFields().get(i).id());
            }
        }
        return branchIds;
    }

    static FileStoreTable legacyOrcSplitTable(FileStoreTable table, DataSplit split) {
        FileStoreTable base = PaimonTableDecorators.unwrapToFallbackOrBase(table);
        if (base instanceof FallbackReadFileStoreTable) {
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) base;
            if (!(split instanceof FallbackReadFileStoreTable.FallbackSplit)) {
                // A split planned through the pair's SnapshotReader (a file-creation-time read) comes from its
                // wrapped branch.
                return pair.wrapped();
            }
            boolean fallback = ((FallbackReadFileStoreTable.FallbackSplit) split).isFallback();
            // Match the SDK reader's branch selection before reading either options or historical schemas.
            return PaimonReaderOptions.isWrappedFirst(pair) != fallback ? pair.wrapped() : pair.other();
        }
        return base;
    }

    /** Positions in the partition row of the partition columns that hold binary values. */
    static int[] binaryPartitionFields(Table table) {
        RowType partitionType = table.rowType().project(table.partitionKeys());
        return java.util.stream.IntStream.range(0, partitionType.getFieldCount()).filter(field -> {
            DataTypeRoot typeRoot = partitionType.getTypeAt(field).getTypeRoot();
            return typeRoot == DataTypeRoot.BINARY || typeRoot == DataTypeRoot.VARBINARY;
        }).toArray();
    }

    /**
     * Paimon finds the files of a partition under the directory its values name. With {@code partition.legacy-name}
     * = true, the default, it names a partition after the string of each value, which for a non-NULL binary value
     * is the Java array object ({@code [B@1b6d3586}) rather than its bytes, and every resolution of the name
     * differs. A file written under such a name, or looked up under one, is never found: Paimon's own read fails,
     * while the BE skips a missing file of an external table and would silently drop the partition's rows. A file
     * with an external path is found by the path its metadata records. A system wrapper reports the options of the
     * main branch while a fallback split is planned and read under its own branch, so the options and schemas come
     * from the branch that produced the split; for the wrappers read through JNI that branch is resolved from the
     * pinned source of the wrapper.
     *
     * <p>The schema a file refers to does not prove how the file was named, because dynamic options
     * ({@code spark.paimon.*}, Flink hints, {@code Table.copy}) keep the schema ID: a file whose schema uses legacy
     * names fails only if it is also missing at its planned path. With {@code index-file-in-data-file-dir} = true, a
     * deletion vector written without an external data path is looked up under the directory of its partition too,
     * whatever the path of its data file, and the BE skips the whole data file when it cannot open the deletion
     * vector, so every deletion vector must exist. Each path is checked once per scan.
     */
    void checkBinaryPartitionFiles(PaimonTableHandle handle, Table table, DataSplit split,
            int[] binaryPartitionFields, Supplier<Table> schemaTable,
            Map<FileStoreTable, Map<Long, Boolean>> legacyPartitionNameSchemas, Map<String, Boolean> fileExistence) {
        BinaryRow partition = split.partition();
        OptionalInt nonNullField = Arrays.stream(binaryPartitionFields)
                .filter(field -> !partition.isNullAt(field)).findFirst();
        if (!nonNullField.isPresent()) {
            return;
        }
        int binaryField = nonNullField.getAsInt();
        FileStoreTable splitTable = schemaTable.get() == null
                ? null : legacyOrcSplitTable((FileStoreTable) schemaTable.get(), split);
        Table optionsTable = splitTable == null ? table : splitTable;
        CoreOptions options = CoreOptions.fromMap(optionsTable.options());
        boolean legacyLookup = options.legacyPartitionName();
        // Deletion vectors under the table's index directory do not depend on partition names. The option is
        // immutable, so every writer of the table used this value.
        List<DeletionFile> deletionFiles = options.indexFileInDataFileDir() ? split.deletionFiles().orElse(null) : null;
        List<DataFileMeta> files = split.dataFiles();
        for (int i = 0; i < files.size(); i++) {
            DataFileMeta file = files.get(i);
            if (!file.externalPath().isPresent()) {
                if (legacyLookup) {
                    throw binaryPartitionReadError(handle, "the table uses legacy partition names"
                            + " ('partition.legacy-name' = 'true'), under which Paimon names partition "
                            + binaryPartitionName(table, partition, binaryField) + " after a Java array object"
                            + " rather than its bytes, so the files of the partition are never found");
                }
                if (splitTable != null && legacyPartitionNameSchemas
                        .computeIfAbsent(splitTable, ignored -> new HashMap<>())
                        .computeIfAbsent(file.schemaId(), id -> tables.withSchemaHistoryAuthentication(() -> CoreOptions
                                .fromMap(splitTable.schemaManager().schema(id).options()).legacyPartitionName()))
                        && !fileExists(optionsTable.fileIO(), split.bucketPath() + "/" + file.fileName(),
                                fileExistence)) {
                    throw binaryPartitionReadError(handle, "data file " + file.fileName() + " of partition "
                            + binaryPartitionName(table, partition, binaryField) + " was written while the table"
                            + " used legacy partition names ('partition.legacy-name' = 'true'), under which Paimon"
                            + " names the partition after a Java array object rather than its bytes, so the file is"
                            + " not under the directory of the partition");
                }
            }
            DeletionFile deletionFile = deletionFiles == null ? null : deletionFiles.get(i);
            if (deletionFile != null && !fileExists(optionsTable.fileIO(), deletionFile.path(), fileExistence)) {
                throw binaryPartitionReadError(handle, "deletion vector file "
                        + new Path(deletionFile.path()).getName() + " of data file " + file.fileName()
                        + " of partition " + binaryPartitionName(table, partition, binaryField)
                        + " does not exist: the table keeps index files with its data files"
                        + " ('index-file-in-data-file-dir' = 'true'), so a deletion vector written without an external"
                        + " path is looked up under the directory of its partition, and legacy partition names"
                        + " ('partition.legacy-name' = 'true') name the partition after a Java array object rather"
                        + " than its bytes");
            }
        }
    }

    private static String binaryPartitionName(Table table, BinaryRow partition, int binaryField) {
        return table.partitionKeys().get(binaryField) + " = 0x"
                + java.util.HexFormat.of().withUpperCase().formatHex(partition.getBinary(binaryField));
    }

    private static DorisConnectorException binaryPartitionReadError(PaimonTableHandle handle, String reason) {
        return new DorisConnectorException("Cannot read Paimon table " + handle.getDatabaseName() + "."
                + handle.getTableName() + ": " + reason + ". Paimon cannot read the partition either; a table with a"
                + " binary partition column needs 'partition.legacy-name' = 'false' before its data is written");
    }

    private boolean fileExists(FileIO fileIO, String path, Map<String, Boolean> fileExistence) {
        return fileExistence.computeIfAbsent(path, ignored -> tables.withSchemaHistoryAuthentication(() -> {
            try {
                return fileIO.exists(new Path(path));
            } catch (IOException e) {
                throw new DorisConnectorException("Failed to check whether Paimon file " + path + " exists", e);
            }
        }));
    }

    static boolean requiresCrossFamilyTimestampReader(FileStoreTable table, Optional<List<RawFile>> rawFiles,
            Set<Integer> readFieldIds, Map<Long, Boolean> schemaTimestamps) {
        RowType readType = new RowType(table.rowType().getFields().stream()
                .filter(field -> readFieldIds.contains(field.id())).collect(Collectors.toList()));
        if (!PaimonScanTableResolver.containsTimestampType(readType)) {
            return false;
        }
        for (RawFile file : rawFiles.get()) {
            if (schemaTimestamps.computeIfAbsent(file.schemaId(), id ->
                    PaimonScanTableResolver.hasTimestampPrecisionNarrowing(
                            table.schemaManager().schema(id).logicalRowType(), readType, 0, true))) {
                // Generic native casts round after zone conversion. The SDK keeps its conversion
                // semantics while the JNI widened read type delays truncation until materialization.
                return true;
            }
        }
        return false;
    }

    static boolean requiresOrcTimestampReader(Table table, Optional<List<RawFile>> rawFiles,
            Set<Integer> readFieldIds, Map<Long, Boolean> schemaTimestamps) {
        if (readFieldIds.isEmpty() || !rawFiles.isPresent()
                || rawFiles.get().stream().noneMatch(f -> f.path().endsWith(".orc"))) {
            return false;
        }
        // Only fields present in a file require SDK timezone conversion. A newly added nullable LTZ
        // column reads as NULL in older files and must not disable their native metadata scans.
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        boolean legacyLtz = new org.apache.paimon.options.Options(table.options()).get(
                org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE);
        RowType readType = new RowType(fileStoreTable.rowType().getFields().stream()
                .filter(field -> readFieldIds.contains(field.id())).collect(Collectors.toList()));
        if (!legacyLtz && !PaimonScanTableResolver.containsTimestampType(readType)) {
            return false;
        }
        for (RawFile file : rawFiles.get()) {
            if (file.path().endsWith(".orc") && schemaTimestamps.computeIfAbsent(file.schemaId(),
                    id -> {
                        RowType historicalType = fileStoreTable.schemaManager().schema(id).logicalRowType();
                        // Native ORC rounds nanoseconds before the precision cast; JNI keeps the
                        // original fraction so a historical p7-p9 value cannot cross a second boundary.
                        return (legacyLtz && readsTimestampLtz(historicalType, readFieldIds))
                                || PaimonScanTableResolver.hasTimestampPrecisionNarrowing(historicalType, readType, 7);
                    })) {
                return true;
            }
        }
        return false;
    }

    // Keep the package-visible helper name used by tests added on the target branch.
    static boolean requiresLegacyOrcTimestampReader(Table table, Optional<List<RawFile>> rawFiles,
            Set<Integer> readFieldIds, Map<Long, Boolean> schemaTimestamps) {
        return requiresOrcTimestampReader(table, rawFiles, readFieldIds, schemaTimestamps);
    }

    private static boolean readsTimestampLtz(RowType rowType, Set<Integer> readFieldIds) {
        return rowType.getFields().stream().anyMatch(
                field -> readFieldIds.contains(field.id()) && PaimonScanUtils.containsTimestampLtz(field.type()));
    }

    static boolean supportNativeReader(Optional<List<RawFile>> optRawFiles) {
        if (!optRawFiles.isPresent() || optRawFiles.get().isEmpty()) {
            return false;
        }
        for (RawFile file : optRawFiles.get()) {
            String path = file.path().toLowerCase();
            if (!path.endsWith(".orc") && !path.endsWith(".parquet")) {
                return false;
            }
        }
        return true;
    }

    private static boolean supportNativeVariantReader(Optional<List<RawFile>> optRawFiles,
            Set<Long> physicalVariantSchemaIds) {
        return optRawFiles.isPresent() && !optRawFiles.get().isEmpty()
                && optRawFiles.get().stream()
                        .allMatch(file -> file.path().toLowerCase().endsWith(".parquet")
                                || (file.path().toLowerCase().endsWith(".orc")
                                && !physicalVariantSchemaIds.contains(file.schemaId())));
    }
}
