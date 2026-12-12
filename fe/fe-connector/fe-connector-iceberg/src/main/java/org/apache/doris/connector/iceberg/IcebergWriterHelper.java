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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.TIcebergColumnStats;
import org.apache.doris.thrift.TIcebergCommitData;

import com.google.common.base.VerifyException;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.MetricsUtil;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.BinaryUtil;
import org.apache.iceberg.util.UnicodeUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Self-contained port of the legacy fe-core {@code IcebergWriterHelper} (P6.3-T04). The connector cannot
 * import fe-core, so the conversion from BE commit fragments ({@link TIcebergCommitData}) to iceberg
 * {@link DataFile}/{@link DeleteFile}/{@link Metrics}/{@link PartitionData} is reproduced byte-faithfully
 * against the iceberg SDK.
 *
 * <p>Deliberate, documented deltas vs legacy: {@code CommonStatistics} is inlined (the row count + file size
 * are passed straight to {@link #genDataFile}, DV-T04-e), the partition-value time zone is a resolved
 * {@link ZoneId} argument threaded from {@code IcebergConnectorTransaction.beginWrite} (legacy reads a
 * thread-local, DV-T04-f), and the partition-data JSON is parsed via iceberg's bundled Jackson
 * ({@link IcebergPartitionUtils#parsePartitionValuesFromJson}, DV-T04-d).</p>
 */
final class IcebergWriterHelper {

    private static final Logger LOG = LogManager.getLogger(IcebergWriterHelper.class);

    // An older host FE supplies a Thrift class without the bitmap accessors.
    private static final boolean HOST_SUPPORTS_PARTITION_NULL_BITMAP =
            TIcebergCommitData._Fields.findByName("partition_values_is_null") != null;
    private static final String WRITE_FORMAT = "write-format";
    private static final String PARQUET_NAME = "parquet";
    private static final String ORC_NAME = "orc";

    // Local copy (value 3), mirroring the connector's per-class private ICEBERG_ROW_LINEAGE_MIN_VERSION in
    // IcebergConnectorMetadata; the self-contained helper does not import fe-core IcebergUtils.
    private static final int ICEBERG_ROW_LINEAGE_MIN_VERSION = 3;
    // Iceberg introduced the VARIANT type in format-version 3.
    private static final int ICEBERG_VARIANT_MIN_VERSION = 3;

    private IcebergWriterHelper() {
    }

    /**
     * Checks the format of a table that is to hold VARIANT values Doris writes: VARIANT needs format-version 3,
     * and Doris writes it only to Parquet data files.
     */
    static void validateVariantWriteFormat(int formatVersion, FileFormat fileFormat) {
        if (formatVersion < ICEBERG_VARIANT_MIN_VERSION) {
            throw new DorisConnectorException(
                    "Iceberg VARIANT writes require table format-version 3, but found " + formatVersion);
        }
        if (fileFormat != FileFormat.PARQUET) {
            throw new DorisConnectorException(
                    "Iceberg VARIANT writes require Parquet data files, but found " + fileFormat);
        }
    }

    /** Checks that {@code table} can take the new VARIANT column {@code columnName} that Doris will write. */
    static void validateVariantColumn(Table table, String columnName) {
        if (getFormatVersion(table) < ICEBERG_VARIANT_MIN_VERSION) {
            throw new DorisConnectorException(
                    "Iceberg VARIANT column " + columnName + " requires table format-version 3");
        }
        if (getFileFormat(table) != FileFormat.PARQUET) {
            throw new DorisConnectorException("Iceberg VARIANT column " + columnName + " requires Parquet data files");
        }
    }

    /**
     * Rejects {@code columnName} as the new name of a top-level column of {@code table} when it is a format-version
     * 3 row-lineage column name ({@code _row_id}, {@code _last_updated_sequence_number}, in any case). Such a table
     * reads both as hidden columns, so a column that takes either name makes every later read of the table fail with
     * a duplicate column. Nested fields and older format versions may use the names, and dropping such a column or
     * renaming it away stays allowed: that is how a table that already holds one becomes readable again.
     */
    static void validateNotRowLineageColumn(Table table, String columnName, String operation) {
        int formatVersion = getFormatVersion(table);
        if (formatVersion >= ICEBERG_ROW_LINEAGE_MIN_VERSION
                && (MetadataColumns.ROW_ID.name().equalsIgnoreCase(columnName)
                || MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name().equalsIgnoreCase(columnName))) {
            throw new DorisConnectorException("Cannot " + operation + " Iceberg v" + formatVersion
                    + " reserved row lineage column: " + columnName);
        }
    }

    /**
     * Converts the BE data-file commit fragments into an iceberg {@link WriteResult} of {@link DataFile}s
     * (the INSERT / OVERWRITE / MERGE-data path). A partitioned table requires non-empty partition values per
     * file. The commit's NULL bitmap distinguishes SQL NULL from the literal string {@code "null"}.
     */
    static WriteResult convertToWriterResult(Table table, List<TIcebergCommitData> commitDataList, ZoneId zone) {
        return convertToWriterResult(table, SortOrder.unsorted(), commitDataList, zone);
    }

    static WriteResult convertToWriterResult(Table table, SortOrder fileSortOrder,
            List<TIcebergCommitData> commitDataList, ZoneId zone) {
        PartitionSpec spec = table.spec();
        FileFormat fileFormat = getFileFormat(table);
        MetricsConfig metricsConfig = MetricsConfig.forTable(table);
        Schema schema = table.schema();
        if (getFormatVersion(table) >= ICEBERG_ROW_LINEAGE_MIN_VERSION) {
            // Rewrite and merge writers emit v3 lineage columns that are absent from the table schema.
            schema = appendRowLineageFieldsForV3(schema);
        }
        return convertToWriterResult(
                spec, fileFormat, metricsConfig, schema, fileSortOrder, commitDataList, zone, false);
    }

    static WriteResult convertToWriterResult(
            IcebergWriteSchemaContext context, List<TIcebergCommitData> commitDataList, ZoneId zone) {
        return convertToWriterResult(context, SortOrder.unsorted(), commitDataList, zone);
    }

    static WriteResult convertToWriterResult(IcebergWriteSchemaContext context, SortOrder fileSortOrder,
            List<TIcebergCommitData> commitDataList, ZoneId zone) {
        return convertToWriterResult(context, fileSortOrder, commitDataList, zone, false);
    }

    static WriteResult convertToWriterResult(IcebergWriteSchemaContext context, SortOrder fileSortOrder,
            List<TIcebergCommitData> commitDataList, ZoneId zone, boolean rewrite) {
        return convertToWriterResult(
                context.getPartitionSpec(), context.getFileFormat(), context.getMetricsConfig(),
                context.getMergeSchema(), fileSortOrder, commitDataList, zone, rewrite);
    }

    private static WriteResult convertToWriterResult(
            PartitionSpec spec, FileFormat fileFormat, MetricsConfig metricsConfig,
            Schema schema, SortOrder sortOrder, List<TIcebergCommitData> commitDataList, ZoneId zone, boolean rewrite) {
        List<DataFile> dataFiles = new ArrayList<>();
        for (TIcebergCommitData commitData : commitDataList) {
            String location = commitData.getFilePath();
            long fileSize = commitData.getFileSize();
            long recordCount = commitData.getRowCount();
            Metrics metrics = buildDataFileMetrics(commitData, schema, metricsConfig, fileFormat);
            Optional<PartitionData> partitionData = Optional.empty();
            if (spec.isPartitioned()) {
                List<String> partitionValues = extractPartitionValues(commitData, rewrite ? spec : null);
                if (partitionValues.isEmpty()) {
                    throw new VerifyException("No partition data for partitioned table");
                }
                partitionData = Optional.of(convertToPartitionData(partitionValues, spec, zone));
            }
            DataFile dataFile = genDataFile(fileFormat, location, spec, partitionData, recordCount, fileSize,
                    metrics, sortOrder, commitData.getSplitOffsets());
            dataFiles.add(dataFile);
        }
        return WriteResult.builder()
                .addDataFiles(dataFiles)
                .build();
    }

    private static String legacyRewritePartitionValue(PartitionSpec spec, int pos, String value,
            TIcebergCommitData data) {
        if (!"null".equals(value)) {
            return value;
        }
        Type.TypeID type = spec.partitionType().fields().get(pos).type().typeId();
        if (spec.fields().get(pos).transform().isVoid()
                || (type != Type.TypeID.STRING && type != Type.TypeID.BINARY && type != Type.TypeID.FIXED)) {
            return null;
        }
        // Older writers use the same token for SQL NULL and the non-null text (or Base64) "null".
        // Complete file counts can still prove which one was written. Never guess on partial metrics.
        int sourceId = spec.fields().get(pos).sourceId();
        TIcebergColumnStats stats = data.getColumnStats();
        Long count = stats != null && stats.isSetValueCounts() ? stats.getValueCounts().get(sourceId) : null;
        Long nullCount = stats != null && stats.isSetNullValueCounts()
                ? stats.getNullValueCounts().get(sourceId) : null;
        if (count != null && count == data.getRowCount() && nullCount != null) {
            if (nullCount == 0) {
                return value;
            }
            if (nullCount.equals(count)) {
                return null;
            }
        }
        throw new DorisConnectorException("Ambiguous partition value 'null' in rewrite file " + data.getFilePath()
                + "; upgrade the FE and BE before retrying");
    }

    private static DataFile genDataFile(FileFormat format, String location, PartitionSpec spec,
            Optional<PartitionData> partitionData, long recordCount, long fileSize, Metrics metrics,
            SortOrder sortOrder, List<Long> splitOffsets) {
        DataFiles.Builder builder = DataFiles.builder(spec)
                .withPath(location)
                .withFileSizeInBytes(fileSize)
                .withRecordCount(recordCount)
                .withMetrics(metrics)
                .withSortOrder(sortOrder)
                .withFormat(format);
        // Older BE fragments omit this optional field; only Parquet data writers report these boundaries.
        if (format == FileFormat.PARQUET && splitOffsets != null && !splitOffsets.isEmpty()) {
            builder.withSplitOffsets(splitOffsets);
        }
        partitionData.ifPresent(builder::withPartition);
        return builder.build();
    }

    /** Decode commit partition values once for file metadata and conflict detection. */
    static List<String> extractPartitionValues(TIcebergCommitData commitData) {
        return extractPartitionValues(commitData, null);
    }

    private static List<String> extractPartitionValues(TIcebergCommitData commitData, PartitionSpec rewriteSpec) {
        List<String> values = commitData.getPartitionValues();
        if (HOST_SUPPORTS_PARTITION_NULL_BITMAP && commitData.isSetPartitionValuesIsNull()) {
            List<Boolean> isNull = commitData.getPartitionValuesIsNull();
            // A missing value or a shifted bitmap would commit the file under a different partition.
            if (values == null || values.size() != isNull.size()) {
                throw new VerifyException("Partition values and NULL bitmap size mismatch for "
                        + commitData.getFilePath());
            }
            List<String> decoded = new ArrayList<>(values.size());
            for (int i = 0; i < values.size(); i++) {
                decoded.add(isNull.get(i) ? null : values.get(i));
            }
            return decoded;
        }
        if (values != null && !values.isEmpty()) {
            if (rewriteSpec != null) {
                if (values.size() != rewriteSpec.fields().size()) {
                    throw new VerifyException("Partition value count mismatch in rewrite file "
                            + commitData.getFilePath());
                }
                List<String> decoded = new ArrayList<>(values.size());
                for (int i = 0; i < values.size(); i++) {
                    decoded.add(legacyRewritePartitionValue(rewriteSpec, i, values.get(i), commitData));
                }
                return decoded;
            }
            // Older BEs lose the distinction between SQL NULL and the literal "null" before reporting.
            return values.stream().map(value -> "null".equals(value) ? null : value)
                    .collect(Collectors.toList());
        }
        if (commitData.getPartitionDataJson() != null && !commitData.getPartitionDataJson().isEmpty()) {
            // JSON already distinguishes null from "null"; never apply the legacy token conversion to it.
            return IcebergPartitionUtils.parsePartitionValuesFromJson(commitData.getPartitionDataJson());
        }
        return Collections.emptyList();
    }

    /**
     * Convert human-readable partition values (from BE) to {@link PartitionData}: DATE strings like
     * {@code "2025-01-25"} and DATETIME strings like {@code "2025-01-25 10:00:00"} become the iceberg internal
     * partition objects.
     */
    private static PartitionData convertToPartitionData(List<String> humanReadableValues, PartitionSpec spec,
            ZoneId zone) {
        PartitionData partitionData = new PartitionData(spec.partitionType());
        Types.StructType partitionType = spec.partitionType();
        List<Types.NestedField> partitionTypeFields = partitionType.fields();
        if (humanReadableValues.size() != partitionTypeFields.size()) {
            throw new VerifyException("Partition value count " + humanReadableValues.size()
                    + " does not match partition spec " + spec.specId() + " field count "
                    + partitionTypeFields.size());
        }

        for (int i = 0; i < humanReadableValues.size(); i++) {
            String humanReadableValue = humanReadableValues.get(i);
            if (humanReadableValue == null) {
                partitionData.set(i, null);
                continue;
            }
            Type partitionFieldType = partitionTypeFields.get(i).type();
            Object internalValue = IcebergPartitionUtils.parsePartitionValueFromString(
                    humanReadableValue, partitionFieldType, zone);
            partitionData.set(i, internalValue);
        }
        return partitionData;
    }

    private static Metrics buildDataFileMetrics(
            TIcebergCommitData commitData, Schema schema, MetricsConfig metricsConfig, FileFormat fileFormat) {
        Map<Integer, Integer> fieldParents = TypeUtil.indexParents(schema.asStruct());
        Map<Integer, Long> columnSizes = new HashMap<>();
        Map<Integer, Long> valueCounts = new HashMap<>();
        Map<Integer, Long> nullValueCounts = new HashMap<>();
        Map<Integer, ByteBuffer> lowerBounds = new HashMap<>();
        Map<Integer, ByteBuffer> upperBounds = new HashMap<>();
        // Deliberately null rather than empty when BE reports nothing: iceberg reads a missing NaN count as
        // "may contain NaN" and keeps the file for a float range predicate, which is the only safe reading of
        // a BE that does not count NaNs (an older one, or a format whose writer cannot). An explicit zero is
        // a positive claim that the column holds none, so it must only ever come from BE having counted.
        Map<Integer, Long> nanValueCounts = null;
        if (commitData.isSetColumnStats()) {
            TIcebergColumnStats stats = commitData.column_stats;
            if (stats.isSetColumnSizes()) {
                columnSizes = stats.column_sizes;
            }
            if (stats.isSetValueCounts()) {
                valueCounts = stats.value_counts;
            }
            if (stats.isSetNullValueCounts()) {
                nullValueCounts = stats.null_value_counts;
            }
            if (stats.isSetNanValueCounts()) {
                nanValueCounts = stats.nan_value_counts;
            }
            if (stats.isSetLowerBounds()) {
                lowerBounds = stats.lower_bounds;
            }
            if (stats.isSetUpperBounds()) {
                upperBounds = stats.upper_bounds;
            }
        }

        // Physical file stats may contain every column, but manifest metrics must honor the table's metadata policy.
        return new Metrics(commitData.getRowCount(),
                filterDisabledMetrics(columnSizes, schema, metricsConfig),
                filterLogicalMetrics(valueCounts, schema, metricsConfig, fieldParents),
                filterLogicalMetrics(nullValueCounts, schema, metricsConfig, fieldParents),
                nanValueCounts == null ? null
                        : filterLogicalMetrics(nanValueCounts, schema, metricsConfig, fieldParents),
                filterBounds(lowerBounds, schema, metricsConfig, fieldParents, fileFormat, true),
                filterBounds(upperBounds, schema, metricsConfig, fieldParents, fileFormat, false));
    }

    private static <T> Map<Integer, T> filterDisabledMetrics(
            Map<Integer, T> metrics, Schema schema, MetricsConfig metricsConfig) {
        Map<Integer, T> filteredMetrics = new HashMap<>();
        metrics.forEach((fieldId, value) -> {
            if (MetricsUtil.metricsMode(schema, metricsConfig, fieldId) != MetricsModes.None.get()) {
                filteredMetrics.put(fieldId, value);
            }
        });
        return filteredMetrics;
    }

    private static <T> Map<Integer, T> filterLogicalMetrics(
            Map<Integer, T> metrics, Schema schema, MetricsConfig metricsConfig,
            Map<Integer, Integer> fieldParents) {
        Map<Integer, T> filteredMetrics = new HashMap<>();
        metrics.forEach((fieldId, value) -> {
            // Definition-level values below list/map do not represent logical element counts.
            if (!isInRepeatedField(fieldId, schema, fieldParents)
                    && MetricsUtil.metricsMode(schema, metricsConfig, fieldId) != MetricsModes.None.get()) {
                filteredMetrics.put(fieldId, value);
            }
        });
        return filteredMetrics;
    }

    private static Map<Integer, ByteBuffer> filterBounds(
            Map<Integer, ByteBuffer> bounds, Schema schema, MetricsConfig metricsConfig,
            Map<Integer, Integer> fieldParents, FileFormat fileFormat, boolean lowerBound) {
        Map<Integer, ByteBuffer> filteredBounds = new HashMap<>();
        bounds.forEach((fieldId, value) -> {
            if (isInRepeatedField(fieldId, schema, fieldParents)) {
                return;
            }
            MetricsModes.MetricsMode mode = MetricsUtil.metricsMode(schema, metricsConfig, fieldId);
            if (mode == MetricsModes.None.get() || mode == MetricsModes.Counts.get()) {
                return;
            }

            ByteBuffer filteredValue = value;
            if (mode instanceof MetricsModes.Truncate) {
                Type type = schema.findType(fieldId);
                int length = ((MetricsModes.Truncate) mode).length();
                // Truncated upper bounds must round up so file pruning cannot exclude matching values.
                filteredValue = truncateBound(type, value, length, fileFormat, lowerBound);
            }
            if (filteredValue != null) {
                filteredBounds.put(fieldId, filteredValue);
            }
        });
        return filteredBounds;
    }

    private static boolean isInRepeatedField(
            int fieldId, Schema schema, Map<Integer, Integer> fieldParents) {
        Integer parentId = fieldId;
        while ((parentId = fieldParents.get(parentId)) != null) {
            Types.NestedField parent = schema.findField(parentId);
            if (parent != null && !parent.type().isStructType()) {
                return true;
            }
        }
        return false;
    }

    private static ByteBuffer truncateBound(
            Type type, ByteBuffer value, int length, FileFormat fileFormat, boolean lowerBound) {
        switch (type.typeId()) {
            case STRING:
                String stringValue = Conversions.fromByteBuffer(type, value).toString();
                String truncatedString = lowerBound
                        ? UnicodeUtil.truncateStringMin(stringValue, length)
                        : UnicodeUtil.truncateStringMax(stringValue, length);
                // ORC keeps the full maximum when no safe truncated successor exists.
                if (!lowerBound && truncatedString == null && fileFormat == FileFormat.ORC) {
                    return value;
                }
                return truncatedString == null ? null : Conversions.toByteBuffer(type, truncatedString);
            case BINARY:
                return lowerBound
                        ? BinaryUtil.truncateBinaryMin(value, length)
                        : BinaryUtil.truncateBinaryMax(value, length);
            default:
                return value;
        }
    }

    /**
     * Convert the BE delete-file commit fragments to iceberg {@link DeleteFile}s for the DELETE / MERGE path.
     * Position deletes and deletion vectors (rendered as a {@link FileFormat#PUFFIN} position-delete with a
     * content offset/size) are supported; equality deletes are rejected (Doris MOR writes position deletes).
     */
    static List<DeleteFile> convertToDeleteFiles(FileFormat format, PartitionSpec spec,
            List<TIcebergCommitData> commitDataList, ZoneId zone) {
        List<DeleteFile> deleteFiles = new ArrayList<>();

        for (TIcebergCommitData commitData : commitDataList) {
            if (commitData.getFileContent() == null
                    || commitData.getFileContent() == TFileContent.DATA) {
                continue;
            }

            String deleteFilePath = commitData.getFilePath();
            long fileSize = commitData.getFileSize();
            long recordCount = commitData.getRowCount();
            boolean isDeletionVector = commitData.isSetContentOffset()
                    && commitData.isSetContentSizeInBytes();
            FileFormat effectiveFormat = isDeletionVector ? FileFormat.PUFFIN : format;

            FileMetadata.Builder deleteBuilder = FileMetadata.deleteFileBuilder(spec)
                    .withPath(deleteFilePath)
                    .withFormat(effectiveFormat)
                    .withFileSizeInBytes(fileSize)
                    .withRecordCount(recordCount);

            if (commitData.getFileContent() == TFileContent.POSITION_DELETES) {
                deleteBuilder.ofPositionDeletes();
            } else if (commitData.getFileContent() == TFileContent.DELETION_VECTOR) {
                deleteBuilder.ofPositionDeletes();
            } else {
                throw new VerifyException("Iceberg delete only supports position deletes, but got "
                        + commitData.getFileContent());
            }

            if (isDeletionVector) {
                deleteBuilder.withContentOffset(commitData.getContentOffset());
                deleteBuilder.withContentSizeInBytes(commitData.getContentSizeInBytes());
            }

            if (commitData.isSetReferencedDataFilePath()
                    && commitData.getReferencedDataFilePath() != null
                    && !commitData.getReferencedDataFilePath().isEmpty()) {
                deleteBuilder.withReferencedDataFile(commitData.getReferencedDataFilePath());
            }

            if (spec.isPartitioned()) {
                List<String> partitionValues = extractPartitionValues(commitData);
                if (partitionValues.isEmpty()) {
                    throw new VerifyException("No partition data for partitioned table");
                }
                deleteBuilder.withPartition(convertToPartitionData(partitionValues, spec, zone));
            }

            deleteFiles.add(deleteBuilder.build());
        }

        return deleteFiles;
    }

    /**
     * Resolve the table's write file format (port of legacy {@code IcebergUtils.getFileFormat}): the
     * {@code write-format} nickname, then the standard {@code write.format.default} property, then an inference
     * from the current snapshot's data files (defaulting to parquet). Throws on a non-orc/parquet format.
     */
    static FileFormat getFileFormat(Table table) {
        return toFileFormat(resolveFileFormatName(table, table.properties()));
    }

    static FileFormat toFileFormat(String fileFormatName) {
        if (fileFormatName.toLowerCase().contains(ORC_NAME)) {
            return FileFormat.ORC;
        } else if (fileFormatName.toLowerCase().contains(PARQUET_NAME)) {
            return FileFormat.PARQUET;
        } else {
            throw new RuntimeException("Unsupported input format type: " + fileFormatName);
        }
    }

    static String resolveFileFormatName(Table table, Map<String, String> properties) {
        if (properties.containsKey(WRITE_FORMAT)) {
            return properties.get(WRITE_FORMAT);
        }
        if (properties.containsKey(TableProperties.DEFAULT_FILE_FORMAT)) {
            return properties.get(TableProperties.DEFAULT_FILE_FORMAT);
        }
        return inferFileFormatFromDataFiles(table);
    }

    /** Write-side inference only; data scans obtain the format directly from each data file. */
    private static String inferFileFormatFromDataFiles(Table table) {
        if (table.currentSnapshot() == null) {
            return PARQUET_NAME;
        }
        try (CloseableIterable<FileScanTask> files = table.newScan().planFiles()) {
            Iterator<FileScanTask> it = files.iterator();
            return it.hasNext() ? it.next().file().format().name().toLowerCase() : PARQUET_NAME;
        } catch (IOException | RuntimeException e) {
            LOG.warn("Failed to infer file format from data files for table {}, defaulting to {}",
                    table.name(), PARQUET_NAME, e);
            return PARQUET_NAME;
        }
    }

    static void validateWriteFormat(Table table) {
        validateWriteFormat(getFormatVersion(table));
    }

    static void validateWriteFormat(int formatVersion) {
        if (formatVersion >= 4) {
            // V4 uses a read-only adapter; raw SDK writes can lose legacy path provenance on a rewrite.
            throw new DorisConnectorException("Doris does not support writes to Iceberg format v4 tables");
        }
    }

    /**
     * Reads the real table format version (port of legacy {@code IcebergUtils.getFormatVersion}): from a
     * {@link HasTableOperations}'s current metadata when available (this includes the write-time
     * {@code Transaction} table view, which is not a {@code BaseTable}), else from the {@code format-version}
     * table property, defaulting to 2. Kept here (the shared write-side helper) so the sink dialects share one
     * implementation; the per-class private copies in {@code IcebergConnectorMetadata}/{@code
     * IcebergConnectorTransaction} are left untouched (DV-T05-e).
     */
    static int getFormatVersion(Table table) {
        int formatVersion = 2;
        if (table instanceof HasTableOperations) {
            // TransactionTable exposes the real format version through operations, not table properties.
            formatVersion = ((HasTableOperations) table).operations().current().formatVersion();
        } else if (table != null && table.properties() != null) {
            String version = table.properties().get(TableProperties.FORMAT_VERSION);
            if (version != null) {
                try {
                    formatVersion = Integer.parseInt(version);
                } catch (NumberFormatException ignored) {
                    // keep the default
                }
            }
        }
        return formatVersion;
    }

    /**
     * Appends the format-version 3 row-lineage fields ({@code _row_id}, {@code _last_updated_sequence_number})
     * to the schema (port of legacy {@code IcebergUtils.appendRowLineageFieldsForV3}); pure iceberg SDK. The
     * merge sink's BE writer expects the row-lineage columns in the schema-json for a v3 table.
     */
    static Schema appendRowLineageFieldsForV3(Schema schema) {
        return TypeUtil.join(schema, new Schema(
                MetadataColumns.ROW_ID, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER));
    }

    /**
     * Decides whether the BE should collect column statistics at all for this write (port of #65782's
     * {@code IcebergUtils.shouldCollectColumnStats}): true iff at least one field has an effective iceberg
     * metrics mode other than {@code none}. ORC footers report top-level collection counts while Parquet
     * reports leaf fields, so the two file formats scan different field sets. Threaded to the BE via the sink's
     * {@code collect_column_stats} flag so a fully-disabled table skips BE-side collection entirely.
     */
    static boolean shouldCollectColumnStats(Table table, Schema writerSchema) {
        return shouldCollectColumnStats(
                MetricsConfig.forTable(table), getFileFormat(table), writerSchema);
    }

    static boolean shouldCollectColumnStats(IcebergWriteSchemaContext context, Schema writerSchema) {
        return shouldCollectColumnStats(
                context.getMetricsConfig(), context.getFileFormat(), writerSchema);
    }

    private static boolean shouldCollectColumnStats(
            MetricsConfig metricsConfig, FileFormat fileFormat, Schema writerSchema) {
        if (fileFormat == FileFormat.ORC) {
            // Match the footer collectors: ORC reports top-level collection counts, while Parquet reports leaf fields.
            return writerSchema.columns().stream()
                    .anyMatch(field -> MetricsUtil.metricsMode(writerSchema, metricsConfig, field.fieldId())
                            != MetricsModes.None.get());
        }
        // A Parquet VARIANT reports the value and null counts of its own field id.
        return TypeUtil.indexById(writerSchema.asStruct()).values().stream()
                .filter(field -> field.type().isPrimitiveType() || field.type().isVariantType())
                .anyMatch(field -> MetricsUtil.metricsMode(writerSchema, metricsConfig, field.fieldId())
                        != MetricsModes.None.get());
    }

    /**
     * Field ids of the FLOAT/DOUBLE fields whose NaN count would survive this table's metrics policy, i.e.
     * whose effective mode is not {@code none}. Threaded to the BE so it counts only what
     * {@link #buildDataFileMetrics} would keep.
     *
     * <p>This exists because a NaN count is the one statistic BE cannot read back from the parquet footer --
     * it is an extra pass over the values. {@link #shouldCollectColumnStats} is table-wide and stays true as
     * soon as any single field is enabled, which is not a fine enough gate: iceberg gives the first
     * {@code write.metadata.metrics.max-inferred-column-defaults} (100) fields the default mode and
     * {@code none} to everything after it, so a wide table disables most of its columns with no property set
     * at all. Without this list BE would scan every float column on every block and FE would then drop most
     * of the results.</p>
     *
     * <p>The list is the metrics POLICY, not a capability claim: BE counts the subset it can actually reach
     * (today, top-level columns), and a field it does not count simply stays absent from the manifest, which
     * iceberg reads as "may contain NaN".</p>
     */
    static List<Integer> nanCountFieldIds(Table table, Schema writerSchema) {
        return nanCountFieldIds(MetricsConfig.forTable(table), writerSchema);
    }

    static List<Integer> nanCountFieldIds(IcebergWriteSchemaContext context, Schema writerSchema) {
        return nanCountFieldIds(context.getMetricsConfig(), writerSchema);
    }

    private static List<Integer> nanCountFieldIds(MetricsConfig metricsConfig, Schema writerSchema) {
        return TypeUtil.indexById(writerSchema.asStruct()).values().stream()
                .filter(field -> isFloatingType(field.type()))
                .map(Types.NestedField::fieldId)
                .filter(fieldId -> MetricsUtil.metricsMode(writerSchema, metricsConfig, fieldId)
                        != MetricsModes.None.get())
                .sorted()
                .collect(Collectors.toList());
    }

    private static boolean isFloatingType(Type type) {
        return type.typeId() == Type.TypeID.FLOAT || type.typeId() == Type.TypeID.DOUBLE;
    }
}
