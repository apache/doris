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

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.filesystem.properties.StorageProperties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.rest.RESTToken;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.RowDataToObjectArrayConverter;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Shared scan utilities for file ranges, partition values and storage properties. */
final class PaimonScanUtils {
    private static final Logger LOG = LogManager.getLogger(PaimonScanUtils.class);

    private static final Base64.Encoder BASE64_ENCODER = Base64.getEncoder();

    private static final String FORCE_JNI_SCANNER = "force_jni_scanner";
    static final String PAIMON_FILE_PATH_COL = "__paimon_file_path";
    static final String PAIMON_ROW_POSITION_COL = "__paimon_row_index";

    static final String SCAN_REUSE_NAMESPACE = "paimon.scan-reuse";

    // FIX-NATIVE-SUBSPLIT (M-3): file-split session vars (byte-identical to SessionVariable.{FILE_SPLIT_SIZE,
    // MAX_INITIAL_FILE_SPLIT_SIZE, MAX_FILE_SPLIT_SIZE, MAX_INITIAL_FILE_SPLIT_NUM, MAX_FILE_SPLIT_NUM}),
    // read via the same VariableMgr.toMap channel as FORCE_JNI_SCANNER. They drive the native
    // sub-split target size, mirroring legacy PaimonScanNode.determineTargetFileSplitSize without
    // importing fe-core SessionVariable/FileSplitter. Defaults below are byte-identical to SessionVariable.
    private static final String FILE_SPLIT_SIZE = "file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_SIZE = "max_initial_file_split_size";
    private static final String MAX_FILE_SPLIT_SIZE = "max_file_split_size";
    private static final String MAX_INITIAL_FILE_SPLIT_NUM = "max_initial_file_split_num";
    private static final String MAX_FILE_SPLIT_NUM = "max_file_split_num";
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE = 32L * 1024 * 1024;
    private static final long DEFAULT_MAX_FILE_SPLIT_SIZE = 64L * 1024 * 1024;
    private static final long DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM = 200L;
    private static final long DEFAULT_MAX_FILE_SPLIT_NUM = 100000L;

    static final String PAIMON_BINLOG_SYSTEM_TABLE = "binlog";

    private PaimonScanUtils() {
    }

    static boolean isForceJniScannerEnabled(ConnectorSession session) {
        if (session == null) {
            return false;
        }
        return Boolean.parseBoolean(session.getSessionProperties().get(FORCE_JNI_SCANNER));
    }

    static boolean usesFallbackRead(Table scanTable, PaimonTableHandle handle) {
        return isFallbackFileStoreTable(scanTable)
                || isFallbackFileStoreTable(handle.getSystemTableSource())
                || isFallbackFileStoreTable(handle.getSysBaseTable());
    }

    private static boolean isFallbackFileStoreTable(Table table) {
        return table instanceof FileStoreTable
                && PaimonTableDecorators.unwrapToFallbackOrBase((FileStoreTable) table)
                        instanceof FallbackReadFileStoreTable;
    }

    /**
     * Normalizes a raw paimon-SDK storage URI (native data-file or deletion-vector path) into BE's
     * canonical scheme via the engine ({@code oss://}/{@code cos://}/{@code obs://}/{@code s3a://}
     * &rarr; {@code s3://}; OSS {@code bucket.endpoint} &rarr; {@code bucket}). Ports legacy
     * {@code PaimonScanNode}'s 2-arg {@code LocationPath.of(path, storagePropertiesMap)} — BE's S3
     * file factory only recognizes {@code s3://}, so an un-normalized OSS/COS/OBS path fails the
     * native read (data file) or silently drops the deletion vector (merge-on-read wrong rows). The
     * connector cannot import fe-core's {@code LocationPath}, so it delegates to the
     * {@link ConnectorStorageContext#normalizeStorageUri(String, Map)} seam, passing the per-table
     * {@code vendedToken} (empty for non-REST) so a REST object-store path normalizes via the vended
     * credentials — the catalog's static storage map is empty for REST, so the static-only path would
     * throw (FIX-REST-VENDED-URI-NORMALIZE). With no context (offline unit tests) the raw path is
     * preserved — same null-guard as the {@code vendStorageCredentials} overlay below.
     */
    static String normalizeUri(ConnectorContext context, String rawUri, Map<String, String> vendedToken) {
        return context != null ? context.getStorageContext().normalizeStorageUri(rawUri, vendedToken) : rawUri;
    }

    /**
     * Extracts the raw per-table vended credential token from a REST catalog table's
     * {@link RESTTokenFileIO} (port of legacy {@code PaimonVendedCredentialsProvider
     * .extractRawVendedCredentials}, paimon SDK only). Returns empty for a non-REST table (different
     * FileIO) or when no valid token is available — the gate is the table's FileIO type, equivalent
     * to legacy's "metastore is REST" check for the read path.
     */
    static Map<String, String> extractVendedToken(Table table) {
        if (table == null) {
            return Collections.emptyMap();
        }
        FileIO fileIO = table.fileIO();
        if (!(fileIO instanceof RESTTokenFileIO)) {
            return Collections.emptyMap();
        }
        RESTToken token = ((RESTTokenFileIO) fileIO).validToken();
        Map<String, String> raw = token == null ? null : token.token();
        return raw == null ? Collections.emptyMap() : new HashMap<>(raw);
    }

    /**
     * Computes the native target file split size, porting legacy
     * {@code PaimonScanNode.determineTargetFileSplitSize} + {@code FileQueryScanNode.applyMaxFileSplitNumLimit}
     * with plain longs (the connector cannot import {@code SessionVariable}). The legacy
     * {@code isBatchMode -> 0} branch is omitted: paimon is never batch-mode on the plugin path. Pure
     * static so the heuristic is unit-testable.
     */
    static long determineTargetSplitSize(long fileSplitSize, long maxInitialSplitSize, long maxSplitSize,
            long maxInitialSplitNum, long maxFileSplitNum, long totalNativeFileSize) {
        if (fileSplitSize > 0) {
            return fileSplitSize;
        }
        long result = (totalNativeFileSize >= maxSplitSize * maxInitialSplitNum)
                ? maxSplitSize : maxInitialSplitSize;
        if (maxFileSplitNum > 0 && totalNativeFileSize > 0) {
            long minSplitSizeForMaxNum = (totalNativeFileSize + maxFileSplitNum - 1L) / maxFileSplitNum;
            result = Math.max(result, minSplitSizeForMaxNum);
        }
        return result;
    }

    /**
     * Reads the 5 file-split session vars (VariableMgr.toMap channel) and sums the native-eligible
     * file sizes across {@code dataSplits}, then delegates to the pure-static
     * {@link #determineTargetSplitSize}. Mirrors legacy {@code determineTargetFileSplitSize}'s
     * once-per-scan computation (summing eligible raw files, like
     * {@code PaimonScanNode.java:552-564}).
     */
    static long resolveTargetSplitSize(ConnectorSession session, List<DataSplit> dataSplits, long coarseSplitSize) {
        long totalNativeFileSize = 0;
        for (DataSplit dataSplit : dataSplits) {
            Optional<List<RawFile>> rawFiles = dataSplit.convertToRawFiles();
            if (!PaimonNativeReadChecks.supportNativeReader(rawFiles)) {
                continue;
            }
            for (RawFile file : rawFiles.get()) {
                totalNativeFileSize += file.fileSize();
            }
        }
        long maxFileSplitNum = sessionLong(session, MAX_FILE_SPLIT_NUM, DEFAULT_MAX_FILE_SPLIT_NUM);
        if (coarseSplitSize > 0) {
            // The dedicated target replaces file_split_size, but keeps the count-derived bound.
            return maxFileSplitNum > 0 && totalNativeFileSize > 0
                    ? Math.max(coarseSplitSize, (totalNativeFileSize + maxFileSplitNum - 1L) / maxFileSplitNum)
                    : coarseSplitSize;
        }
        return determineTargetSplitSize(
                sessionLong(session, FILE_SPLIT_SIZE, 0L),
                sessionLong(session, MAX_INITIAL_FILE_SPLIT_SIZE, DEFAULT_MAX_INITIAL_FILE_SPLIT_SIZE),
                sessionLong(session, MAX_FILE_SPLIT_SIZE, DEFAULT_MAX_FILE_SPLIT_SIZE),
                sessionLong(session, MAX_INITIAL_FILE_SPLIT_NUM, DEFAULT_MAX_INITIAL_FILE_SPLIT_NUM),
                maxFileSplitNum,
                totalNativeFileSize);
    }

    /**
     * The proportional-weight denominator (FIX-A1) = legacy scan-level {@code targetSplitSize}
     * ({@code PaimonScanNode:497-500}): {@code file_split_size} when set ({@code > 0}), else
     * {@code max_file_split_size} (default 64 MB). Exact parity with legacy
     * {@code getFileSplitSize() > 0 ? getFileSplitSize() : getMaxSplitSize()}. This is DISTINCT from
     * {@link #resolveTargetSplitSize} (the native file-splitting granularity); it is the divisor for the FE
     * {@code FileSplit} proportional split weight and is applied to EVERY split type (native / JNI / count),
     * even under COUNT(*) pushdown where the file-splitting size is 0.
     */
    static long resolveSplitWeightDenominator(ConnectorSession session) {
        long fileSplitSize = sessionLong(session, FILE_SPLIT_SIZE, 0L);
        return fileSplitSize > 0
                ? fileSplitSize
                : sessionLong(session, MAX_FILE_SPLIT_SIZE, DEFAULT_MAX_FILE_SPLIT_SIZE);
    }

    /**
     * Reads a long session var from the SPI session properties (VariableMgr.toMap channel), falling
     * back to {@code defaultValue} when absent/blank/unparseable. Mirrors the null-tolerant
     * {@link #isForceJniScannerEnabled} pattern.
     */
    private static long sessionLong(ConnectorSession session, String key, long defaultValue) {
        if (session == null) {
            return defaultValue;
        }
        String value = session.getSessionProperties().get(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    static long computeSplitWeight(DataSplit dataSplit) {
        List<DataFileMeta> metas = dataSplit.dataFiles();
        if (metas != null && !metas.isEmpty()) {
            return metas.stream().mapToLong(DataFileMeta::fileSize).sum();
        }
        return dataSplit.rowCount();
    }

    static Map<String, String> getPartitionInfoMap(Table table, BinaryRow partitionValue, String timeZone) {
        List<String> partitionKeys = table.partitionKeys();
        if (partitionKeys == null || partitionKeys.isEmpty()) {
            return Collections.emptyMap();
        }
        RowType partitionType = table.rowType().project(partitionKeys);
        RowDataToObjectArrayConverter converter =
                new RowDataToObjectArrayConverter(partitionType);
        Object[] values = converter.convert(partitionValue);

        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < partitionKeys.size(); i++) {
            try {
                String value = serializePartitionValue(
                        partitionType.getFields().get(i).type(), values[i], timeZone);
                result.put(partitionKeys.get(i), value);
            } catch (UnsupportedOperationException e) {
                // Legacy parity (PaimonUtil.getPartitionInfoMap): an unsupported partition column
                // type drops the ENTIRE map — BE then materializes no
                // columnsFromPath for this split, rather than emitting non-deterministic [B@hash
                // garbage. Legacy returned null; the connector returns an empty map, which
                // PaimonScanRange.populateRangeParams treats identically (no columnsFromPath emitted).
                LOG.warn("Failed to serialize partition value for key {} of table {}: {}",
                        partitionKeys.get(i), table.name(), e.getMessage());
                return Collections.emptyMap();
            }
        }
        return result;
    }

    /**
     * Renders one Paimon partition value to the canonical string BE expects in columnsFromPath.
     * Pure static (no Table / ReadBuilder needed) so per-type rendering is testable offline.
     * Zoned timestamps carry an explicit UTC offset and binary keys carry lossless hex, independent
     * of the session time zone.
     *
     * <p>For native ORC/Parquet reads, partition columns are NOT stored in the data files — BE
     * materializes them from this string. A raw {@code Object.toString()} corrupts several types:
     * DATE renders as epoch-days ("19723"), LTZ keeps the un-shifted UTC wall clock, BINARY becomes
     * a JVM-identity {@code [B@hash}. This per-type switch restores legacy correctness.
     */
    static String serializePartitionValue(DataType type, Object value, String timeZone) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case INTEGER:
            case BIGINT:
            case SMALLINT:
            case TINYINT:
            case DECIMAL:
            case VARCHAR:
            case CHAR:
                return value == null ? null : value.toString();
            case FLOAT:
                return value == null ? null : Float.toString((Float) value);
            case DOUBLE:
                return value == null ? null : Double.toString((Double) value);
            case BINARY:
            case VARBINARY:
                // Native files omit partition columns; the VARBINARY path decoder needs lossless hex.
                return value == null ? null : "0x" + java.util.HexFormat.of().withUpperCase().formatHex((byte[]) value);
            case DATE:
                return value == null ? null
                        : LocalDate.ofEpochDay((Integer) value).format(DateTimeFormatter.ISO_LOCAL_DATE);
            case TIME_WITHOUT_TIME_ZONE:
                if (value == null) {
                    return null;
                }
                return LocalTime.ofNanoOfDay(((Long) value) * 1000)
                        .format(DateTimeFormatter.ISO_LOCAL_TIME);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return value == null ? null
                        : ((Timestamp) value).toLocalDateTime().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                if (value == null) {
                    return null;
                }
                return ((Timestamp) value).toLocalDateTime()
                        .atOffset(java.time.ZoneOffset.UTC)
                        .format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
            default:
                throw new UnsupportedOperationException(
                        "Unsupported type for serializePartitionValue: " + type);
        }
    }

    /**
     * The real data-file format of a {@link DataSplit}: the suffix of its FIRST data file (legacy
     * {@code PaimonSplit} path = {@code "/" + dataFiles().get(0).fileName()}), falling back to the table
     * default when the suffix is unrecognized or the split carries no data file. Ports legacy
     * {@code PaimonScanNode.getFileFormat(getPathString())} for the JNI/COUNT arms, where HEAD had regressed
     * to the bare table-level {@code file.format} default (wrong when the option differs from the on-disk
     * files, e.g. an altered/mixed-format table). Package-private static so the suffix-over-default decision
     * is unit-testable, like {@link PaimonNormalScanPlanner#isCountPushdownSplit}.
     */
    static String dataSplitFileFormat(DataSplit dataSplit, String defaultFileFormat) {
        List<DataFileMeta> files = dataSplit.dataFiles();
        if (files == null || files.isEmpty()) {
            return defaultFileFormat;
        }
        return PaimonNativeRangePlanner.getFileFormatBySuffix("/" + files.get(0).fileName()).orElse(defaultFileFormat);
    }

    static boolean requiresMetadataColumns(List<ConnectorColumnHandle> columns) {
        return columns.stream()
                .filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .anyMatch(PaimonColumnHandle::isMetadataColumn);
    }

    /**
     * Serializes a paimon {@link Split} for the BE JNI reader using Java object serialization, which is
     * what {@code PaimonJniScanner} deserializes. The native-binary
     * ({@code DataSplit.serialize}) encoding is not part of this wire path.
     */
    static String encodeSplit(Split split) {
        return encodeObjectToString(split);
    }

    @SuppressWarnings("unchecked")
    static <T> String encodeObjectToString(T obj) {
        try {
            byte[] bytes = InstantiationUtil.serializeObject(obj);
            return new String(BASE64_ENCODER.encode(bytes), StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize object: " + e.getMessage(), e);
        }
    }

    static Map<String, String> rustStorageProperties(ConnectorContext context) {
        Map<String, String> properties = backendStorageProperties(context);
        // Backend serialization loses the provider identity. Preserve it for normal and ANN routing.
        if (context != null && context.getStorageContext().getStorageProperties().stream()
                .anyMatch(storage -> "OSS_HDFS".equals(storage.providerName()))) {
            properties.put("fs.oss-hdfs.support", "true");
        }
        return properties;
    }

    static Map<String, String> backendStorageProperties(ConnectorContext context) {
        if (context == null) {
            return Collections.emptyMap();
        }
        Map<String, String> properties = new HashMap<>();
        for (StorageProperties storageProperties : context.getStorageContext().getStorageProperties()) {
            storageProperties.toBackendProperties()
                    .ifPresent(backend -> properties.putAll(backend.toMap()));
        }
        return properties;
    }
}
