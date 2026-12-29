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

import org.apache.doris.connector.spi.ConnectorSession;

import org.apache.commons.lang3.StringUtils;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;

import java.net.URI;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Chooses the Rust reader only for table, split, storage and backend shapes it can read safely.
 * Precision 7-9 timestamps still require JNI because the Arrow nanosecond range is narrower.
 * COUNT(*) metadata ranges bypass this selector entirely.
 */
final class PaimonRustReaderSelector {
    static final String BACKEND_CAPABILITY = "paimon-rust-reader";
    private static final String ENABLE_PAIMON_RUST_READER = "enable_paimon_rust_reader";
    private static final String FORCE_JNI_SCANNER = "force_jni_scanner";
    private static final String DELETION_VECTORS_MERGE_ON_READ = "deletion-vectors.merge-on-read";
    private static final Set<String> VERIFIED_LOCATION_SCHEMES =
            new HashSet<>(Arrays.asList("s3", "s3a", "oss", "hdfs", "file"));
    private static final Set<String> VERIFIED_HDFS_OPTION_KEYS = new HashSet<>(Arrays.asList(
            "fs.defaultFS",
            "hadoop.security.authentication",
            "hdfs.security.authentication",
            "ipc.client.fallback-to-simple-auth-allowed"));

    private final FileStoreTable table;
    private final PaimonRustReaderCapabilities capabilities;
    private final Map<String, String> backendStorageProperties;
    private final boolean scanCompatible;
    private final boolean incrementalRead;
    private final boolean projectedVariant;
    private final boolean deduplicateIgnoreDelete;
    private final boolean partialUpdateOrAggregateWithDeletionVectors;
    private final boolean deletionVectorsMergeOnRead;

    PaimonRustReaderSelector(ConnectorSession session, boolean backendsSupportRust,
            FileStoreTable table,
            Map<String, String> backendStorageProperties, boolean usesFallbackRead,
            boolean incrementalRead, boolean projectedVariant) {
        this(session, backendsSupportRust, table, backendStorageProperties, usesFallbackRead,
                incrementalRead, projectedVariant, Set.of());
    }

    PaimonRustReaderSelector(ConnectorSession session, boolean backendsSupportRust,
            FileStoreTable table, Map<String, String> backendStorageProperties, boolean usesFallbackRead,
            boolean incrementalRead, boolean projectedVariant, Set<Integer> readFieldIds) {
        this.table = table;
        this.incrementalRead = incrementalRead;
        this.projectedVariant = projectedVariant;
        this.backendStorageProperties = backendStorageProperties;
        CoreOptions options = table.coreOptions();
        CoreOptions.MergeEngine mergeEngine = options.mergeEngine();
        partialUpdateOrAggregateWithDeletionVectors = options.deletionVectorsEnabled()
                && (mergeEngine == CoreOptions.MergeEngine.PARTIAL_UPDATE
                        || mergeEngine == CoreOptions.MergeEngine.AGGREGATE);
        TableSchema schema = table.schema();
        String mergeOnRead = schema.options().get(DELETION_VECTORS_MERGE_ON_READ);
        deletionVectorsMergeOnRead = "true".equalsIgnoreCase(mergeOnRead);

        String location = table.location().toString();
        boolean enabled = session != null && "true".equalsIgnoreCase(
                session.getSessionProperties().get(ENABLE_PAIMON_RUST_READER));
        boolean forceJniScanner = session != null && "true".equalsIgnoreCase(
                session.getSessionProperties().get(FORCE_JNI_SCANNER));
        boolean restTokenTable = PaimonTableDescriptor.usesRestDataToken(table);
        boolean unsupportedMergeOption = (mergeEngine == CoreOptions.MergeEngine.PARTIAL_UPDATE
                || mergeEngine == CoreOptions.MergeEngine.AGGREGATE)
                && hasRustUnsupportedMergeOption(schema.options(), mergeEngine);
        deduplicateIgnoreDelete = mergeEngine == CoreOptions.MergeEngine.DEDUPLICATE
                && options.ignoreDelete();
        String scanMode = PaimonScanParams.withoutTimeTravelSelectors(schema)
                .options().get(CoreOptions.SCAN_MODE.key());
        boolean scanModeSupported = scanMode == null || "default".equalsIgnoreCase(scanMode)
                || "latest".equalsIgnoreCase(scanMode) || "latest-full".equalsIgnoreCase(scanMode);

        scanCompatible = enabled && !forceJniScanner
                && backendsSupportRust
                && !usesFallbackRead
                && !options.queryAuthEnabled() && !restTokenTable
                && !unsupportedMergeOption && scanModeSupported
                && isRustVerifiedLocationScheme(location)
                && !isOssHdfs(location, backendStorageProperties)
                && (!isHdfsLocationScheme(location)
                        || isRustVerifiedHdfsBackend(backendStorageProperties))
                && isCredentialProviderTranslatable(location, backendStorageProperties);
        capabilities = new PaimonRustReaderCapabilities(table, readFieldIds);
    }

    boolean canPlanVectorSearch() {
        return scanCompatible && !incrementalRead && !projectedVariant && !deduplicateIgnoreDelete;
    }

    boolean canReadAudit(DataSplit split) {
        return !split.isStreaming() && canRead(split, split, true);
    }

    boolean canRead(DataSplit split) {
        return canRead(split, split);
    }

    boolean canRead(DataSplit planned, DataSplit split) {
        return canRead(planned, split, false);
    }

    private boolean canRead(DataSplit planned, DataSplit split, boolean audit) {
        // Delta and changelog scans pin streaming files. Diff scans need both snapshots.
        if (!scanCompatible || (incrementalRead && !split.isStreaming()) || !canOpenFiles(split)) {
            return false;
        }
        // With no persisted retracts the write-time ignore-delete filter cannot
        // change the result. Historical files may predate that table option.
        if (deduplicateIgnoreDelete && split.dataFiles().stream()
                .anyMatch(file -> file.deleteRowCount().orElse(-1L) != 0L)) {
            return false;
        }
        if (splitHasOrcFile(split) && (projectedVariant || table.schema().fields().stream()
                .anyMatch(field -> containsTimestampLtz(field.type())))) {
            return false;
        }
        if (!split.isStreaming() && partialUpdateOrAggregateWithDeletionVectors && !deletionVectorsMergeOnRead
                && !isFullyMaterializedPkDvSplit(split)) {
            return false;
        }
        return capabilities.canRead(planned, split, audit);
    }

    static boolean isRustVerifiedLocationScheme(String location) {
        if (location == null) {
            return false;
        }
        int separator = location.indexOf("://");
        return separator <= 0 || VERIFIED_LOCATION_SCHEMES.contains(location.substring(0, separator));
    }

    private static boolean isOssHdfs(String location, Map<String, String> properties) {
        // Both OSS providers can use JindoOssFileSystem. Only the object namespace is accessible
        // to the Rust OSS client, even if the hierarchical namespace uses the same URI scheme.
        if (!location.startsWith("oss://")) {
            return false;
        }
        if (Boolean.parseBoolean(properties.get("fs.oss-hdfs.support"))
                || Boolean.parseBoolean(properties.get("oss.hdfs.enabled"))) {
            return true;
        }
        for (String endpoint : Arrays.asList(location, properties.get("fs.oss.endpoint"),
                properties.get("oss.endpoint"), properties.get("AWS_ENDPOINT"))) {
            if (endpoint != null && endpoint.toLowerCase(Locale.ROOT)
                    .matches("(?:[a-z]+://)?[^/]+[.]oss-dls[.]aliyuncs[.]com(:[0-9]+)?(/.*)?")) {
                return true;
            }
        }
        return false;
    }

    private static boolean isHdfsLocationScheme(String location) {
        if (location == null) {
            return false;
        }
        int separator = location.indexOf("://");
        return separator > 0 && "hdfs".equalsIgnoreCase(location.substring(0, separator));
    }

    static boolean splitHasOrcFile(DataSplit split) {
        for (DataFileMeta file : split.dataFiles()) {
            if ("orc".equalsIgnoreCase(file.fileFormat())) {
                return true;
            }
        }
        return false;
    }

    private boolean canOpenFiles(DataSplit split) {
        // A split shares one FileIO and one credential set. A different bucket or
        // filesystem may require its own provider even for the same URI scheme.
        for (DataFileMeta file : split.dataFiles()) {
            if (file.externalPath().isPresent()) {
                URI location = table.location().toUri();
                try {
                    URI external = URI.create(file.externalPath().get());
                    if (!external.isAbsolute() || external.isOpaque()
                            || !Objects.equals(location.getScheme(), external.getScheme())
                            || !Objects.equals(location.getRawAuthority(), external.getRawAuthority())) {
                        return false;
                    }
                } catch (IllegalArgumentException e) {
                    return false;
                }
            }
        }
        return true;
    }

    static boolean splitHasExternalFiles(DataSplit split) {
        return split.dataFiles().stream().anyMatch(file -> file.externalPath().isPresent());
    }

    static boolean containsTimestampLtz(DataType type) {
        if (type == null) {
            return false;
        }
        if (type.getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
            return true;
        }
        if (type instanceof ArrayType) {
            return containsTimestampLtz(((ArrayType) type).getElementType());
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return containsTimestampLtz(map.getKeyType()) || containsTimestampLtz(map.getValueType());
        }
        if (type instanceof MultisetType) {
            return containsTimestampLtz(((MultisetType) type).getElementType());
        }
        if (type instanceof RowType) {
            return ((RowType) type).getFields().stream()
                    .anyMatch(field -> containsTimestampLtz(field.type()));
        }
        return false;
    }

    static boolean isRustVerifiedHdfsBackend(Map<String, String> properties) {
        if (properties == null) {
            return true;
        }
        for (String key : new String[] {"hadoop.security.authentication", "hdfs.security.authentication"}) {
            String value = properties.get(key);
            if (value != null && !"simple".equalsIgnoreCase(value.trim())) {
                return false;
            }
        }
        for (String key : new String[] {"hadoop.kerberos.principal", "hadoop.kerberos.keytab",
                "hadoop.username"}) {
            String value = properties.get(key);
            if (StringUtils.isNotBlank(value)) {
                return false;
            }
        }
        if (StringUtils.isNotBlank(properties.get("dfs.nameservices"))) {
            return false;
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (key == null || StringUtils.isBlank(value)) {
                continue;
            }
            if (key.startsWith("dfs.ha.")) {
                return false;
            }
            if ((key.startsWith("dfs.") || key.startsWith("hadoop.") || key.startsWith("fs."))
                    && !VERIFIED_HDFS_OPTION_KEYS.contains(key)) {
                return false;
            }
        }
        return true;
    }

    static boolean isFullyMaterializedPkDvSplit(DataSplit split) {
        if (!split.rawConvertible()) {
            return false;
        }
        for (DataFileMeta file : split.dataFiles()) {
            Optional<Long> deleteRowCount = file.deleteRowCount();
            if (file.level() == 0 || !deleteRowCount.isPresent() || deleteRowCount.get() != 0L) {
                return false;
            }
        }
        return true;
    }

    static boolean hasRustUnsupportedMergeOption(Map<String, String> options,
            CoreOptions.MergeEngine mergeEngine) {
        boolean partialUpdate = mergeEngine == CoreOptions.MergeEngine.PARTIAL_UPDATE;
        for (String key : options.keySet()) {
            if (key != null && (partialUpdate ? isUnsupportedPartialUpdateOption(key)
                    : isUnsupportedAggregationOption(key))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isUnsupportedPartialUpdateOption(String key) {
        return key.endsWith(".ignore-delete") && !"partial-update.ignore-delete".equals(key);
    }

    private static boolean isUnsupportedAggregationOption(String key) {
        // Global delete filters are applied at write time. Aggregation uses
        // per-field ignore-retract and reserves sequence groups for partial update.
        return (key.endsWith(".ignore-delete") && !"partial-update.ignore-delete".equals(key)
                && !"first-row.ignore-delete".equals(key) && !"deduplicate.ignore-delete".equals(key))
                || (key.startsWith("fields.") && key.endsWith(".sequence-group"));
    }

    private static boolean isCredentialProviderTranslatable(
            String location, Map<String, String> properties) {
        String provider = properties.get("AWS_CREDENTIALS_PROVIDER_TYPE");
        String mode = provider == null ? "DEFAULT" : provider.trim().toUpperCase(Locale.ROOT);
        if (mode.isEmpty()) {
            mode = "DEFAULT";
        }
        if (location != null && (location.startsWith("s3://") || location.startsWith("s3a://"))) {
            boolean staticKeys = StringUtils.isNotBlank(properties.get("AWS_ACCESS_KEY"))
                    && StringUtils.isNotBlank(properties.get("AWS_SECRET_KEY"));
            boolean conflictingSettings = staticKeys && ("ANONYMOUS".equals(mode)
                    || StringUtils.isNotEmpty(properties.get("AWS_ROLE_ARN"))
                    || StringUtils.isNotEmpty(properties.get("AWS_TOKEN")));
            return !conflictingSettings
                    && ("ANONYMOUS".equals(mode) || ("DEFAULT".equals(mode) && staticKeys));
        }
        if (provider == null) {
            return true;
        }
        if ("ANONYMOUS".equals(mode) && location != null && location.startsWith("oss://")) {
            return false;
        }
        return "DEFAULT".equals(mode) || "ANONYMOUS".equals(mode);
    }
}
