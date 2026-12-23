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

import org.apache.commons.lang3.StringUtils;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** Selects the table features supported by the Rust writer and its Java commit protocol. */
public final class PaimonRustWriteSupport {
    private PaimonRustWriteSupport() {
    }

    public static boolean isSupported(FileStoreTable table, List<String> columns,
            Map<String, String> storageOptions) {
        return unsupportedReason(table, columns, storageOptions).isEmpty();
    }

    public static Optional<String> unsupportedReason(FileStoreTable table, List<String> columns,
            Map<String, String> storageOptions) {
        Map<String, String> options = table.options();
        CoreOptions coreOptions = new CoreOptions(options);
        if (!(table instanceof AppendOnlyFileStoreTable) && !(table instanceof PrimaryKeyFileStoreTable)) {
            return Optional.of("table_implementation");
        }
        if (PaimonTableDescriptor.usesRestDataToken(table)) {
            // A captured STS token can expire during an INSERT; only JNI preserves REST refresh.
            return Optional.of("rest_vended_credentials");
        }
        // Fixed and dynamic buckets reuse the existing Doris bucket routing or
        // single-writer distribution. Keep postpone bucket layout on JNI.
        if (coreOptions.bucket() != -1 && coreOptions.bucket() < 1) {
            return Optional.of("bucket_mode");
        }
        // Rust's cross-partition assigner rejects TTL-based index state.
        if (table.bucketMode() == BucketMode.KEY_DYNAMIC
                && options.containsKey("cross-partition-upsert.index-ttl")) {
            return Optional.of("cross_partition_index_ttl");
        }
        // The C writer emits level-0 files without compaction. First-row batch
        // scans skip those files, so a successful INSERT would remain invisible.
        if (coreOptions.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW) {
            return Optional.of("first_row_requires_compaction");
        }
        boolean append = table instanceof AppendOnlyFileStoreTable;
        String compression = options.get("file.compression");
        boolean orc = append && "orc".equalsIgnoreCase(coreOptions.formatType())
                && ("none".equalsIgnoreCase(compression) || "uncompressed".equalsIgnoreCase(compression))
                && options.keySet().stream().noneMatch(key -> key.startsWith("file.compression.per.level"));
        if (!orc && !"parquet".equalsIgnoreCase(coreOptions.formatType())) {
            return Optional.of("file_format");
        }
        if (!columns.equals(table.schema().fields().stream().map(DataField::name).collect(Collectors.toList()))) {
            return Optional.of("column_mapping");
        }
        // Changelog files can override the data format. In particular, compressed ORC
        // would fail at flush even though the primary-key data files are Parquet.
        boolean inputChangelog = !append && "input".equals(options.get("changelog-producer"))
                && "parquet".equalsIgnoreCase(options.getOrDefault("changelog-file.format", "parquet"));
        for (Map.Entry<String, String> option : options.entrySet()) {
            String key = option.getKey();
            if (supportedIndex(table, key, option.getValue())
                    || (append && key.equals("row-tracking.enabled"))
                    || (append && key.equals("data-evolution.enabled")
                            && Boolean.parseBoolean(options.get("row-tracking.enabled")))
                    || (inputChangelog && key.equals("changelog-producer"))) {
                continue;
            }
            // External-path rolling differs from Java. Automatic compaction also
            // needs the Java writer; the FE committer only publishes Rust files.
            if (key.startsWith("file-index.") || key.startsWith("global-index.")
                    || key.startsWith("data-file.external-paths") || key.startsWith("compaction.")
                    || key.startsWith("num-sorted-run.") || key.equals("commit.force-compact")
                    || (key.startsWith("fields.") && key.endsWith(".ignore-delete"))
                    || key.startsWith("blob.") || key.startsWith("scan.snapshot")
                    || key.startsWith("scan.tag") || key.startsWith("scan.timestamp")
                    || key.startsWith("incremental-") || key.equals("rowkind.field")
                    || (key.equals("changelog-producer") && !option.getValue().equals("none"))
                    || ((key.equals("data-evolution.enabled") || key.equals("row-tracking.enabled")
                            || key.equals("deletion-vectors.enabled"))
                            && Boolean.parseBoolean(option.getValue()))
                    || (key.equals("type") && !option.getValue().equals("paimon"))) {
                return Optional.of("table_option:" + key);
            }
        }
        for (DataField field : table.schema().fields()) {
            // Routing happens before the SDK substitutes defaults for explicit NULLs.
            if (field.defaultValue() != null && (!supportsDefault(field)
                    || table.schema().partitionKeys().contains(field.name())
                    || table.schema().primaryKeys().contains(field.name())
                    || table.schema().bucketKeys().contains(field.name()))) {
                return Optional.of("schema_defaults");
            }
            if (!supportsType(field.type(), orc, false)) {
                return Optional.of(field.type() instanceof TimestampType ? "timestamp_precision"
                        : "column_type:" + field.type().getTypeRoot().name());
            }
        }
        String scheme = table.location().toUri().getScheme();
        if (scheme == null || scheme.equals("file")) {
            return Optional.empty();
        }
        if (scheme.equals("hdfs")) {
            return StringUtils.isNotBlank(table.location().toUri().getAuthority())
                    && PaimonRustReaderSelector.isRustVerifiedHdfsBackend(storageOptions)
                    && StringUtils.isBlank(storageOptions.get("hadoop.user.name"))
                    ? Optional.empty() : Optional.of("hdfs_configuration");
        }
        boolean oss = scheme.equals("oss");
        if (!scheme.equals("s3") && !oss && !scheme.equals("s3a")) {
            return Optional.of("unsupported_filesystem");
        }
        Map<String, String> normalized = PaimonTableDescriptor.normalizeStorage(
                table.location().toString(), storageOptions);
        // Refreshable credentials and ambient SDK provider chains require separate integration.
        boolean supported = !normalized.containsKey("AWS_ROLE_ARN")
                && !normalized.containsKey("s3.assumed.role.arn")
                && !normalized.containsKey("fs.s3a.assumed.role.arn");
        String provider = normalized.get("AWS_CREDENTIALS_PROVIDER_TYPE");
        // The SDK skips signing in anonymous mode even when static keys are present.
        if (!scheme.equals("s3") && (!supported
                || Boolean.parseBoolean(normalized.get("s3.anonymous"))
                || (StringUtils.isNotBlank(provider) && !"DEFAULT".equalsIgnoreCase(provider))
                || normalized.containsKey("AWS_TOKEN") || normalized.containsKey("fs.oss.sessionToken")
                || normalized.containsKey("s3.session.token") || normalized.containsKey("fs.s3a.session.token")
                || normalized.containsKey("fs.oss.securityToken") || normalized.containsKey("fs.oss.roleArn"))) {
            return Optional.of("temporary_credentials");
        }
        if (oss) {
            return StringUtils.isNotBlank(normalized.get("fs.oss.accessKeyId"))
                    && StringUtils.isNotBlank(normalized.get("fs.oss.accessKeySecret"))
                    && StringUtils.isNotBlank(normalized.get("fs.oss.endpoint"))
                    ? Optional.empty() : Optional.of("oss_credentials_or_endpoint");
        }
        boolean staticKeys = supported
                && StringUtils.isNotBlank(normalized.get("s3.access-key"))
                && StringUtils.isNotBlank(normalized.get("s3.secret-key"))
                && StringUtils.isNotBlank(normalized.get("s3.region"));
        return staticKeys ? Optional.empty() : Optional.of("s3_credentials_or_region");
    }

    private static boolean supportedIndex(FileStoreTable table, String key, String columns) {
        if (!key.equals("file-index.bloom-filter.columns") && !key.equals("file-index.bitmap.columns")) {
            return false;
        }
        for (String name : columns.split(",", -1)) {
            if (table.schema().fields().stream().noneMatch(field -> field.name().equals(name.trim())
                    && supportsIndexType(field.type()))) {
                return false;
            }
        }
        return true;
    }

    private static boolean supportsIndexType(DataType type) {
        switch (type.getTypeRoot()) {
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case VARCHAR:
                return true;
            default:
                return false;
        }
    }

    private static boolean supportsDefault(DataField field) {
        String literal = field.defaultValue();
        switch (field.type().getTypeRoot()) {
            case VARCHAR:
                return literal.length() >= 2 && literal.startsWith("'") && literal.endsWith("'");
            case BOOLEAN:
                return "true".equalsIgnoreCase(literal) || "false".equalsIgnoreCase(literal);
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
                return literal.matches("[+-]?[0-9]+");
            default:
                return false;
        }
    }

    private static boolean supportsType(DataType type, boolean orc, boolean nested) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case VARCHAR:
            case VARBINARY:
                return true;
            case CHAR:
                // The Doris padding pass only processes top-level CHAR fields.
                return !nested && !orc;
            case BINARY:
            case DECIMAL:
            case DATE:
                return !orc;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return !orc && ((TimestampType) type).getPrecision() <= 6;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return !orc && ((LocalZonedTimestampType) type).getPrecision() <= 6;
            case ARRAY:
                return !orc && supportsType(((ArrayType) type).getElementType(), false, true);
            case MAP:
                MapType map = (MapType) type;
                return !orc && supportsType(map.getKeyType(), false, true)
                        && supportsType(map.getValueType(), false, true);
            case ROW:
                return !orc && ((RowType) type).getFields().stream()
                        .allMatch(field -> field.defaultValue() == null
                                && supportsType(field.type(), false, true));
            default:
                return false;
        }
    }
}
