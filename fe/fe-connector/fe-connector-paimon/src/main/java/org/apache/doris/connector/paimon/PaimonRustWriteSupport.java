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
import org.apache.commons.lang3.Strings;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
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
    private static final String OSS_HDFS_ENDPOINT_SUFFIX = ".oss-dls.aliyuncs.com";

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
        boolean append = table instanceof AppendOnlyFileStoreTable;
        // Postponed PK files are pending input to external compaction. Neither writer
        // assigns final buckets or exposes these rows to a batch scan at commit time.
        boolean postpone = !append && coreOptions.bucket() == BucketMode.POSTPONE_BUCKET;
        if (!postpone && coreOptions.bucket() != -1 && coreOptions.bucket() < 1) {
            return Optional.of("bucket_mode");
        }
        // Rust requires an explicit hash key even for legacy single-bucket append tables.
        if (append && coreOptions.bucket() > 0 && table.schema().bucketKeys().isEmpty()) {
            return Optional.of("missing_bucket_key");
        }
        // The Rust global assigner loads all existing keys outside the writer memory budget.
        if (table.bucketMode() == BucketMode.KEY_DYNAMIC) {
            return Optional.of(options.containsKey("cross-partition-upsert.index-ttl")
                    ? "cross_partition_index_ttl" : "cross_partition_index");
        }
        // The C writer emits level-0 files without compaction. First-row batch
        // scans skip those files, so a successful INSERT would remain invisible.
        if (coreOptions.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW) {
            return Optional.of("first_row_requires_compaction");
        }
        // The Java writer resolves both serialized maps and dotted level keys. Rust
        // ignores these overrides and also omits the configured compression suffix.
        if (!coreOptions.fileFormatPerLevel().isEmpty()) {
            return Optional.of("table_option:file.format.per.level");
        }
        if (!coreOptions.fileCompressionPerLevel().isEmpty()) {
            return Optional.of("table_option:file.compression.per.level");
        }
        if (coreOptions.fileSuffixIncludeCompression()) {
            return Optional.of("table_option:file.suffix.include.compression");
        }
        String compression = options.get("file.compression");
        // Java lets orc.compress override the generic codec. Rust only writes uncompressed ORC.
        boolean orc = "orc".equalsIgnoreCase(coreOptions.formatType())
                && isUncompressed(compression)
                && "none".equalsIgnoreCase(options.getOrDefault("orc.compress", "none"));
        if (!orc && !"parquet".equalsIgnoreCase(coreOptions.formatType())) {
            return Optional.of("file_format");
        }
        if (!columns.equals(table.schema().fields().stream().map(DataField::name).collect(Collectors.toList()))) {
            return Optional.of("column_mapping");
        }
        // INPUT inherits each setting independently. Only an ORC-compatible schema
        // with an uncompressed log can use the native ORC writer for both roles.
        String changelogFormat = StringUtils.defaultIfBlank(options.get("changelog-file.format"),
                coreOptions.formatType());
        boolean orcChangelog = orc && "orc".equalsIgnoreCase(changelogFormat)
                && isUncompressed(options.getOrDefault("changelog-file.compression", compression));
        boolean inputChangelog = !append && "input".equals(options.get("changelog-producer"))
                && ("parquet".equalsIgnoreCase(changelogFormat) || orcChangelog);
        // The C writer prepares level-0 files. DV tables need merge-on-read to
        // expose them before compaction, even after a successful Java commit.
        boolean mergeOnRead = !append && Boolean.parseBoolean(options.get("deletion-vectors.merge-on-read"));
        boolean expandedRoute = orc || !"main".equals(CoreOptions.branch(options));
        for (Map.Entry<String, String> option : options.entrySet()) {
            String key = option.getKey();
            // The SDK validates the changelog format even for an append table with no changelog.
            if (key.startsWith("fields.") && key.endsWith(".map.storage-layout")
                    && "shared-shredding".equalsIgnoreCase(option.getValue())
                    && (!"parquet".equalsIgnoreCase(changelogFormat) || postpone
                            || !supportsMapCompression(compression)
                            || !supportsMapCompression(options.get("changelog-file.compression")))) {
                return Optional.of("shared_map_format");
            }
            // Java uses '#' for column-specific Parquet codecs. Rust applies a table codec.
            if (key.equals("parquet.compression") || key.startsWith("parquet.compression.")
                    || key.startsWith("parquet.compression#")) {
                return Optional.of("table_option:" + key);
            }
            if ((mergeOnRead && key.equals("deletion-vectors.enabled") && Boolean.parseBoolean(option.getValue()))
                    || (!append && key.equals("rowkind.field") && supportsRowKind(table, option.getValue()))
                    || supportedIndex(table, key, option.getValue())
                    || (inputChangelog && key.equals("changelog-producer"))) {
                expandedRoute = true;
                continue;
            }
            if (append && (key.equals("row-tracking.enabled") || (key.equals("data-evolution.enabled")
                    && Boolean.parseBoolean(options.get("row-tracking.enabled"))))) {
                expandedRoute |= Boolean.parseBoolean(option.getValue());
                continue;
            }
            // External-path rolling differs from Java. Automatic compaction also
            // needs the Java writer; the FE committer only publishes Rust files.
            if (key.startsWith("file-index.") || key.startsWith("global-index.")
                    || key.startsWith("data-file.external-paths") || key.startsWith("compaction.")
                    || key.startsWith("num-sorted-run.") || key.equals("commit.force-compact")
                    || (key.startsWith("fields.") && key.endsWith(".ignore-delete"))
                    || key.startsWith("blob.") || key.equals("vector.file.format")
                    || key.equals("pk-vector.index.columns") || key.startsWith("scan.snapshot")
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
            // The SDK cannot encode VECTOR values in its bucket hash.
            if (field.type().getTypeRoot() == DataTypeRoot.VECTOR
                    && table.schema().bucketKeys().contains(field.name())) {
                return Optional.of("vector_bucket_key");
            }
            // Routing precedes default substitution. Java also fills defaults before decoding
            // row kinds, while Rust skips +U and could pick the wrong sequence winner.
            if (field.defaultValue() != null && (options.containsKey("rowkind.field") || !supportsDefault(field)
                    || table.schema().partitionKeys().contains(field.name())
                    || table.schema().primaryKeys().contains(field.name())
                    || table.schema().bucketKeys().contains(field.name()))) {
                return Optional.of("schema_defaults");
            }
            expandedRoute |= field.defaultValue() != null || field.type() instanceof ArrayType
                    || field.type() instanceof MapType || field.type() instanceof RowType
                    || field.type() instanceof LocalZonedTimestampType
                    || field.type().getTypeRoot() == DataTypeRoot.VARIANT
                    || field.type().getTypeRoot() == DataTypeRoot.VECTOR;
            if (!supportsType(field.type(), orc, false)) {
                return Optional.of(field.type() instanceof TimestampType ? "timestamp_precision"
                        : "column_type:" + field.type().getTypeRoot().name());
            }
        }
        String scheme = table.location().toUri().getScheme();
        // Java publishes the FFI messages without running Rust's post-commit compactor.
        // Preserve the existing Parquet routes and keep newly eligible bucket writers on
        // JNI when their default writer would also compact previous files.
        expandedRoute |= "s3a".equals(scheme) || "oss".equals(scheme);
        if (expandedRoute && !postpone && (!append || coreOptions.bucket() > 0) && !coreOptions.writeOnly()) {
            return Optional.of("automatic_compaction");
        }
        if (scheme == null || scheme.equals("file")) {
            return Optional.empty();
        }
        // Keep HDFS on JNI. The native SDK cannot honor the Hadoop user, including JNI's default user.
        boolean oss = scheme.equals("oss");
        if (!scheme.equals("s3") && !oss && !scheme.equals("s3a")) {
            return Optional.of("unsupported_filesystem");
        }
        Map<String, String> normalized = PaimonTableDescriptor.normalizeStorage(
                table.location().toString(), storageOptions);
        // Both OSS providers install JindoOssFileSystem. Only OSS-HDFS uses the DLS namespace.
        if (oss && (Boolean.parseBoolean(normalized.get("fs.oss-hdfs.support"))
                || Boolean.parseBoolean(normalized.get("oss.hdfs.enabled"))
                || Strings.CI.contains(normalized.get("fs.oss.endpoint"), OSS_HDFS_ENDPOINT_SUFFIX)
                || Strings.CI.contains(table.location().toUri().getAuthority(), OSS_HDFS_ENDPOINT_SUFFIX))) {
            return Optional.of("oss_hdfs");
        }
        if (!oss) {
            if (!compatibleS3Endpoint(normalized)) {
                return Optional.of("s3_endpoint");
            }
            String bucket = table.location().toUri().getAuthority();
            // The SDK collapses all three prefixes into a single flat S3 configuration.
            // Check each spelling before a different alias can hide a conflicting setting.
            for (String prefix : List.of("fs.s3a.", "s3a.", "s3.")) {
                String bucketPrefix = prefix + "bucket." + bucket + ".";
                if (normalized.keySet().stream().anyMatch(key -> key.startsWith(bucketPrefix))) {
                    return Optional.of("s3_bucket_override");
                }
                String credentials = normalized.get(prefix + "aws.credentials.provider");
                if (Boolean.parseBoolean(normalized.get(prefix + "anonymous"))
                        || normalized.containsKey(prefix + "assumed.role.arn")
                        || normalized.containsKey(prefix + "session.token")
                        || normalized.containsKey(prefix + "session-token")
                        || (StringUtils.isNotBlank(credentials)
                                && !"org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider".equals(credentials))) {
                    return Optional.of("temporary_credentials");
                }
            }
        }
        String provider = normalized.get("AWS_CREDENTIALS_PROVIDER_TYPE");
        // Only static credentials can be transferred without a refresh or provider chain.
        if (normalized.containsKey("AWS_ROLE_ARN")
                || (StringUtils.isNotBlank(provider) && !"DEFAULT".equalsIgnoreCase(provider))
                || normalized.containsKey("AWS_TOKEN") || normalized.containsKey("fs.oss.sessionToken")
                || normalized.containsKey("fs.oss.securityToken") || normalized.containsKey("fs.oss.roleArn")) {
            return Optional.of("temporary_credentials");
        }
        if (oss) {
            return StringUtils.isNotBlank(normalized.get("fs.oss.accessKeyId"))
                    && StringUtils.isNotBlank(normalized.get("fs.oss.accessKeySecret"))
                    && StringUtils.isNotBlank(normalized.get("fs.oss.endpoint"))
                    ? Optional.empty() : Optional.of("oss_credentials_or_endpoint");
        }
        boolean staticKeys = StringUtils.isNotBlank(normalized.get("s3.access-key"))
                && StringUtils.isNotBlank(normalized.get("s3.secret-key"))
                && StringUtils.isNotBlank(normalized.get("s3.region"));
        return staticKeys ? Optional.empty() : Optional.of("s3_credentials_or_region");
    }

    private static boolean isUncompressed(String codec) {
        return "".equals(codec) || "none".equalsIgnoreCase(codec) || "uncompressed".equalsIgnoreCase(codec);
    }

    private static boolean supportsMapCompression(String codec) {
        return StringUtils.isEmpty(codec) || "none".equalsIgnoreCase(codec)
                || "lz4".equalsIgnoreCase(codec) || "zstd".equalsIgnoreCase(codec);
    }

    private static boolean compatibleS3Endpoint(Map<String, String> options) {
        // Hadoop can retain an explicit endpoint while the SDK picks a generated regional alias.
        String endpoint = null;
        boolean ssl = true;
        for (String prefix : List.of("fs.s3a.", "s3a.", "s3.")) {
            String value = options.get(prefix + "endpoint");
            if (StringUtils.isNotBlank(value)) {
                if (endpoint != null && !endpoint.equals(value)) {
                    return false;
                }
                endpoint = value;
            }
            // Hadoop Configuration.getBoolean trims values from XML and explicit properties.
            ssl &= !"false".equalsIgnoreCase(StringUtils.trim(options.get(prefix + "connection.ssl.enabled")));
        }
        // OpenDAL assumes HTTPS for bare hosts even when S3A has disabled SSL.
        return ssl || (endpoint != null && (endpoint.startsWith("http://") || endpoint.startsWith("https://")));
    }

    private static boolean supportsRowKind(FileStoreTable table, String name) {
        // The C binding checks nullability before parsing the event. Java allows a
        // deduplicate delete to omit non-key values even when they are NOT NULL.
        for (DataField field : table.schema().fields()) {
            if (!field.type().isNullable() && !table.primaryKeys().contains(field.name())
                    && !name.equals(field.name())) {
                return false;
            }
        }
        return !table.primaryKeys().contains(name) && !table.schema().partitionKeys().contains(name)
                && !table.schema().bucketKeys().contains(name)
                && table.schema().fields().stream().anyMatch(field -> name.equals(field.name())
                        && field.type().getTypeRoot() == DataTypeRoot.VARCHAR && field.defaultValue() == null);
    }

    private static boolean supportedIndex(FileStoreTable table, String key, String columns) {
        // Bitmap retains distinct keys until file close, outside the Rust writer's budget.
        if (!key.equals("file-index.bloom-filter.columns")) {
            return false;
        }
        for (String name : columns.split(",", -1)) {
            if (table.schema().fields().stream().noneMatch(field -> field.name().equals(name.trim())
                    && supportsBloomFilter(field.type()))) {
                return false;
            }
        }
        return true;
    }

    private static boolean supportsBloomFilter(DataType type) {
        switch (type.getTypeRoot()) {
            case BINARY:
            case VARBINARY:
            case FLOAT:
            case DOUBLE:
            case DATE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case CHAR:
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
                // Rust replicates the literal for every row even if only one value is missing.
                return "''".equals(literal);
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
                // Keep nested CHAR on JNI for recursive padding even when the top-level check misses it.
                return !nested && !orc;
            case VECTOR:
                // Only top-level inline vectors have fixed-width budget accounting.
                return !orc && !nested;
            case VARIANT:
                // Variant V2 exports the SDK's binary value/metadata struct for Parquet.
                return !orc;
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
