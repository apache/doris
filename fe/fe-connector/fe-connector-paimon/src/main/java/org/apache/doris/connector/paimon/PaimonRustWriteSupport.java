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
import org.apache.paimon.Snapshot;
import org.apache.paimon.manifest.ManifestAvroReader;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/** Selects the table features supported by the Rust writer and its Java commit protocol. */
public final class PaimonRustWriteSupport {
    private static final Pattern AVRO_FIELD = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final Set<String> AVRO_CODECS = Set.of("null", "snappy", "deflate");

    private final FileStoreTable table;
    private final Map<String, String> options;
    private final CoreOptions core;
    private final boolean append;
    private final boolean postpone;
    private final String format;
    private final String logFormat;
    private final boolean input;

    private PaimonRustWriteSupport(FileStoreTable table) {
        this.table = table;
        options = table.options();
        core = CoreOptions.fromMap(options);
        append = table instanceof AppendOnlyFileStoreTable;
        postpone = !append && core.bucket() == BucketMode.POSTPONE_BUCKET;
        format = core.formatType();
        logFormat = StringUtils.defaultIfBlank(core.changelogFileFormat(), format);
        input = !append && "input".equals(options.get("changelog-producer"));
    }

    public static boolean isSupported(FileStoreTable table, List<String> columns,
            Map<String, String> storageOptions) {
        return unsupportedReason(table, columns, storageOptions).isEmpty();
    }

    public static Optional<String> unsupportedReason(FileStoreTable table, List<String> columns,
            Map<String, String> storageOptions) {
        PaimonRustWriteSupport support = new PaimonRustWriteSupport(table);
        return support.checkTable()
                .or(() -> support.checkFormats(columns))
                .or(support::checkOptions)
                .or(support::checkColumns)
                .or(() -> PaimonRustWriteStorage.unsupportedReason(table, storageOptions));
    }

    static boolean canRestoreSequences(FileStoreTable table) {
        CoreOptions core = table.coreOptions();
        if (core.bucket() == BucketMode.POSTPONE_BUCKET
                || (!PaimonWriteBinding.needsEncoderScratch(core.formatType())
                        && !(core.changelogProducer() == CoreOptions.ChangelogProducer.INPUT
                                && PaimonWriteBinding.needsEncoderScratch(core.changelogFileFormat())))) {
            return true;
        }
        // Rust restores bucket sequences before charging its resource context, even
        // for append bucket zero. Bound the live entries and decoded key/stat bytes.
        try {
            Optional<Snapshot> latest = table.latestSnapshot();
            if (latest.isEmpty()) {
                return true;
            }
            Snapshot snapshot = latest.get();
            if (snapshot.baseManifestListSize() == null || snapshot.deltaManifestListSize() == null
                    || snapshot.baseManifestListSize() > 256 * 1024 || snapshot.deltaManifestListSize() > 256 * 1024) {
                return false;
            }
            List<ManifestFileMeta> manifests = table.store().manifestListFactory().create().readDataManifests(snapshot);
            if (manifests.size() > 32) {
                return false;
            }
            ManifestFile files = table.store().manifestFileFactory().create();
            long entries = 1024;
            long bytes = 2 * 1024 * 1024;
            ByteBuffer buffer = null;
            for (ManifestFileMeta meta : manifests) {
                if (meta.numAddedFiles() > entries || meta.numDeletedFiles() > entries - meta.numAddedFiles()
                        || meta.fileSize() > 4 * 1024 * 1024) {
                    return false;
                }
                entries -= meta.numAddedFiles() + meta.numDeletedFiles();
                // Compressed bytes alone miss repeated, wide min/max keys. Reuse the
                // SDK's block buffer without materializing a second set of entries.
                try (ManifestAvroReader reader = files.scanAvroBlocks(meta.fileName(), meta.fileSize())) {
                    while (reader.hasNext()) {
                        buffer = reader.next().encodedBlock().decompress(buffer);
                        bytes -= buffer.remaining();
                        if (bytes < 0) {
                            return false;
                        }
                    }
                }
            }
            return true;
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    private Optional<String> checkTable() {
        if (!(table instanceof AppendOnlyFileStoreTable) && !(table instanceof PrimaryKeyFileStoreTable)) {
            return Optional.of("table_implementation");
        }
        if (PaimonTableDescriptor.usesRestDataToken(table)) {
            // A captured STS token can expire during an INSERT; only JNI preserves REST refresh.
            return Optional.of("rest_vended_credentials");
        }
        // Postponed PK files are pending input to external compaction. Neither writer
        // assigns final buckets or exposes these rows to a batch scan at commit time.
        if (!postpone && core.bucket() != -1 && core.bucket() < 1) {
            return Optional.of("bucket_mode");
        }
        // Rust requires an explicit hash key even for legacy single-bucket append tables.
        if (append && core.bucket() > 0 && table.schema().bucketKeys().isEmpty()) {
            return Optional.of("missing_bucket_key");
        }
        // The Rust global assigner loads all existing keys outside the writer memory budget.
        if (table.bucketMode() == BucketMode.KEY_DYNAMIC) {
            return Optional.of(options.containsKey("cross-partition-upsert.index-ttl")
                    ? "cross_partition_index_ttl" : "cross_partition_index");
        }
        // HASH_DYNAMIC restores every existing key hash of a touched partition
        // outside the Rust resource context, even for a single-row INSERT.
        if (table.bucketMode() == BucketMode.HASH_DYNAMIC) {
            return Optional.of("dynamic_bucket_index");
        }
        // The C writer emits level-0 files without compaction. First-row batch
        // scans skip those files, so a successful INSERT would remain invisible.
        if (core.mergeEngine() == CoreOptions.MergeEngine.FIRST_ROW) {
            return Optional.of("first_row_requires_compaction");
        }
        // The writer reduces duplicate keys before persisting a run. A reader
        // fallback cannot recover rows already folded with different semantics.
        if (!append && !postpone && (!PaimonRustReaderCapabilities.hasCompatibleAggregates(table.schema())
                || !compatibleMergeOptions())) {
            return Optional.of("merge_semantics");
        }
        return Optional.empty();
    }

    private boolean compatibleMergeOptions() {
        // Rust parses enum spellings with ASCII case folding and trims UTF-8 field names.
        for (String key : List.of("merge-engine", "sequence.field.sort-order")) {
            if (options.getOrDefault(key, "").chars().anyMatch(c -> c > 127)) {
                return false;
            }
        }
        String sequence = options.get("sequence.field");
        if (sequence != null) {
            for (String field : sequence.split(",", -1)) {
                if (field.isEmpty() || boundarySpace(field.charAt(0)) || boundarySpace(field.charAt(field.length() - 1))
                        || !table.schema().fieldNames().contains(field)) {
                    return false;
                }
            }
        }
        if (core.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE) {
            return true;
        }
        // Sequence groups, retracts and order-sensitive collection require a
        // Java reduction across partial runs. Keep scalar insert-only aggregates.
        // An intermediate merge may pair a later sequence with an older non-null
        // value. A subsequent run with a sequence between the two then loses its update.
        if (sequence != null || options.containsKey("rowkind.field")
                || options.containsKey("partial-update.remove-record-on-delete")) {
            return false;
        }
        for (DataField field : table.schema().fields()) {
            // Splitting a sum can overflow a decimal or checked subtotal, or change
            // floating-point rounding. Only wrapping integer addition is associative.
            if (!table.primaryKeys().contains(field.name())
                    && "sum".equals(options.getOrDefault("fields." + field.name() + ".aggregate-function",
                            options.get("fields.default-aggregate-function")))
                    && (!field.type().is(DataTypeFamily.INTEGER_NUMERIC)
                            || core.fieldSumAggFailOnOverflow(field.name()))) {
                return false;
            }
        }
        for (Map.Entry<String, String> entry : options.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("fields.") && (key.endsWith(".sequence-group")
                    || key.endsWith(".sequence-group.sort-order")
                    || ((key.endsWith(".aggregate-function") || key.equals("fields.default-aggregate-function"))
                            && !Set.of("sum", "min", "max", "last_value", "last_non_null_value")
                                    .contains(entry.getValue())))) {
                return false;
            }
        }
        return true;
    }

    private static boolean boundarySpace(char c) {
        // A different trim boundary can select a different column with the same visible name.
        return c <= ' ' || Character.isWhitespace(c) || Character.isSpaceChar(c) || c == 0x85;
    }

    private Optional<String> checkFormats(List<String> columns) {
        // Rust ignores per-level overrides. A write-only writer only emits level zero.
        if (overridesOutput(core.fileFormatPerLevel())) {
            return Optional.of("table_option:file.format.per.level");
        }
        if (overridesOutput(core.fileCompressionPerLevel())) {
            return Optional.of("table_option:file.compression.per.level");
        }
        if (core.fileSuffixIncludeCompression()) {
            return Optional.of("table_option:file.suffix.include.compression");
        }
        // Java folds only the format prefix. Rust looks up the exact stored key, so a
        // mixed-case prefix could silently change the codec or the Avro record schema.
        for (String key : options.keySet()) {
            if (nonCanonicalPrefix(key, format) || (input && nonCanonicalPrefix(key, logFormat))) {
                return Optional.of("table_option:" + key);
            }
        }
        String compression = options.get("file.compression");
        if (!supportsFormat(format, compression)) {
            return Optional.of("file_format");
        }
        if (!columns.equals(table.schema().fieldNames())) {
            return Optional.of("column_mapping");
        }
        // INPUT inherits the data format and compression independently.
        if (input && !supportsFormat(logFormat, options.getOrDefault("changelog-file.compression", compression))) {
            return Optional.of("table_option:changelog-producer");
        }
        return Optional.empty();
    }

    private boolean overridesOutput(Map<Integer, String> levels) {
        return !levels.isEmpty() && (!core.writeOnly() || levels.containsKey(0));
    }

    private static boolean nonCanonicalPrefix(String key, String format) {
        String prefix = format + ".";
        return !key.startsWith(prefix) && key.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    private boolean supportsFormat(String name, String compression) {
        // Row ignores block size. Avro allocates a whole block before writing the first record.
        if ("row".equals(name) || "avro".equals(name)) {
            MemorySize size = core.toConfiguration().get(CoreOptions.FILE_BLOCK_SIZE);
            if (size != null && (size.getBytes() < 32 || size.getBytes() > 64 * 1024
                    || ((postpone || "row".equals(name)) && size.getBytes() != 64 * 1024))) {
                return false;
            }
        }
        switch (name) {
            case "parquet":
                // Hadoop LZ4 and LZ4_RAW differ even without a separate log.
                // parquet-rs silently substitutes invalid compression levels.
                return isUncompressed(compression)
                        || "snappy".equalsIgnoreCase(compression)
                        || ((compression == null || "zstd".equalsIgnoreCase(compression)) && boundedZstd());
            case "row":
                // Pending files omit the key prefix that Java compaction decodes by position.
                // Thin Java files omit the key prefix, but the Rust writer always emits it.
                return !postpone && (append || !core.dataFileThinMode()) && boundedZstd();
            case "orc":
                // PaimonWriteBinding supplies the missing generic codec for an explicit ORC override.
                String orc = options.get("orc.compress");
                return (orc == null || "none".equalsIgnoreCase(orc))
                        && (compression == null ? orc != null : isUncompressed(compression));
            case "avro":
                // Java translates generic zstd but passes avro.codec straight to CodecFactory.
                String codec = options.get("avro.codec");
                if (codec != null) {
                    // The postponed writer creates its format writer without table options.
                    return !postpone && AVRO_CODECS.contains(codec);
                }
                // The zstandard alias ignores the generic level in Java.
                if (compression == null || "zstd".equalsIgnoreCase(compression)) {
                    return boundedZstd();
                }
                return AVRO_CODECS.contains(compression);
            default:
                return false;
        }
    }

    private boolean boundedZstd() {
        // Streaming Zstd reserves its window before it knows the input size.
        // Higher levels can exceed an entire writer credit even for tiny inputs.
        int level = core.toConfiguration().get(CoreOptions.FILE_COMPRESSION_ZSTD_LEVEL);
        return level >= 1 && level <= 5;
    }

    private Optional<String> checkOptions() {
        // The SDK creates a second Row writer without the configured block size or a memory charge.
        if (append && core.dataEvolutionEnabled() && core.dataEvolutionRowSidecarEnabled()) {
            return Optional.of("table_option:data-evolution.row-sidecar.enabled");
        }
        if (core.commitForceCompact()) {
            return Optional.of("table_option:commit.force-compact");
        }
        String compression = options.get("file.compression");
        // DV tables need merge-on-read to expose Rust L0 files before compaction.
        boolean mergeOnRead = !append && Boolean.parseBoolean(options.get("deletion-vectors.merge-on-read"));
        for (Map.Entry<String, String> option : options.entrySet()) {
            String key = option.getKey();
            // Shared maps validate every format at table open, even inactive levels and logs.
            if (key.startsWith("fields.") && key.endsWith(".map.storage-layout")
                    && "shared-shredding".equalsIgnoreCase(option.getValue())
                    && (!"parquet".equals(format) || !"parquet".equals(logFormat) || postpone
                            || !core.fileFormatPerLevel().isEmpty() || !core.fileCompressionPerLevel().isEmpty()
                            || !supportsMapCompression(compression)
                            || !supportsMapCompression(options.get("changelog-file.compression")))) {
                return Optional.of("shared_map_format");
            }
            if ((key.equals("avro.row-name-mapping") || key.startsWith("avro.row-name-mapping."))
                    && ("avro".equals(format) || (input && "avro".equals(logFormat)))) {
                return Optional.of("table_option:" + key);
            }
            // Rust ignores Java Parquet options such as column codecs, dictionaries and Bloom filters.
            if (key.startsWith("parquet.") && ("parquet".equals(format) || (input && "parquet".equals(logFormat)))) {
                return Optional.of("table_option:" + key);
            }
            if ((mergeOnRead && key.equals("deletion-vectors.enabled") && Boolean.parseBoolean(option.getValue()))
                    || (!append && key.equals("rowkind.field") && supportsRowKind(table, option.getValue()))
                    || (input && key.equals("changelog-producer"))) {
                continue;
            }
            if (append && (key.equals("row-tracking.enabled") || (key.equals("data-evolution.enabled")
                    && Boolean.parseBoolean(options.get("row-tracking.enabled"))))) {
                continue;
            }
            // External-path rolling differs from Java. Automatic compaction also
            // needs the Java writer; the FE committer only publishes Rust files.
            // Each open file allocates a filter per indexed column outside SDK memory accounting.
            if (key.startsWith("file-index.") || key.startsWith("global-index.")
                    || key.startsWith("data-file.external-paths")
                    || (!core.writeOnly() && (key.startsWith("compaction.") || key.startsWith("num-sorted-run.")))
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
        return Optional.empty();
    }

    private Optional<String> checkColumns() {
        boolean separateLog = input && !format.equals(logFormat);
        for (DataField field : table.schema().fields()) {
            // Java accepts Unicode letters, but the Rust Avro schema parser requires ASCII identifiers.
            if (("avro".equals(format) || (input && "avro".equals(logFormat)))
                    && !AVRO_FIELD.matcher(field.name()).matches()) {
                return Optional.of("avro_field_name");
            }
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
            if (!supportsType(field.type(), format, false)
                    || (separateLog && !supportsType(field.type(), logFormat, false))) {
                return Optional.of(field.type() instanceof TimestampType ? "timestamp_precision"
                        : "column_type:" + field.type().getTypeRoot().name());
            }
        }
        if (!postpone && (!append || core.bucket() > 0) && !core.writeOnly() && requiresJavaCompaction()) {
            return Optional.of("automatic_compaction");
        }
        // Only the Parquet encoder returns value statistics. Even the Java default
        // truncate(16) provides file pruning, and a field can override a disabled mode.
        if (needsJavaStats()) {
            return Optional.of("manifest_stats");
        }
        // Java builds row indexes by default. Rust has no ORC index writer and
        // cannot honor stripe, bloom filter or other ORC-specific settings.
        if (("orc".equals(format) || (input && "orc".equals(logFormat)))
                && (!"false".equalsIgnoreCase(options.get("orc.create.index"))
                        || options.containsKey("file.block-size")
                        || options.keySet().stream().anyMatch(key -> key.startsWith("orc.")
                                && !key.equals("orc.create.index") && !key.equals("orc.compress")))) {
            return Optional.of("orc_options");
        }
        return Optional.empty();
    }

    private boolean needsJavaStats() {
        boolean data = !"parquet".equals(format);
        boolean log = input && !"parquet".equals(logFormat);
        if (!data && !log) {
            return false;
        }
        String mode = append ? core.statsMode() : core.statsModePerLevel().getOrDefault(0, core.statsMode());
        String logMode = core.changelogFileStatsMode();
        return (data && !"none".equalsIgnoreCase(mode))
                || (log && !"none".equalsIgnoreCase(logMode == null ? mode : logMode))
                || options.entrySet().stream().anyMatch(entry -> entry.getKey().startsWith("fields.")
                        && entry.getKey().endsWith(".stats-mode") && !"none".equalsIgnoreCase(entry.getValue()));
    }

    // Java commits Rust files without running the SDK compactor. Preserve the original
    // simple Parquet routes, but never bypass automatic compaction on newer routes.
    private boolean requiresJavaCompaction() {
        String scheme = table.location().toUri().getScheme();
        // Disabling forced compaction does not disable regular sorted-run compaction.
        return options.containsKey("commit.force-compact") || !"parquet".equals(format)
                || !"main".equals(CoreOptions.branch(options))
                || "s3a".equals(scheme) || "oss".equals(scheme) || input
                || options.containsKey("rowkind.field")
                || Boolean.parseBoolean(options.get("deletion-vectors.enabled"))
                || Boolean.parseBoolean(options.get("row-tracking.enabled"))
                || table.schema().fields().stream().anyMatch(field -> field.defaultValue() != null
                        || field.type() instanceof ArrayType || field.type() instanceof MapType
                        || field.type() instanceof RowType || field.type() instanceof LocalZonedTimestampType
                        || field.type().getTypeRoot() == DataTypeRoot.VARIANT
                        || field.type().getTypeRoot() == DataTypeRoot.VECTOR);
    }

    private static boolean isUncompressed(String codec) {
        return "".equals(codec) || "none".equalsIgnoreCase(codec) || "uncompressed".equalsIgnoreCase(codec);
    }

    private static boolean supportsMapCompression(String codec) {
        return StringUtils.isEmpty(codec) || "none".equalsIgnoreCase(codec)
                || "lz4".equalsIgnoreCase(codec) || "zstd".equalsIgnoreCase(codec);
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

    private static boolean supportsType(DataType type, String format, boolean nested) {
        // Avro materializes owned values and a second encoding buffer. Compact
        // Arrow input bytes cannot bound this peak for variable-size containers.
        if ("avro".equals(format) && (type instanceof ArrayType || type instanceof MapType
                || type instanceof RowType)) {
            return false;
        }
        boolean orc = "orc".equals(format);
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
                return "parquet".equals(format) && !nested;
            case VARIANT:
                // Variant V2 exports the SDK's binary value/metadata struct for Parquet.
                return "parquet".equals(format);
            case BINARY:
            case DECIMAL:
            case DATE:
                return !orc;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return !orc && ((TimestampType) type).getPrecision() <= 6;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return !orc && ((LocalZonedTimestampType) type).getPrecision() <= 6;
            case ARRAY:
                return !orc && supportsType(((ArrayType) type).getElementType(), format, true);
            case MAP:
                MapType map = (MapType) type;
                return !orc && supportsType(map.getKeyType(), format, true)
                        && supportsType(map.getValueType(), format, true);
            case ROW:
                return !orc && ((RowType) type).getFields().stream()
                        .allMatch(field -> field.defaultValue() == null
                                && supportsType(field.type(), format, true));
            default:
                return false;
        }
    }
}
