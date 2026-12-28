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
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.thrift.TPaimonTableDesc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.VarBinaryType;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;

/** Statement-scoped Paimon write target shared by sink planning and transaction commit. */
final class PaimonWriteBinding {

    /**
     * Option on the table that the BE writer deserializes: whether it pads the CHAR values of the rows it inserts
     * (session variable enable_paimon_write_char_padding). Keep in sync with PaimonWriteSchema
     * .DORIS_WRITE_CHAR_PADDING in be-java-extensions/paimon-scanner.
     */
    static final String DORIS_WRITE_CHAR_PADDING = "doris.write.char-padding";

    private static final int MAX_JAVA_COMPACTION_LEVELS = 4096;

    private final String tableName;
    private final String databaseName;
    private final String simpleTableName;
    private final FileStoreTable table;
    private final FileStoreTable backendTable;
    private final Map<String, String> hadoopConfig;
    private final boolean overwrite;
    private final Map<String, String> staticPartition;

    private PaimonWriteBinding(String databaseName, String simpleTableName, FileStoreTable table,
            Map<String, String> hadoopConfig, boolean overwrite,
            Map<String, String> staticPartition, boolean charPadding) {
        this.tableName = databaseName + "." + simpleTableName;
        this.databaseName = databaseName;
        this.simpleTableName = simpleTableName;
        this.table = table;
        // The FE committer keeps the catalog-aware table, but the BE writer must not deserialize
        // an HMS/DLF catalog loader whose metastore classes are absent from the BE plugin.
        this.backendTable = withCharPadding(PaimonScanPlanProvider.dropCatalogLoader(table), charPadding);
        this.hadoopConfig = Collections.unmodifiableMap(new LinkedHashMap<>(hadoopConfig));
        this.overwrite = overwrite;
        this.staticPartition = Collections.unmodifiableMap(new LinkedHashMap<>(staticPartition));
    }

    /**
     * @param charPadding whether the BE writer pads the CHAR values of the rows it inserts, and the static
     *                    partition values are padded to match them
     */
    static PaimonWriteBinding create(PaimonTableHandle handle, FileStoreTable table,
            Map<String, String> hadoopConfig, ConnectorWriteHandle writeHandle, boolean charPadding) {
        String tableName = handle.getDatabaseName() + "." + handle.getTableName();
        checkBinaryPartitionNames(tableName, table);
        boolean overwrite = writeHandle.isOverwrite();
        // Only a static overwrite reads the partition values. An INSERT writes each row to the partition its own
        // values name, so it leaves them alone: casting them could only fail a write the rows would accept.
        Map<String, String> staticPartition = overwrite
                ? resolveStaticPartition(table, writeHandle, charPadding) : Collections.emptyMap();
        FileStoreTable writeTable = configureTableForWrite(table, overwrite, staticPartition);
        return new PaimonWriteBinding(handle.getDatabaseName(), handle.getTableName(), writeTable,
                hadoopConfig, overwrite, staticPartition, charPadding);
    }

    /**
     * With {@code partition.legacy-name} = true, the default, Paimon names a partition after the string of each
     * value, which for a binary value is the Java array object ({@code [B@1b6d3586}) rather than its bytes. Every
     * resolution of the name differs, so a write fails its commit after the BE wrote its files under one of them,
     * and Paimon itself cannot read such a partition back.
     */
    static void checkBinaryPartitionNames(String tableName, FileStoreTable table) {
        if (!CoreOptions.fromMap(table.options()).legacyPartitionName()) {
            return;
        }
        for (String partitionKey : table.partitionKeys()) {
            if (isBinary(table.rowType().getField(partitionKey).type())) {
                throw new DorisConnectorException("Cannot write Paimon table " + tableName + ": its binary"
                        + " partition column '" + partitionKey + "' needs the table option 'partition.legacy-name'"
                        + " = 'false'. With legacy partition names Paimon names a binary partition after a Java"
                        + " array object rather than its bytes and cannot read the partition back");
            }
        }
    }

    private static boolean isBinary(DataType type) {
        return type.getTypeRoot() == DataTypeRoot.BINARY || type.getTypeRoot() == DataTypeRoot.VARBINARY;
    }

    /**
     * The table the BE writer gets: the FE table with {@link #DORIS_WRITE_CHAR_PADDING} among its options. Only
     * the schema is replaced, so nothing else of the table changes, and the FE committer's table goes without it.
     */
    private static FileStoreTable withCharPadding(FileStoreTable table, boolean charPadding) {
        Map<String, String> options = new HashMap<>(table.schema().options());
        options.put(DORIS_WRITE_CHAR_PADDING, String.valueOf(charPadding));
        return table.copy(table.schema().copy(options));
    }

    static FileStoreTable configureTableForWrite(FileStoreTable table, boolean overwrite,
            Map<String, String> staticPartition) {
        if (!overwrite) {
            return table;
        }
        String dynamicOverwriteKey = CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key();
        boolean explicitlyDynamic = staticPartition.isEmpty()
                && Boolean.parseBoolean(table.options().get(dynamicOverwriteKey));
        if (explicitlyDynamic) {
            return table;
        }
        return table.copy(Collections.singletonMap(dynamicOverwriteKey, Boolean.FALSE.toString()));
    }

    /**
     * The static partition of an overwrite, as Paimon's static overwrite parses it: SQL NULL becomes the table's
     * {@code partition.default-name}, and every other value is the one the written rows carry, cast to the
     * column type, and padded as the BE writer pads the CHAR values of the rows ({@link #charPaddedFields}): Paimon
     * parses a partition value without padding it. A binary value is the text of its bytes ({@link
     * #binaryStaticValue}).
     */
    static Map<String, String> resolveStaticPartition(FileStoreTable table, ConnectorWriteHandle writeHandle,
            boolean charPadding) {
        Map<String, String> canonicalNames = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (String partitionKey : table.partitionKeys()) {
            canonicalNames.put(partitionKey, partitionKey);
        }
        Map<String, String> requestedColumns = new LinkedHashMap<>();
        for (String key : writeHandle.getStaticPartitionSpec().keySet()) {
            String canonicalName = canonicalNames.get(key);
            if (canonicalName == null) {
                throw new DorisConnectorException("Column '" + key
                        + "' is not a partition column of Paimon table");
            }
            requestedColumns.put(key, canonicalName);
        }
        CoreOptions options = CoreOptions.fromMap(table.options());
        String defaultPartitionName = options.partitionDefaultName();
        Predicate<String> charPaddedFields = charPaddedFields(table.schema(), charPadding);
        Map<String, String> castValues = writeHandle.getCastStaticPartitionSpec();
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<String, String> requested : requestedColumns.entrySet()) {
            String key = requested.getKey();
            String canonicalName = requested.getValue();
            if (writeHandle.getStaticPartitionNullKeys().contains(key)) {
                result.put(canonicalName, defaultPartitionName);
                continue;
            }
            String value = Objects.requireNonNull(castValues.get(key),
                    () -> "missing the cast value of static partition column " + key);
            DataType type = table.rowType().getField(canonicalName).type();
            if (type.getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
                value = toSdkLocalTime(canonicalName, value);
            }
            if (type.getTypeRoot() == DataTypeRoot.CHAR && charPaddedFields.test(canonicalName)) {
                value = padChar(value, ((CharType) type).getLength());
            }
            if (isBinary(type)) {
                value = binaryStaticValue(canonicalName, value, type);
            }
            if (defaultPartitionName.equals(value)) {
                // Paimon's static overwrite reads this string as the NULL partition of any partition type, so
                // a value equal to it would overwrite the NULL partition instead.
                throw new DorisConnectorException("Static partition value for column '" + canonicalName
                        + "' equals Paimon partition.default-name '" + defaultPartitionName
                        + "' and cannot be represented in a static overwrite");
            }
            result.put(canonicalName, value);
        }
        return result;
    }

    /**
     * The fields whose CHAR values the BE writer pads, as PaimonWriteSchema.create decides it: with {@code charPadding}
     * on, every field but the table's {@code rowkind.field}, from whose value Paimon decodes the row kind. Keep in
     * sync with PaimonWriteSchema.create in be-java-extensions/paimon-scanner.
     */
    static Predicate<String> charPaddedFields(TableSchema schema, boolean charPadding) {
        if (!charPadding) {
            return field -> false;
        }
        String rowKindField = CoreOptions.fromMap(schema.options()).rowkindField().orElse(null);
        return field -> !field.equals(rowKindField);
    }

    /**
     * Paimon parses a static overwrite value of a TIMESTAMP WITH LOCAL TIME ZONE column as local time in the FE
     * JVM's default zone. Doris binds such a column as TIMESTAMPTZ, so the cast value is the instant in UTC with
     * its offset; it is moved to the JVM zone, with a space between the date and the time as Paimon's parser
     * needs. An instant whose local time a DST change repeats there is rejected: both instants of the overlap
     * format to the same value, which Paimon reads as the earlier one.
     */
    private static String toSdkLocalTime(String column, String value) {
        ZoneId sdkZone = ZoneId.systemDefault();
        LocalDateTime sdkLocal = OffsetDateTime.parse(value.replace(' ', 'T'), DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                .atZoneSameInstant(sdkZone).toLocalDateTime();
        if (sdkZone.getRules().getValidOffsets(sdkLocal).size() > 1) {
            throw new DorisConnectorException("Static LTZ partition value for column '" + column
                    + "' is ambiguous in FE JVM time zone " + sdkZone
                    + " and cannot be represented in a static overwrite");
        }
        return sdkLocal.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME).replace('T', ' ');
    }

    /**
     * Paimon's static overwrite takes the UTF-8 bytes of a partition value's string, so the bytes the rows carry,
     * which reach it as {@code 0x} and their hex digits, name their partition only as the text they decode to. A
     * wrong name would overwrite another partition without an error, so bytes that are not UTF-8 are rejected;
     * strict decoding also rejects overlong and surrogate sequences, so the text encodes back to the same bytes.
     * Paimon keeps those bytes for a BINARY column whatever their length, as the rows keep them, and fails the
     * commit for a VARBINARY value longer than its column, so such a value is rejected here, before any file is
     * written.
     */
    private static String binaryStaticValue(String column, String value, DataType type) {
        if (!value.startsWith("0x")) {
            throw new IllegalStateException("Binary static partition value of column " + column
                    + " lacks the 0x prefix: " + value);
        }
        byte[] bytes = HexFormat.of().parseHex(value.substring(2));
        if (type.getTypeRoot() == DataTypeRoot.VARBINARY && bytes.length > ((VarBinaryType) type).getLength()) {
            throw new DorisConnectorException("Static partition value " + value + " of binary column '" + column
                    + "' has " + bytes.length + " bytes, more than its type " + type + " holds, which a static"
                    + " overwrite of a Paimon table rejects");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new DorisConnectorException("Static partition value " + value + " of binary column '" + column
                    + "' is not UTF-8 text, which a static overwrite of a Paimon table needs to name its partition");
        }
    }

    /**
     * Pads a CHAR value with spaces to the column length in code points, as PaimonWriteSchema pads the rows' CHAR
     * values; a longer value is kept, as it is there.
     */
    private static String padChar(String value, int length) {
        int padLength = length - value.codePointCount(0, value.length());
        return padLength > 0 ? value + " ".repeat(padLength) : value;
    }

    String tableName() {
        return tableName;
    }

    FileStoreTable getTable() {
        return table;
    }

    TPaimonTableDesc getTableDescriptor(Map<String, String> storageOptions,
            boolean rust) {
        Map<String, String> options = new HashMap<>(backendTable.schema().options());
        if (rust) {
            CoreOptions core = CoreOptions.fromMap(options);
            // BE reserves encoder scratch for these formats, including mixed INPUT
            // logs. Keep buffers below the reduced SDK limit so a writer can flush.
            // Only keyed, non-postponed inserts can open an INPUT log. Keep inactive
            // log options out of the writer descriptor so they cannot shrink its budget.
            boolean input = !overwrite && !backendTable.primaryKeys().isEmpty()
                    && core.bucket() != BucketMode.POSTPONE_BUCKET
                    && core.changelogProducer() == CoreOptions.ChangelogProducer.INPUT;
            // Java accepts signed and zero-padded bucket counts. Send its numeric
            // interpretation so the native parser and encoder reserve the same buckets.
            options.put("bucket", Integer.toString(core.bucket()));
            options.put("file.format", core.formatType());
            if (input && core.changelogFileFormat() != null) {
                options.put("changelog-file.format", core.changelogFileFormat());
            } else {
                options.remove("changelog-file.format");
            }
            boolean scratch = needsEncoderScratch(core.formatType())
                    || (input && needsEncoderScratch(core.changelogFileFormat()));
            int bufferMb = scratch ? 1 : 8;
            options.put("write.parquet-buffer-size", bufferMb + " mb");
            applyRustOrcCompression(options, core);
            if (!backendTable.primaryKeys().isEmpty()) {
                // The SDK's default 256 MiB key-value buffer cannot reach its flush
                // threshold under the default 64 MiB writer budget. Retain smaller
                // table settings and flush larger buffers before exhausting that budget.
                long writeBufferSize = Math.min(core.writeBufferSize(), bufferMb * 1024L * 1024);
                options.put(CoreOptions.WRITE_BUFFER_SIZE.key(), writeBufferSize + " b");
            }
        } else {
            options = javaWriterOptions(options);
        }
        boolean restDataToken = PaimonTableDescriptor.usesRestDataToken(table);
        TPaimonTableDesc descriptor = PaimonTableDescriptor.describe(restDataToken ? table : backendTable,
                backendTable.schema().copy(options), databaseName, simpleTableName, storageOptions, false);
        if (restDataToken) {
            // The catalog-less table loses the REST endpoint/auth options needed to refresh tokens.
            // Keep that context and remote identity, without restoring BE catalog metadata lookups.
            Map<String, String> catalogOptions = new HashMap<>(descriptor.getCatalogContext().getOptions());
            catalogOptions.put(RESTTokenFileIO.DATA_TOKEN_ENABLED.key(), "true");
            descriptor.getCatalogContext().setOptions(catalogOptions);
            descriptor.getCatalogContext().setCatalogLoaderEnabled(false);
            descriptor.getCatalogContext().setSupportsVersionManagement(
                    backendTable.catalogEnvironment().supportsVersionManagement());
        }
        return descriptor;
    }

    private static boolean needsEncoderScratch(String format) {
        return "avro".equals(format) || "row".equals(format);
    }

    private static void applyRustOrcCompression(Map<String, String> options, CoreOptions core) {
        // Rust ignores orc.compress. Set the generic codec only for ORC and preserve
        // the original default for a changelog written in a different format.
        if (!"none".equalsIgnoreCase(options.get("orc.compress")) || options.containsKey("file.compression")) {
            return;
        }
        boolean orc = "orc".equals(core.formatType());
        if (orc) {
            options.put("file.compression", "none");
        }
        if ("input".equals(options.get("changelog-producer")) && core.changelogFileFormat() != null) {
            if ("orc".equals(core.changelogFileFormat())) {
                options.putIfAbsent("changelog-file.compression", "none");
            } else if (orc) {
                options.putIfAbsent("changelog-file.compression", core.fileCompression());
            }
        }
    }

    private Map<String, String> javaWriterOptions(Map<String, String> options) {
        CoreOptions core = CoreOptions.fromMap(options);
        String format = core.formatType();
        // Append writers have no merge-tree levels or separate changelog files.
        boolean append = backendTable.primaryKeys().isEmpty();
        // Paimon allocates one SortedRun per level per bucket before writing the first
        // row. Bound the effective count, including defaults derived from the run trigger.
        // POSTPONE writes directly to L0 without constructing a merge tree.
        boolean postpone = !append && core.bucket() == BucketMode.POSTPONE_BUCKET;
        boolean compact = !append && !core.writeOnly() && !postpone;
        int levelCount = compact ? core.numLevels() : 1;
        if (levelCount > MAX_JAVA_COMPACTION_LEVELS) {
            throw new DorisConnectorException("Paimon Java compaction requires num-levels <= "
                    + MAX_JAVA_COMPACTION_LEVELS + ", actual " + levelCount);
        }
        Map<Integer, String> codecs = append ? Collections.emptyMap() : core.fileCompressionPerLevel();
        boolean separateCodecs = !append && (!codecs.isEmpty() || options.containsKey("changelog-file.compression"));
        String generic = options.get("file.compression");
        if (postpone && !core.fileFormatPerLevel().containsKey(0)
                && needsPostponeFormat(options, format, codecs.getOrDefault(0, generic))) {
            // Paimon can switch POSTPONE files to Avro even when the selected
            // codec is Parquet/ORC-specific. An explicit L0 format wins over that default.
            Map<String, String> formats = new HashMap<>();
            core.fileFormatPerLevel().forEach((level, value) -> formats.put(level.toString(), value));
            formats.put("0", format);
            options = Options.fromMap(options).set(CoreOptions.FILE_FORMAT_PER_LEVEL, formats).toMap();
        }
        if (!separateCodecs && generic == null) {
            return options;
        }
        String normalized = javaCodec(options, format, generic);
        if (!Objects.equals(generic, normalized)) {
            // The global codec also names every file. Hadoop maps gzip to .gz, but
            // replacing GZ or uncompressed would change the literal suffix.
            if (!core.fileSuffixIncludeCompression() || "gz".equals(generic)) {
                options.put("file.compression", normalized);
            } else if (!separateCodecs) {
                // A format override covers implicit levels too, but would shadow level or log codecs.
                options.put("none".equals(normalized) ? "orc.compress" : "parquet.compression", normalized);
            }
        }
        if (append) {
            return options;
        }
        Map<Integer, String> formats = core.fileFormatPerLevel();
        CoreOptions.ChangelogProducer producer = core.changelogProducer();
        String logOverride = core.changelogFileFormat();
        Set<Integer> levels = new HashSet<>(formats.keySet());
        levels.addAll(codecs.keySet());
        levels.add(0);
        int maxLevel = levelCount - 1;
        levels.add(maxLevel);
        if (compact) {
            addImplicitCodecLevels(levels, options, core);
        }
        Map<String, String> translated = new HashMap<>();
        codecs.forEach((level, codec) -> translated.put(level.toString(), codec));
        boolean changed = false;
        for (int level : levels) {
            if (level < 0 || (level > 0 && !compact)) {
                continue;
            }
            String dataFormat = formats.getOrDefault(level, format);
            String codec = codecs.getOrDefault(level, options.get("file.compression"));
            String value = javaCodec(options, dataFormat, codec);
            // INPUT logs accompany level-zero data. Other producers only emit logs
            // during compaction and cannot affect a direct L0 write.
            boolean writesLog = (producer == CoreOptions.ChangelogProducer.INPUT && level == 0 && !postpone)
                    || (producer == CoreOptions.ChangelogProducer.LOOKUP && level > 0)
                    || (producer == CoreOptions.ChangelogProducer.FULL_COMPACTION && compact
                            && level == maxLevel);
            if (writesLog) {
                String logFormat = logOverride == null ? dataFormat : logOverride;
                if (options.containsKey("changelog-file.compression")) {
                    String logCodec = options.get("changelog-file.compression");
                    options.put("changelog-file.compression", javaCodec(options, logFormat, logCodec));
                } else {
                    // An explicit changelog codec would take precedence over every level.
                    value = javaCodec(options, logFormat, value);
                }
            }
            if (!Objects.equals(codec, value)) {
                translated.put(Integer.toString(level), value);
                changed = true;
            }
        }
        // Use the SDK to serialize both dotted and map-style level settings without stale aliases.
        return changed ? Options.fromMap(options).set(CoreOptions.FILE_COMPRESSION_PER_LEVEL, translated).toMap()
                : options;
    }

    private static void addImplicitCodecLevels(Set<Integer> levels, Map<String, String> options, CoreOptions core) {
        // Compaction can target any intermediate level. Only expand the sparse map
        // when an inherited codec actually needs a distinct Java spelling there.
        String inherited = options.get("file.compression");
        String intermediate = javaCodec(options, core.formatType(), inherited);
        String logOverride = core.changelogFileFormat();
        if (core.changelogProducer() == CoreOptions.ChangelogProducer.LOOKUP && logOverride != null
                && !options.containsKey("changelog-file.compression")) {
            intermediate = javaCodec(options, logOverride, intermediate);
        }
        if (!Objects.equals(inherited, intermediate)) {
            // Reducing num-levels keeps higher runs from earlier snapshots. Their
            // adjacent levels remain compaction targets even above today's maximum.
            for (int level = 1; level < MAX_JAVA_COMPACTION_LEVELS; level++) {
                levels.add(level);
            }
        }
    }

    private static boolean needsPostponeFormat(Map<String, String> options, String format, String codec) {
        // Leave explicit Avro choices in force even if there are Parquet column options.
        if (options.containsKey("avro.codec")
                || (codec != null && Set.of("deflate", "bzip2", "xz", "null", "zstandard").contains(codec))) {
            return false;
        }
        // Avro accepts only the exact lowercase spelling of snappy.
        boolean snappyAlias = "snappy".equalsIgnoreCase(codec) && !"snappy".equals(codec);
        String name = codec == null ? "" : codec.toLowerCase(Locale.ROOT);
        if ("parquet".equalsIgnoreCase(format)) {
            return snappyAlias || Set.of("gz", "gzip", "lz4", "lz4_raw", "uncompressed", "none").contains(name)
                    || options.containsKey("parquet.compression")
                    || options.keySet().stream().anyMatch(key -> key.startsWith("parquet.compression#"));
        }
        return "orc".equalsIgnoreCase(format)
                && (snappyAlias || "".equals(codec) || Set.of("uncompressed", "none", "zlib", "lz4").contains(name)
                        || options.containsKey("orc.compress"));
    }

    private static String javaCodec(Map<String, String> options, String format, String codec) {
        // Format-specific overrides bypass the codec enum. Keep the original spelling
        // in that case because the generic codec also determines the file suffix.
        if ("orc".equalsIgnoreCase(format) && !options.containsKey("orc.compress")
                && ("uncompressed".equalsIgnoreCase(codec) || "".equals(codec))) {
            return "none";
        }
        if ("parquet".equalsIgnoreCase(format) && !options.containsKey("parquet.compression")
                && "gz".equalsIgnoreCase(codec)) {
            return "gzip";
        }
        return codec;
    }

    Map<String, String> getHadoopConfig() {
        return hadoopConfig;
    }

    boolean isOverwrite() {
        return overwrite;
    }

    Map<String, String> getStaticPartition() {
        return staticPartition;
    }
}
