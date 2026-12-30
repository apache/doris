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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;

import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongFunction;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Additional checks for splits exceeding the original merge or schema conversion limits. */
final class PaimonRustReaderExpansion {
    private static final Pattern AVRO_FIELD = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    // Rust primes a decoded batch per run. Use its DV stream ceiling for all merges
    // and retain a backstop for legacy writers that reported zero even for retracts.
    private static final int MAX_MERGE_FILES = 256;
    private static final int MAX_MERGE_ROWS = 64 * 1024;
    private static final int MAX_MERGE_BYTES = 64 * 1024 * 1024;
    private final boolean dataEvolution;
    private final TableSchema schema;
    private final PaimonMergeSections mergeSections;
    private final boolean tableCompatible;
    private final LongFunction<TableSchema> fileSchema;
    private final boolean requiresReduction;
    private final boolean incompatibleRetractions;
    private final Set<Integer> readInputs;
    private final Set<Integer> requiredInputs;
    private final boolean lookup;
    private final boolean quadraticMaps;
    private final boolean requiresJavaMerge;
    private final boolean ignorePersistedDeletes;
    private final Map<SchemaKey, FileSupport> fileSchemas = new ConcurrentHashMap<>();

    // A single schema can have files in multiple formats after a file.format change.
    private record SchemaKey(long id, String format) {
    }

    private record FileSupport(boolean compatible, Set<String> requiredNames, long paddingPerRow) {
        private static final FileSupport INCOMPATIBLE = new FileSupport(false, Set.of(), 0);

        boolean supplies(int count, List<String> writeCols) {
            return requiredNames.size() == count
                    && (writeCols == null || new HashSet<>(writeCols).containsAll(requiredNames));
        }
    }

    PaimonRustReaderExpansion(FileStoreTable table, Set<Integer> readFieldIds, LongFunction<TableSchema> fileSchema) {
        this.fileSchema = fileSchema;
        this.schema = table.schema();
        this.mergeSections = new PaimonMergeSections(table);
        CoreOptions options = table.coreOptions();
        dataEvolution = options.dataEvolutionEnabled();
        lookup = options.changelogProducer() == CoreOptions.ChangelogProducer.LOOKUP;
        ignorePersistedDeletes = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE
                && options.ignoreDelete();
        requiresReduction = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE
                || options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE;
        List<DataField> inputs = mergeInputs(schema, options, readFieldIds);
        readInputs = inputs.stream().map(DataField::id).collect(Collectors.toSet());
        Set<Integer> required = new HashSet<>();
        MergeSupport support = schema.primaryKeys().isEmpty()
                ? MergeSupport.FULL : mergeSupport(schema, options, requiresReduction, inputs, required);
        requiredInputs = Set.copyOf(required);
        // Lookup compaction can leave a premerged value alongside its base. Rust only
        // skips that base when the changelog producer explicitly enables lookup.
        requiresJavaMerge = support == MergeSupport.JAVA || options.snapshotSequenceOrdering()
                || (options.forceLookup() && !lookup);
        List<DataField> reducers = requiresReduction
                ? reducerInputs(schema, options, inputs) : List.of();
        incompatibleRetractions = support == MergeSupport.INSERT_ONLY
                || reducers.stream().anyMatch(field -> requiresJavaRetraction(field, schema.options()));
        // Both merge_map and distinct ROW equality can scan all keys for each entry.
        // Keep the original small merge limits even for insert-only collections.
        quadraticMaps = reducers.stream().anyMatch(field -> comparesMapEntries(field, schema.options()));
        // Java can skip unavailable inputs. Rust would abort the whole split on the first read error.
        tableCompatible = !options.scanIgnoreLostFile() && !options.scanIgnoreCorruptFile()
                && compatibleOptions(schema, reducers);
    }

    private static List<DataField> mergeInputs(TableSchema schema, CoreOptions options, Set<Integer> readFieldIds) {
        // Include hidden ordering and key fields in the physical read. Partial updates validate all groups.
        if (readFieldIds.isEmpty() || options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            return schema.fields();
        }
        Set<String> hidden = new HashSet<>(schema.primaryKeys());
        hidden.addAll(options.sequenceField());
        return schema.fields().stream()
                .filter(field -> readFieldIds.contains(field.id()) || hidden.contains(field.name())).toList();
    }

    private static List<DataField> reducerInputs(TableSchema schema, CoreOptions options, List<DataField> inputs) {
        // Both SDKs use last_value for aggregation sequence fields even when
        // the table default is collect. They still participate in key ordering.
        Set<String> excluded = new HashSet<>(schema.primaryKeys());
        if (options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE) {
            excluded.addAll(options.sequenceField());
        }
        return inputs.stream().filter(field -> !excluded.contains(field.name())).toList();
    }

    private enum MergeSupport {
        FULL, INSERT_ONLY, JAVA
    }

    private static MergeSupport mergeSupport(TableSchema schema, CoreOptions options, boolean reduction,
            List<DataField> inputs, Set<Integer> requiredInputs) {
        Set<String> compared = new HashSet<>(schema.trimmedPrimaryKeys());
        Set<String> sequence = new HashSet<>(options.sequenceField());
        compared.addAll(sequence);
        if (options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            for (String key : schema.options().keySet()) {
                if (key.startsWith("fields.") && key.endsWith(".sequence-group")) {
                    compared.addAll(List.of(sequenceGroupNames(key).split(",")));
                }
            }
        }
        MergeSupport support = MergeSupport.FULL;
        for (DataField field : inputs) {
            // Java reverses the entire nested comparison. Arrow keeps child nulls
            // first in both directions, which can select a different winning row.
            if (sequence.contains(field.name()) && !options.sequenceFieldSortOrderIsAscending()
                    && field.type().is(DataTypeFamily.CONSTRUCTED)) {
                return MergeSupport.JAVA;
            }
            if (compared.contains(field.name()) && needsJavaComparison(field.type())) {
                return MergeSupport.JAVA;
            }
            if (!reduction || !hasRequiredChild(field.type())
                    || (schema.primaryKeys().contains(field.name()) && !sequence.contains(field.name()))) {
                continue;
            }
            // Decoded children are nullable, but synthetic nulls use the declared type.
            // First/last retain a decoded cell even for null input until a retract clears it.
            String function = sequence.contains(field.name()) ? "last_value"
                    : schema.options().getOrDefault("fields." + field.name() + ".aggregate-function",
                            schema.options().get("fields.default-aggregate-function"));
            if (options.mergeEngine() != CoreOptions.MergeEngine.AGGREGATE) {
                return MergeSupport.JAVA;
            }
            // Unlike last_value, primary-key replaces its cell on DELETE too. Ignoring
            // retracts can still leave a key with no decoded cell to supply required children.
            if ("primary-key".equals(function) && !options.fieldAggIgnoreRetract(field.name())) {
                continue;
            }
            support = MergeSupport.INSERT_ONLY;
            if ("first_value".equals(function) || "last_value".equals(function) || "primary-key".equals(function)) {
                continue;
            }
            // Null-skipping reducers need a decoded source cell for every key, even after a rename.
            boolean skipsNulls = function == null || "last_non_null_value".equals(function)
                    || "first_non_null_value".equals(function) || "first_not_null_value".equals(function);
            // Only the contributing file schemas determine whether the parent was required.
            // A later relaxation cannot introduce nulls in an already written file.
            if (!skipsNulls) {
                return MergeSupport.JAVA;
            }
            requiredInputs.add(field.id());
        }
        return support;
    }

    private static String sequenceGroupNames(String key) {
        int end = key.length() - ".sequence-group".length();
        return end > "fields.".length() ? key.substring("fields.".length(), end) : "";
    }

    private static boolean needsJavaComparison(DataType type) {
        // Java canonicalizes NaNs and compares map sizes first. Arrow orders by
        // floating-point bits and compares map entries lexicographically.
        if (type.is(DataTypeFamily.APPROXIMATE_NUMERIC) || type instanceof MapType || type.is(DataTypeRoot.MULTISET)) {
            return true;
        }
        return type.is(DataTypeFamily.CONSTRUCTED) && DataTypeChecks.getNestedTypes(type).stream()
                .anyMatch(PaimonRustReaderExpansion::needsJavaComparison);
    }

    private static boolean hasRequiredChild(DataType type) {
        // FixedSizeList preserves the vector element's declared nullability on both paths.
        if (type.is(DataTypeRoot.VECTOR)) {
            return false;
        }
        // Arrow always marks map and multiset keys required, including on read.
        // Only their descendants can differ between decoded and synthetic cells.
        if (type instanceof MapType map) {
            return hasRequiredChild(map.getKeyType()) || !map.getValueType().isNullable()
                    || hasRequiredChild(map.getValueType());
        }
        if (type instanceof MultisetType multiset) {
            return hasRequiredChild(multiset.getElementType());
        }
        return type.is(DataTypeFamily.CONSTRUCTED) && DataTypeChecks.getNestedTypes(type).stream()
                .anyMatch(child -> !child.isNullable() || hasRequiredChild(child));
    }

    boolean canRead(DataSplit split, boolean merge, boolean audit) {
        if (!tableCompatible) {
            return false;
        }
        // Rust audit skips the lookup wrapper and can omit a lone delete or return a stale sequence.
        if (audit && requiresReduction && (lookup || split.dataFiles().stream()
                .anyMatch(file -> file.deleteRowCount().orElse(-1L) != 0L))) {
            return false;
        }
        int maxFiles = quadraticMaps ? PaimonRustReaderCapabilities.MAX_MERGE_FILES : MAX_MERGE_FILES;
        if (merge && (requiresJavaMerge || split.dataFiles().size() > maxFiles)) {
            return false;
        }
        long rows = 0;
        long bytes = 0;
        boolean retracts = false;
        Set<DataFileMeta> unsupported = null;
        for (DataFileMeta file : split.dataFiles()) {
            // Historical retracts can predate ignore-delete. Java seeds sparse updates
            // from the first such row, while Rust drops it before initializing the merge.
            if (ignorePersistedDeletes && file.deleteRowCount().orElse(-1L) != 0L) {
                return false;
            }
            String format = DataFilePathFactory.formatIdentifier(file.fileName());
            FileSupport source = fileSupport(file.schemaId(), format);
            // A ROW companion can replace the planned decoder at runtime. The SDKs also
            // parse its selection thresholds differently, even on a full scan.
            if (!source.compatible() || (dataEvolution && file.extraFiles().stream()
                    .anyMatch(name -> name.endsWith(".row")))) {
                return false;
            }
            // Rust pads even the losing versions before a merge. Charge the maximum added
            // bytes to the same split budget as the encoded inputs, before multiplying.
            long padding = source.paddingPerRow();
            if (padding > 0) {
                if (file.rowCount() <= 0 || file.rowCount() > (MAX_MERGE_BYTES - bytes) / padding) {
                    return false;
                }
                bytes += file.rowCount() * padding;
            }
            if (merge) {
                if (file.rowCount() <= 0 || file.rowCount() > MAX_MERGE_ROWS - rows
                        || file.fileSize() <= 0 || file.fileSize() > MAX_MERGE_BYTES - bytes) {
                    return false;
                }
                rows += file.rowCount();
                bytes += file.fileSize();
                retracts |= file.deleteRowCount().orElse(-1L) != 0L;
                // Until paimon-rust #1882 reaches our SDK, a pending output row can
                // retain decoded batches from every file across a run of deleted keys.
                if ((retracts || quadraticMaps) && (rows > PaimonRustReaderCapabilities.MAX_MERGE_ROWS
                        || bytes > PaimonRustReaderCapabilities.MAX_MERGE_BYTES)) {
                    return false;
                }
            }
            if (merge && ((incompatibleRetractions && file.deleteRowCount().orElse(-1L) != 0L)
                    || (!requiredInputs.isEmpty() && !source.supplies(requiredInputs.size(), file.writeCols())))) {
                if (unsupported == null) {
                    unsupported = Collections.newSetFromMap(new IdentityHashMap<>());
                }
                unsupported.add(file);
            }
        }
        // A lone version bypasses the reducers, even on DELETE. Resource limits
        // above still apply to the entire split, including non-overlapping files.
        return unsupported == null || mergeSections.reductions(split.dataFiles()).stream()
                .flatMap(List::stream).noneMatch(unsupported::contains);
    }

    private static boolean mayDecodeNullKey(DataType type, boolean avro) {
        // Arrow rejects NULL map keys. ROW, ORC and Avro entry arrays can store them.
        // Native Avro maps encode string keys without a null branch.
        DataType key = type instanceof MapType map ? map.getKeyType()
                : type instanceof MultisetType multiset ? multiset.getElementType() : null;
        if (key != null && key.isNullable() && !(avro && key.is(DataTypeFamily.CHARACTER_STRING))) {
            return true;
        }
        return type.is(DataTypeFamily.CONSTRUCTED) && DataTypeChecks.getNestedTypes(type).stream()
                .anyMatch(child -> mayDecodeNullKey(child, avro));
    }

    private static boolean invalidAvroField(DataField field) {
        // Rust parses the entire Avro header, including unprojected historical fields.
        return !AVRO_FIELD.matcher(field.name()).matches() || invalidAvroType(field.type());
    }

    private static boolean invalidAvroType(DataType type) {
        if (type instanceof RowType row) {
            return row.getFields().stream().anyMatch(PaimonRustReaderExpansion::invalidAvroField);
        }
        return type.is(DataTypeFamily.CONSTRUCTED)
                && DataTypeChecks.getNestedTypes(type).stream().anyMatch(PaimonRustReaderExpansion::invalidAvroType);
    }

    private FileSupport fileSupport(long id, String format) {
        return fileSchemas.computeIfAbsent(new SchemaKey(id, format), this::checkFileSchema);
    }

    private FileSupport checkFileSchema(SchemaKey key) {
        boolean avro = "avro".equalsIgnoreCase(key.format());
        boolean row = "row".equalsIgnoreCase(key.format());
        boolean orc = "orc".equalsIgnoreCase(key.format());
        // One reader decodes the entire split, including current files next to evolved ones.
        // Text readers differ on whitespace, delimiters, typed map keys and local timestamps.
        if (!avro && !row && !orc && !"parquet".equalsIgnoreCase(key.format())) {
            return FileSupport.INCOMPATIBLE;
        }
        try {
            TableSchema source = fileSchema.apply(key.id());
            if (source == null) {
                return FileSupport.INCOMPATIBLE;
            }
            Set<String> names = new HashSet<>();
            for (DataField field : source.fields()) {
                if (avro && invalidAvroField(field)) {
                    return FileSupport.INCOMPATIBLE;
                }
                // ROW decodes the entire physical record, including dropped and unprojected fields.
                if (row && (!PaimonRustReaderCapabilities.hasRustCompatibleTimestamps(field.type())
                        || mayDecodeNullKey(field.type(), false))) {
                    return FileSupport.INCOMPATIBLE;
                }
                // ORC decodes even millisecond timestamps into i64 nanoseconds before casting.
                // Match physical inputs by ID so renames and hidden sequence fields stay covered.
                if (readInputs.contains(field.id()) && (orc || avro)
                        && ((orc && PaimonScanTableResolver.containsTimestampType(field.type()))
                                || mayDecodeNullKey(field.type(), avro))) {
                    return FileSupport.INCOMPATIBLE;
                }
                if (requiredInputs.contains(field.id()) && !field.type().isNullable()) {
                    names.add(field.name());
                }
            }
            CastCheck casts = new CastCheck();
            if (key.id() != schema.id() && PaimonRustReaderCapabilities.hasIncompatibleEvolution(
                    source.fields(), schema.fields(), false, (from, to) -> casts.unsupported(from, to, avro || row))) {
                return FileSupport.INCOMPATIBLE;
            }
            return new FileSupport(true, Set.copyOf(names), casts.paddingPerRow);
        } catch (RuntimeException e) {
            // Failure to establish compatibility must not opt a historical file into Rust.
            return FileSupport.INCOMPATIBLE;
        }
    }

    private static final class CastCheck {
        private long paddingPerRow;

        boolean unsupported(DataType from, DataType to, boolean unorderedMaps) {
            // The schema walk visits changed leaves only and rejects padding inside collections.
            if (to.isAnyOf(DataTypeRoot.CHAR, DataTypeRoot.BINARY)) {
                paddingPerRow += DataTypeChecks.getLength(to);
            }
            return unsupportedCast(from, to, unorderedMaps);
        }
    }

    private static boolean canFormatString(DataType type) {
        // Rust renders every child before checking nulls. Only ROW, ARRAY and MAP
        // have recursive formatters. A VECTOR of supported scalars still fails.
        if (type.isAnyOf(DataTypeRoot.ROW, DataTypeRoot.ARRAY, DataTypeRoot.MAP)) {
            return DataTypeChecks.getNestedTypes(type).stream()
                    .allMatch(PaimonRustReaderExpansion::canFormatString);
        }
        // Java replaces malformed UTF-8 and formats local timestamps in the JVM zone.
        return type.isAnyOf(DataTypeFamily.NUMERIC, DataTypeFamily.CHARACTER_STRING)
                || type.isAnyOf(DataTypeRoot.BOOLEAN, DataTypeRoot.DATE, DataTypeRoot.TIME_WITHOUT_TIME_ZONE,
                        DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE);
    }

    private static boolean unsupportedCast(DataType oldType, DataType newType, boolean unorderedMaps) {
        // Rust casts entire batches before residual filtering or merging. Java can skip
        // malformed text and non-finite decimal inputs in filtered or overwritten rows.
        if (oldType.is(DataTypeFamily.APPROXIMATE_NUMERIC) && newType.is(DataTypeRoot.DECIMAL)) {
            return true;
        }
        if (oldType.is(DataTypeFamily.CHARACTER_STRING)
                && !newType.isAnyOf(DataTypeFamily.CHARACTER_STRING, DataTypeFamily.BINARY_STRING)) {
            return true;
        }
        // Start with executable Java schema changes, then exclude the pinned Rust SDK's
        // missing casts and binary strings that Arrow would reject as invalid UTF-8.
        if (!PaimonRustReaderCapabilities.hasRustCompatibleTimestamps(oldType)
                || !DataTypeCasts.supportsCast(oldType, newType, true)
                || CastExecutors.resolve(oldType, newType) == null) {
            return true;
        }
        return switch (newType.getTypeRoot()) {
            case DECIMAL -> oldType.is(DataTypeRoot.BOOLEAN);
            case INTEGER -> oldType.is(DataTypeFamily.TIMESTAMP);
            // Cross-zone casts use different default time zones in the JVM and native SDK.
            case DATE -> oldType.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
            case TIME_WITHOUT_TIME_ZONE -> oldType.is(DataTypeFamily.CHARACTER_STRING)
                    || oldType.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
            // BIGINT seconds can overflow Arrow microseconds or the BE calendar. Java narrows days.
            case TIMESTAMP_WITHOUT_TIME_ZONE -> oldType.is(DataTypeRoot.BIGINT)
                    || oldType.is(DataTypeRoot.TIME_WITHOUT_TIME_ZONE)
                    || oldType.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> !oldType.is(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
            // Java formats constructed values in full. The Rust BE path can truncate bounded
            // targets. Avro and ROW can also change map order when Java rebuilds the entries.
            case CHAR, VARCHAR -> !canFormatString(oldType)
                    || (oldType.is(DataTypeFamily.CONSTRUCTED)
                            && !VarCharType.STRING_TYPE.equalsIgnoreNullable(newType))
                    || (unorderedMaps && containsMap(oldType));
            default -> false;
        };
    }

    // Java drops trailing empty items. Rust retains them and trims Unicode whitespace,
    // which can silently resolve a different field. Partial updates use exact names in Java.
    private static boolean compatibleNames(String names) {
        if (names == null) {
            return true;
        }
        for (String name : names.split(",", -1)) {
            if (name.isEmpty() || whitespace(name.charAt(0))
                    || whitespace(name.charAt(name.length() - 1))) {
                return false;
            }
        }
        return true;
    }

    private static boolean whitespace(char c) {
        return c <= ' ' || Character.isWhitespace(c) || Character.isSpaceChar(c) || c == 0x85;
    }

    private static boolean requiresJavaRetraction(DataField field, Map<String, String> options) {
        // Both SDKs skip this reducer's retract, even when other fields process the delete.
        if (Boolean.parseBoolean(options.get("fields." + field.name() + ".ignore-retract"))) {
            return false;
        }
        String function = options.getOrDefault("fields." + field.name() + ".aggregate-function",
                options.get("fields.default-aggregate-function"));
        // An empty floating sum must negate +0.0. Array retractions can compare nested
        // maps in entry order (nested_update) or scan every pair of keys (collect).
        return ("sum".equals(function) && field.type().is(DataTypeFamily.APPROXIMATE_NUMERIC))
                || "nested_update".equals(function)
                || ("collect".equals(function) && !isDistinctRow(field.type(), "fields." + field.name(), options));
    }

    private static boolean isDistinctRow(DataType type, String prefix, Map<String, String> options) {
        return type instanceof ArrayType array && array.getElementType() instanceof RowType
                && Boolean.parseBoolean(options.get(prefix + ".distinct"));
    }

    private static boolean comparesMapEntries(DataField field, Map<String, String> options) {
        String prefix = "fields." + field.name();
        String function = options.getOrDefault(prefix + ".aggregate-function",
                options.get("fields.default-aggregate-function"));
        return "merge_map".equals(function) || ("collect".equals(function)
                && isDistinctRow(field.type(), prefix, options) && containsMap(field.type()));
    }

    private static boolean containsMap(DataType type) {
        return type instanceof MapType || type.is(DataTypeRoot.MULTISET)
                || (type.is(DataTypeFamily.CONSTRUCTED) && DataTypeChecks.getNestedTypes(type).stream()
                        .anyMatch(PaimonRustReaderExpansion::containsMap));
    }

    static boolean compatibleOptions(TableSchema schema, List<DataField> inputs) {
        Map<String, String> options = schema.options();
        // Keep the shared scan descriptor intact. Rust parses this flag as a strict boolean.
        String index = options.getOrDefault("parquet.filter.columnindex.enabled", "true");
        if (!"true".equals(index) && !"false".equals(index)) {
            return false;
        }
        CoreOptions.MergeEngine engine = new CoreOptions(options).mergeEngine();
        // Java folds Unicode enum spellings such as dotless i. Rust uses ASCII matching.
        if (!compatibleNames(options.get("sequence.field"))
                || options.getOrDefault("sequence.field.sort-order", "").chars().anyMatch(c -> c > 127)
                || options.getOrDefault("merge-engine", "").chars().anyMatch(c -> c > 127)) {
            return false;
        }
        if (engine != CoreOptions.MergeEngine.AGGREGATE && engine != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            return true;
        }
        Set<String> sequenceFields = new HashSet<>();
        if (engine == CoreOptions.MergeEngine.PARTIAL_UPDATE && !compatibleGroups(schema, sequenceFields)) {
            return false;
        }
        for (DataField field : inputs) {
            if (sequenceFields.contains(field.name())) {
                continue;
            }
            String prefix = "fields." + field.name();
            String function = options.getOrDefault(prefix + ".aggregate-function",
                    options.get("fields.default-aggregate-function"));
            // Rust applies count-limit to collect, prepends out-of-order grouped inputs and
            // keeps scalar distinct values in insertion order. Java does none of these.
            if ("collect".equals(function) && (options.containsKey(prefix + ".count-limit")
                    || !sequenceFields.isEmpty() || (Boolean.parseBoolean(options.get(prefix + ".distinct"))
                            && !isDistinctRow(field.type(), prefix, options)))) {
                return false;
            }
            // Java coalesces NaN keys. Rust compares the original floating-point bits.
            if ("merge_map".equals(function) && field.type() instanceof MapType map
                    && map.getKeyType().is(DataTypeFamily.APPROXIMATE_NUMERIC)) {
                return false;
            }
            if ("nested_update".equals(function) && (options.containsKey(prefix + ".nested-sequence-field")
                    || options.getOrDefault(prefix + ".count-limit", "").chars().anyMatch(c -> c > 127))) {
                return false;
            }
        }
        return true;
    }

    private static boolean compatibleGroups(TableSchema schema, Set<String> sequenceFields) {
        Map<String, String> options = schema.options();
        // Removing records on DELETE also removes UPDATE_BEFORE in Rust, unlike Java.
        // File delete counts cannot distinguish those two row kinds.
        // Java folds Unicode booleans, while the Rust validator only accepts ASCII.
        String remove = options.getOrDefault("partial-update.remove-record-on-delete", "false");
        if (!"false".equalsIgnoreCase(remove) || remove.chars().anyMatch(c -> c > 127)
                || !compatibleNames(options.get("partial-update.remove-record-on-sequence-group"))) {
            return false;
        }
        // Rust revalidates partial updates with partition columns trimmed from the key.
        // Java always exempts them from both default and per-field aggregates.
        for (String partition : schema.partitionKeys()) {
            String function = options.getOrDefault("fields." + partition + ".aggregate-function",
                    options.get("fields.default-aggregate-function"));
            if (function != null && !"last_non_null_value".equals(function)) {
                return false;
            }
        }
        Set<String> fields = new HashSet<>(schema.fieldNames());
        Set<String> protectedFields = new HashSet<>();
        for (String key : options.keySet()) {
            if (!key.startsWith("fields.")) {
                continue;
            }
            // Rust resolves each target literally, including a comma-separated name Java ignores.
            int end = key.lastIndexOf('.');
            if ((key.endsWith(".aggregate-function") || key.endsWith(".list-agg-delimiter")
                    || key.endsWith(".distinct")) && (end <= "fields.".length()
                    || !fields.contains(key.substring("fields.".length(), end)))) {
                return false;
            }
            // Java ignores group sort order and allows shared ordering columns.
            // Rust applies the direction and rejects overlapping groups at open.
            if (key.endsWith(".sequence-group.sort-order")) {
                return false;
            }
            if (key.endsWith(".sequence-group")) {
                String names = sequenceGroupNames(key);
                if (!compatibleNames(names) || !compatibleNames(options.get(key))) {
                    return false;
                }
                protectedFields.addAll(List.of(options.get(key).split(",")));
                for (String name : names.split(",")) {
                    if (!sequenceFields.add(name)) {
                        return false;
                    }
                }
            }
        }
        // A retract clears protected values in Rust, including the ordering field
        // itself if it appears in any group's value list. Java retains its sequence.
        if (sequenceFields.stream().anyMatch(protectedFields::contains)) {
            return false;
        }
        return true;
    }
}
