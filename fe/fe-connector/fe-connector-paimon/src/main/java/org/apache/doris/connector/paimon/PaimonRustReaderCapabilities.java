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

import com.google.common.collect.ImmutableSet;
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
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Compatibility checks for the pinned paimon-rust reader, beyond storage capabilities. */
final class PaimonRustReaderCapabilities {
    private static final Pattern AVRO_FIELD = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    // Rust primes a decoded batch per run. Use its DV stream ceiling for all merges
    // and retain a backstop for legacy writers that reported zero even for retracts.
    private static final int MAX_MERGE_FILES = 256;
    private static final int MAX_MERGE_ROWS = 64 * 1024;
    private static final int MAX_MERGE_BYTES = 64 * 1024 * 1024;
    private static final int MAX_SMALL_MERGE_FILES = 4;
    private static final int MAX_SMALL_MERGE_ROWS = 1024;
    private static final int MAX_SMALL_MERGE_BYTES = 1024 * 1024;
    private static final Set<String> SUPPORTED_AGGREGATE_NAMES = ImmutableSet.of(
            "sum", "product", "min", "max", "last_value", "first_value", "last_non_null_value",
            "first_non_null_value", "first_not_null_value", "bool_and", "bool_or", "listagg", "collect",
            "merge_map", "merge_map_with_keytime", "nested_update", "nested_partial_update",
            "rbm32", "rbm64", "hll_sketch", "theta_sketch", "primary-key");
    private final FileStoreTable table;
    private final TableSchema schema;
    private final PaimonMergeSections mergeSections;
    private final boolean tableCompatible;
    private final boolean deletionVectors;
    private final boolean requiresReduction;
    private final boolean incompatibleRetractions;
    private final Set<Integer> readInputs;
    private final Set<Integer> requiredInputs;
    private final boolean nestedMerge;
    private final boolean quadraticMaps;
    private final boolean requiresJavaMerge;
    private final boolean ignorePersistedDeletes;
    private final Map<SchemaKey, FileSupport> fileSchemas = new ConcurrentHashMap<>();

    // A single schema can have files in multiple formats after a file.format change.
    private record SchemaKey(long id, String format) {
    }

    private record FileSupport(boolean compatible, boolean smallMergeTypes, Set<String> requiredNames) {
        private static final FileSupport INCOMPATIBLE = new FileSupport(false, false, Set.of());

        boolean supplies(int count, List<String> writeCols) {
            return requiredNames.size() == count
                    && (writeCols == null || new HashSet<>(writeCols).containsAll(requiredNames));
        }
    }

    PaimonRustReaderCapabilities(FileStoreTable table) {
        this(table, Set.of());
    }

    PaimonRustReaderCapabilities(FileStoreTable table, Set<Integer> readFieldIds) {
        this.table = table;
        this.schema = table.schema();
        this.mergeSections = new PaimonMergeSections(table);
        CoreOptions options = table.coreOptions();
        deletionVectors = options.deletionVectorsEnabled();
        ignorePersistedDeletes = options.ignoreDelete()
                && (options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
                        || options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE);
        requiresReduction = options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE
                || options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE;
        List<DataField> inputs = mergeInputs(schema, options, readFieldIds);
        readInputs = inputs.stream().map(DataField::id).collect(Collectors.toSet());
        Set<Integer> required = new HashSet<>();
        MergeSupport support = schema == null || schema.primaryKeys().isEmpty()
                ? MergeSupport.FULL : mergeSupport(schema, options, requiresReduction, inputs, required);
        requiredInputs = Set.copyOf(required);
        // Lookup compaction can leave a premerged value alongside its base. Rust only
        // skips that base when the changelog producer explicitly enables lookup.
        boolean unsupportedOrder = options.snapshotSequenceOrdering()
                || (options.forceLookup() && options.changelogProducer() != CoreOptions.ChangelogProducer.LOOKUP);
        requiresJavaMerge = unsupportedOrder || support == MergeSupport.JAVA;
        List<DataField> reducers = requiresReduction && schema != null
                ? reducerInputs(schema, options, inputs) : List.of();
        incompatibleRetractions = support == MergeSupport.INSERT_ONLY
                || reducers.stream().anyMatch(field -> requiresJavaRetraction(field, schema.options()));
        // Both merge_map and distinct ROW equality can scan all keys for each entry.
        // Keep the original small merge limits even for insert-only collections.
        quadraticMaps = reducers.stream().anyMatch(field -> comparesMapEntries(field, schema.options()));
        boolean supported = schema != null && hasCompatibleSchemaVersion(schema)
                && hasRustCompatibleTimestamps(schema.fields());
        this.tableCompatible = supported && hasCompatibleAggregates(schema, reducers);
        nestedMerge = supported && !schema.primaryKeys().isEmpty() && !unsupportedOrder
                && inputs.stream().anyMatch(field -> needsNestedMerge(field, options))
                && inputs.stream().noneMatch(field -> hasRequiredChild(field.type()))
                && reducers.stream().noneMatch(field -> requiresJavaRetraction(field, schema.options())
                        && !needsNestedMerge(field, options))
                && hasCompatibleAggregates(schema, reducerInputs(schema, options, schema.fields()), true);
    }

    private static List<DataField> mergeInputs(TableSchema schema, CoreOptions options, Set<Integer> readFieldIds) {
        // Include hidden ordering and key fields in the physical read. Partial updates validate all groups.
        if (schema == null) {
            return List.of();
        }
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
                .anyMatch(PaimonRustReaderCapabilities::needsJavaComparison);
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

    private static boolean needsNestedMerge(DataField field, CoreOptions options) {
        if (!field.type().is(DataTypeFamily.CONSTRUCTED)) {
            return false;
        }
        if (options.sequenceField().contains(field.name())) {
            return true;
        }
        if (options.mergeEngine() != CoreOptions.MergeEngine.AGGREGATE
                && options.mergeEngine() != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            return false;
        }
        Map<String, String> config = options.toMap();
        String function = config.getOrDefault("fields." + field.name() + ".aggregate-function",
                config.getOrDefault("fields.default-aggregate-function", "last_non_null_value"));
        if ("merge_map".equals(function) && field.type() instanceof MapType map) {
            return map.getKeyType().is(DataTypeFamily.CONSTRUCTED);
        }
        return containsRow(field.type());
    }

    private static boolean containsRow(DataType type) {
        return type instanceof RowType || (type.is(DataTypeFamily.CONSTRUCTED)
                && DataTypeChecks.getNestedTypes(type).stream().anyMatch(PaimonRustReaderCapabilities::containsRow));
    }

    // Keep established small nested merges on Rust. JNI prunes comparison fields before
    // merging and can change the winner, collapse distinct elements or lose parent nullness.
    boolean canReadSmallNestedMerge(DataSplit split) {
        if (!nestedMerge || split.isStreaming() || split.dataFiles().size() > MAX_SMALL_MERGE_FILES
                || (deletionVectors ? PaimonRustReaderSelector.isFullyMaterializedPkDvSplit(split)
                        : !requiresReduction && split.rawConvertible())) {
            return false;
        }
        long rows = MAX_SMALL_MERGE_ROWS;
        long bytes = MAX_SMALL_MERGE_BYTES;
        for (DataFileMeta file : split.dataFiles()) {
            if (file.rowCount() <= 0 || file.rowCount() > rows || file.fileSize() <= 0 || file.fileSize() > bytes
                    || (ignorePersistedDeletes && file.deleteRowCount().orElse(-1L) != 0L)) {
                return false;
            }
            String format = DataFilePathFactory.formatIdentifier(file.fileName());
            if (!fileSupport(file.schemaId(), format).smallMergeTypes()) {
                return false;
            }
            rows -= file.rowCount();
            bytes -= file.fileSize();
        }
        return true;
    }

    boolean canRead(DataSplit split) {
        return canReadExpanded(split) || canReadSmallNestedMerge(split);
    }

    private boolean canReadExpanded(DataSplit split) {
        if (!tableCompatible) {
            return false;
        }
        // Mirror TableRead::read_pk. Materialized DV snapshots and streaming
        // splits do not open a merge cursor for each run.
        boolean merge = !split.isStreaming() && !schema.primaryKeys().isEmpty() && (deletionVectors
                ? !PaimonRustReaderSelector.isFullyMaterializedPkDvSplit(split)
                : requiresReduction || !split.rawConvertible()
                        // Audit reads preserve the raw flag but the SDK still merges unknown deletes.
                        || split.dataFiles().stream().anyMatch(file -> file.deleteRowCount().orElse(-1L) != 0L));
        if (merge && (requiresJavaMerge
                || split.dataFiles().size() > (quadraticMaps ? MAX_SMALL_MERGE_FILES : MAX_MERGE_FILES))) {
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
                if ((retracts || quadraticMaps) && (rows > MAX_SMALL_MERGE_ROWS || bytes > MAX_SMALL_MERGE_BYTES)) {
                    return false;
                }
            }
            // Rust and Java text parsers disagree on whitespace, delimiter aliases, typed
            // map keys and local timestamps. Do not expand merges or evolution to these files.
            String format = DataFilePathFactory.formatIdentifier(file.fileName());
            if ((merge || file.schemaId() != schema.id()) && ("csv".equalsIgnoreCase(format)
                    || "json".equalsIgnoreCase(format) || "text".equalsIgnoreCase(format))) {
                return false;
            }
            FileSupport source = fileSupport(file.schemaId(), format);
            // Sparse data-evolution reads can switch to a ROW sidecar after split planning.
            boolean rowSidecar = !file.extraFiles().isEmpty() && table.coreOptions().dataEvolutionEnabled()
                    && file.extraFiles().stream().anyMatch(name -> name.endsWith(".row"));
            if (!source.compatible() || (rowSidecar && !fileSupport(file.schemaId(), "row").compatible())) {
                return false;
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
            return row.getFields().stream().anyMatch(PaimonRustReaderCapabilities::invalidAvroField);
        }
        return type.is(DataTypeFamily.CONSTRUCTED)
                && DataTypeChecks.getNestedTypes(type).stream().anyMatch(PaimonRustReaderCapabilities::invalidAvroType);
    }

    private FileSupport fileSupport(long id, String format) {
        return fileSchemas.computeIfAbsent(new SchemaKey(id, format), this::checkFileSchema);
    }

    private FileSupport checkFileSchema(SchemaKey key) {
        boolean avro = "avro".equalsIgnoreCase(key.format());
        boolean row = "row".equalsIgnoreCase(key.format());
        boolean orc = "orc".equalsIgnoreCase(key.format());
        try {
            TableSchema source = schema;
            if (key.id() != schema.id()) {
                source = table.schemaManager().schema(key.id());
                if (source == null || !hasCompatibleSchemaVersion(source)) {
                    return FileSupport.INCOMPATIBLE;
                }
            }
            Set<String> names = new HashSet<>();
            for (DataField field : source.fields()) {
                if (avro && invalidAvroField(field)) {
                    return FileSupport.INCOMPATIBLE;
                }
                // ROW decodes the entire physical record, including dropped and unprojected fields.
                if (row && (!hasRustCompatibleTimestamps(field.type()) || mayDecodeNullKey(field.type(), false))) {
                    return FileSupport.INCOMPATIBLE;
                }
                // ORC decodes even millisecond timestamps into i64 nanoseconds before casting.
                // Match physical inputs by ID so renames and hidden sequence fields stay covered.
                if (readInputs.contains(field.id()) && (orc || avro)
                        && ((orc && PaimonScanPlanProvider.containsTimestampType(field.type()))
                                || mayDecodeNullKey(field.type(), avro))) {
                    return FileSupport.INCOMPATIBLE;
                }
                if (requiredInputs.contains(field.id()) && !field.type().isNullable()) {
                    names.add(field.name());
                }
            }
            boolean current = key.id() == schema.id();
            boolean compatible = current || !hasIncompatibleEvolution(source.fields(), schema.fields(),
                    avro || row ? Evolution.UNORDERED_MAPS : Evolution.ORDERED_MAPS);
            boolean smallMergeTypes = nestedMerge && (current || !hasIncompatibleEvolution(
                    source.fields(), schema.fields(), Evolution.SMALL_MERGE));
            return new FileSupport(compatible, smallMergeTypes, Set.copyOf(names));
        } catch (RuntimeException e) {
            // Failure to establish compatibility must not opt a historical file into Rust.
            return FileSupport.INCOMPATIBLE;
        }
    }

    private static boolean hasCompatibleSchemaVersion(TableSchema schema) {
        // Starting with 0.6, a missing version also restores the historical bucket and ORC defaults.
        return schema.version() >= TableSchema.PAIMON_07_VERSION;
    }

    static boolean hasRustCompatibleTimestamps(List<DataField> fields) {
        return fields.stream().allMatch(field -> hasRustCompatibleTimestamps(field.type()));
    }

    private static boolean hasRustCompatibleTimestamps(DataType type) {
        if (type.is(DataTypeFamily.TIMESTAMP)) {
            // Arrow's nanosecond representation cannot cover the date range that Java Paimon
            // supports. Keep precision 7-9 on JNI even when the file uses the current schema.
            return DataTypeChecks.getPrecision(type) <= 6;
        }
        return !type.is(DataTypeFamily.CONSTRUCTED) || DataTypeChecks.getNestedTypes(type).stream()
                .allMatch(PaimonRustReaderCapabilities::hasRustCompatibleTimestamps);
    }

    private static boolean canFormatString(DataType type) {
        // Rust renders every child before checking nulls. Only ROW, ARRAY and MAP
        // have recursive formatters. A VECTOR of supported scalars still fails.
        if (type.isAnyOf(DataTypeRoot.ROW, DataTypeRoot.ARRAY, DataTypeRoot.MAP)) {
            return DataTypeChecks.getNestedTypes(type).stream()
                    .allMatch(PaimonRustReaderCapabilities::canFormatString);
        }
        // Java replaces malformed UTF-8 and formats local timestamps in the JVM zone.
        return type.isAnyOf(DataTypeFamily.NUMERIC, DataTypeFamily.CHARACTER_STRING)
                || type.isAnyOf(DataTypeRoot.BOOLEAN, DataTypeRoot.DATE, DataTypeRoot.TIME_WITHOUT_TIME_ZONE,
                        DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE);
    }

    private enum Evolution {
        SMALL_MERGE, ORDERED_MAPS, UNORDERED_MAPS
    }

    private static boolean hasIncompatibleEvolution(List<DataField> oldFields, List<DataField> newFields,
            Evolution mode) {
        Map<Integer, DataType> oldTypes = new HashMap<>();
        for (DataField field : oldFields) {
            oldTypes.put(field.id(), field.type());
        }
        for (DataField field : newFields) {
            DataType oldType = oldTypes.get(field.id());
            if (oldType != null && hasIncompatibleEvolution(oldType, field.type(), mode)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasIncompatibleEvolution(DataType oldType, DataType newType, Evolution mode) {
        if (oldType.equalsIgnoreNullable(newType)) {
            return false;
        }
        if (oldType instanceof RowType && newType instanceof RowType) {
            return hasIncompatibleEvolution(((RowType) oldType).getFields(),
                    ((RowType) newType).getFields(), mode);
        }
        if (oldType instanceof ArrayType && newType instanceof ArrayType) {
            return hasIncompatibleEvolution(((ArrayType) oldType).getElementType(),
                    ((ArrayType) newType).getElementType(), mode);
        }
        if (oldType instanceof MapType && newType instanceof MapType) {
            MapType oldMap = (MapType) oldType;
            MapType newMap = (MapType) newType;
            return hasIncompatibleEvolution(oldMap.getKeyType(), newMap.getKeyType(), mode)
                    || hasIncompatibleEvolution(oldMap.getValueType(), newMap.getValueType(), mode);
        }
        // Projecting a nested field must not opt a new conversion into a small merge.
        if (mode == Evolution.SMALL_MERGE) {
            if (oldType.is(DataTypeFamily.INTEGER_NUMERIC)) {
                return !newType.is(DataTypeFamily.NUMERIC);
            }
            if (oldType.is(DataTypeFamily.CHARACTER_STRING) && newType.is(DataTypeRoot.VARCHAR)) {
                return DataTypeChecks.getLength(oldType) > DataTypeChecks.getLength(newType);
            }
            if (oldType.is(DataTypeFamily.TIMESTAMP) && newType.is(oldType.getTypeRoot())) {
                return DataTypeChecks.getPrecision(oldType) > DataTypeChecks.getPrecision(newType);
            }
            return !(oldType.is(DataTypeRoot.FLOAT) && newType.is(DataTypeRoot.DOUBLE))
                    && !(oldType.is(DataTypeRoot.DECIMAL) && newType.is(DataTypeRoot.DECIMAL));
        }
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
        if (!hasRustCompatibleTimestamps(oldType) || !DataTypeCasts.supportsCast(oldType, newType, true)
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
            // Java Avro and ROW rebuild maps in hash order. Rust keeps serialized order.
            // That difference becomes observable when formatting a map or its parent.
            case CHAR, VARCHAR -> !canFormatString(oldType)
                    || (mode == Evolution.UNORDERED_MAPS && containsMap(oldType));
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
                        .anyMatch(PaimonRustReaderCapabilities::containsMap));
    }

    static TableSchema scanSchema(TableSchema schema) {
        Map<String, String> options = schema.options();
        String columnIndex = "parquet.filter.columnindex.enabled";
        if (!options.containsKey(columnIndex)
                && options.keySet().stream().noneMatch(k -> k.endsWith(".count-limit"))) {
            return schema;
        }
        Map<String, String> scan = new HashMap<>(options);
        // Parquet Java accepts values such as 0 as false. Rust requires a literal boolean.
        scan.computeIfPresent(columnIndex, (key, value) -> Boolean.toString(Boolean.parseBoolean(value)));
        // Java applies count-limit to nested_update only. Rust also truncates
        // collect, so remove the limit only for that reducer in the scan descriptor.
        for (DataField field : schema.fields()) {
            String prefix = "fields." + field.name();
            if ("collect".equals(options.getOrDefault(prefix + ".aggregate-function",
                    options.get("fields.default-aggregate-function")))) {
                scan.remove(prefix + ".count-limit");
            }
        }
        return schema.copy(scan);
    }

    static boolean hasCompatibleAggregates(TableSchema schema) {
        CoreOptions options = new CoreOptions(schema.options());
        return hasCompatibleAggregates(schema, reducerInputs(schema, options, schema.fields()));
    }

    private static boolean hasCompatibleAggregates(TableSchema schema, List<DataField> inputs) {
        return hasCompatibleAggregates(schema, inputs, false);
    }

    private static boolean hasCompatibleAggregates(TableSchema schema, List<DataField> inputs, boolean small) {
        Map<String, String> options = schema.options();
        CoreOptions.MergeEngine engine = new CoreOptions(options).mergeEngine();
        // Java folds Unicode enum spellings such as dotless i. Rust uses ASCII matching.
        if (!small && (!compatibleNames(options.get("sequence.field"))
                || options.getOrDefault("sequence.field.sort-order", "").chars().anyMatch(c -> c > 127)
                || options.getOrDefault("merge-engine", "").chars().anyMatch(c -> c > 127))) {
            return false;
        }
        if (engine != CoreOptions.MergeEngine.AGGREGATE && engine != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            return true;
        }
        // Rust validates every configured name before resolving overrides or excluding keys
        // and sequence fields. Java may accept an unused SPI function that Rust cannot open.
        for (Map.Entry<String, String> option : options.entrySet()) {
            String key = option.getKey();
            if (("fields.default-aggregate-function".equals(key)
                    || (key.startsWith("fields.") && key.endsWith(".aggregate-function")))
                    && !SUPPORTED_AGGREGATE_NAMES.contains(option.getValue())) {
                return false;
            }
        }
        Set<String> sequenceFields = new HashSet<>();
        if (engine == CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            if (small) {
                options.keySet().stream().filter(k -> k.startsWith("fields.") && k.endsWith(".sequence-group"))
                        .forEach(k -> sequenceFields.addAll(List.of(sequenceGroupNames(k).split(","))));
            } else if (!compatibleGroups(schema, sequenceFields)) {
                return false;
            }
        }

        // An accepted function name can still be invalid for the effective field type.
        for (DataField field : inputs) {
            if (sequenceFields.contains(field.name())) {
                continue;
            }
            String function = options.get("fields." + field.name() + ".aggregate-function");
            // Partial-update applies the default too, except to keys and sequence fields.
            // A field override must win before checking the effective function's type support.
            if (function == null) {
                function = options.get("fields.default-aggregate-function");
            }
            // Grouped partial updates append older values in Java, but Rust prepends them.
            if (!small && "collect".equals(function) && engine == CoreOptions.MergeEngine.PARTIAL_UPDATE
                    && !sequenceFields.isEmpty()) {
                return false;
            }
            if (function != null
                    && !supportsAggregate(function, field.type(), options, "fields." + field.name(), small)) {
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

    private static boolean supportsAggregate(String function, DataType type, Map<String, String> options,
            String prefix, boolean small) {
        DataTypeRoot root = type.getTypeRoot();
        switch (function) {
            case "sum":
                // Integer overflow follows Java in 0.6. Compact decimals still differ when an
                // intermediate sum exceeds declared precision and a later value brings it back.
                return type.isAnyOf(DataTypeFamily.INTEGER_NUMERIC, DataTypeFamily.APPROXIMATE_NUMERIC)
                        || (type instanceof DecimalType && ((DecimalType) type).getPrecision() > 18);
            case "product":
                return type.isAnyOf(DataTypeFamily.INTEGER_NUMERIC, DataTypeFamily.APPROXIMATE_NUMERIC);
            case "collect":
                // Java's scalar set is unordered and its ROW comparator dereferences
                // prior nulls. Rust uses null-safe Java equality here, not sort order.
                // scanSchema strips count-limit for both forms of collect.
                return type instanceof ArrayType && (small || isDistinctRow(type, prefix, options)
                        || !Boolean.parseBoolean(options.get(prefix + ".distinct")));
            case "merge_map":
                // Java coalesces NaN keys, while Rust compares the original floating-point bits.
                return type instanceof MapType map
                        && (small || !map.getKeyType().is(DataTypeFamily.APPROXIMATE_NUMERIC));
            case "merge_map_with_keytime":
                // Java compares timestamps as UTF-16 strings. Rust compares UTF-8 bytes, which
                // can reverse the winner for supplementary characters even with a named ts-field.
                return false;
            case "nested_update":
                // Keyed reductions enumerate different hash maps in Java and Rust. Array order
                // is observable through subscripts, including when one nested key is null.
                // Java drops trailing empty sequence names and accepts Unicode digits.
                return !options.containsKey(prefix + ".nested-key")
                        && (small || (!options.containsKey(prefix + ".nested-sequence-field")
                                && options.getOrDefault(prefix + ".count-limit", "").chars().allMatch(c -> c < 128)))
                        && type instanceof ArrayType
                        && ((ArrayType) type).getElementType() instanceof RowType;
            case "nested_partial_update":
                // The Java factory requires a nested key for this variant.
                return false;
            case "rbm32":
            case "rbm64":
            case "hll_sketch":
            case "theta_sketch":
                // SQL exposes union bytes. Rust 0.6 differs on bitmap encoding and mixed HLL
                // precision, and rejects compressed Theta sketches accepted by Java.
                return false;
            case "min":
            case "max":
                return root == DataTypeRoot.BOOLEAN || type.isAnyOf(DataTypeFamily.NUMERIC, DataTypeFamily.DATETIME,
                        DataTypeFamily.BINARY_STRING, DataTypeFamily.CHARACTER_STRING);
            case "bool_and":
            case "bool_or":
                return root == DataTypeRoot.BOOLEAN;
            case "listagg":
                return type instanceof VarCharType && ((VarCharType) type).getLength() == Integer.MAX_VALUE;
            case "primary-key":
            case "last_value":
            case "first_value":
            case "last_non_null_value":
            case "first_non_null_value":
            case "first_not_null_value":
                return true;
            default:
                return false;
        }
    }
}
