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


import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableSet;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.function.Supplier;

/** Compatibility checks for the pinned paimon-rust reader, beyond storage capabilities. */
final class PaimonRustReaderCapabilities {
    private static final Set<String> SUPPORTED_AGGREGATE_NAMES = ImmutableSet.of(
            "sum", "product", "min", "max", "last_value", "first_value", "last_non_null_value",
            "first_non_null_value", "first_not_null_value", "bool_and", "bool_or", "listagg", "collect",
            "merge_map", "merge_map_with_keytime", "nested_update", "nested_partial_update",
            "rbm32", "rbm64", "hll_sketch", "theta_sketch", "primary-key");
    // Established merge limits also bound expansions with deletes or quadratic key comparisons.
    static final int MAX_MERGE_FILES = 4;
    static final int MAX_MERGE_ROWS = 1024;
    static final long MAX_MERGE_BYTES = 1024 * 1024;
    private final boolean requiresReduction;
    private final boolean deletionVectors;
    private final FileStoreTable table;
    private final TableSchema schema;
    private final boolean tableCompatible;
    private final List<DataField> nanosInputs;
    private final boolean hasNanos;
    private final Supplier<PaimonRustReaderExpansion> expansion;
    private final Map<Long, FileSchema> fileSchemas = new ConcurrentHashMap<>();

    private record FileSchema(TableSchema schema, boolean compatible) {
    }

    PaimonRustReaderCapabilities(FileStoreTable table) {
        this(table, Set.of());
    }

    PaimonRustReaderCapabilities(FileStoreTable table, Set<Integer> readFieldIds) {
        this.table = table;
        expansion = Suppliers.memoize(() -> new PaimonRustReaderExpansion(table, readFieldIds, this::fileSchema));
        this.schema = table.schema();
        CoreOptions.MergeEngine engine = table.coreOptions().mergeEngine();
        deletionVectors = table.coreOptions().deletionVectorsEnabled();
        requiresReduction = engine == CoreOptions.MergeEngine.PARTIAL_UPDATE
                || engine == CoreOptions.MergeEngine.AGGREGATE;
        this.tableCompatible = schema != null && hasCompatibleSchemaVersion(schema)
                && hasCompatibleAggregates(schema);
        hasNanos = schema != null && !hasRustCompatibleTimestamps(schema.fields());
        nanosInputs = hasNanos ? PaimonRustReaderExpansion.mergeInputs(schema, table.coreOptions(), readFieldIds)
                .stream().filter(field -> !hasRustCompatibleTimestamps(field.type())).toList() : List.of();
    }

    boolean canRead(DataSplit split) {
        return canRead(split, split, false);
    }

    boolean canRead(DataSplit planned, DataSplit split, boolean audit) {
        if (!tableCompatible) {
            return false;
        }
        if (hasNanos && !canReadNanos(split)) {
            return false;
        }
        boolean merge = requiresMerge(split);
        // Neither direct reads nor physical row counts can discard tombstones.
        if (!schema.primaryKeys().isEmpty() && !merge && !split.isStreaming() && split.dataFiles().stream()
                .anyMatch(file -> file.deleteRowCount().orElse(-1L) != 0L)) {
            return false;
        }
        // Normalization can turn a previously ineligible raw snapshot into a small merge.
        // Only a split that already required merging may reuse the original merge limits.
        boolean newMerge = merge && planned != split && !requiresMerge(planned);
        return (!newMerge && withinOriginalLimits(split, merge)) || expansion.get().canRead(split, merge, audit);
    }

    private boolean canReadNanos(DataSplit split) {
        for (DataFileMeta file : split.dataFiles()) {
            // Stats and hidden merge inputs must have exactly the types used to decode them.
            if (file.schemaId() != schema.id()) {
                return false;
            }
            if ("row".equalsIgnoreCase(file.fileFormat())) {
                // Row decodes all fields with checked arithmetic, including unprojected fields.
                if (schema.fields().stream().anyMatch(f -> PaimonScanUtils.containsTimestampLtz(f.type())
                        && !hasRustCompatibleTimestamps(f.type()))) {
                    return false;
                }
                continue;
            }
            if (!"parquet".equalsIgnoreCase(file.fileFormat()) && !"orc".equalsIgnoreCase(file.fileFormat())) {
                return false;
            }
            for (DataField field : nanosInputs) {
                if (!field.type().is(DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE)
                        || schema.partitionKeys().contains(field.name()) || !fitsArrowNanos(file, field)) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean fitsArrowNanos(DataFileMeta file, DataField field) {
        // Java timestamps cover a wider range. INT96 can wrap and ORC can yield NULL before
        // Doris sees the Arrow array. Reserve a day for the ORC writer timezone adjustment.
        List<String> names = file.valueStatsCols() == null ? schema.fieldNames() : file.valueStatsCols();
        int index = names.indexOf(field.name());
        if (index < 0 || file.valueStats() == null) {
            return false;
        }
        BinaryRow min = file.valueStats().minValues();
        BinaryRow max = file.valueStats().maxValues();
        if (min.getFieldCount() != names.size() || max.getFieldCount() != names.size()
                || min.isNullAt(index) || max.isNullAt(index)) {
            return false;
        }
        int precision = DataTypeChecks.getPrecision(field.type());
        Timestamp lower = min.getTimestamp(index, precision);
        Timestamp upper = max.getTimestamp(index, precision);
        long margin = "orc".equalsIgnoreCase(file.fileFormat()) ? 86_400_000L : 0;
        return lower.compareTo(upper) <= 0
                && lower.getMillisecond() >= Long.MIN_VALUE / 1_000_000L + margin
                && upper.getMillisecond() < Long.MAX_VALUE / 1_000_000L - margin;
    }

    private boolean requiresMerge(DataSplit split) {
        // Mirror TableRead::read_pk. Streaming and materialized DV splits bypass sort-merge.
        return !schema.primaryKeys().isEmpty() && !split.isStreaming() && (deletionVectors
                ? !isFullyMaterializedPkDvSplit(split)
                : requiresReduction || !split.rawConvertible());
    }

    private boolean withinOriginalLimits(DataSplit split, boolean merge) {
        if (merge && split.dataFiles().size() > MAX_MERGE_FILES) {
            return false;
        }
        long remainingRows = MAX_MERGE_ROWS;
        long remainingBytes = MAX_MERGE_BYTES;
        for (DataFileMeta file : split.dataFiles()) {
            if (merge) {
                if (file.rowCount() <= 0 || file.rowCount() > remainingRows
                        || file.fileSize() <= 0 || file.fileSize() > remainingBytes) {
                    return false;
                }
                remainingRows -= file.rowCount();
                remainingBytes -= file.fileSize();
            }
            if (file.schemaId() != schema.id() && !fileSchemas.computeIfAbsent(
                    file.schemaId(), this::loadFileSchema).compatible()) {
                return false;
            }
        }
        return true;
    }

    private TableSchema fileSchema(long id) {
        return id == schema.id() ? schema : fileSchemas.computeIfAbsent(id, this::loadFileSchema).schema();
    }

    private FileSchema loadFileSchema(long id) {
        try {
            TableSchema source = table.schemaManager().schema(id);
            if (source != null && hasCompatibleSchemaVersion(source)) {
                return new FileSchema(source, !hasIncompatibleEvolution(
                        source.fields(), schema.fields(), false, PaimonRustReaderCapabilities::unsupportedCast));
            }
        } catch (RuntimeException e) {
            // A missing historical schema cannot establish compatibility for either path.
        }
        return new FileSchema(null, false);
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

    private static boolean hasCompatibleSchemaVersion(TableSchema schema) {
        // Starting with 0.6, a missing version also restores the historical bucket and ORC defaults.
        return schema.version() >= TableSchema.PAIMON_07_VERSION;
    }

    static boolean hasRustCompatibleTimestamps(List<DataField> fields) {
        return fields.stream().allMatch(field -> hasRustCompatibleTimestamps(field.type()));
    }

    static boolean hasRustCompatibleTimestamps(DataType type) {
        DataTypeRoot root = type.getTypeRoot();
        if (root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                || root == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
            // Higher precision requires a per-file range check or a checked decoder.
            return DataTypeChecks.getPrecision(type) <= 6;
        }
        if (type instanceof RowType) {
            return hasRustCompatibleTimestamps(((RowType) type).getFields());
        }
        if (type instanceof ArrayType) {
            return hasRustCompatibleTimestamps(((ArrayType) type).getElementType());
        }
        if (type instanceof MapType) {
            MapType map = (MapType) type;
            return hasRustCompatibleTimestamps(map.getKeyType())
                    && hasRustCompatibleTimestamps(map.getValueType());
        }
        if (type instanceof MultisetType) {
            return hasRustCompatibleTimestamps(((MultisetType) type).getElementType());
        }
        return true;
    }

    static boolean hasIncompatibleEvolution(List<DataField> oldFields, List<DataField> newFields,
            boolean repeated, BiPredicate<DataType, DataType> unsupported) {
        Map<Integer, DataType> oldTypes = new HashMap<>();
        for (DataField field : oldFields) {
            oldTypes.put(field.id(), field.type());
        }
        for (DataField field : newFields) {
            DataType oldType = oldTypes.get(field.id());
            if (oldType != null && hasIncompatibleEvolution(oldType, field.type(), repeated, unsupported)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasIncompatibleEvolution(DataType oldType, DataType newType,
            boolean repeated, BiPredicate<DataType, DataType> unsupported) {
        if (oldType.equalsIgnoreNullable(newType)) {
            return false;
        }
        if (oldType instanceof RowType && newType instanceof RowType) {
            return hasIncompatibleEvolution(((RowType) oldType).getFields(),
                    ((RowType) newType).getFields(), repeated, unsupported);
        }
        if (oldType instanceof ArrayType && newType instanceof ArrayType) {
            return hasIncompatibleEvolution(((ArrayType) oldType).getElementType(),
                    ((ArrayType) newType).getElementType(), true, unsupported);
        }
        if (oldType instanceof MapType && newType instanceof MapType) {
            MapType oldMap = (MapType) oldType;
            MapType newMap = (MapType) newType;
            return hasIncompatibleEvolution(oldMap.getKeyType(), newMap.getKeyType(), true, unsupported)
                    || hasIncompatibleEvolution(oldMap.getValueType(), newMap.getValueType(), true, unsupported);
        }
        // Rust pads every element before filtering or merging. File rows do not bound the
        // number of elements inside an array or map, even through intermediate ROW fields.
        return (repeated && newType.isAnyOf(DataTypeRoot.CHAR, DataTypeRoot.BINARY))
                || unsupported.test(oldType, newType);
    }

    private static boolean unsupportedCast(DataType oldType, DataType newType) {
        DataTypeRoot oldRoot = oldType.getTypeRoot();
        DataTypeRoot newRoot = newType.getTypeRoot();
        int oldWidth = integerWidth(oldRoot);
        int newWidth = integerWidth(newRoot);
        if (oldWidth > 0) {
            // 0.6 narrows signed integers using Java low-bit truncation at nested leaves too.
            return !(newWidth > 0 || newRoot == DataTypeRoot.FLOAT
                    || newRoot == DataTypeRoot.DOUBLE || newRoot == DataTypeRoot.DECIMAL);
        }
        if (oldRoot == DataTypeRoot.FLOAT && newRoot == DataTypeRoot.DOUBLE) {
            return false;
        }
        if (oldRoot == DataTypeRoot.DECIMAL && newRoot == DataTypeRoot.DECIMAL) {
            return false;
        }
        if ((oldRoot == DataTypeRoot.CHAR || oldRoot == DataTypeRoot.VARCHAR)
                && newRoot == DataTypeRoot.VARCHAR) {
            return DataTypeChecks.getLength(oldType) > DataTypeChecks.getLength(newType);
        }
        if (oldRoot == newRoot && (newRoot == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                || newRoot == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)) {
            int oldPrecision = DataTypeChecks.getPrecision(oldType);
            int newPrecision = DataTypeChecks.getPrecision(newType);
            // Arrow's nanosecond range is narrower than historical millis/micros; Java
            // preserves out-of-range dates while Rust's checked cast turns them into NULL.
            return oldPrecision > newPrecision || (oldPrecision <= 6 && newPrecision > 6);
        }
        // Only established cast equivalence may use Rust. Java's temporal casts use the
        // default zone; its string casts format/pad values.
        // Arrow differs there, in decimal rounding, and in supported
        // constructed casts. This allowlist applies at every nested leaf and map key.
        return true;
    }

    private static int integerWidth(DataTypeRoot type) {
        switch (type) {
            case TINYINT:
                return 8;
            case SMALLINT:
                return 16;
            case INTEGER:
                return 32;
            case BIGINT:
                return 64;
            default:
                return 0;
        }
    }

    static boolean hasCompatibleAggregates(TableSchema schema) {
        Map<String, String> options = schema.options();
        CoreOptions.MergeEngine engine = new CoreOptions(options).mergeEngine();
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
        // Aggregation assigns last_value to sequence fields before applying defaults.
        Set<String> sequenceFields = new HashSet<>();
        if (engine == CoreOptions.MergeEngine.AGGREGATE) {
            sequenceFields.addAll(new CoreOptions(options).sequenceField());
        }
        if (engine == CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            for (String key : options.keySet()) {
                if (key.startsWith("fields.") && key.endsWith(".sequence-group")) {
                    sequenceFields.addAll(Arrays.asList(key.substring("fields.".length(),
                            key.length() - ".sequence-group".length()).split(",")));
                }
            }
        }
        // An accepted function name can still be invalid for the effective field type.
        for (DataField field : schema.fields()) {
            if (schema.primaryKeys().contains(field.name()) || sequenceFields.contains(field.name())) {
                continue;
            }
            String function = options.get("fields." + field.name() + ".aggregate-function");
            // Partial-update applies the default too, except to keys and sequence fields.
            // A field override must win before checking the effective function's type support.
            if (function == null) {
                function = options.get("fields.default-aggregate-function");
            }
            if (function != null && !supportsAggregate(function, field.type(), options, "fields." + field.name())) {
                return false;
            }
        }
        return true;
    }

    private static boolean supportsAggregate(String function, DataType type, Map<String, String> options,
            String prefix) {
        DataTypeRoot root = type.getTypeRoot();
        switch (function) {
            case "sum":
                // Integer overflow follows Java in 0.6. Compact decimals still differ when an
                // intermediate sum exceeds declared precision and a later value brings it back.
                return integerWidth(root) != 0 || root == DataTypeRoot.FLOAT || root == DataTypeRoot.DOUBLE
                        || (type instanceof DecimalType && ((DecimalType) type).getPrecision() > 18);
            case "product":
                return integerWidth(root) != 0 || root == DataTypeRoot.FLOAT || root == DataTypeRoot.DOUBLE;
            case "collect":
                return type instanceof ArrayType;
            case "merge_map":
                return type instanceof MapType;
            case "merge_map_with_keytime":
                // Java compares timestamps as UTF-16 strings. Rust compares UTF-8 bytes, which
                // can reverse the winner for supplementary characters even with a named ts-field.
                return false;
            case "nested_update":
                // Keyed reductions enumerate different hash maps in Java and Rust. Array order
                // is observable through subscripts, including when one nested key is null.
                return !options.containsKey(prefix + ".nested-key") && type instanceof ArrayType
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
                return integerWidth(root) != 0 || root == DataTypeRoot.FLOAT || root == DataTypeRoot.DOUBLE
                        || root == DataTypeRoot.DECIMAL || root == DataTypeRoot.DATE
                        || root == DataTypeRoot.TIME_WITHOUT_TIME_ZONE
                        || root == DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE
                        || root == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE
                        || root == DataTypeRoot.BOOLEAN || root == DataTypeRoot.BINARY
                        || root == DataTypeRoot.VARBINARY || root == DataTypeRoot.CHAR || root == DataTypeRoot.VARCHAR;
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
