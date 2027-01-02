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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.thrift.TDeltaLakeColumnMappingMode;
import org.apache.doris.thrift.TDeltaLakeColumnStats;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeTableSink;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TSchema;
import org.apache.doris.thrift.schema.external.TStructField;

import io.delta.kernel.Snapshot;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Binds Doris file columns, partition values and statistics to one Delta schema. */
final class DeltaLakeWriteSchema {
    private static final String NUM_INDEXED = "delta.dataSkippingNumIndexedCols";
    private static final String STATS_COLUMNS = "delta.dataSkippingStatsColumns";
    private static final String PREFIX_LENGTH = "delta.dataSkippingStringPrefixLength";
    private static final Pattern COLUMN_PART = Pattern.compile(
            "\\s*+(`(?:[^`]|``)*+`|[\\p{L}\\p{N}_]+)\\s*+([.,]|$)");
    private static final Column ROOT = new Column(new String[0]);

    private record Leaf(Column logical, Column physical, DataType type) {
        String wirePath() {
            return String.join(".", physical.getNames());
        }

        boolean hasBounds() {
            return !(type instanceof BinaryType || type instanceof VariantType || DeltaLakeCollations.nonBinary(type));
        }
    }

    private final StructType logicalSchema;
    private final TDeltaLakeColumnMappingMode mode;
    private final TSchema fileSchema;
    private final List<String> partitions;
    private final List<Integer> partitionIndices;
    private final List<String> physicalPartitions;
    private final boolean materialized;
    private final boolean collect;
    private final int prefixLength;
    private final Map<String, Leaf> indexed;

    static DeltaLakeWriteSchema from(Snapshot snapshot) {
        return new DeltaLakeWriteSchema(snapshot.getSchema(), DeltaLakeSchemaBuilder.columnMappingMode(snapshot),
                snapshot.getPartitionColumnNames(), DeltaKernelCompat.materializesPartitionColumns(snapshot),
                snapshot.getTableProperties());
    }

    DeltaLakeWriteSchema(StructType logicalSchema, TDeltaLakeColumnMappingMode mode, List<String> partitions,
            boolean materialized, Map<String, String> properties) {
        this.logicalSchema = logicalSchema;
        this.mode = mode;
        this.fileSchema = DeltaLakeSchemaBuilder.writeSchema(logicalSchema, mode);
        this.partitions = DeltaLakePartitionValues.fields(logicalSchema, partitions).stream()
                .map(StructField::getName).toList();
        this.partitionIndices = this.partitions.stream().map(logicalSchema::indexOf).toList();
        this.physicalPartitions = partitionIndices.stream()
                .map(i -> fileSchema.getRootField().getFields().get(i).getFieldPtr().getName()).toList();
        this.materialized = materialized;
        this.prefixLength = intProperty(property(properties, PREFIX_LENGTH), PREFIX_LENGTH, 32);
        if (prefixLength < 0) {
            throw new DorisConnectorException(PREFIX_LENGTH + " must be non-negative");
        }

        String explicit = property(properties, STATS_COLUMNS);
        String indexedLimit = property(properties, NUM_INDEXED);
        int limit = explicit == null ? intProperty(indexedLimit, NUM_INDEXED, 32) : -1;
        collect = explicit != null || limit != 0;
        List<Leaf> leaves = new ArrayList<>();
        // AddFile.partitionValues already describes these columns. Even when written to Parquet,
        // they must not consume the dataSkippingNumIndexedCols budget of the data columns.
        collectLeaves(logicalSchema, fileSchema.getRootField(), ROOT, ROOT, Set.copyOf(this.partitions), leaves);
        indexed = new LinkedHashMap<>();
        Set<String> ambiguous = new HashSet<>();
        Set<String> seen = new HashSet<>();
        for (Leaf leaf : leaves) {
            if (!seen.add(leaf.wirePath())) {
                ambiguous.add(leaf.wirePath());
            }
        }
        List<Column> requested = explicit == null ? List.of() : parseColumns(explicit);
        for (int i = 0; i < leaves.size() && (limit < 0 || i < limit); i++) {
            Leaf leaf = leaves.get(i);
            // A collection consumes one indexed leaf slot, but its repeated Parquet values cannot
            // give a row-level null count or bounds. Only structs are expanded by Delta.
            if (leaf.type() instanceof ArrayType || leaf.type() instanceof MapType) {
                continue;
            }
            // BE's dot-delimited wire key cannot distinguish a flat `a.b` from `a`.`b`.
            if (!ambiguous.contains(leaf.wirePath()) && (explicit == null || requested.stream()
                    .anyMatch(name -> prefixOf(name, leaf.logical())))) {
                indexed.put(leaf.wirePath(), leaf);
            }
        }
    }

    /** Use exactly the same projected physical paths as the BE sink, including explicit stats selectors. */
    void requireClusteringStats(List<Column> physicalColumns) {
        for (Column key : physicalColumns) {
            Leaf leaf = indexed.get(String.join(".", key.getNames()));
            if (leaf == null || !leaf.physical().equals(key) || !leaf.hasBounds()) {
                throw new DorisConnectorException("Delta statistics configuration excludes clustering column " + key);
            }
        }
    }

    boolean materializesPartitionColumns() {
        return materialized;
    }

    void configure(TDeltaLakeTableSink sink) {
        sink.setWriteSchema(fileSchema);
        sink.setColumnMappingMode(mode);
        sink.setPartitionColumnIndices(partitionIndices);
        sink.setPartitionColumnLogicalNames(partitions);
        sink.setPartitionColumnPhysicalNames(physicalPartitions);
        sink.setMaterializePartitionColumns(materialized);
        sink.setCollectColumnStats(collect);
        sink.setStatsNullCountPaths(List.copyOf(indexed.keySet()));
        sink.setStatsMinMaxPaths(indexed.values().stream().filter(Leaf::hasBounds).map(Leaf::wirePath).toList());
        sink.setStatsStringPrefixLength(prefixLength);
    }

    private static void collectLeaves(StructType logical, TStructField physical, Column logicalParent,
            Column physicalParent, Set<String> excluded, List<Leaf> leaves) {
        for (int i = 0; i < logical.length(); i++) {
            StructField field = logical.at(i);
            if (excluded.contains(field.getName())) {
                continue;
            }
            TField thrift = physical.getFields().get(i).getFieldPtr();
            Column name = logicalParent.appendNestedField(field.getName());
            Column key = physicalParent.appendNestedField(thrift.getName());
            if (field.getDataType() instanceof StructType struct) {
                collectLeaves(struct, thrift.getNestedField().getStructField(), name, key, Set.of(), leaves);
            } else {
                leaves.add(new Leaf(name, key, field.getDataType()));
            }
        }
    }

    private static String property(Map<String, String> properties, String key) {
        String value = null;
        boolean found = false;
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (key.equalsIgnoreCase(entry.getKey())) {
                if (found) {
                    throw new DorisConnectorException("Duplicate Delta statistics property: " + key);
                }
                found = true;
                value = entry.getValue();
            }
        }
        return value;
    }

    private static int intProperty(String text, String key, int defaultValue) {
        try {
            return text == null ? defaultValue : Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            throw new DorisConnectorException("Invalid integer for " + key + ": " + text, e);
        }
    }

    // Kernel 4.4.1 recognizes this property but does not parse it. Match logical identifiers before
    // converting to physical keys; a quoted `a.b` is one name and `p`.`a``b` has two components.
    private static List<Column> parseColumns(String text) {
        List<Column> result = new ArrayList<>();
        if (text.isBlank()) {
            return result;
        }
        Matcher matcher = COLUMN_PART.matcher(text);
        List<String> path = new ArrayList<>();
        int start = 0;
        while (start < text.length()) {
            if (!matcher.region(start, text.length()).lookingAt()) {
                throw new DorisConnectorException("Invalid column identifier in " + STATS_COLUMNS + ": " + text);
            }
            String part = matcher.group(1);
            path.add(part.startsWith("`") ? part.substring(1, part.length() - 1).replace("``", "`") : part);
            String separator = matcher.group(2);
            if (!".".equals(separator)) {
                result.add(new Column(path.toArray(String[]::new)));
                path.clear();
            }
            start = matcher.end();
            if (!separator.isEmpty() && start == text.length()) {
                throw new DorisConnectorException("Incomplete column identifier in " + STATS_COLUMNS + ": " + text);
            }
        }
        return result;
    }

    private static boolean prefixOf(Column selector, Column leaf) {
        String[] prefix = selector.getNames();
        String[] name = leaf.getNames();
        if (prefix.length > name.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (!prefix[i].equalsIgnoreCase(name[i])) {
                return false;
            }
        }
        return true;
    }

    void validateOptimizePartition(TDeltaLakeCommitData file, Map<String, String> source) {
        if (!materialized) {
            return;
        }
        // An older BE normalizes empty text to NULL. Both share the same Hive directory, so
        // the output path alone cannot prove that the physical values match the inherited log.
        for (int i = 0; i < partitions.size(); i++) {
            DataType type = logicalSchema.at(partitionIndices.get(i)).getDataType();
            if ((type instanceof StringType || type instanceof BinaryType)
                    && "".equals(source.get(physicalPartitions.get(i))) && file.getPartitionNullMask().get(i)) {
                throw new DorisConnectorException("Delta OPTIMIZE materialized an empty partition as NULL: "
                        + partitions.get(i));
            }
        }
    }

    Map<String, Literal> partitionValues(TDeltaLakeCommitData file) {
        return partitionValues(file, false);
    }

    Map<String, Literal> partitionValues(TDeltaLakeCommitData file, boolean rewrite) {
        List<String> values = file.isSetPartitionValues() ? file.getPartitionValues() : List.of();
        List<Boolean> nulls = file.isSetPartitionNullMask() ? file.getPartitionNullMask() : List.of();
        if (values.size() != partitions.size() || nulls.size() != partitions.size()) {
            throw new DorisConnectorException("Delta commit partition values and null mask must match " + partitions);
        }
        Map<String, Literal> result = new LinkedHashMap<>();
        for (int i = 0; i < partitions.size(); i++) {
            StructField partition = logicalSchema.at(partitionIndices.get(i));
            String text = values.get(i);
            DataType type = partition.getDataType();
            // A rewrite inherits the original partition, including an explicit empty STRING or BINARY.
            boolean empty = !rewrite && text.isEmpty() && (type instanceof StringType || type instanceof BinaryType);
            if (materialized && !nulls.get(i) && empty) {
                throw new DorisConnectorException("Unnormalized empty materialized Delta partition column "
                        + partition.getName());
            }
            boolean isNull = nulls.get(i) || empty;
            if (isNull && !partition.isNullable()) {
                throw new DorisConnectorException("NULL for NOT NULL Delta partition column " + partition.getName());
            }
            result.put(partition.getName(), isNull ? Literal.ofNull(type) : literal(type, text));
        }
        return result;
    }

    DataFileStatistics statistics(TDeltaLakeCommitData file) {
        Map<Column, Literal> min = new HashMap<>();
        Map<Column, Literal> max = new HashMap<>();
        Map<Column, Long> nulls = new HashMap<>();
        if (file.isSetColumnStats()) {
            TDeltaLakeColumnStats stats = file.getColumnStats();
            for (Map.Entry<String, Leaf> entry : indexed.entrySet()) {
                String path = entry.getKey();
                Leaf leaf = entry.getValue();
                Column key = leaf.physical();
                if (stats.isSetNullCounts() && stats.getNullCounts().containsKey(path)) {
                    long n = stats.getNullCounts().get(path);
                    if (n < 0 || n > file.getRowCount()) {
                        throw new DorisConnectorException("Invalid Delta null count for " + path + ": " + n);
                    }
                    nulls.put(key, n);
                }
                if (leaf.hasBounds()) {
                    String lower = stats.isSetMinValues() ? stats.getMinValues().get(path) : null;
                    String upper = stats.isSetMaxValues() ? stats.getMaxValues().get(path) : null;
                    if ((leaf.type() instanceof FloatType || leaf.type() instanceof DoubleType)
                            && ("NaN".equals(lower) || "NaN".equals(upper))) {
                        continue;
                    }
                    if (lower != null) {
                        min.put(key, literal(leaf.type(), lower));
                    }
                    if (upper != null) {
                        upperBound(leaf.type(), upper).ifPresent(value -> max.put(key, value));
                    }
                }
            }
        }
        return new DataFileStatistics(file.getRowCount(), min, max, nulls, Optional.of(true));
    }

    private static Optional<Literal> upperBound(DataType type, String text) {
        Literal value = literal(type, text);
        if (type instanceof TimestampType || type instanceof TimestampNTZType) {
            long micros = (long) value.getValue();
            // Kernel truncates both timestamp types to milliseconds when serializing stats. Flooring
            // the maximum could prune real rows, e.g. 00:00:00.000001 must round to 00:00:00.001.
            long remainder = Math.floorMod(micros, 1000L);
            if (remainder != 0) {
                long step = 1000L - remainder;
                if (micros > Long.MAX_VALUE - step) {
                    return Optional.empty();
                }
                long rounded = micros + step;
                value = type instanceof TimestampNTZType ? Literal.ofTimestampNtz(rounded)
                        : Literal.ofTimestamp(rounded);
            }
        }
        return Optional.of(value);
    }

    private static long micros(Instant instant) {
        long seconds = instant.getEpochSecond();
        long fraction = instant.getNano() / 1000L;
        if (seconds < 0) {
            // The floor second of Long.MIN_VALUE microseconds is already outside the long range.
            return Math.addExact(Math.multiplyExact(seconds + 1, 1_000_000L), fraction - 1_000_000L);
        }
        return Math.addExact(Math.multiplyExact(seconds, 1_000_000L), fraction);
    }

    private static Literal literal(DataType type, String text) {
        try {
            if (type instanceof BooleanType) {
                if (!"true".equalsIgnoreCase(text) && !"false".equalsIgnoreCase(text)) {
                    throw new IllegalArgumentException("Expected true or false");
                }
                return Literal.ofBoolean(Boolean.parseBoolean(text));
            } else if (type instanceof ByteType) {
                return Literal.ofByte(Byte.parseByte(text));
            } else if (type instanceof ShortType) {
                return Literal.ofShort(Short.parseShort(text));
            } else if (type instanceof IntegerType) {
                return Literal.ofInt(Integer.parseInt(text));
            } else if (type instanceof LongType) {
                return Literal.ofLong(Long.parseLong(text));
            } else if (type instanceof FloatType) {
                return Literal.ofFloat(Float.parseFloat(text));
            } else if (type instanceof DoubleType) {
                return Literal.ofDouble(Double.parseDouble(text));
            } else if (type instanceof StringType) {
                return Literal.ofString(text);
            } else if (type instanceof BinaryType) {
                return Literal.ofBinary(text.getBytes(StandardCharsets.UTF_8));
            } else if (type instanceof DecimalType decimal) {
                return Literal.ofDecimal(new BigDecimal(text), decimal.getPrecision(), decimal.getScale());
            } else if (type instanceof DateType) {
                return Literal.ofDate(Math.toIntExact(LocalDate.parse(text).toEpochDay()));
            } else if (type instanceof TimestampType) {
                return Literal.ofTimestamp(micros(Instant.parse(text)));
            } else if (type instanceof TimestampNTZType) {
                LocalDateTime value = LocalDateTime.parse(text.replace(' ', 'T'));
                return Literal.ofTimestampNtz(micros(value.toInstant(ZoneOffset.UTC)));
            }
        } catch (RuntimeException e) {
            throw new DorisConnectorException("Invalid Delta value '" + text + "' for " + type, e);
        }
        throw new DorisConnectorException("Unsupported Delta partition or statistic type: " + type);
    }
}
