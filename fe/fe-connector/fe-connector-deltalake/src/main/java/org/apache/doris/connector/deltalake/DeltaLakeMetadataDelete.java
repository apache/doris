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
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorBetween;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison.Operator;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Snapshot;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.TimestampType;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongSupplier;

/** Prove a whole-file DELETE from the complete SQL predicate. No residual may be discarded. */
final class DeltaLakeMetadataDelete {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    // Possible SQL values over the live rows. In particular, NOT(NULL) is NULL. An unknown
    // distribution and a column known to contain only nulls must never have the same meaning.
    private record Truth(boolean yes, boolean no, boolean nil) {
        static final Truth TRUE = new Truth(true, false, false);
        static final Truth FALSE = new Truth(false, true, false);
        static final Truth NULL = new Truth(false, false, true);
        static final Truth ANY = new Truth(true, true, true);

        Truth not() {
            return new Truth(no, yes, nil);
        }

        Truth and(Truth other) {
            return new Truth(yes && other.yes, no || other.no, nil && (other.yes || other.nil) || yes && other.nil);
        }

        Truth or(Truth other) {
            return new Truth(yes || other.yes, no && other.no, nil && (other.no || other.nil) || no && other.nil);
        }
    }

    @FunctionalInterface
    private interface Test {
        Truth apply(File file);
    }

    private record Column(StructField field, String key, boolean partition) {
    }

    private record File(Map<String, String> partitions, JsonNode stats, long count, long live) {
    }

    private record Bounds(Object low, Object high, boolean nullable, boolean nonNull) {
    }

    private final Map<String, Column> columns = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private final DeltaLakePredicateConverter converter;
    private final ZoneId zone;
    private final Test test;

    DeltaLakeMetadataDelete(Snapshot snapshot, ZoneId zone, ConnectorExpression predicate) {
        this.zone = zone;
        boolean mapped = DeltaKernelCompat.hasColumnMapping(snapshot);
        Set<String> partitions = Set.copyOf(snapshot.getPartitionColumnNames());
        for (StructField field : snapshot.getSchema().fields()) {
            String name = field.getName();
            var column = new Column(field, DeltaLakePartitionValues.logKey(field, mapped), partitions.contains(name));
            if (columns.put(name, column) != null) {
                throw new DorisConnectorException("Ambiguous Delta DELETE column: " + name);
            }
        }
        converter = new DeltaLakePredicateConverter(snapshot.getSchema(), zone, partitions, Set.of());
        test = compile(predicate);
    }

    // A new file may have any data values. Only physical partition constants can exclude
    // it from the read domain, even if the old file statistics happened to be disjoint.
    boolean mayMatchPartition(Map<String, String> partitions) {
        return test.apply(new File(partitions, null, -1, -1)).yes;
    }

    static void verifyPartitionOnlyPredicate(Snapshot snapshot, ConnectorExpression predicate) {
        Set<String> partitionNames = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        partitionNames.addAll(snapshot.getPartitionColumnNames());
        verifyPartitionOnlyNode(partitionNames, predicate);
    }

    private static void verifyPartitionOnlyNode(Set<String> partitionNames, ConnectorExpression expr) {
        if (expr instanceof ConnectorColumnRef ref) {
            if (!partitionNames.contains(ref.getColumnName())) {
                throw new DorisConnectorException(
                        "Delta OPTIMIZE WHERE predicate can only reference partition columns: "
                                + ref.getColumnName());
            }
            return;
        }
        if (expr instanceof ConnectorLiteral) {
            return;
        }
        if (expr instanceof ConnectorAnd || expr instanceof ConnectorOr) {
            for (ConnectorExpression child : expr.getChildren()) {
                verifyPartitionOnlyNode(partitionNames, child);
            }
            return;
        }
        if (expr instanceof ConnectorNot not) {
            verifyPartitionOnlyNode(partitionNames, not.getOperand());
            return;
        }
        if (expr instanceof ConnectorIsNull check) {
            verifyPartitionOnlyNode(partitionNames, check.getOperand());
            return;
        }
        if (expr instanceof ConnectorComparison cmp) {
            verifyPartitionOnlyNode(partitionNames, cmp.getLeft());
            verifyPartitionOnlyNode(partitionNames, cmp.getRight());
            return;
        }
        if (expr instanceof ConnectorIn in && !in.getInList().isEmpty()) {
            verifyPartitionOnlyNode(partitionNames, in.getValue());
            for (ConnectorExpression item : in.getInList()) {
                verifyPartitionOnlyNode(partitionNames, item);
            }
            return;
        }
        if (expr instanceof ConnectorBetween between) {
            verifyPartitionOnlyNode(partitionNames, between.getValue());
            verifyPartitionOnlyNode(partitionNames, between.getLower());
            verifyPartitionOnlyNode(partitionNames, between.getUpper());
            return;
        }
        throw new DorisConnectorException(
                "Delta OPTIMIZE WHERE predicate contains an unsupported partition expression: " + expr);
    }

    boolean matchesPartitionStrictly(Map<String, String> partitions) {
        Truth result = test.apply(new File(partitions, null, 1, 1));
        if (result.yes && (result.no || result.nil)) {
            throw new DorisConnectorException(
                    "Delta OPTIMIZE WHERE predicate cannot be evaluated deterministically on partition columns");
        }
        return result.yes;
    }

    // For predicate tests without a backing Parquet file.
    OptionalLong deletedRows(Map<String, String> partitions, String statsJson, long deleted) {
        return deletedRows(partitions, statsJson, deleted, () -> {
            throw new DorisConnectorException("Missing Parquet row count for Delta DELETE");
        });
    }

    /** Empty means a row scan is required, zero means this file cannot match. */
    OptionalLong deletedRows(Map<String, String> partitions, String statsJson, long deleted, LongSupplier footerRows) {
        JsonNode stats;
        try {
            stats = statsJson == null ? null : JSON.readTree(statsJson);
        } catch (JsonProcessingException e) {
            throw new DorisConnectorException("Invalid Delta DELETE file statistics", e);
        }
        long count = stats == null ? -1 : count(stats.path("numRecords"));
        if (deleted < 0 || count >= 0 && deleted > count) {
            throw new DorisConnectorException("Delta deletion count exceeds physical row count");
        }
        long live = count < 0 ? -1 : count - deleted;
        if (live == 0) {
            // A stale count equal to the DV cardinality would silently skip live rows, even for DELETE ALL.
            if (mayMatchPartition(partitions)) {
                long physical = footerRows.getAsLong();
                if (physical != count) {
                    throw new DorisConnectorException("Delta DELETE numRecords " + count
                            + " differs from Parquet row count " + physical);
                }
            }
            return OptionalLong.of(0);
        }
        Truth result = test.apply(new File(partitions, stats, count, live));
        if (!result.yes) {
            return OptionalLong.of(0);
        }
        return !result.no && !result.nil && live >= 0 ? OptionalLong.of(live) : OptionalLong.empty();
    }

    private static long count(JsonNode value) {
        if (value.isMissingNode() || value.isNull()) {
            return -1;
        }
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
            throw new DorisConnectorException("Invalid count in Delta DELETE file statistics: " + value);
        }
        return value.longValue();
    }

    private Test compile(ConnectorExpression expression) {
        if (expression instanceof ConnectorLiteral literal && literal.getValue() instanceof Boolean value) {
            return file -> value ? Truth.TRUE : Truth.FALSE;
        }
        if (expression instanceof ConnectorAnd || expression instanceof ConnectorOr) {
            return combine(expression.getChildren().stream().map(this::compile).toList(),
                    expression instanceof ConnectorAnd);
        }
        if (expression instanceof ConnectorNot not) {
            Test operand = compile(not.getOperand());
            return file -> operand.apply(file).not();
        }
        if (expression instanceof ConnectorIsNull check) {
            return nullTest(column(check.getOperand()), check.isNegated());
        }
        if (expression instanceof ConnectorComparison cmp) {
            return comparison(column(cmp.getLeft()), cmp.getOperator(), cmp.getRight());
        }
        if (expression instanceof ConnectorIn in && !in.getInList().isEmpty()) {
            Column field = column(in.getValue());
            Test alternatives = combine(in.getInList().stream()
                    .map(value -> comparison(field, Operator.EQ, value)).toList(), false);
            return in.isNegated() ? file -> alternatives.apply(file).not() : alternatives;
        }
        if (expression instanceof ConnectorBetween between) {
            Column field = column(between.getValue());
            return combine(List.of(comparison(field, Operator.GE, between.getLower()),
                    comparison(field, Operator.LE, between.getUpper())), true);
        }
        return file -> Truth.ANY;
    }

    private static Test combine(List<Test> terms, boolean and) {
        return file -> {
            Truth result = and ? Truth.TRUE : Truth.FALSE;
            for (Test term : terms) {
                result = and ? result.and(term.apply(file)) : result.or(term.apply(file));
            }
            return result;
        };
    }

    private Column column(ConnectorExpression operand) {
        return operand instanceof ConnectorColumnRef ref ? columns.get(ref.getColumnName()) : null;
    }

    private Test nullTest(Column column, boolean negated) {
        if (column == null || !DeltaLakePredicateConverter.supportsPredicate(column.field.getDataType())) {
            return file -> Truth.ANY;
        }
        return file -> {
            Bounds values = bounds(file, column);
            Truth result = new Truth(values.nullable, values.nonNull, false);
            return negated ? result.not() : result;
        };
    }

    private Test comparison(Column column, Operator operator, ConnectorExpression right) {
        if (column == null) {
            return file -> Truth.ANY;
        }
        DataType type = column.field.getDataType();
        Literal converted = converter.literal(type, right);
        if (converted == null) {
            return file -> Truth.ANY;
        }
        Object value = converted.getValue();
        if (value == null) {
            return operator == Operator.EQ_FOR_NULL ? nullTest(column, false) : file -> Truth.NULL;
        }
        if (type instanceof TimestampType && !zone.normalized().equals(ZoneOffset.UTC)) {
            // With a local carrier the same wall clock can denote two instants at a DST overlap.
            return file -> Truth.ANY;
        }
        return file -> {
            Bounds domain = bounds(file, column);
            int lo = domain.low == null ? -1 : compare(domain.low, value);
            int hi = domain.high == null ? 1 : compare(domain.high, value);
            Truth nonNull = switch (operator) {
                case EQ, EQ_FOR_NULL -> new Truth(lo <= 0 && hi >= 0, lo != 0 || hi != 0, false);
                case NE -> new Truth(lo != 0 || hi != 0, lo <= 0 && hi >= 0, false);
                case LT -> new Truth(lo < 0, hi >= 0, false);
                case LE -> new Truth(lo <= 0, hi > 0, false);
                case GT -> new Truth(hi > 0, lo <= 0, false);
                case GE -> new Truth(hi >= 0, lo < 0, false);
            };
            boolean nullSafe = operator == Operator.EQ_FOR_NULL;
            return new Truth(domain.nonNull && nonNull.yes, domain.nonNull && nonNull.no || domain.nullable && nullSafe,
                    domain.nullable && !nullSafe);
        };
    }

    private Bounds bounds(File file, Column column) {
        StructField field = column.field;
        DataType type = field.getDataType();
        if (column.partition) {
            if (!file.partitions.containsKey(column.key)) {
                throw new DorisConnectorException("Missing Delta partition value for " + field.getName());
            }
            String normalized = DeltaLakePartitionValues.normalizeValue(field, file.partitions.get(column.key),
                    zone, ignored -> { });
            Object value = DeltaKernelCompat.normalizedPartitionLiteral(type, normalized);
            if (value instanceof Number number && !Double.isFinite(number.doubleValue())) {
                return new Bounds(null, null, false, true);
            }
            return new Bounds(value, value, value == null, value != null);
        }
        if (file.stats == null || file.count < 0) {
            return new Bounds(null, null, true, true);
        }
        long nulls = count(file.stats.path("nullCount").path(column.key));
        JsonNode tightBounds = file.stats.get("tightBounds");
        if (tightBounds != null && !tightBounds.isBoolean() && !tightBounds.isNull()) {
            throw new DorisConnectorException("Invalid Delta tightBounds flag");
        }
        // If a legacy writer omitted the flag with a DV, only use the two physical extremes.
        boolean tight = tightBounds != null && tightBounds.booleanValue();
        long allNull = tight ? file.live : file.count;
        if (nulls > allNull) {
            throw new DorisConnectorException("Invalid Delta null count for " + field.getName());
        }
        if (DeltaLakeCollations.nonBinary(type)) {
            // NULL counts are independent of collation. An untagged string bound must never
            // serve as evidence for removing a file or rejecting a possible match.
            return new Bounds(null, null, nulls != 0, nulls != allNull);
        }
        JsonNode min = file.stats.path("minValues").path(column.key);
        JsonNode max = file.stats.path("maxValues").path(column.key);
        // A tight bound witnesses a non-null value even for a truncated string. Wide DV bounds
        // can still describe deleted rows, so they cannot contradict an all-null live population.
        boolean exact = tight || (file.count == file.live && (tightBounds == null || tightBounds.isNull()));
        if (exact && nulls == allNull
                && (min.isValueNode() && !min.isNull() || max.isValueNode() && !max.isNull())) {
            throw new DorisConnectorException("Delta DELETE all-null count conflicts with bounds for "
                    + field.getName());
        }
        Object low = bound(type, min);
        Object high = bound(type, max);
        if (low != null && high != null && compare(low, high) > 0) {
            throw new DorisConnectorException("Invalid Delta minimum and maximum for " + field.getName());
        }
        return new Bounds(low, high, nulls != 0, nulls != allNull);
    }

    // File-level proof requires bounds that survive writing, normalization and type evolution.
    // In particular, string prefixes, millisecond timestamps and widened float stats are lossy.
    private static Object bound(DataType type, JsonNode node) {
        if (type instanceof DateType && node.isTextual()) {
            return LocalDate.parse(node.textValue()).toEpochDay();
        }
        if (type instanceof BooleanType && node.isBoolean()) {
            return node.booleanValue();
        }
        if (type instanceof DecimalType && node.isNumber()) {
            return node.decimalValue();
        }
        if ((type instanceof LongType || type instanceof IntegerType || type instanceof ShortType
                || type instanceof ByteType) && node.isIntegralNumber()) {
            return node.decimalValue();
        }
        return null;
    }

    private static int compare(Object left, Object right) {
        if (left instanceof Boolean a) {
            return Boolean.compare(a, (Boolean) right);
        }
        if (left instanceof String a) {
            return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                    ((String) right).getBytes(StandardCharsets.UTF_8));
        }
        if (left instanceof byte[] a) {
            return Arrays.compareUnsigned(a, (byte[]) right);
        }
        return new BigDecimal(left.toString()).compareTo(new BigDecimal(right.toString()));
    }
}
