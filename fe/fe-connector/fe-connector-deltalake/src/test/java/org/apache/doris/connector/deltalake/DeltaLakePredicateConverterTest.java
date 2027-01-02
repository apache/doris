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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.In;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.TypeChange;
import io.delta.kernel.types.VariantType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

class DeltaLakePredicateConverterTest {
    private final ConnectorColumnRef column = new ConnectorColumnRef("mixed", ConnectorType.of("BIGINT"));
    private final DeltaLakePredicateConverter converter = new DeltaLakePredicateConverter(
            new StructType().add("MiXeD", LongType.LONG), ZoneId.of("Asia/Shanghai"), List.of(), List.of());

    @Test
    void leavesNonBinaryComparisonsResidualEvenInsideOrNotAndIn() {
        var schema = new StructType().add("mixed", LongType.LONG).add("label", new StringType("SPARK.UTF8_LCASE"));
        var collated = new DeltaLakePredicateConverter(schema, ZoneOffset.UTC, List.of(), List.of());
        var label = new ConnectorColumnRef("label", ConnectorType.of("STRING"));
        var literal = ConnectorLiteral.ofString("B");
        var numeric = new ConnectorComparison(ConnectorComparison.Operator.EQ, column, ConnectorLiteral.ofLong(7));
        for (var op : ConnectorComparison.Operator.values()) {
            var cmp = new ConnectorComparison(op, label, literal);
            Assertions.assertTrue(collated.convert(cmp).isEmpty());
            Assertions.assertTrue(collated.convert(new ConnectorComparison(op, literal, label)).isEmpty());
            Assertions.assertTrue(collated.convert(new ConnectorOr(List.of(numeric, cmp))).isEmpty());
            Assertions.assertTrue(collated.convert(new ConnectorNot(cmp)).isEmpty());
            Assertions.assertEquals(collated.convert(numeric).orElseThrow().toString(),
                    collated.convert(new ConnectorAnd(List.of(cmp, numeric))).orElseThrow().toString());
        }
        for (boolean negated : List.of(false, true)) {
            Assertions.assertTrue(collated.convert(new ConnectorIn(label, List.of(literal), negated)).isEmpty());
            Assertions.assertTrue(collated.convert(new ConnectorIsNull(label, negated)).isPresent());
        }
    }

    @Test
    void preservesLogicalColumnNamesAndEveryComparisonIncludingReversedOperands() {
        for (ConnectorComparison.Operator operator : ConnectorComparison.Operator.values()) {
            Predicate result = converter.convert(new ConnectorComparison(operator, column,
                    ConnectorLiteral.ofLong(1))).orElseThrow();
            Assertions.assertTrue(result.toString().contains("MiXeD"));
            Assertions.assertTrue(converter.convert(new ConnectorComparison(operator,
                    ConnectorLiteral.ofLong(1), column)).isPresent());
        }
        Predicate nullSafe = converter.convert(new ConnectorNot(new ConnectorComparison(
                ConnectorComparison.Operator.EQ_FOR_NULL, column, ConnectorLiteral.ofLong(1)))).orElseThrow();
        Assertions.assertEquals("IS NOT DISTINCT FROM", ((Predicate) nullSafe.getChildren().get(0)).getName());
    }

    @Test
    void onlyDropsUnconvertibleConjunctsOutsideNotAndOr() {
        ConnectorExpression known = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                column, ConnectorLiteral.ofLong(1));
        ConnectorExpression unknown = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                column, ConnectorLiteral.ofString("one"));
        ConnectorAnd and = new ConnectorAnd(List.of(known, unknown));
        Assertions.assertTrue(converter.convert(and).isPresent());
        Assertions.assertTrue(converter.convert(new ConnectorNot(and)).isEmpty());
        Assertions.assertTrue(converter.convert(new ConnectorOr(List.of(known, unknown))).isEmpty());
        Assertions.assertTrue(converter.convert(new ConnectorOr(List.of(known, and))).isEmpty());
        Assertions.assertTrue(converter.convert(new ConnectorNot(new ConnectorOr(List.of(known, known)))).isPresent());
    }

    @Test
    void expandsBothSignedZerosInTheColumnType() {
        for (Literal negative : List.of(Literal.ofFloat(-0.0f), Literal.ofDouble(-0.0))) {
            boolean isFloat = negative.getDataType() instanceof FloatType;
            Literal positive = isFloat ? Literal.ofFloat(0.0f) : Literal.ofDouble(0.0);
            ConnectorType type = ConnectorType.of(isFloat ? "FLOAT" : "DOUBLE");
            DeltaLakePredicateConverter floating = new DeltaLakePredicateConverter(
                    new StructType().add("value", negative.getDataType()), ZoneId.of("UTC"), List.of(), List.of());
            ConnectorColumnRef data = new ConnectorColumnRef("value", type);
            ConnectorLiteral zero = new ConnectorLiteral(type, -0.0);
            Predicate eq = floating.convert(new ConnectorComparison(
                    ConnectorComparison.Operator.EQ, data, zero)).orElseThrow();
            Assertions.assertEquals("OR", eq.getName());
            Assertions.assertEquals(negative, eq.getChildren().get(0).getChildren().get(1));
            Assertions.assertEquals(positive, eq.getChildren().get(1).getChildren().get(1));
            In in = (In) floating.convert(new ConnectorIn(data,
                    List.of(zero, ConnectorLiteral.ofNull(type)), false)).orElseThrow();
            Assertions.assertEquals(List.of(negative, positive, Literal.ofNull(negative.getDataType())),
                    in.getInListElements());
        }
    }

    @Test
    void preservesInNullAndNegationSemantics() {
        for (boolean negated : List.of(false, true)) {
            Assertions.assertTrue(converter.convert(new ConnectorIsNull(column, negated)).isPresent());
            Assertions.assertTrue(converter.convert(new ConnectorIn(column,
                    List.of(ConnectorLiteral.ofLong(1), ConnectorLiteral.ofNull(ConnectorType.of("BIGINT"))),
                    negated)).isPresent());
            Assertions.assertTrue(converter.convert(new ConnectorIn(column,
                    List.of(ConnectorLiteral.ofString("one")), negated)).isEmpty());
        }
    }

    @Test
    void keepsVariantNullPredicatesResidual() {
        var schema = new StructType().add("mixed", LongType.LONG).add("v", VariantType.VARIANT);
        var predicates = new DeltaLakePredicateConverter(schema, ZoneOffset.UTC, List.of(), List.of());
        var type = ConnectorType.of("VARIANT_COMPUTE_V2");
        var v = new ConnectorColumnRef("v", type);
        var nullValue = ConnectorLiteral.ofNull(type);
        var isNull = new ConnectorIsNull(v, false);
        Assertions.assertTrue(predicates.convert(isNull).isEmpty());
        Assertions.assertTrue(predicates.convert(new ConnectorIsNull(v, true)).isEmpty());
        Assertions.assertTrue(predicates.convert(new ConnectorComparison(
                ConnectorComparison.Operator.EQ_FOR_NULL, v, nullValue)).isEmpty());
        Assertions.assertNull(predicates.literal(VariantType.VARIANT, nullValue));
        var safe = new ConnectorComparison(ConnectorComparison.Operator.EQ, column, ConnectorLiteral.ofLong(1));
        Assertions.assertEquals(predicates.convert(safe).orElseThrow().toString(),
                predicates.convert(new ConnectorAnd(List.of(isNull, safe))).orElseThrow().toString());
    }

    @Test
    void acceptsExactPrimitiveLiteralsAndRejectsLossyOrUnsupportedConversions() {
        Assertions.assertEquals(true, converter.literal(BooleanType.BOOLEAN, ConnectorLiteral.ofBoolean(true)).getValue());
        Assertions.assertEquals((byte) -128, converter.literal(ByteType.BYTE, ConnectorLiteral.ofInt(-128)).getValue());
        Assertions.assertEquals((short) 32767, converter.literal(ShortType.SHORT, ConnectorLiteral.ofInt(32767)).getValue());
        Assertions.assertEquals(7, converter.literal(IntegerType.INTEGER, ConnectorLiteral.ofLong(7)).getValue());
        Assertions.assertEquals(Long.MAX_VALUE, converter.literal(LongType.LONG,
                ConnectorLiteral.ofLong(Long.MAX_VALUE)).getValue());
        Assertions.assertEquals(1.25f, converter.literal(FloatType.FLOAT,
                new ConnectorLiteral(ConnectorType.of("FLOAT"), 1.25)).getValue());
        Assertions.assertEquals(1.25, converter.literal(DoubleType.DOUBLE, ConnectorLiteral.ofDouble(1.25)).getValue());
        Assertions.assertEquals("a/b%+中文", converter.literal(StringType.STRING,
                ConnectorLiteral.ofString("a/b%+中文")).getValue());
        Assertions.assertArrayEquals(new byte[] {0, -1}, (byte[]) converter.literal(BinaryType.BINARY,
                new ConnectorLiteral(ConnectorType.of("VARBINARY"), new byte[] {0, -1})).getValue());
        Assertions.assertEquals(-1, converter.literal(DateType.DATE,
                ConnectorLiteral.ofDate(LocalDate.of(1969, 12, 31))).getValue());
        Assertions.assertEquals(new BigDecimal("1.20"), converter.literal(new DecimalType(10, 2),
                ConnectorLiteral.ofDecimal(new BigDecimal("1.2"), 2, 1)).getValue());
        Assertions.assertNull(converter.literal(ByteType.BYTE, ConnectorLiteral.ofInt(128)));
        Assertions.assertNull(converter.literal(IntegerType.INTEGER, ConnectorLiteral.ofLong(Long.MAX_VALUE)));
        Assertions.assertNull(converter.literal(LongType.LONG, ConnectorLiteral.ofDouble(1.1)));
        Assertions.assertNull(converter.literal(LongType.LONG, ConnectorLiteral.ofDouble(1.0e18)));
        Assertions.assertNull(converter.literal(new DecimalType(20, 0), ConnectorLiteral.ofDouble(1.0e18)));
        Assertions.assertNull(converter.literal(FloatType.FLOAT, ConnectorLiteral.ofDouble(0.1)));
        Assertions.assertNull(converter.literal(DoubleType.DOUBLE, ConnectorLiteral.ofDouble(Double.NaN)));
        Assertions.assertNull(converter.literal(new DecimalType(3, 2),
                ConnectorLiteral.ofDecimal(new BigDecimal("12.345"), 5, 3)));
        Assertions.assertNull(converter.literal(LongType.LONG, ConnectorLiteral.ofString("1")));
    }

    @Test
    void distinguishesUtcTimestampCarriersFromWallClockAndNtz() {
        LocalDateTime epoch = LocalDateTime.of(1970, 1, 1, 0, 0);
        Assertions.assertEquals(-28_800_000_000L, converter.literal(TimestampType.TIMESTAMP,
                ConnectorLiteral.ofDatetime(epoch)).getValue());
        Assertions.assertEquals(0L, converter.literal(TimestampType.TIMESTAMP,
                new ConnectorLiteral(ConnectorType.of("TIMESTAMPTZ", 6, 0), epoch)).getValue());
        Assertions.assertEquals(0L, converter.literal(TimestampNTZType.TIMESTAMP_NTZ,
                ConnectorLiteral.ofDatetime(epoch)).getValue());
        Assertions.assertEquals(-1L, converter.literal(TimestampNTZType.TIMESTAMP_NTZ,
                ConnectorLiteral.ofDatetime(epoch.minusNanos(1000))).getValue());
    }

    @Test
    void leavesDateToNtzPredicatesResidualBecauseOldStatsUseDateStrings() {
        StructField field = new StructField("dt", TimestampNTZType.TIMESTAMP_NTZ, true)
                .withTypeChanges(List.of(new TypeChange(DateType.DATE, TimestampNTZType.TIMESTAMP_NTZ)));
        DeltaLakePredicateConverter widening = new DeltaLakePredicateConverter(
                new StructType().add(field).add("MiXeD", LongType.LONG), ZoneId.of("UTC"), List.of(), List.of());
        ConnectorExpression date = new ConnectorComparison(ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("dt", ConnectorType.of("DATETIMEV2", 6, 0)),
                ConnectorLiteral.ofDatetime(LocalDateTime.of(2024, 2, 29, 0, 0)));
        ConnectorExpression integer = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                column, ConnectorLiteral.ofLong(1));
        Assertions.assertTrue(widening.convert(date).isEmpty());
        Assertions.assertEquals(widening.convert(integer).orElseThrow().toString(),
                widening.convert(new ConnectorAnd(List.of(date, integer))).orElseThrow().toString());
        Assertions.assertTrue(widening.convert(new ConnectorOr(List.of(date, integer))).isEmpty());
    }

    @Test
    void skipsMinMaxOnlyForFloatWidenedDataColumns() {
        List<TypeChange> changes = List.of(new TypeChange(FloatType.FLOAT, DoubleType.DOUBLE));
        StructType schema = new StructType()
                .add(new StructField("V", DoubleType.DOUBLE, true).withTypeChanges(changes))
                .add(new StructField("P", DoubleType.DOUBLE, true).withTypeChanges(changes))
                .add(new StructField("from_int", DoubleType.DOUBLE, true)
                        .withTypeChanges(List.of(new TypeChange(IntegerType.INTEGER, DoubleType.DOUBLE))))
                .add("native_double", DoubleType.DOUBLE);
        DeltaLakePredicateConverter widening = new DeltaLakePredicateConverter(
                schema, ZoneId.of("UTC"), List.of("p"), List.of());
        ConnectorType type = ConnectorType.of("DOUBLE");
        ConnectorColumnRef data = new ConnectorColumnRef("v", type);
        ConnectorLiteral value = ConnectorLiteral.ofDouble((double) 0.1f);
        for (ConnectorComparison.Operator op : ConnectorComparison.Operator.values()) {
            Assertions.assertTrue(widening.convert(new ConnectorComparison(op, data, value)).isEmpty());
            Assertions.assertTrue(widening.convert(new ConnectorComparison(op, value, data)).isEmpty());
        }
        for (boolean negated : List.of(false, true)) {
            Assertions.assertTrue(widening.convert(new ConnectorIn(data, List.of(value), negated)).isEmpty());
            Assertions.assertTrue(widening.convert(new ConnectorIsNull(data, negated)).isPresent());
        }
        ConnectorLiteral nullValue = ConnectorLiteral.ofNull(type);
        Assertions.assertTrue(widening.convert(new ConnectorComparison(
                ConnectorComparison.Operator.EQ, data, nullValue)).isEmpty());
        Assertions.assertTrue(widening.convert(new ConnectorComparison(
                ConnectorComparison.Operator.EQ_FOR_NULL, data, nullValue)).isPresent());
        ConnectorExpression unsafe = new ConnectorComparison(ConnectorComparison.Operator.EQ, data, value);
        for (String name : List.of("p", "native_double", "from_int")) {
            ConnectorExpression safe = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef(name, type), value);
            ConnectorAnd and = new ConnectorAnd(List.of(unsafe, safe));
            Assertions.assertEquals(widening.convert(safe).orElseThrow(), widening.convert(and).orElseThrow());
            Assertions.assertTrue(widening.convert(new ConnectorOr(List.of(unsafe, safe))).isEmpty());
            Assertions.assertTrue(widening.convert(new ConnectorNot(and)).isEmpty());
        }
    }

    @Test
    void keepsOnlyAffectedDatePartitionPredicatesResidual() {
        DeltaLakePredicateConverter dates = new DeltaLakePredicateConverter(new StructType()
                .add("Day", DateType.DATE).add("other_day", DateType.DATE).add("label", StringType.STRING),
                ZoneId.of("UTC"), List.of("Day", "other_day", "label"), List.of("Day", "label"));
        ConnectorExpression emptyDate = new ConnectorIsNull(new ConnectorColumnRef("day", ConnectorType.of("DATE")),
                false);
        ConnectorExpression otherDate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("other_day", ConnectorType.of("DATE")), ConnectorLiteral.ofDate(LocalDate.EPOCH));
        Assertions.assertTrue(dates.convert(emptyDate).isEmpty());
        Assertions.assertTrue(dates.convert(new ConnectorNot(emptyDate)).isEmpty());
        Assertions.assertTrue(dates.convert(new ConnectorOr(List.of(emptyDate, otherDate))).isEmpty());
        Assertions.assertEquals(dates.convert(otherDate).orElseThrow().toString(),
                dates.convert(new ConnectorAnd(List.of(emptyDate, otherDate))).orElseThrow().toString());
        Assertions.assertTrue(dates.convert(new ConnectorIsNull(new ConnectorColumnRef("label",
                ConnectorType.of("STRING")), false)).isPresent());
    }

    private static Stream<Arguments> emptyScalarPartitions() {
        StructField ntz = new StructField("p", TimestampNTZType.TIMESTAMP_NTZ, true);
        ConnectorLiteral midnight = ConnectorLiteral.ofDatetime(LocalDate.of(2024, 2, 29).atStartOfDay());
        return Stream.of(
                Arguments.of(new StructField("p", ByteType.BYTE, true), "7", ConnectorLiteral.ofInt(7)),
                Arguments.of(new StructField("p", ShortType.SHORT, true), "300", ConnectorLiteral.ofInt(300)),
                Arguments.of(new StructField("p", LongType.LONG, true), "4294967296",
                        ConnectorLiteral.ofLong(4_294_967_296L)),
                Arguments.of(new StructField("p", FloatType.FLOAT, true), "-0.0",
                        new ConnectorLiteral(ConnectorType.of("FLOAT"), 0.0f)),
                Arguments.of(new StructField("p", DoubleType.DOUBLE, true), "1.25", ConnectorLiteral.ofDouble(1.25)),
                Arguments.of(new StructField("p", new DecimalType(9, 2), true), "12.34",
                        ConnectorLiteral.ofDecimal(new BigDecimal("12.34"), 9, 2)),
                Arguments.of(ntz, "2024-02-29 00:00:00", midnight),
                Arguments.of(ntz.withTypeChanges(List.of(DeltaLakeFeatureCheck.DATE_TO_TIMESTAMP_NTZ)),
                        "2024-02-29", midnight));
    }

    @ParameterizedTest
    @MethodSource("emptyScalarPartitions")
    void filtersExplicitEmptyAndJsonNullAfterNormalization(StructField field, String raw, ConnectorLiteral literal) {
        StructType schema = new StructType().add(field);
        List<String> names = schema.fieldNames();
        DeltaLakePredicateConverter converter = new DeltaLakePredicateConverter(schema, ZoneOffset.UTC, names, names);
        ConnectorColumnRef p = new ConnectorColumnRef("p", DeltaLakeTypeMapping.toConnectorType(
                field.getDataType(), true, true));
        ConnectorExpression isNull = new ConnectorIsNull(p, false);
        ConnectorExpression equals = new ConnectorComparison(ConnectorComparison.Operator.EQ, p, literal);
        Assertions.assertTrue(converter.convert(isNull).isEmpty());
        Assertions.assertTrue(converter.convert(equals).isEmpty());
        Engine engine = DefaultEngine.create(new Configuration());
        var nullFilter = converter.normalizedPartitionFilter(isNull, engine).orElseThrow();
        var equalFilter = converter.normalizedPartitionFilter(equals, engine).orElseThrow();
        Map<String, String> empty = DeltaLakePartitionValues.normalize(
                schema, names, false, Map.of("p", ""), ZoneOffset.UTC, ignored -> { });
        Map<String, String> jsonNull = Collections.singletonMap("p", null);
        Assertions.assertEquals(jsonNull, empty);
        Map<String, String> valid = DeltaLakePartitionValues.normalize(
                schema, names, false, Map.of("p", raw), ZoneOffset.UTC, ignored -> { });
        Assertions.assertTrue(nullFilter.test(empty));
        Assertions.assertFalse(nullFilter.test(valid));
        Assertions.assertFalse(equalFilter.test(empty));
        Assertions.assertTrue(equalFilter.test(valid));
    }

    @Test
    void evaluatesMixedPartitionPredicatesWithTypedNullsAndPreservedValues() {
        StructType schema = new StructType().add("Flag", BooleanType.BOOLEAN)
                .add("wall", TimestampNTZType.TIMESTAMP_NTZ).add("bytes", BinaryType.BINARY)
                .add("s", StringType.STRING);
        DeltaLakePredicateConverter converter = new DeltaLakePredicateConverter(
                schema, ZoneId.of("UTC"), schema.fieldNames(), List.of("Flag"));
        Engine engine = DefaultEngine.create(new Configuration());
        ConnectorExpression flag = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("flag", ConnectorType.of("BOOLEAN")), ConnectorLiteral.ofBoolean(false));
        ConnectorExpression wall = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("wall", ConnectorType.of("DATETIMEV2", 6, 0)),
                ConnectorLiteral.ofDatetime(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000)));
        ConnectorType binary = ConnectorType.of("VARBINARY");
        ConnectorExpression bytes = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("bytes", binary), new ConnectorLiteral(binary,
                        "é".getBytes(StandardCharsets.UTF_8)));
        ConnectorExpression emptyString = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("s", ConnectorType.of("STRING")), ConnectorLiteral.ofString(""));
        Assertions.assertTrue(converter.normalizedPartitionFilter(emptyString, engine).isEmpty());
        ConnectorExpression either = new ConnectorOr(List.of(flag,
                new ConnectorAnd(List.of(wall, bytes, emptyString))));
        java.util.function.Predicate<Map<String, String>> filter =
                converter.normalizedPartitionFilter(either, engine).orElseThrow();
        Map<String, String> values = new HashMap<>(Map.of(
                "wall", "1969-12-31T23:59:59.999999", "bytes", "é", "s", ""));
        values.put("Flag", null);
        Assertions.assertTrue(filter.test(values));
        values.put("s", null);
        Assertions.assertFalse(filter.test(values));
        values.put("Flag", "false");
        Assertions.assertTrue(filter.test(values));
    }
}
