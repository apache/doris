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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.lance.LanceZoneMapPruner.EvaluationContext;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.lance.index.scalar.ZoneStats;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;

/** Converts SDK bounds and predicate literals into the same ordered domain for one Arrow column type. */
final class LanceZoneMapValueComparator<T> {
    private static final BigInteger NANOS_PER_SECOND = BigInteger.valueOf(1_000_000_000L);
    private static final LanceZoneMapValueComparator<BigInteger> INTEGER = create(Long.class,
            BigInteger::valueOf, LanceZoneMapValueComparator::integerLiteral, BigInteger::compareTo);
    private static final LanceZoneMapValueComparator<Boolean> BOOLEAN = create(Boolean.class,
            Function.identity(), literal -> literalValue(literal, "BOOLEAN", Boolean.class), Boolean::compareTo);
    private static final LanceZoneMapValueComparator<byte[]> STRING = create(String.class,
            value -> value.getBytes(StandardCharsets.UTF_8), LanceZoneMapValueComparator::stringLiteral,
            Arrays::compareUnsigned);
    private static final LanceZoneMapValueComparator<Long> DATE = create(Long.class,
            Function.identity(), literal -> literalValue(literal, "DATEV2", LocalDate.class)
                    .map(LocalDate::toEpochDay), Long::compareTo);

    private final Function<Object, Optional<T>> decodeBound;
    private final BiFunction<ConnectorLiteral, EvaluationContext, Optional<T>> convertLiteral;
    private final Comparator<T> comparator;

    private LanceZoneMapValueComparator(Function<Object, Optional<T>> decodeBound,
            BiFunction<ConnectorLiteral, EvaluationContext, Optional<T>> convertLiteral,
            Comparator<T> comparator) {
        this.decodeBound = decodeBound;
        this.convertLiteral = convertLiteral;
        this.comparator = comparator;
    }

    /** Keep this allow-list within the types whose predicates can be pushed without changing semantics. */
    static Optional<LanceZoneMapValueComparator<?>> forArrowType(ArrowType type) {
        if (!LanceSubstraitSerializer.supportsType(type)) {
            return Optional.empty();
        }
        if (type instanceof ArrowType.Int) {
            ArrowType.Int integer = (ArrowType.Int) type;
            // SDK 12 casts UInt64 bounds to signed Long and loses their order above Long.MAX_VALUE.
            return integer.getIsSigned() || integer.getBitWidth() < 64
                    ? Optional.of(INTEGER) : Optional.empty();
        }
        if (type instanceof ArrowType.Bool) {
            return Optional.of(BOOLEAN);
        }
        if (type instanceof ArrowType.Utf8 || type instanceof ArrowType.LargeUtf8) {
            return Optional.of(STRING);
        }
        if (type instanceof ArrowType.Date && ((ArrowType.Date) type).getUnit() == DateUnit.DAY) {
            return Optional.of(DATE);
        }
        if (type instanceof ArrowType.Timestamp) {
            return Optional.of(timestampComparator((ArrowType.Timestamp) type));
        }
        if (type instanceof ArrowType.FloatingPoint) {
            return Optional.of(floatingPointComparator((ArrowType.FloatingPoint) type));
        }
        // SDK 12 does not export usable Decimal/Binary/nested min/max values through ZoneStats.
        return Optional.empty();
    }

    /** Decode once per predicate and zone. In particular, IN options share the two UTF-8 byte arrays. */
    ZoneBounds bounds(ZoneStats zone, EvaluationContext context) {
        Optional<T> min = decodeBound.apply(zone.getMin());
        Optional<T> max = decodeBound.apply(zone.getMax());
        if (!min.isPresent() || !max.isPresent()) {
            return literal -> Optional.empty();
        }
        return literal -> convertLiteral.apply(literal, context).map(value ->
                new BoundsComparison(comparator.compare(min.get(), value), comparator.compare(max.get(), value)));
    }

    @FunctionalInterface
    interface ZoneBounds {
        Optional<BoundsComparison> compare(ConnectorLiteral literal);
    }

    private static <B, T> LanceZoneMapValueComparator<T> create(Class<B> boundClass,
            Function<B, T> normalizeBound, Function<ConnectorLiteral, Optional<T>> convertLiteral,
            Comparator<T> comparator) {
        return create(boundClass, normalizeBound, (literal, ignored) -> convertLiteral.apply(literal), comparator);
    }

    private static <B, T> LanceZoneMapValueComparator<T> create(Class<B> boundClass,
            Function<B, T> normalizeBound,
            BiFunction<ConnectorLiteral, EvaluationContext, Optional<T>> convertLiteral,
            Comparator<T> comparator) {
        return new LanceZoneMapValueComparator<>(bound -> Optional.ofNullable(bound)
                .map(boundClass::cast).map(normalizeBound),
                convertLiteral, comparator);
    }

    private static <T> Optional<T> literalValue(ConnectorLiteral literal, String typeName, Class<T> valueClass) {
        return typeName.equals(literal.getType().getTypeName())
                ? Optional.ofNullable(literal.getValue()).map(valueClass::cast)
                : Optional.empty();
    }

    private static Optional<BigInteger> integerLiteral(ConnectorLiteral literal) {
        String typeName = literal.getType().getTypeName();
        if ("LARGEINT".equals(typeName)) {
            return literalValue(literal, typeName, String.class).map(BigInteger::new);
        }
        switch (typeName) {
            case "TINYINT":
            case "SMALLINT":
            case "INT":
            case "BIGINT":
                return literalValue(literal, typeName, Long.class).map(BigInteger::valueOf);
            default:
                return Optional.empty();
        }
    }

    private static Optional<byte[]> stringLiteral(ConnectorLiteral literal, EvaluationContext context) {
        String typeName = literal.getType().getTypeName();
        // Do not interpret LARGEINT's String representation as text, or introduce CHAR padding semantics.
        if (!"STRING".equals(typeName) && !"VARCHAR".equals(typeName)) {
            return Optional.empty();
        }
        return literalValue(literal, typeName, String.class).map(value ->
                context.utf8Literals.computeIfAbsent(value, text -> text.getBytes(StandardCharsets.UTF_8)));
    }

    private static LanceZoneMapValueComparator<BigInteger> timestampComparator(ArrowType.Timestamp timestamp) {
        BigInteger nanosPerTick = NANOS_PER_SECOND.divide(BigInteger.TEN.pow(
                LanceSubstraitSerializer.timestampPrecision(timestamp)));
        return create(Long.class, value -> BigInteger.valueOf(value).multiply(nanosPerTick),
                literal -> literalValue(literal, "DATETIMEV2", LocalDateTime.class)
                        .map(value -> BigInteger.valueOf(value.toEpochSecond(ZoneOffset.UTC))
                                .multiply(NANOS_PER_SECOND).add(BigInteger.valueOf(value.getNano()))),
                BigInteger::compareTo);
    }

    private static LanceZoneMapValueComparator<Double> floatingPointComparator(ArrowType.FloatingPoint type) {
        boolean singlePrecision = type.getPrecision() == FloatingPointPrecision.SINGLE;
        return create(Double.class,
                // SDK 12 omits nan_count. A NaN bound therefore means unknown, not an empty range.
                value -> Double.isNaN(value) ? null : value,
                literal -> floatingPointLiteral(literal, singlePrecision),
                // SQL numeric comparison treats -0.0 and +0.0 as equal.
                (left, right) -> left.doubleValue() == right.doubleValue() ? 0 : Double.compare(left, right));
    }

    private static Optional<Double> floatingPointLiteral(ConnectorLiteral literal, boolean singlePrecision) {
        String typeName = literal.getType().getTypeName();
        Optional<Double> number;
        if ("FLOAT".equals(typeName) || "DOUBLE".equals(typeName)) {
            number = literalValue(literal, typeName, Double.class);
        } else {
            number = "LARGEINT".equals(typeName) ? Optional.empty()
                    : integerLiteral(literal).map(BigInteger::doubleValue);
        }
        // Match the FP32/FP64 constant emitted by LancePredicateConverter, including FP32 rounding.
        return number.filter(Double::isFinite).map(value -> singlePrecision ? (double) value.floatValue() : value)
                .filter(Double::isFinite);
    }

    /** The signs of min-versus-literal and max-versus-literal, independent of the column's value type. */
    static final class BoundsComparison {
        final int minComparedToLiteral;
        final int maxComparedToLiteral;

        private BoundsComparison(int minComparedToLiteral, int maxComparedToLiteral) {
            this.minComparedToLiteral = minComparedToLiteral;
            this.maxComparedToLiteral = maxComparedToLiteral;
        }
    }
}
