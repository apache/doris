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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorLike;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorOr;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.StartsWith;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;

/**
 * P5-T07 — pins the parity-correct predicate-pushdown contract of
 * {@link PaimonPredicateConverter}: NTZ pushes with fixed-UTC semantics (matching legacy
 * {@code PaimonValueConverter} and paimon's UTC-interpreted stored stats), while LTZ / FLOAT /
 * CHAR are deliberately NOT pushed (left to BE-side filtering) to avoid source-side false pruning.
 *
 * <p>The converter only takes a {@link RowType} — no catalog — so every case is fully offline.
 * The paimon {@code DataType} of the column (not the {@link ConnectorType} on the literal) drives
 * the conversion, so the literal's connector type is incidental here.
 */
public class PaimonPredicateConverterTest {

    private static final ConnectorType ANY = ConnectorType.of("INT");

    /** Builds `col = literal` over a single-column RowType of the given paimon type. */
    private static List<Predicate> convertEq(
            RowType rowType, String colName, Object literalValue) {
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        ConnectorComparison cmp = new ConnectorComparison(
                ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef(colName, ANY),
                new ConnectorLiteral(ANY, literalValue));
        return converter.convert(cmp);
    }

    @Test
    public void decimalPredicatesRequireExactColumnScale() {
        RowType type = RowType.builder().field("d", DataTypes.DECIMAL(5, 2)).build();
        for (String literal : Arrays.asList("12.3", "12.300")) {
            LeafPredicate eq = (LeafPredicate) single(convertEq(type, "d", new BigDecimal(literal)));
            Decimal value = (Decimal) eq.literals().get(0);
            Assertions.assertEquals(5, value.precision());
            Assertions.assertEquals(2, value.scale());
            Assertions.assertEquals(1230L, value.toUnscaledLong());
        }
        Assertions.assertTrue(convertEq(type, "d", new BigDecimal("1000")).isEmpty());
        ConnectorColumnRef column = new ConnectorColumnRef("d", ConnectorType.of("DECIMALV3", 5, 2));
        ConnectorLiteral inexact = ConnectorLiteral.ofDecimal(new BigDecimal("12.345"), 5, 3);
        PaimonPredicateConverter converter = new PaimonPredicateConverter(type);
        Assertions.assertTrue(converter.convert(new ConnectorComparison(
                ConnectorComparison.Operator.LT, column, inexact)).isEmpty());
        Assertions.assertTrue(converter.convert(new ConnectorIn(column, Arrays.asList(
                ConnectorLiteral.ofDecimal(new BigDecimal("12.3"), 3, 1), inexact), false)).isEmpty());
    }

    @Test
    public void integerPredicatesMustPreserveLiteralValues() {
        RowType type = RowType.builder().field("tiny", DataTypes.TINYINT()).field("small", DataTypes.SMALLINT())
                .field("i", DataTypes.INT()).field("big", DataTypes.BIGINT()).field("pt", DataTypes.INT()).build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(type);
        ConnectorComparison partition = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("pt", ANY), ConnectorLiteral.ofInt(7));
        for (int i = 0; i < 4; i++) {
            int bits = 8 << i;
            String name = type.getFieldNames().get(i);
            ConnectorColumnRef col = new ConnectorColumnRef(name, ANY);
            BigDecimal limit = BigDecimal.valueOf(2).pow(bits - 1);
            for (BigDecimal value : Arrays.asList(limit, limit.negate().subtract(BigDecimal.ONE),
                    new BigDecimal("-1.5"), new BigDecimal("1.5"))) {
                ConnectorLiteral literal = ConnectorLiteral.ofDecimal(value, value.precision(), value.scale());
                for (ConnectorComparison.Operator op : ConnectorComparison.Operator.values()) {
                    ConnectorComparison cmp = new ConnectorComparison(op, col, literal);
                    Assertions.assertTrue(converter.convert(cmp).isEmpty(), name + " " + op + " " + value);
                    Assertions.assertEquals(converter.convert(partition),
                            converter.convert(new ConnectorAnd(Arrays.asList(partition, cmp))));
                    Assertions.assertTrue(converter.convert(new ConnectorOr(Arrays.asList(partition, cmp))).isEmpty());
                }
                for (boolean negated : new boolean[] {true, false}) {
                    Assertions.assertTrue(converter.convert(new ConnectorIn(col,
                            Arrays.asList(ConnectorLiteral.ofInt(0), literal), negated)).isEmpty());
                }
            }
            for (long bound : new long[] {limit.negate().longValueExact(),
                    limit.subtract(BigDecimal.ONE).longValueExact()}) {
                Assertions.assertEquals(1, convertEq(type, name, bound).size());
            }
        }
        Assertions.assertTrue(convertEq(type, "tiny", 128L).isEmpty());
        Assertions.assertTrue(convertEq(type, "i", Long.MIN_VALUE).isEmpty());
        Assertions.assertTrue(convertEq(type, "big", Double.NaN).isEmpty());
    }

    @Test
    public void nullLikePatternStaysResidual() {
        Assertions.assertTrue(convertLike(null).isEmpty());
    }

    @Test
    public void signedZeroPredicatesCannotPruneTheOppositeSign() {
        RowType type = RowType.builder().field("d", DataTypes.DOUBLE()).field("id", DataTypes.INT()).build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(type);
        ConnectorColumnRef d = new ConnectorColumnRef("d", ConnectorType.of("DOUBLE"));
        ConnectorComparison safe = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ANY), ConnectorLiteral.ofInt(7));
        for (double zero : new double[] {-0.0d, 0.0d}) {
            ConnectorLiteral literal = ConnectorLiteral.ofDouble(zero);
            for (ConnectorComparison.Operator op : ConnectorComparison.Operator.values()) {
                ConnectorComparison cmp = new ConnectorComparison(op, d, literal);
                Assertions.assertTrue(converter.convert(cmp).isEmpty(), op.toString());
                Assertions.assertEquals(converter.convert(safe),
                        converter.convert(new ConnectorAnd(Arrays.asList(cmp, safe))));
                Assertions.assertTrue(converter.convert(new ConnectorOr(Arrays.asList(cmp, safe))).isEmpty());
            }
            for (boolean negated : new boolean[] {true, false}) {
                Assertions.assertTrue(converter.convert(new ConnectorIn(d,
                        Arrays.asList(ConnectorLiteral.ofDouble(1), literal), negated)).isEmpty());
            }
        }
        for (double nonzero : new double[] {-Double.MIN_VALUE, Double.MIN_VALUE, -1, 1}) {
            Assertions.assertEquals(1, convertEq(type, "d", nonzero).size());
        }
    }

    @Test
    public void signedZeroEqualityRemainsResidualWithoutLosingSafeConjuncts() {
        RowType rowType = RowType.builder().field("d", DataTypes.DOUBLE()).build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        ConnectorColumnRef d = new ConnectorColumnRef("d", ConnectorType.of("DOUBLE"));
        ConnectorComparison nonzero = new ConnectorComparison(
                ConnectorComparison.Operator.EQ, d, ConnectorLiteral.ofDouble(1.0));
        for (double value : new double[] {0.0, -0.0}) {
            ConnectorLiteral zero = ConnectorLiteral.ofDouble(value);
            ConnectorComparison eq = new ConnectorComparison(ConnectorComparison.Operator.EQ, d, zero);
            Assertions.assertTrue(converter.convert(eq).isEmpty());
            Assertions.assertTrue(converter.convert(new ConnectorComparison(
                    ConnectorComparison.Operator.EQ_FOR_NULL, d, zero)).isEmpty());
            Assertions.assertTrue(converter.convert(new ConnectorIn(
                    d, Arrays.asList(ConnectorLiteral.ofDouble(1.0), zero), false)).isEmpty());
            Assertions.assertTrue(converter.convert(new ConnectorOr(Arrays.asList(nonzero, eq))).isEmpty());
            Predicate safe = single(converter.convert(new ConnectorAnd(Arrays.asList(nonzero, eq))));
            Assertions.assertTrue(safe.test(GenericRow.of(1.0)));
            Assertions.assertFalse(safe.test(GenericRow.of(0.0)));
        }
    }

    @Test
    public void signedZeroInclusiveBoundsRemainResidual() {
        RowType rowType = RowType.builder().field("d", DataTypes.DOUBLE()).build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        ConnectorColumnRef d = new ConnectorColumnRef("d", ConnectorType.of("DOUBLE"));
        for (double value : new double[] {0.0, -0.0}) {
            ConnectorLiteral zero = ConnectorLiteral.ofDouble(value);
            Assertions.assertTrue(converter.convert(new ConnectorComparison(
                    ConnectorComparison.Operator.GE, d, zero)).isEmpty());
            Assertions.assertTrue(converter.convert(new ConnectorComparison(
                    ConnectorComparison.Operator.LE, d, zero)).isEmpty());
            Assertions.assertTrue(converter.convert(new ConnectorComparison(
                    ConnectorComparison.Operator.GT, d, zero)).isEmpty());
            Assertions.assertTrue(converter.convert(new ConnectorComparison(
                    ConnectorComparison.Operator.LT, d, zero)).isEmpty());
        }
        Assertions.assertEquals(1, converter.convert(new ConnectorComparison(
                ConnectorComparison.Operator.GE, d, ConnectorLiteral.ofDouble(-1.0))).size());
        Assertions.assertEquals(1, converter.convert(new ConnectorComparison(
                ConnectorComparison.Operator.LE, d, ConnectorLiteral.ofDouble(1.0))).size());
    }

    @Test
    public void ntzPushedWithUtcSemantics() {
        RowType rowType = RowType.builder().field("ts", DataTypes.TIMESTAMP()).build();
        LocalDateTime literal = LocalDateTime.of(2021, 3, 14, 1, 59, 26);

        List<Predicate> predicates = convertEq(rowType, "ts", literal);

        // WHY: a TIMESTAMP_WITHOUT_TIME_ZONE comparison against a wall-clock literal MUST be
        // pushed — dropping it would forfeit all file/partition pruning on NTZ columns.
        // MUTATION: returning null for the TIMESTAMP_WITHOUT_TIME_ZONE root -> size 0 -> red.
        Assertions.assertEquals(1, predicates.size(),
                "an NTZ equality predicate must be pushed (one leaf produced)");

        // WHY: the pushed literal must be the wall clock interpreted in UTC, because paimon's
        // stored min/max stats for a zone-free column are computed by reading the wall clock as
        // UTC; any other zone shifts the epoch-millis vs the stored stats and false-prunes files
        // (silent data loss). MUTATION: switching ZoneOffset.UTC -> a non-UTC zone (e.g. the
        // session zone) shifts this value -> assertion red.
        long expectedMillis = literal.toInstant(ZoneOffset.UTC).toEpochMilli();
        LeafPredicate leaf = (LeafPredicate) predicates.get(0);
        Assertions.assertEquals(Timestamp.fromEpochMillis(expectedMillis), leaf.literals().get(0),
                "NTZ literal must be the wall clock converted via fixed UTC (legacy GMT parity)");
    }

    @Test
    public void ntzPushPreservesMicroseconds() {
        RowType rowType = RowType.builder().field("ts", DataTypes.TIMESTAMP(6)).build();
        LocalDateTime literal = LocalDateTime.of(2024, 1, 1, 0, 0, 0, 123_456_000);

        List<Predicate> predicates = convertEq(rowType, "ts", literal);

        LeafPredicate leaf = (LeafPredicate) predicates.get(0);
        Assertions.assertEquals(Timestamp.fromLocalDateTime(literal), leaf.literals().get(0),
                "an NTZ predicate literal must retain precision below one millisecond");
    }

    @Test
    public void precisionRepairDropsOnlyTimestampPredicates() {
        RowType rowType = RowType.builder()
                .field("id", DataTypes.INT())
                .field("ts", DataTypes.TIMESTAMP(6))
                .build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType, true);

        ConnectorComparison idComparison = new ConnectorComparison(
                ConnectorComparison.Operator.EQ, new ConnectorColumnRef("id", ANY),
                new ConnectorLiteral(ANY, 7));
        ConnectorComparison timestampComparison = new ConnectorComparison(
                ConnectorComparison.Operator.EQ, new ConnectorColumnRef("ts", ANY),
                new ConnectorLiteral(ANY, LocalDateTime.of(2025, 1, 1, 0, 0)));

        Assertions.assertEquals(1, converter.convert(idComparison).size(),
                "non-timestamp predicates must remain pushable during precision repair");
        Assertions.assertTrue(converter.convert(timestampComparison).isEmpty(),
                "timestamp predicates must remain Doris residuals during precision repair");
    }

    @Test
    public void precisionRepairKeepsSafeAndSiblingsButNotMixedOr() {
        RowType rowType = RowType.builder()
                .field("id", DataTypes.INT())
                .field("ts", DataTypes.TIMESTAMP(6))
                .build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType, true);
        ConnectorComparison idComparison = new ConnectorComparison(
                ConnectorComparison.Operator.EQ, new ConnectorColumnRef("id", ANY),
                new ConnectorLiteral(ANY, 7));
        ConnectorComparison timestampComparison = new ConnectorComparison(
                ConnectorComparison.Operator.EQ, new ConnectorColumnRef("ts", ANY),
                new ConnectorLiteral(ANY, LocalDateTime.of(2025, 1, 1, 0, 0)));

        Assertions.assertEquals(1, converter.convert(new ConnectorAnd(
                Arrays.asList(idComparison, timestampComparison))).size(),
                "a safe AND sibling must remain available for file pruning");
        Assertions.assertTrue(converter.convert(new ConnectorOr(
                Arrays.asList(idComparison, timestampComparison))).isEmpty(),
                "a mixed OR must remain a residual instead of narrowing the result set");
    }

    @Test
    public void nanosecondTimestampComparisonsRemainResidual() {
        RowType rowType = RowType.builder().field("ts", DataTypes.TIMESTAMP(9)).build();
        LocalDateTime stored = LocalDateTime.of(2024, 1, 1, 0, 0, 0, 123_456_789);
        LocalDateTime visible = stored.withNano(123_456_000);
        Assertions.assertNotEquals(Timestamp.fromLocalDateTime(stored), Timestamp.fromLocalDateTime(visible));
        for (ConnectorComparison.Operator operator : ConnectorComparison.Operator.values()) {
            ConnectorComparison comparison = new ConnectorComparison(operator,
                    new ConnectorColumnRef("ts", ANY), new ConnectorLiteral(ANY, visible));
            Assertions.assertTrue(new PaimonPredicateConverter(rowType).convert(comparison).isEmpty(),
                    "sub-microsecond source values must be compared after Doris truncation: " + operator);
        }
    }

    @Test
    public void ltzNotPushed() {
        RowType rowType = RowType.builder()
                .field("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE()).build();
        LocalDateTime literal = LocalDateTime.of(2021, 3, 14, 1, 59, 26);

        List<Predicate> predicates = convertEq(rowType, "ts", literal);

        // WHY: legacy never pushed TIMESTAMP WITH LOCAL TIME ZONE (PaimonValueConverter has no
        // visit(LocalZonedTimestampType) -> defaultMethod -> null). Pushing it via a fixed zone is
        // an instant mismatch under non-UTC sessions, risking false pruning, so the conjunct must
        // be dropped and left to BE-side filtering. MUTATION: re-merging the LTZ case into the NTZ
        // branch (so it produces a predicate) -> size 1 -> red.
        Assertions.assertTrue(predicates.isEmpty(),
                "an LTZ predicate must NOT be pushed (dropped to BE-side filtering)");
    }

    @Test
    public void floatNotPushed() {
        RowType rowType = RowType.builder().field("f", DataTypes.FLOAT()).build();

        List<Predicate> predicates = convertEq(rowType, "f", 1.5d);

        // WHY: the FLOAT root deliberately returns null (not pushed) — pushing a float literal
        // risks precision-mismatch false pruning at the source. MUTATION: returning a value for
        // the FLOAT root -> size 1 -> red.
        Assertions.assertTrue(predicates.isEmpty(),
                "a FLOAT predicate must NOT be pushed");
    }

    @Test
    public void charNotPushed() {
        RowType rowType = RowType.builder().field("c", DataTypes.CHAR(4)).build();

        List<Predicate> predicates = convertEq(rowType, "c", "abc");

        // WHY: the CHAR root deliberately returns null (not pushed) — CHAR's blank-padding
        // semantics differ from an unpadded literal, so pushing risks under-matching at the source.
        // MUTATION: returning a value for the CHAR root -> size 1 -> red.
        Assertions.assertTrue(predicates.isEmpty(),
                "a CHAR predicate must NOT be pushed");
    }

    @Test
    public void intControlIsPushed() {
        RowType rowType = RowType.builder().field("id", DataTypes.INT()).build();

        List<Predicate> predicates = convertEq(rowType, "id", 42);

        // WHY: control — proves the converter still pushes ordinary predicates and that the
        // NTZ/LTZ/FLOAT/CHAR degrade above is type-specific, not a global "drop everything" bug.
        // MUTATION: a converter change that drops all conjuncts (e.g. convert() always returning
        // empty) would make this red while the negative cases stay green, distinguishing the two.
        Assertions.assertEquals(1, predicates.size(),
                "an INT equality predicate must still be pushed (degrade is type-specific)");
        LeafPredicate leaf = (LeafPredicate) predicates.get(0);
        Assertions.assertEquals(42, leaf.literals().get(0),
                "the INT literal must be carried through unchanged");
    }

    @Test
    public void plainStringRangeAndInListPredicatesArePushed() {
        RowType rowType = RowType.builder()
                .field("id", DataTypes.INT())
                .field("code", DataTypes.STRING())
                .build();
        PaimonPredicateConverter converter = new PaimonPredicateConverter(rowType);
        ConnectorColumnRef id = new ConnectorColumnRef("id", ANY);
        ConnectorColumnRef code = new ConnectorColumnRef("code", ANY);
        List<ConnectorExpression> oneAndTwo = Arrays.asList(ConnectorLiteral.ofInt(1), ConnectorLiteral.ofInt(2));

        // WHY: Paimon declares supportsCastPredicatePushdown() = false, so the engine keeps every conjunct that
        // contains a CAST in Doris and this converter never sees one (PluginDrivenScanNodeCastPredicateTest).
        // The plain shapes branch-4.x checked next to its CAST cases (#67933) must still be pushed, otherwise
        // the conservative CAST rule would have turned into "push nothing". The predicates are checked by
        // evaluating them on rows, since paimon may build IN as an OR of equalities.
        // MUTATION: dropping string equality, GT or IN support from the converter -> empty result -> red.
        Predicate stringEquality = single(converter.convert(new ConnectorComparison(
                ConnectorComparison.Operator.EQ, code, ConnectorLiteral.ofString("5"))));
        Assertions.assertTrue(stringEquality.test(GenericRow.of(1, BinaryString.fromString("5"))));
        Assertions.assertFalse(stringEquality.test(GenericRow.of(1, BinaryString.fromString("05"))));

        Predicate greaterThan = single(converter.convert(new ConnectorComparison(
                ConnectorComparison.Operator.GT, id, ConnectorLiteral.ofInt(1))));
        Assertions.assertTrue(greaterThan.test(GenericRow.of(2, BinaryString.fromString("x"))));
        Assertions.assertFalse(greaterThan.test(GenericRow.of(1, BinaryString.fromString("x"))));

        Predicate in = single(converter.convert(new ConnectorIn(id, oneAndTwo, false)));
        Assertions.assertTrue(in.test(GenericRow.of(2, BinaryString.fromString("x"))));
        Assertions.assertFalse(in.test(GenericRow.of(3, BinaryString.fromString("x"))));

        Predicate notIn = single(converter.convert(new ConnectorIn(id, oneAndTwo, true)));
        Assertions.assertTrue(notIn.test(GenericRow.of(3, BinaryString.fromString("x"))));
        Assertions.assertFalse(notIn.test(GenericRow.of(2, BinaryString.fromString("x"))));
    }

    private static Predicate single(List<Predicate> predicates) {
        Assertions.assertEquals(1, predicates.size(), "the predicate must be pushed as one paimon predicate");
        return predicates.get(0);
    }

    // ---------- null-safe equality (<=>) ----------

    @Test
    public void eqForNullWithNonNullLiteralPushesEqual() {
        RowType rowType = RowType.builder().field("id", DataTypes.INT()).build();

        List<Predicate> predicates = convert(rowType,
                ConnectorComparison.Operator.EQ_FOR_NULL, "id", ConnectorLiteral.ofInt(5));

        // WHY: `id <=> 5` and `id = 5` select exactly the same rows (<=> yields false, never unknown,
        // when id is null, and paimon's Equal likewise never matches nulls). Pushing IS NULL instead -
        // which is what the port from fe-core did - is not a narrowing but an INVERSION: paimon prunes
        // away every data file that holds id = 5 at planning time, and the BE-side residual filter can
        // only drop rows from what was read, never bring pruned files back. The query returns 0 rows,
        // with no error, no warning and a smaller partition count in EXPLAIN.
        // MUTATION: restore `case EQ_FOR_NULL: return builder.isNull(idx)` -> red.
        Assertions.assertEquals(1, predicates.size(),
                "`id <=> 5` must be pushed as an equality predicate");
        LeafPredicate leaf = (LeafPredicate) predicates.get(0);
        Assertions.assertSame(Equal.INSTANCE, leaf.function(),
                "`id <=> <non-null>` must translate to Equal, never IsNull");
        Assertions.assertEquals(5, leaf.literals().get(0));
    }

    @Test
    public void eqForNullWithNullLiteralPushesIsNull() {
        RowType rowType = RowType.builder().field("id", DataTypes.INT()).build();

        List<Predicate> predicates = convert(rowType,
                ConnectorComparison.Operator.EQ_FOR_NULL, "id", ConnectorLiteral.ofNull(ANY));

        // `id <=> NULL` is exactly IS NULL - the one case where the null-safe operator does translate.
        Assertions.assertEquals(1, predicates.size());
        LeafPredicate leaf = (LeafPredicate) predicates.get(0);
        Assertions.assertSame(IsNull.INSTANCE, leaf.function());
        Assertions.assertTrue(leaf.literals().isEmpty());
    }

    @Test
    public void plainEqWithNullLiteralNotPushed() {
        RowType rowType = RowType.builder().field("id", DataTypes.INT()).build();

        List<Predicate> predicates = convert(rowType,
                ConnectorComparison.Operator.EQ, "id", ConnectorLiteral.ofNull(ANY));

        // `id = NULL` is unknown for every row. It is neither Equal nor IsNull, so the only correct
        // action is to decline the pushdown.
        Assertions.assertTrue(predicates.isEmpty(),
                "`id = NULL` must not be pushed as anything");
    }

    @Test
    public void eqForNullOnNonPushableTypeNotPushed() {
        RowType rowType = RowType.builder().field("f", DataTypes.FLOAT()).build();

        List<Predicate> predicates = convert(rowType,
                ConnectorComparison.Operator.EQ_FOR_NULL, "f", new ConnectorLiteral(ANY, 1.5d));

        // WHY this case is separate: FLOAT is deliberately not pushed, so the value conversion fails
        // and we land in the same "no value" branch as a genuine null literal. Guarding on the operator
        // ALONE would turn `f <=> 1.5` into IS NULL and recreate the very bug this batch fixes, just on
        // another column type. The guard must also require that the literal really is null.
        // MUTATION: relax the guard to `operator == EQ_FOR_NULL` without `literal.isNull()` -> red.
        Assertions.assertTrue(predicates.isEmpty(),
                "`f <=> 1.5` on a non-pushable type must be declined, not turned into IS NULL");
    }

    // ---------- LIKE ----------

    private static List<Predicate> convertLike(String pattern) {
        RowType rowType = RowType.builder().field("s", DataTypes.STRING()).build();
        return new PaimonPredicateConverter(rowType).convert(new ConnectorLike(
                ConnectorLike.Operator.LIKE,
                new ConnectorColumnRef("s", ANY),
                new ConnectorLiteral(ANY, pattern)));
    }

    private static void assertPrefixPushed(String pattern, String expectedPrefix) {
        List<Predicate> predicates = convertLike(pattern);
        Assertions.assertEquals(1, predicates.size(), "LIKE '" + pattern + "' must be pushed");
        LeafPredicate leaf = (LeafPredicate) predicates.get(0);
        Assertions.assertSame(StartsWith.INSTANCE, leaf.function());
        Assertions.assertEquals(BinaryString.fromString(expectedPrefix), leaf.literals().get(0));
    }

    private static void assertNotPushed(String pattern) {
        // WHY declining is the required answer rather than a missed optimization: this predicate drives
        // paimon's partition and data-file pruning at planning time AND the BE-side JNI row filter. A
        // prefix that is stricter than the user's pattern makes paimon skip files that hold matching
        // rows, and nothing downstream can read them back - the query silently returns fewer rows.
        Assertions.assertTrue(convertLike(pattern).isEmpty(),
                "LIKE '" + pattern + "' cannot be proven equivalent to a prefix match, so it must "
                        + "not be pushed (declining is slow but correct; narrowing loses rows)");
    }

    @Test
    public void likeTrailingWildcardPushesPrefix() {
        assertPrefixPushed("abc%", "abc");
        assertPrefixPushed("abc%%", "abc");
    }

    @Test
    public void likeSingleCharWildcardNotPushed() {
        // '_' matches any ONE character, so 'a_c%' must also match "abc1". Treating it as a literal
        // underscore prunes away every file that only holds "abc..." values.
        assertNotPushed("a_c%");
        assertNotPushed("a\\_c%");
    }

    @Test
    public void likeEscapedWildcardNotPushed() {
        // 'a\%%' means "starts with the literal a%". The raw text carries the backslash, so pushing it
        // verbatim asks paimon for values starting with "a\%" - typically matching nothing at all.
        assertNotPushed("a\\%%");
    }

    @Test
    public void likeInnerWildcardNotPushed() {
        // 'a%b%' does not start with '%' and does end with '%', which is exactly the shape the old
        // check accepted; it then pushed "a%b" as a literal prefix.
        assertNotPushed("a%b%");
    }

    @Test
    public void likeNonPrefixShapesStayUnpushed() {
        // Regression guard on the shapes that were already declined, so the tightening did not
        // accidentally start pushing them.
        assertNotPushed("%abc%");
        assertNotPushed("%abc");
        assertNotPushed("abc");
        assertNotPushed("%");
        assertNotPushed("%%");
    }

    /** Builds `col <op> literal` over a single-column RowType. */
    private static List<Predicate> convert(RowType rowType, ConnectorComparison.Operator op,
            String colName, ConnectorLiteral literal) {
        return new PaimonPredicateConverter(rowType).convert(new ConnectorComparison(
                op, new ConnectorColumnRef(colName, ANY), literal));
    }
}
