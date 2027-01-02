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

package org.apache.doris.datasource.connector.converter;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.table.Numbers;
import org.apache.doris.nereids.trees.expressions.functions.table.Partitions;
import org.apache.doris.nereids.trees.expressions.functions.table.TableValuedFunction;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExternalRowLevelDeleteSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.tablefunction.PartitionsTableValuedFunction;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;

/**
 * Unit tests for {@link WriteConstraintExtractor} (P6.3-T07b, O5-2 production half).
 *
 * <p>The extractor walks an analyzed DELETE/UPDATE/MERGE plan and keeps only the conjuncts that reference
 * solely the target table's own columns (slot origin-table == target), excluding synthetic / metadata
 * columns via an injected {@link Predicate} (the iceberg-specific exclusion is supplied by the row-level DML
 * transform in T07c — here a generic name-based predicate stands in). It mirrors the generic collection half
 * of legacy {@code IcebergConflictDetectionFilterUtils} but is connector-neutral
 * ({@code long targetTableId} + neutral {@link ConnectorPredicate} output).</p>
 */
public class WriteConstraintExtractorTest {

    private static final long TARGET_ID = 1L;
    private static final Predicate<SlotReference> NO_EXCLUSION = s -> false;

    private TableIf targetTable;

    @BeforeEach
    public void setUp() {
        targetTable = Mockito.mock(TableIf.class);
        Mockito.when(targetTable.getId()).thenReturn(TARGET_ID);
    }

    private SlotReference slot(TableIf table, String name, ScalarType type) {
        Column column = new Column(name, type);
        return SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table, column, ImmutableList.of());
    }

    private Plan filterOver(Set<Expression> conjuncts, SlotReference output) {
        List<Slot> slots = new ArrayList<>();
        slots.add(output);
        for (Expression conjunct : conjuncts) {
            for (Slot input : conjunct.getInputSlots()) {
                if (input instanceof SlotReference
                        && ((SlotReference) input).getOriginalTable().equals(output.getOriginalTable())
                        && !slots.contains(input)) {
                    slots.add(input);
                }
            }
        }
        return new LogicalFilter<>(conjuncts,
                new TargetScan(output.getOriginalTable().get(), slots));
    }

    @Test
    public void decimalLiteralWideningOnlyAppliesToConflictFilters() {
        SlotReference part = slot(targetTable, "part", ScalarType.createDecimalV3Type(9, 2));
        BigDecimal value = new BigDecimal("10.25");
        Expression comparison = TypeCoercionUtils.processComparisonPredicate(
                new EqualTo(part, new DecimalV3Literal(value)));
        Assertions.assertTrue(comparison.child(1) instanceof Cast);
        Plan plan = filterOver(ImmutableSet.of(comparison), part);
        ConnectorComparison result = (ConnectorComparison) WriteConstraintExtractor.extract(
                plan, TARGET_ID, NO_EXCLUSION).orElseThrow().getExpression();
        Assertions.assertEquals(value, ((ConnectorLiteral) result.getRight()).getValue());
        Assertions.assertTrue(WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION)
                .isEmpty());

        Cast lossy = new Cast(new DecimalV3Literal(new BigDecimal("10.255")), DecimalV3Type.createDecimalV3Type(9, 2));
        Assertions.assertTrue(WriteConstraintExtractor.extract(
                filterOver(ImmutableSet.of(new EqualTo(part, lossy)), part), TARGET_ID, NO_EXCLUSION).isEmpty());
    }

    @Test
    public void deleteUsingKeepsTargetWhereButRequiresDeleteValidation() {
        ExternalTable table = targetTableWithId();
        SlotReference part = externalSlot(table, "part");
        TableIf other = Mockito.mock(TableIf.class);
        Mockito.when(other.getId()).thenReturn(2L);
        SlotReference source = slot(other, "part", ScalarType.INT);
        Plan join = new LogicalJoin<>(JoinType.CROSS_JOIN, ImmutableList.of(), ImmutableList.of(),
                new TargetScan(table, ImmutableList.of(part)), new TargetScan(other, ImmutableList.of(source)), null);
        Plan where = new LogicalFilter<>(ImmutableSet.of(new EqualTo(part, new IntegerLiteral(10)),
                new EqualTo(part, source)), join);
        Plan sink = new LogicalExternalRowLevelDeleteSink<>(Mockito.mock(ExternalDatabase.class), table,
                ImmutableList.of(), ImmutableList.of(part), Optional.empty(), Optional.empty(), where);
        ConnectorPredicate predicate = WriteConstraintExtractor.extract(sink, TARGET_ID, NO_EXCLUSION).orElseThrow();
        Assertions.assertFalse(predicate.isRowLocalDelete());
        ConnectorComparison targetOnly = (ConnectorComparison) predicate.getExpression();
        Assertions.assertEquals(10L, ((ConnectorLiteral) targetOnly.getRight()).getValue());
        Assertions.assertTrue(WriteConstraintExtractor.extract(where, TARGET_ID, NO_EXCLUSION).isEmpty());

        // An extra independent source is safe. A target alias is not.
        for (TableIf extra : List.of(other, table)) {
            Plan extraScan = new TargetScan(extra, ImmutableList.of(slot(extra, "id", ScalarType.INT)));
            Plan multi = new LogicalJoin<>(JoinType.CROSS_JOIN, ImmutableList.of(), ImmutableList.of(),
                    join, extraScan, null);
            Plan nested = sink.withChildren(ImmutableList.of(where.withChildren(ImmutableList.of(multi))));
            Optional<ConnectorPredicate> result = WriteConstraintExtractor.extract(nested, TARGET_ID, NO_EXCLUSION);
            Assertions.assertEquals(extra == other, result.isPresent());
            result.ifPresent(value -> Assertions.assertFalse(value.isRowLocalDelete()));
        }
    }

    @Test
    public void nullSafeEqualityUsesPositiveConditionSemanticsOnlyForConflicts() {
        SlotReference id = slot(targetTable, "id", ScalarType.INT);
        Plan plan = filterOver(ImmutableSet.of(new NullSafeEqual(id, new IntegerLiteral(10))), id);
        ConnectorComparison comparison = (ConnectorComparison) WriteConstraintExtractor.extract(
                plan, TARGET_ID, NO_EXCLUSION).orElseThrow().getExpression();
        Assertions.assertEquals(ConnectorComparison.Operator.EQ, comparison.getOperator());
        Assertions.assertEquals(10L, ((ConnectorLiteral) comparison.getRight()).getValue());
        Assertions.assertTrue(WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION)
                .isEmpty());
    }

    @Test
    public void targetOnlyPredicateIsKept() {
        SlotReference slot = slot(targetTable, "id", ScalarType.INT);
        Plan plan = filterOver(ImmutableSet.of(new EqualTo(slot, new IntegerLiteral(1))), slot);

        Optional<ConnectorPredicate> result = WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent());
        ConnectorExpression expr = result.get().getExpression();
        Assertions.assertTrue(expr instanceof ConnectorComparison);
        ConnectorComparison cmp = (ConnectorComparison) expr;
        Assertions.assertEquals(ConnectorComparison.Operator.EQ, cmp.getOperator());
        Assertions.assertEquals("id", ((ConnectorColumnRef) cmp.getLeft()).getColumnName());
    }

    @ParameterizedTest
    @ValueSource(strings = {"2025-01-01 00:00:00", "2025-01-01 00:00:00.123"})
    public void boundTimestampLiteralRetainsItsExactRestriction(String value) {
        SlotReference timestamp = slot(targetTable, "event_time", ScalarType.createDatetimeV2Type(6));
        Expression comparison = TypeCoercionUtils.processComparisonPredicate(
                new EqualTo(timestamp, new StringLiteral(value)));
        Assertions.assertTrue(comparison.child(1) instanceof Cast);
        Assertions.assertTrue(comparison.child(1).child(0) instanceof DateTimeV2Literal);
        Plan plan = filterOver(ImmutableSet.of(comparison), timestamp);

        ConnectorPredicate predicate = WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION)
                .orElseThrow(AssertionError::new);
        ConnectorComparison converted = (ConnectorComparison) predicate.getExpression();
        Assertions.assertEquals(ConnectorComparison.Operator.EQ, converted.getOperator());
        Assertions.assertEquals("event_time", ((ConnectorColumnRef) converted.getLeft()).getColumnName());
        Assertions.assertEquals(LocalDateTime.parse(value.replace(' ', 'T')),
                ((ConnectorLiteral) converted.getRight()).getValue());
        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION)
                .isPresent(), "conflict normalization must not relax exact metadata DELETE conversion");
    }

    @Test
    public void timestampNormalizationDoesNotFoldColumnOrLossyCasts() {
        SlotReference timestamp = slot(targetTable, "event_time", ScalarType.createDatetimeV2Type(6));
        DateTimeV2Literal literal = new DateTimeV2Literal("2025-01-01 00:00:00.123456");
        for (Expression comparison : ImmutableList.of(
                new EqualTo(new Cast(timestamp, DateTimeV2Type.of(3)), literal),
                new EqualTo(timestamp, new Cast(literal, DateTimeV2Type.of(3))),
                new EqualTo(timestamp, new Cast(literal, DateV2Type.INSTANCE)))) {
            Assertions.assertFalse(WriteConstraintExtractor.extract(
                    filterOver(ImmutableSet.of(comparison), timestamp), TARGET_ID, NO_EXCLUSION).isPresent());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"2025-01-01 08:00:00+08:00", "2025-01-01 08:00:00.123+08:00"})
    public void boundZonedTimestampLiteralPreservesItsInstant(String value) {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().timeZone = "-03:00";
        context.setThreadLocalInfo();
        try {
            SlotReference timestamp = slot(targetTable, "event_time", ScalarType.createTimeStampTzType(6));
            Expression comparison = TypeCoercionUtils.processComparisonPredicate(
                    new EqualTo(timestamp, new StringLiteral(value)));
            Assertions.assertTrue(comparison.child(1) instanceof Cast);
            Assertions.assertTrue(comparison.child(1).child(0) instanceof TimestampTzLiteral);
            ConnectorComparison converted = (ConnectorComparison) WriteConstraintExtractor.extract(
                    filterOver(ImmutableSet.of(comparison), timestamp), TARGET_ID, NO_EXCLUSION)
                    .orElseThrow(AssertionError::new).getExpression();
            ConnectorLiteral literal = (ConnectorLiteral) converted.getRight();
            Assertions.assertEquals("TIMESTAMPTZ", literal.getType().getTypeName());
            Assertions.assertEquals(6, literal.getType().getScale());
            Assertions.assertEquals(OffsetDateTime.parse(value.replace(' ', 'T'))
                    .withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime(), literal.getValue());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void boundTimestampInRetainsAllOptions(boolean zoned) {
        SlotReference timestamp = slot(targetTable, "event_time", zoned
                ? ScalarType.createTimeStampTzType(6) : ScalarType.createDatetimeV2Type(6));
        String suffix = zoned ? "+00:00" : "";
        Expression in = TypeCoercionUtils.processInPredicate(new InPredicate(timestamp, ImmutableList.of(
                new StringLiteral("2025-01-01 00:00:00" + suffix),
                new StringLiteral("2025-01-02 00:00:00" + suffix))));
        Assertions.assertTrue(in.child(1) instanceof Cast);
        ConnectorIn converted = (ConnectorIn) WriteConstraintExtractor.extract(
                filterOver(ImmutableSet.of(in), timestamp), TARGET_ID, NO_EXCLUSION)
                .orElseThrow(AssertionError::new).getExpression();
        Assertions.assertEquals(2, converted.getInList().size());
        Assertions.assertEquals(LocalDateTime.of(2025, 1, 1, 0, 0),
                ((ConnectorLiteral) converted.getInList().get(0)).getValue());
        Assertions.assertEquals(LocalDateTime.of(2025, 1, 2, 0, 0),
                ((ConnectorLiteral) converted.getInList().get(1)).getValue());
    }

    @Test
    public void zonedTimestampNormalizationDoesNotChangeFamiliesOrLowerScale() {
        SlotReference timestamp = slot(targetTable, "event_time", ScalarType.createTimeStampTzType(6));
        TimestampTzLiteral literal = new TimestampTzLiteral("2025-01-01 00:00:00.123456+00:00");
        for (Expression comparison : ImmutableList.of(
                new EqualTo(new Cast(timestamp, TimeStampTzType.of(3)), literal),
                new EqualTo(timestamp, new Cast(literal, TimeStampTzType.of(3))),
                new EqualTo(timestamp, new Cast(literal, DateTimeV2Type.of(6))),
                new EqualTo(timestamp, new Cast(new DateTimeV2Literal("2025-01-01 00:00:00"),
                        TimeStampTzType.of(6))))) {
            Assertions.assertFalse(WriteConstraintExtractor.extract(
                    filterOver(ImmutableSet.of(comparison), timestamp), TARGET_ID, NO_EXCLUSION).isPresent());
        }
    }

    @Test
    public void crossTablePredicateIsDropped() {
        TableIf other = Mockito.mock(TableIf.class);
        Mockito.when(other.getId()).thenReturn(2L);
        SlotReference slot = slot(other, "id", ScalarType.INT);
        Plan plan = filterOver(ImmutableSet.of(new EqualTo(slot, new IntegerLiteral(1))), slot);

        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void mixedConjunctsKeepOnlyTargetArm() {
        TableIf other = Mockito.mock(TableIf.class);
        Mockito.when(other.getId()).thenReturn(2L);
        SlotReference targetSlot = slot(targetTable, "id", ScalarType.INT);
        SlotReference otherSlot = slot(other, "id", ScalarType.INT);
        Set<Expression> conjuncts = ImmutableSet.of(
                new EqualTo(targetSlot, new IntegerLiteral(1)),
                new EqualTo(otherSlot, new IntegerLiteral(2)));
        Plan plan = filterOver(conjuncts, targetSlot);

        Optional<ConnectorPredicate> result = WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent());
        // only the single target-arm survives -> a lone comparison, not an AND of both
        Assertions.assertTrue(result.get().getExpression() instanceof ConnectorComparison);
    }

    @Test
    public void multipleTargetConjunctsAreAnded() {
        SlotReference a = slot(targetTable, "id", ScalarType.INT);
        SlotReference b = slot(targetTable, "v", ScalarType.INT);
        Set<Expression> conjuncts = ImmutableSet.of(
                new EqualTo(a, new IntegerLiteral(1)),
                new GreaterThan(b, new IntegerLiteral(2)));
        Plan plan = filterOver(conjuncts, a);

        Optional<ConnectorPredicate> result = WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent());
        Assertions.assertTrue(result.get().getExpression() instanceof ConnectorAnd);
        Assertions.assertEquals(2, ((ConnectorAnd) result.get().getExpression()).getConjuncts().size());
    }

    @Test
    public void injectedExclusionDropsSyntheticColumnConjunct() {
        // Load-bearing (critic finding 1 = BLOCKER): a synthetic column slot built via fromColumn has
        // getOriginalTable() == target, so the origin-table check alone would let it through. Only the
        // injected exclusion predicate drops it. Prove both halves.
        SlotReference synthetic = slot(targetTable, "rowid_col", ScalarType.INT);
        Plan plan = filterOver(ImmutableSet.of(new EqualTo(synthetic, new IntegerLiteral(1))), synthetic);

        Assertions.assertTrue(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent(), "without exclusion the synthetic-column conjunct slips through");

        Predicate<SlotReference> excludeRowId = s -> "rowid_col".equalsIgnoreCase(s.getName());
        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, excludeRowId).isPresent(), "the injected exclusion predicate must drop the synthetic-column conjunct");
    }

    @Test
    public void targetConjunctUnrepresentableByConverterIsDropped() {
        // a target-only predicate the neutral converter cannot represent (column-to-column) yields nothing
        SlotReference a = slot(targetTable, "id", ScalarType.INT);
        SlotReference b = slot(targetTable, "v", ScalarType.INT);
        Plan plan = filterOver(ImmutableSet.of(new EqualTo(a, b)), a);

        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void targetConjunctsDropOnlyTheUnconvertibleArm() {
        // O5-2-GAP-001: with two TARGET-only conjuncts where one is convertible (id = 1) and the other is an
        // unconvertible column-to-column comparison (v = w), the converter drops only the unconvertible conjunct
        // (per-conjunct, NOT the whole AND) -> a lone surviving comparison. multipleTargetConjunctsAreAnded covers
        // two convertible arms; targetConjunctUnrepresentableByConverterIsDropped covers a single unconvertible
        // arm; neither covers per-conjunct drop inside a multi-conjunct AND (which only widens the filter -> safe).
        SlotReference id = slot(targetTable, "id", ScalarType.INT);
        SlotReference v = slot(targetTable, "v", ScalarType.INT);
        SlotReference w = slot(targetTable, "w", ScalarType.INT);
        Set<Expression> conjuncts = ImmutableSet.of(
                new EqualTo(id, new IntegerLiteral(1)),     // convertible
                new EqualTo(v, w));                          // target-only, column-to-column -> unconvertible

        Optional<ConnectorPredicate> result =
                WriteConstraintExtractor.extract(filterOver(conjuncts, id), TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent(), "the convertible target conjunct survives");
        Assertions.assertTrue(result.get().getExpression() instanceof ConnectorComparison, "only the convertible arm remains -> a lone comparison, not an AND of one");
        Assertions.assertEquals("id",
                ((ConnectorColumnRef) ((ConnectorComparison) result.get().getExpression()).getLeft())
                        .getColumnName());
    }

    @Test
    public void conjunctWithoutInputSlotsIsDropped() {
        SlotReference slot = slot(targetTable, "id", ScalarType.INT);
        Plan plan = filterOver(ImmutableSet.of(BooleanLiteral.of(true)), slot);

        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void recursesIntoChildFilters() {
        SlotReference slot = slot(targetTable, "id", ScalarType.INT);
        TargetScan leaf = new TargetScan(targetTable, ImmutableList.of(slot));
        LogicalFilter<?> inner = new LogicalFilter<>(
                ImmutableSet.of(new EqualTo(slot, new IntegerLiteral(1))), leaf);
        LogicalFilter<?> outer = new LogicalFilter<>(
                ImmutableSet.of(new GreaterThan(slot, new IntegerLiteral(0))), inner);

        Optional<ConnectorPredicate> result = WriteConstraintExtractor.extract(outer, TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent());
        Assertions.assertTrue(result.get().getExpression() instanceof ConnectorAnd);
        Assertions.assertEquals(2, ((ConnectorAnd) result.get().getExpression()).getConjuncts().size());
    }

    @Test
    public void planWithoutFilterReturnsEmpty() {
        SlotReference slot = slot(targetTable, "id", ScalarType.INT);
        Plan plan = new LogicalEmptyRelation(new RelationId(0), ImmutableList.of((NamedExpression) slot));

        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void nullPlanReturnsEmpty() {
        Assertions.assertFalse(WriteConstraintExtractor.extract(null, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void targetAliasKeepsThePhysicalPredicate() {
        SlotReference id = slot(targetTable, "id", ScalarType.INT);
        SlotReference qualified = id.withQualifier(ImmutableList.of("target_alias"));
        Plan plan = new LogicalFilter<>(ImmutableSet.of(new EqualTo(qualified, new IntegerLiteral(1))),
                new TargetScan(targetTable, ImmutableList.of(id)));
        Assertions.assertTrue(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void updateProjectionDoesNotReplaceTheReadPredicate() {
        SlotReference id = slot(targetTable, "id", ScalarType.INT);
        Plan plan = new LogicalProject<>(ImmutableList.of(new Alias(new IntegerLiteral(2), "id")),
                filterOver(ImmutableSet.of(new EqualTo(id, new IntegerLiteral(1))), id));
        ConnectorPredicate predicate = WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION)
                .orElseThrow(AssertionError::new);
        ConnectorComparison comparison = (ConnectorComparison) predicate.getExpression();
        Assertions.assertEquals(1L, ((ConnectorLiteral) comparison.getRight()).getValue());
    }

    @Test
    public void reversedComparisonKeepsItsMeaning() {
        SlotReference id = slot(targetTable, "id", ScalarType.INT);
        ConnectorPredicate predicate = WriteConstraintExtractor.extract(
                filterOver(ImmutableSet.of(new LessThan(new IntegerLiteral(1), id)), id),
                TARGET_ID, NO_EXCLUSION).orElseThrow(AssertionError::new);
        ConnectorComparison comparison = (ConnectorComparison) predicate.getExpression();
        Assertions.assertEquals(ConnectorComparison.Operator.GT, comparison.getOperator());
        Assertions.assertEquals(1L, ((ConnectorLiteral) comparison.getRight()).getValue());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void mergeUsesTargetOnConjunctOnly(boolean hasInsert) {
        TableIf other = Mockito.mock(TableIf.class);
        Mockito.when(other.getId()).thenReturn(2L);
        SlotReference target = slot(targetTable, "id", ScalarType.INT);
        SlotReference source = slot(other, "id", ScalarType.INT);
        Expression on = new And(new EqualTo(target, source), new EqualTo(target, new IntegerLiteral(7)));
        Plan join = new LogicalJoin<>(hasInsert ? JoinType.RIGHT_OUTER_JOIN : JoinType.INNER_JOIN,
                ImmutableList.of(), ImmutableList.of(on),
                new TargetScan(targetTable, ImmutableList.of(target)),
                filterOver(ImmutableSet.of(new GreaterThan(source, new IntegerLiteral(3))), source), null);
        Plan action = new LogicalFilter<>(ImmutableSet.of(new GreaterThan(target, new IntegerLiteral(5))), join);
        Plan project = new LogicalProject<>(ImmutableList.of(target), action);
        ConnectorComparison predicate = (ConnectorComparison) WriteConstraintExtractor.extract(
                project, TARGET_ID, NO_EXCLUSION).orElseThrow(AssertionError::new).getExpression();
        Assertions.assertEquals(7L, ((ConnectorLiteral) predicate.getRight()).getValue());
        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(
                project, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void partitionSourcesRequireTableIdentityButGeneratedRowsAreIndependent() {
        ExternalTable target = targetTableWithId();
        ExternalTable alias = Mockito.mock(ExternalTable.class);
        Mockito.when(alias.getId()).thenReturn(2L);
        SlotReference id = externalSlot(target, "id");
        Partitions partitions = Mockito.mock(Partitions.class);
        PartitionsTableValuedFunction catalog = Mockito.mock(PartitionsTableValuedFunction.class);
        Mockito.when(partitions.getCatalogFunction()).thenReturn(catalog);
        Mockito.when(catalog.getSourceTable()).thenReturn(alias);
        Assertions.assertTrue(extractWithFunction(target, id, partitions).isEmpty(),
                "a different catalog id does not prove the metadata source independent");
        Mockito.when(catalog.getSourceTable()).thenReturn(target);
        Assertions.assertTrue(extractWithFunction(target, id, partitions).isEmpty());
        Assertions.assertTrue(extractWithFunction(target, id, Mockito.mock(Numbers.class)).isPresent());
        Assertions.assertTrue(extractWithFunction(target, id, Mockito.mock(TableValuedFunction.class)).isEmpty());
    }

    private Optional<ConnectorPredicate> extractWithFunction(ExternalTable target, SlotReference id,
            TableValuedFunction function) {
        Mockito.when(function.getName()).thenReturn("source");
        LogicalTVFRelation source = new LogicalTVFRelation(new RelationId(3), function, ImmutableList.of());
        Plan join = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                ImmutableList.of(new EqualTo(id, new IntegerLiteral(7))), fileScan(target, id), source, null);
        return WriteConstraintExtractor.extract(join, TARGET_ID, NO_EXCLUSION);
    }

    @Test
    public void externalSourceRequiresDistinctPhysicalTableRegardlessOfSnapshotId() {
        ExternalTable table = targetTableWithId();
        ExternalTable other = Mockito.mock(ExternalTable.class);
        Mockito.when(other.getId()).thenReturn(2L);
        SlotReference target = externalSlot(table, "id");
        SlotReference source = externalSlot(other, "id");
        Plan join = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(target, source)),
                ImmutableList.of(new EqualTo(target, new IntegerLiteral(7))),
                fileScan(table, target), fileScan(other, source), null);
        UUID uuid = UUID.randomUUID();
        StatementContext statement = Mockito.mock(StatementContext.class);
        Mockito.when(statement.getSnapshot(table, Optional.empty(), Optional.empty())).thenReturn(
                Optional.of(PluginDrivenMvccSnapshot.deferred(ConnectorMvccSnapshot.builder()
                        .tableUuid(uuid).snapshotId(1).build())));
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setStatementContext(statement);
        context.setThreadLocalInfo();
        try {
            Assertions.assertFalse(WriteConstraintExtractor.extract(join, TARGET_ID, NO_EXCLUSION).isPresent());
            Mockito.when(statement.getSnapshot(other, Optional.empty(), Optional.empty())).thenReturn(
                    Optional.of(PluginDrivenMvccSnapshot.deferred(ConnectorMvccSnapshot.builder()
                            .tableUuid(uuid).snapshotId(2).build())));
            Assertions.assertFalse(WriteConstraintExtractor.extract(join, TARGET_ID, NO_EXCLUSION).isPresent());
            Mockito.when(statement.getSnapshot(other, Optional.empty(), Optional.empty())).thenReturn(
                    Optional.of(PluginDrivenMvccSnapshot.deferred(ConnectorMvccSnapshot.builder()
                            .tableUuid(UUID.randomUUID()).snapshotId(1).build())));
            Assertions.assertTrue(WriteConstraintExtractor.extract(join, TARGET_ID, NO_EXCLUSION).isPresent());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private LogicalFileScan fileScan(ExternalTable table, SlotReference slot) {
        return new LogicalFileScan(new RelationId((int) table.getId()), table, ImmutableList.of("db1"),
                ImmutableList.of(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.of(ImmutableList.of(slot)));
    }

    @Test
    public void deleteRequiresRowLocalSelectionEvenWithATargetFilter() {
        ExternalTable table = targetTableWithId();
        SlotReference id = externalSlot(table, "id");
        Plan filter = filterOver(ImmutableSet.of(new EqualTo(id, new IntegerLiteral(1))), id);
        LogicalExternalRowLevelDeleteSink<Plan> sink = new LogicalExternalRowLevelDeleteSink<>(
                Mockito.mock(ExternalDatabase.class), table, ImmutableList.of(), ImmutableList.of(id),
                Optional.empty(), Optional.empty(), filter);
        ConnectorPredicate independent = WriteConstraintExtractor.extract(sink, TARGET_ID, NO_EXCLUSION).orElseThrow();
        Assertions.assertTrue(independent.isRowLocalDelete());
        Assertions.assertTrue(independent.getExpression() instanceof ConnectorComparison);

        Plan sort = new LogicalSort<>(ImmutableList.of(new OrderKey(id, true, true)), filter);
        Plan limit = new LogicalLimit<>(1, 0, LimitPhase.ORIGIN, sort);
        Plan postLimit = new LogicalFilter<>(ImmutableSet.of(new EqualTo(id, new IntegerLiteral(2))), limit);
        ConnectorPredicate limited = WriteConstraintExtractor.extract(sink.withChildren(ImmutableList.of(postLimit)),
                TARGET_ID, NO_EXCLUSION).orElseThrow();
        Assertions.assertFalse(limited.isRowLocalDelete());
        Assertions.assertEquals(1L, ((ConnectorLiteral) ((ConnectorComparison) limited.getExpression())
                .getRight()).getValue());

        // A per-row comparison does not need to be convertible into a conflict filter.
        Plan scalar = filterOver(ImmutableSet.of(new EqualTo(id, externalSlot(table, "v"))), id);
        ConnectorPredicate unsupported = WriteConstraintExtractor.extract(sink.withChildren(ImmutableList.of(scalar)),
                TARGET_ID, NO_EXCLUSION).orElseThrow();
        Assertions.assertTrue(unsupported.isRowLocalDelete());
        Assertions.assertNull(unsupported.getExpression());

        Plan join = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(),
                ImmutableList.of(new EqualTo(id, new IntegerLiteral(1))), filter,
                new LogicalEmptyRelation(new RelationId(1), ImmutableList.of()), null);
        ConnectorPredicate joined = WriteConstraintExtractor.extract(sink.withChildren(ImmutableList.of(join)),
                TARGET_ID, NO_EXCLUSION).orElseThrow();
        Assertions.assertFalse(joined.isRowLocalDelete());
    }

    @Test
    public void mergeCannotNarrowAnotherReadOfTheTargetOrPreservedSide() {
        SlotReference target = slot(targetTable, "id", ScalarType.INT);
        SlotReference source = slot(targetTable, "id", ScalarType.INT);
        Expression restriction = new EqualTo(target, new IntegerLiteral(7));
        TargetScan left = new TargetScan(targetTable, ImmutableList.of(target));
        Plan selfJoin = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN, ImmutableList.of(),
                ImmutableList.of(restriction), left, new TargetScan(targetTable, ImmutableList.of(source)), null);
        Assertions.assertFalse(WriteConstraintExtractor.extract(selfJoin, TARGET_ID, NO_EXCLUSION).isPresent());
        Plan preserved = new LogicalJoin<>(JoinType.LEFT_OUTER_JOIN, ImmutableList.of(),
                ImmutableList.of(restriction), left, new LogicalEmptyRelation(
                        new RelationId(1), ImmutableList.of(source)), null);
        Assertions.assertFalse(WriteConstraintExtractor.extract(preserved, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void selfJoinSourceFilterCannotRestrictTargetConflicts() {
        SlotReference target = slot(targetTable, "id", ScalarType.INT);
        SlotReference source = slot(targetTable, "id", ScalarType.INT);
        Plan sourceFilter = filterOver(ImmutableSet.of(new EqualTo(source, new IntegerLiteral(1))), source);
        Plan join = new LogicalJoin<>(JoinType.INNER_JOIN, ImmutableList.of(new EqualTo(target, source)),
                new TargetScan(targetTable, ImmutableList.of(target)), sourceFilter, null);
        Assertions.assertFalse(WriteConstraintExtractor.extract(join, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void slotMustBelongToTheScannedOccurrence() {
        SlotReference scanned = slot(targetTable, "id", ScalarType.INT);
        SlotReference differentOccurrence = slot(targetTable, "id", ScalarType.INT);
        Plan plan = new LogicalFilter<>(ImmutableSet.of(new EqualTo(differentOccurrence, new IntegerLiteral(1))),
                new TargetScan(targetTable, ImmutableList.of(scanned)));
        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    @Test
    public void renamedPhysicalColumnCannotBecomeAWritePredicate() {
        SlotReference id = slot(targetTable, "id", ScalarType.INT);
        SlotReference renamed = id.withName("other_column");
        Plan plan = new LogicalFilter<>(ImmutableSet.of(new EqualTo(renamed, new IntegerLiteral(1))),
                new TargetScan(targetTable, ImmutableList.of(id)));
        Assertions.assertFalse(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent());
    }

    // ───────── complete-predicate extraction (the whole-file "metadata delete" fast path) ─────────

    /**
     * The complete variant only accepts a plan that is provably "target table → filter(s) → sink": the leaf must
     * be the target {@link org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation}, so a
     * {@link LogicalEmptyRelation} (which cannot even arise from a DELETE, but would mean "no rows") is rejected
     * rather than read as an unfiltered delete of everything.
     */
    private Plan completePlanOver(Set<Expression> conjuncts, SlotReference output) {
        ExternalTable externalTarget = targetTableWithId();
        return new LogicalFilter<>(conjuncts, new TargetScan(externalTarget, ImmutableList.of(output)));
    }

    private SlotReference externalSlot(ExternalTable table, String name) {
        return SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column(name, ScalarType.INT), ImmutableList.of());
    }

    private ExternalTable targetTableWithId() {
        ExternalTable externalTarget = Mockito.mock(ExternalTable.class);
        Mockito.when(externalTarget.getId()).thenReturn(TARGET_ID);
        return externalTarget;
    }

    /** A minimal concrete target-table scan standing in for the DELETE's {@code LogicalFileScan} leaf. */
    private static final class TargetScan extends LogicalCatalogRelation {
        private final List<Slot> output;

        TargetScan(TableIf table, List<Slot> output) {
            super(new RelationId(0), PlanType.LOGICAL_FILE_SCAN, table, ImmutableList.of("db1"));
            this.output = ImmutableList.copyOf(output);
        }

        @Override
        public List<Slot> computeOutput() {
            return output;
        }

        @Override
        public LogicalCatalogRelation withRelationId(RelationId relationId) {
            return this;
        }

        @Override
        public LogicalCatalogRelation withTableAlias(String tableAlias) {
            return this;
        }

        @Override
        public Plan withGroupExprLogicalPropChildren(Optional<GroupExpression> groupExpression,
                Optional<LogicalProperties> logicalProperties, List<Plan> children) {
            return this;
        }

        @Override
        public Plan withGroupExpression(Optional<GroupExpression> groupExpression) {
            return this;
        }
    }

    @Test
    public void completePredicateIsExtractedOverTheTargetScan() {
        ExternalTable externalTarget = targetTableWithId();
        SlotReference id = externalSlot(externalTarget, "id");

        Optional<ConnectorExpression> result = WriteConstraintExtractor.extractCompletePredicate(
                completePlanOver(ImmutableSet.of(new EqualTo(id, new IntegerLiteral(1))), id),
                TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent());
        Assertions.assertTrue(result.get() instanceof ConnectorComparison);
        Assertions.assertEquals("id",
                ((ConnectorColumnRef) ((ConnectorComparison) result.get()).getLeft()).getColumnName());
    }

    @Test
    public void completePredicateWithoutWhereClauseIsAlwaysTrue() {
        ExternalTable externalTarget = targetTableWithId();
        TargetScan scan = new TargetScan(externalTarget, ImmutableList.of());

        Optional<ConnectorExpression> result =
                WriteConstraintExtractor.extractCompletePredicate(scan, TARGET_ID, NO_EXCLUSION);

        Assertions.assertTrue(result.isPresent(), "DELETE without WHERE is an always-true predicate");
        Assertions.assertTrue(result.get() instanceof ConnectorLiteral);
        Assertions.assertEquals(Boolean.TRUE, ((ConnectorLiteral) result.get()).getValue());
    }

    @Test
    public void completePredicateBailsOutWhenAnyConjunctIsUnrepresentable() {
        // The loose variant drops the column-to-column arm (safe there: it only widens a conflict filter), but a
        // whole-file delete must not: a dropped conjunct would drop files that still hold live rows.
        ExternalTable externalTarget = targetTableWithId();
        SlotReference id = externalSlot(externalTarget, "id");
        SlotReference v = externalSlot(externalTarget, "v");
        SlotReference w = externalSlot(externalTarget, "w");
        Plan plan = completePlanOver(ImmutableSet.of(
                new EqualTo(id, new IntegerLiteral(1)),
                new EqualTo(v, w)), id);

        Assertions.assertTrue(WriteConstraintExtractor.extract(plan, TARGET_ID, NO_EXCLUSION).isPresent(),
                "the loose extractor keeps the representable arm");
        Assertions.assertFalse(
                WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION).isPresent(),
                "the complete extractor must refuse the whole predicate instead of guessing");
    }

    @Test
    public void completePredicateBailsOutOnCrossTableConjunct() {
        ExternalTable externalTarget = targetTableWithId();
        TableIf other = Mockito.mock(TableIf.class);
        Mockito.when(other.getId()).thenReturn(2L);
        SlotReference id = externalSlot(externalTarget, "id");
        SlotReference otherId = slot(other, "id", ScalarType.INT);

        Plan plan = completePlanOver(ImmutableSet.of(
                new EqualTo(id, new IntegerLiteral(1)),
                new EqualTo(otherId, new IntegerLiteral(2))), id);

        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION)
                .isPresent(), "a conjunct over another table cannot be honoured by a whole-file delete");
    }

    @Test
    public void completePredicateBailsOutOnSyntheticConjuncts() {
        // Provenance between an engine-injected $row_id conjunct and a user column that merely shares a
        // synthetic-looking name cannot be established here, so the exact extractor must fall back instead of
        // dropping the conjunct (dropping it would widen the delete).
        ExternalTable externalTarget = targetTableWithId();
        SlotReference id = externalSlot(externalTarget, "id");
        SlotReference rowId = externalSlot(externalTarget, "__DORIS_ICEBERG_ROWID_COL__");
        Plan plan = completePlanOver(ImmutableSet.of(
                new EqualTo(id, new IntegerLiteral(1)),
                new EqualTo(rowId, new IntegerLiteral(0))), id);
        Predicate<SlotReference> excludeRowId = s -> "__DORIS_ICEBERG_ROWID_COL__".equalsIgnoreCase(s.getName());

        Optional<ConnectorExpression> result =
                WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, excludeRowId);

        Assertions.assertFalse(result.isPresent(), "a synthetic conjunct must disable the fast path");
    }

    @Test
    public void completePredicateBailsOutOnNonLinearPlan() {
        // Anything that can restrict rows without showing up as a LogicalFilter (a join, set operation,
        // aggregate, limit, ...) must disable the fast path: its predicate is not part of what we can see.
        Plan join = Mockito.mock(LogicalJoin.class);

        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(join, TARGET_ID, NO_EXCLUSION)
                .isPresent());
    }

    @Test
    public void completePredicateBailsOutOnEmptyRelationLeaf() {
        SlotReference id = externalSlot(targetTableWithId(), "id");
        Plan plan = new LogicalFilter<>(ImmutableSet.of(new EqualTo(id, new IntegerLiteral(1))),
                new LogicalEmptyRelation(new RelationId(0), ImmutableList.of(id)));

        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION)
                .isPresent(), "a non-table leaf cannot prove the delete touches whole table files");
    }

    @Test
    public void completePredicateBailsOutOnAliasRenamedSlots() {
        // Alias.toSlot keeps the original table/column but renames the slot. Emitting that name would target a
        // different physical column, so the exact extractor must fall back instead of trusting it.
        ExternalTable externalTarget = targetTableWithId();
        SlotReference physical = externalSlot(externalTarget, "b");
        SlotReference renamed = physical.withName("a");
        Plan plan = completePlanOver(ImmutableSet.of(new EqualTo(renamed, new IntegerLiteral(1))), renamed);

        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(plan, TARGET_ID, NO_EXCLUSION)
                .isPresent(), "a renamed slot no longer denotes its physical column");
    }

    @Test
    public void completePredicateBailsOutOnSyntheticNameCollision() {
        // $partition_spec_id is both an Iceberg-injected name and a legal physical column name. The exclusion
        // list is name-based, so a matching conjunct must be rejected rather than silently dropped as
        // "synthetic" (which would turn the predicate into always-true and delete every file).
        ExternalTable externalTarget = targetTableWithId();
        SlotReference physical = externalSlot(externalTarget, "$partition_spec_id");
        Plan plan = completePlanOver(ImmutableSet.of(new EqualTo(physical, new IntegerLiteral(1))), physical);
        Predicate<SlotReference> excludeSyntheticNames =
                slot -> "$partition_spec_id".equalsIgnoreCase(slot.getName());

        Assertions.assertFalse(WriteConstraintExtractor.extractCompletePredicate(
                        plan, TARGET_ID, excludeSyntheticNames).isPresent(),
                "a name collision must fall back; dropping the conjunct would widen the delete to everything");
    }
}
