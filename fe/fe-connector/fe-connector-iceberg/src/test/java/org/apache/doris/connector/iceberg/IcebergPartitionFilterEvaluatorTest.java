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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

class IcebergPartitionFilterEvaluatorTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(2, "id", Types.IntegerType.get()));

    @Test
    void loadsEachTaskSpecOnceEvenWhenNoPredicateIsProven() {
        IcebergPartitionFilterEvaluator evaluator = new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, intPredicate(ConnectorComparison.Operator.EQ, 7));
        PartitionSpec byDay = PartitionSpec.builderFor(SCHEMA).withSpecId(1).day("ts").build();
        PartitionSpec byId = PartitionSpec.builderFor(SCHEMA).withSpecId(2).identity("id").build();
        AtomicInteger loads = new AtomicInteger();
        for (PartitionSpec spec : List.of(byDay, byId, byDay, byId)) {
            PartitionData partition = new PartitionData(spec.partitionType());
            partition.set(0, 7);
            DataFile file = DataFiles.builder(spec).withPath("data/file.parquet").withPartition(partition)
                    .withRecordCount(1).withFileSizeInBytes(1024).build();
            Assertions.assertEquals(spec == byId ? Set.of(0) : Set.of(), evaluator.enforced(file, () -> {
                loads.incrementAndGet();
                return spec;
            }));
        }
        Assertions.assertEquals(2, loads.get());
    }

    @Test
    void wholeDayBoundsAreEnforcedButWithinDayBoundRemains() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Math.toIntExact(LocalDate.of(2026, 10, 12).toEpochDay()));
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                timestampPredicate(ConnectorComparison.Operator.GE, "2026-10-12T00:00:00"),
                timestampPredicate(ConnectorComparison.Operator.LT, "2026-10-13T00:00:00"),
                timestampPredicate(ConnectorComparison.Operator.GE, "2026-10-12T13:00:00")));
        Assertions.assertEquals(Set.of(0, 1), new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET));
    }

    @Test
    void mixedPreEpochDayKeepsTheRowFilter() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        // A single Java-written file can contain both noon on Dec 30 and Dec 31 00:00:00.999999.
        var day = Transforms.<Long>day().bind(Types.TimestampType.withoutZone());
        partition.set(0, day.apply(-129600000000L));
        Assertions.assertEquals(day.apply(-86399000001L), partition.get(0, Integer.class));
        DataFile mixed = DataFiles.builder(spec).withPath("data/mixed.parquet")
                .withPartition(partition).withFileSizeInBytes(1024).withRecordCount(2).build();
        Expression beforeMidnight = Expressions.lessThan("ts", -86400000000L);
        Assertions.assertTrue(new InclusiveMetricsEvaluator(SCHEMA, beforeMidnight).eval(mixed));
        Assertions.assertTrue(new Evaluator(spec.partitionType(), Projections.strict(spec).project(beforeMidnight))
                .eval(mixed.partition()));
        ConnectorExpression filter = timestampPredicate(ConnectorComparison.Operator.LT, "1969-12-31T00:00:00");
        IcebergPartitionFilterEvaluator evaluator = new IcebergPartitionFilterEvaluator(SCHEMA, ZoneOffset.UTC, filter);
        Assertions.assertTrue(evaluator.enforced(spec, partition, FileFormat.PARQUET).isEmpty());
    }

    @Test
    void orcSkippedHourKeepsLocalTimeBoundsWithoutDisablingOtherProofs() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).hour("ts").identity("id").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 475010);
        partition.set(1, 7);
        ConnectorExpression filter = new ConnectorAnd(List.of(
                timestampPredicate(ConnectorComparison.Operator.GE, "2024-03-10T02:00:00"),
                timestampPredicate(ConnectorComparison.Operator.LT, "2024-03-10T03:00:00"),
                intPredicate(ConnectorComparison.Operator.EQ, 7)));
        IcebergPartitionFilterEvaluator evaluator = new IcebergPartitionFilterEvaluator(
                SCHEMA, java.time.ZoneId.of("America/New_York"), filter);
        Assertions.assertEquals(Set.of(0, 1, 2), evaluator.enforced(spec, partition, FileFormat.PARQUET));
        Assertions.assertEquals(Set.of(2), evaluator.enforced(spec, partition, FileFormat.ORC));
        Assertions.assertEquals(Set.of(0, 1, 2), evaluator.enforced(spec, partition, FileFormat.PARQUET));
    }

    @Test
    void historicalMonthSpecCannotProveADayRange() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).month("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, (2026 - 1970) * 12 + 9);
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                timestampPredicate(ConnectorComparison.Operator.GE, "2026-10-12T00:00:00"),
                timestampPredicate(ConnectorComparison.Operator.LT, "2026-10-13T00:00:00")));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET).isEmpty());
    }

    @Test
    void hourPartitionProvesWholeHourButNotMinutesWithinIt() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).hour("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Math.toIntExact(LocalDate.of(2026, 10, 12).toEpochDay() * 24 + 13));
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                timestampPredicate(ConnectorComparison.Operator.GE, "2026-10-12T13:00:00"),
                timestampPredicate(ConnectorComparison.Operator.LT, "2026-10-12T14:00:00"),
                timestampPredicate(ConnectorComparison.Operator.GE, "2026-10-12T13:30:00")));
        Assertions.assertEquals(Set.of(0, 1), new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET));
    }

    @Test
    void numericTruncateRetainsValueFiltersAndBucketCannotProveEquality() {
        PartitionSpec truncate = PartitionSpec.builderFor(SCHEMA).truncate("id", 10).build();
        PartitionData values = new PartitionData(truncate.partitionType());
        values.set(0, 20);
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                intPredicate(ConnectorComparison.Operator.GE, 20),
                intPredicate(ConnectorComparison.Operator.LT, 30),
                intPredicate(ConnectorComparison.Operator.EQ, 21)));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(truncate, values, FileFormat.PARQUET).isEmpty());

        PartitionSpec bucket = PartitionSpec.builderFor(SCHEMA).bucket("id", 16).build();
        PartitionData bucketValues = new PartitionData(bucket.partitionType());
        bucketValues.set(0, Transforms.<Integer>bucket(16).bind(Types.IntegerType.get()).apply(21));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, intPredicate(ConnectorComparison.Operator.EQ, 21))
                .enforced(bucket, bucketValues, FileFormat.PARQUET).isEmpty());
    }

    @Test
    void overflowingIntTruncateRetainsFilterWithoutFileMetrics() {
        assertTruncateRetainsFilter(Types.IntegerType.get(), ConnectorType.of("INT"), Integer.MIN_VALUE,
                ConnectorComparison.Operator.GE, 0L, Expressions.greaterThanOrEqual("id", 0));
    }

    @Test
    void overflowingLongTruncateRetainsFilterWithoutFileMetrics() {
        assertTruncateRetainsFilter(Types.LongType.get(), ConnectorType.of("BIGINT"), Long.MIN_VALUE,
                ConnectorComparison.Operator.GE, 0L, Expressions.greaterThanOrEqual("id", 0L));
    }

    @Test
    void overflowingTruncateLiteralCannotProveAnOrdinaryPartition() {
        assertTruncateRetainsFilter(Types.IntegerType.get(), ConnectorType.of("INT"), 21,
                ConnectorComparison.Operator.LT, (long) Integer.MIN_VALUE + 1,
                Expressions.lessThan("id", Integer.MIN_VALUE + 1));
        assertTruncateRetainsFilter(Types.LongType.get(), ConnectorType.of("BIGINT"), 21L,
                ConnectorComparison.Operator.LT, Long.MIN_VALUE + 1,
                Expressions.lessThan("id", Long.MIN_VALUE + 1));
    }

    @Test
    void numericTruncateKeepsNotInButStillProvesNullnessAndOtherPartitionFields() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).truncate("id", 10).day("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 20);
        partition.set(1, Math.toIntExact(LocalDate.of(2026, 10, 12).toEpochDay()));
        ConnectorColumnRef id = new ConnectorColumnRef("id", ConnectorType.of("INT"));
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                new ConnectorIn(id, List.of(ConnectorLiteral.ofInt(1)), true),
                new ConnectorIsNull(id, true),
                timestampPredicate(ConnectorComparison.Operator.GE, "2026-10-12T00:00:00")));
        Assertions.assertEquals(Set.of(1, 2), new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET));
        partition.set(0, null);
        Assertions.assertEquals(Set.of(0), new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, new ConnectorIsNull(id, false)).enforced(spec, partition, FileFormat.PARQUET));
    }

    private static void assertTruncateRetainsFilter(Type icebergType, ConnectorType dorisType, Number rowValue,
            ConnectorComparison.Operator operator, long literal, Expression rowFilter) {
        Schema schema = new Schema(Types.NestedField.optional(1, "id", icebergType));
        PartitionSpec spec = PartitionSpec.builderFor(schema).truncate("id", 10).build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Transforms.<Number>truncate(10).bind(icebergType).apply(rowValue));
        DataFile file = DataFiles.builder(spec).withPath("data/truncate-overflow.parquet")
                .withPartition(partition).withFileSizeInBytes(1024).withRecordCount(1).build();
        PartitionData row = new PartitionData(schema.asStruct());
        row.set(0, rowValue);
        Assertions.assertFalse(new Evaluator(schema.asStruct(), rowFilter).eval(row));
        Assertions.assertNull(file.lowerBounds());
        Assertions.assertNull(file.upperBounds());
        Assertions.assertTrue(new Evaluator(spec.partitionType(), Projections.inclusive(spec).project(rowFilter))
                .eval(file.partition()));
        Assertions.assertTrue(new InclusiveMetricsEvaluator(schema, rowFilter).eval(file));
        // A TRUE residual from Iceberg is insufficient: numeric truncate can wrap either the
        // signed-minimum row value or the predicate boundary, even with ordinary partition values.
        Assertions.assertEquals(Expression.Operation.TRUE,
                ResidualEvaluator.of(spec, rowFilter, true).residualFor(file.partition()).op());
        ConnectorExpression predicate = new ConnectorComparison(operator,
                new ConnectorColumnRef("id", dorisType), new ConnectorLiteral(dorisType, literal));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                schema, ZoneOffset.UTC, predicate).enforced(spec, partition, FileFormat.PARQUET).isEmpty());
    }

    @Test
    void nullPartitionDoesNotProveNegatedComparisonsOrNotIn() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        ConnectorColumnRef id = new ConnectorColumnRef("id", ConnectorType.of("INT"));
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                intPredicate(ConnectorComparison.Operator.NE, 1),
                new ConnectorIn(id, List.of(ConnectorLiteral.ofInt(1)), true),
                new ConnectorIsNull(id, false),
                new ConnectorIsNull(id, true)));
        Assertions.assertEquals(Set.of(2), new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET));
    }

    @Test
    void unsupportedConjunctsCannotBorrowAnInclusiveProof() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 2);
        ConnectorColumnRef id = new ConnectorColumnRef("id", ConnectorType.of("INT"));
        ConnectorExpression nullNotIn = new ConnectorIn(id,
                List.of(ConnectorLiteral.ofInt(1), ConnectorLiteral.ofNull(id.getType())), true);
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                new ConnectorAnd(List.of(intPredicate(ConnectorComparison.Operator.GE, 1), nullNotIn)),
                nullNotIn,
                intPredicate(ConnectorComparison.Operator.GE, 1)));
        Assertions.assertEquals(Set.of(2), new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET));
    }

    @Test
    void renamedFieldBindsByIdAndUnpartitionedSpecKeepsFilters() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 2);
        Schema renamed = new Schema(Types.NestedField.optional(2, "renamed_id", Types.IntegerType.get()));
        ConnectorType type = ConnectorType.of("INT");
        ConnectorExpression predicates = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("renamed_id", type), new ConnectorLiteral(type, 2L));
        Assertions.assertEquals(Set.of(0), new IcebergPartitionFilterEvaluator(
                renamed, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                renamed, ZoneOffset.UTC, predicates)
                .enforced(PartitionSpec.unpartitioned(), new PartitionData(Types.StructType.of()),
                        FileFormat.PARQUET).isEmpty());
    }

    private static ConnectorExpression intPredicate(ConnectorComparison.Operator op, int value) {
        ConnectorType type = ConnectorType.of("INT");
        return new ConnectorComparison(op, new ConnectorColumnRef("id", type),
                new ConnectorLiteral(type, (long) value));
    }

    static ConnectorExpression timestampPredicate(ConnectorComparison.Operator op, String value) {
        ConnectorType type = ConnectorType.of("DATETIMEV2", 0, 6);
        return new ConnectorComparison(op, new ConnectorColumnRef("ts", type),
                new ConnectorLiteral(type, LocalDateTime.parse(value)));
    }

    @Test
    void zonedTimestampUsesUtcLiteralFieldsInEverySessionZone() {
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampType.withZone()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).day("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Math.toIntExact(LocalDate.of(2021, 11, 7).toEpochDay()));
        ConnectorColumnRef ts = new ConnectorColumnRef("ts", ConnectorType.of("TIMESTAMPTZ", 27, 6));
        ConnectorExpression predicates = new ConnectorAnd(List.of(new ConnectorComparison(
                ConnectorComparison.Operator.GE, ts,
                new ConnectorLiteral(ConnectorType.of("TIMESTAMPTZ", 27, 0),
                        LocalDateTime.parse("2021-11-07T00:00:00"))),
                new ConnectorComparison(ConnectorComparison.Operator.LT, ts,
                        new ConnectorLiteral(ts.getType(), LocalDateTime.parse("2021-11-08T00:00:00")))));
        for (String zone : List.of("UTC", "America/New_York", "Asia/Shanghai")) {
            Assertions.assertEquals(Set.of(0, 1), new IcebergPartitionFilterEvaluator(
                    schema, java.time.ZoneId.of(zone), predicates).enforced(spec, partition, FileFormat.PARQUET));
        }
    }

    @Test
    void rangeSerializesOnlyTheEnforcedIndices() throws Exception {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 2);
        IcebergPartitionFilterEvaluator evaluator = new IcebergPartitionFilterEvaluator(SCHEMA, ZoneOffset.UTC,
                intPredicate(ConnectorComparison.Operator.EQ, 2));
        IcebergScanRange range = new IcebergScanRange.Builder().path("file:///table/data.parquet")
                .partitionEnforcedConjuncts(evaluator.enforced(spec, partition, FileFormat.PARQUET)).build();
        partition.set(0, 3);
        Assertions.assertTrue(evaluator.enforced(spec, partition, FileFormat.PARQUET).isEmpty());
        Assertions.assertEquals(Set.of(0), range.getPartitionEnforcedConjuncts());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(range);
        }
        try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            IcebergScanRange restored = (IcebergScanRange) input.readObject();
            Assertions.assertEquals(Set.of(0), restored.getPartitionEnforcedConjuncts());
        }
    }

    @Test
    void changedPartitionSourceTypeKeepsThePredicate() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, 2);
        Schema widened = new Schema(Types.NestedField.optional(2, "id", Types.LongType.get()));
        ConnectorType type = ConnectorType.of("BIGINT");
        ConnectorExpression predicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", type), new ConnectorLiteral(type, 2L));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                widened, ZoneOffset.UTC, predicate).enforced(spec, partition, FileFormat.PARQUET).isEmpty());
    }

    @Test
    void datePartitionMustBeRepresentableEvenForIsNotNull() {
        Schema schema = new Schema(Types.NestedField.optional(1, "d", Types.DateType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("d").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        IcebergPartitionFilterEvaluator evaluator = new IcebergPartitionFilterEvaluator(schema, ZoneOffset.UTC,
                new ConnectorIsNull(new ConnectorColumnRef("d", ConnectorType.of("DATEV2")), true));
        partition.set(0, Math.toIntExact(LocalDate.of(2026, 10, 12).toEpochDay()));
        Assertions.assertEquals(Set.of(0), evaluator.enforced(spec, partition, FileFormat.PARQUET));
        partition.set(0, Math.toIntExact(LocalDate.of(12000, 1, 1).toEpochDay()));
        Assertions.assertTrue(evaluator.enforced(spec, partition, FileFormat.PARQUET).isEmpty());
    }

    @Test
    void timestampSetCannotCoverAnEntireDay() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Math.toIntExact(LocalDate.of(2026, 10, 12).toEpochDay()));
        ConnectorType type = ConnectorType.of("DATETIMEV2", 27, 6);
        ConnectorIn filter = new ConnectorIn(new ConnectorColumnRef("ts", type), List.of(
                new ConnectorLiteral(type, LocalDateTime.parse("2026-10-12T01:00:00")),
                new ConnectorLiteral(type, LocalDateTime.parse("2026-10-13T01:00:00"))), false);
        IcebergPartitionFilterEvaluator evaluator = new IcebergPartitionFilterEvaluator(SCHEMA, ZoneOffset.UTC, filter);
        Set<Integer> empty = evaluator.enforced(spec, partition, FileFormat.PARQUET);
        Assertions.assertTrue(empty.isEmpty());
        Assertions.assertSame(empty, evaluator.enforced(spec, partition, FileFormat.PARQUET));
    }

    @Test
    void unrepresentableTimestampPartitionCannotHideColumnMaterialization() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        PartitionData partition = new PartitionData(spec.partitionType());
        partition.set(0, Math.toIntExact(LocalDate.of(12000, 1, 1).toEpochDay()));
        ConnectorExpression predicates = new ConnectorAnd(List.of(
                timestampPredicate(ConnectorComparison.Operator.GE, "2000-01-01T00:00:00"),
                new ConnectorIsNull(new ConnectorColumnRef("ts", ConnectorType.of("DATETIMEV2", 27, 6)), true)));
        Assertions.assertTrue(new IcebergPartitionFilterEvaluator(
                SCHEMA, ZoneOffset.UTC, predicates).enforced(spec, partition, FileFormat.PARQUET).isEmpty());
    }
}
