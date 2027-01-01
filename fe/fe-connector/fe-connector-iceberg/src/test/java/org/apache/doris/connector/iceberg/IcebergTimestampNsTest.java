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
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class IcebergTimestampNsTest {
    @Test
    public void identitySetPredicatesPlanExactlyTheMatchingFiles() throws Exception {
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db", "ns_sets"), schema, spec,
                Collections.singletonMap("format-version", "3"));
        long modern = 1704164645123456789L;
        List<Long> values = List.of(-1L, 0L, 1L, 2L, 1000L, modern, modern + 1, Long.MAX_VALUE);
        AppendFiles append = table.newAppend();
        for (long nanos : values) {
            PartitionData partition = new PartitionData(spec.partitionType());
            partition.set(0, nanos);
            append.appendFile(DataFiles.builder(spec).withPath("memory://data/" + nanos + ".parquet")
                    .withPartition(partition).withFileSizeInBytes(100).withRecordCount(1).build());
        }
        append.commit();
        ConnectorType type = ConnectorType.of("TIMESTAMP_NS");
        ConnectorColumnRef column = new ConnectorColumnRef("ts", type);
        for (IcebergPredicateConverter.Mode mode : IcebergPredicateConverter.Mode.values()) {
            IcebergPredicateConverter converter = IcebergPredicateConverter.forTable(
                    table, table.schema(), ZoneId.of("Asia/Shanghai"), mode);
            // Strict inequalities must distinguish adjacent nanoseconds on either side of the epoch.
            ConnectorLiteral negative = new ConnectorLiteral(type, "1969-12-31 23:59:59.999999999");
            ConnectorLiteral positive = new ConnectorLiteral(type, "1970-01-01 00:00:00.000000001");
            Assertions.assertEquals(List.of(-1L, 0L), plannedNanos(table, converter.convert(
                    new ConnectorComparison(ConnectorComparison.Operator.LT, column, positive))));
            Assertions.assertEquals(values.subList(1, values.size()), plannedNanos(table, converter.convert(
                    new ConnectorComparison(ConnectorComparison.Operator.GT, column, negative))));
            for (List<Long> wanted : List.of(List.of(1L, 2L), List.of(-1L, modern, modern + 1, Long.MAX_VALUE))) {
                List<ConnectorExpression> literals = new ArrayList<>();
                for (long nanos : wanted) {
                    LocalDateTime value = LocalDateTime.ofEpochSecond(Math.floorDiv(nanos, 1_000_000_000L),
                            (int) Math.floorMod(nanos, 1_000_000_000L), ZoneOffset.UTC);
                    literals.add(new ConnectorLiteral(type, value.toString()));
                }
                Assertions.assertEquals(wanted, plannedNanos(table,
                        converter.convert(new ConnectorIn(column, literals, false))));
                if (mode != IcebergPredicateConverter.Mode.CONFLICT) {
                    List<Long> others = new ArrayList<>(values);
                    others.removeAll(wanted);
                    Assertions.assertEquals(others, plannedNanos(table,
                            converter.convert(new ConnectorIn(column, literals, true))));
                }
            }
        }

        // Removing the identity transform does not rewrite the original data files.
        table.updateSpec().removeField("ts").commit();
        table.refresh();
        IcebergPredicateConverter scan = IcebergPredicateConverter.forTable(
                table, table.schema(), ZoneOffset.UTC, IcebergPredicateConverter.Mode.SCAN);
        List<ConnectorExpression> options = new ArrayList<>();
        for (int nanos = 0; nanos < 2048; nanos++) {
            options.add(new ConnectorLiteral(type, LocalDateTime.ofEpochSecond(0, nanos, ZoneOffset.UTC)));
        }
        ConnectorIn in = new ConnectorIn(column, options, false);
        Assertions.assertEquals(List.of(0L, 1L, 2L, 1000L), plannedNanos(table, scan.convert(in)));
        Assertions.assertEquals(List.of(-1L, modern, modern + 1, Long.MAX_VALUE),
                plannedNanos(table, scan.convert(new ConnectorNot(in))));

        Table days = catalog.createTable(TableIdentifier.of("db", "days"), schema,
                PartitionSpec.builderFor(schema).day("ts").build(), Collections.singletonMap("format-version", "3"));
        IcebergPredicateConverter dayScan = IcebergPredicateConverter.forTable(
                days, days.schema(), ZoneOffset.UTC, IcebergPredicateConverter.Mode.SCAN);
        Assertions.assertEquals(Expression.Operation.IN, dayScan.convert(in).get(0).op());
    }

    @Test
    public void writeFiltersSurviveIdentityAddedAfterPlanning() throws Exception {
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        Table table = catalog.createTable(TableIdentifier.of("db", "evolved"), schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "3"));
        ConnectorType type = ConnectorType.of("TIMESTAMP_NS");
        ConnectorIn in = new ConnectorIn(new ConnectorColumnRef("ts", type), List.of(
                new ConnectorLiteral(type, "1970-01-01 00:00:00.000000001"),
                new ConnectorLiteral(type, "1970-01-01 00:00:00.000000002")), false);
        List<Expression> conflict = IcebergPredicateConverter.forTable(table, table.schema(), ZoneOffset.UTC,
                IcebergPredicateConverter.Mode.CONFLICT).convert(in);
        List<Expression> rewrite = IcebergPredicateConverter.forTable(table, table.schema(), ZoneOffset.UTC,
                IcebergPredicateConverter.Mode.REWRITE).convert(in);

        // A commit retry can see files that use a spec absent when the filter was built.
        table.updateSpec().addField("ts").commit();
        PartitionSpec spec = table.spec();
        AppendFiles append = table.newAppend();
        for (long nanos : List.of(1L, 1000L)) {
            PartitionData partition = new PartitionData(spec.partitionType());
            partition.set(0, nanos);
            append.appendFile(DataFiles.builder(spec).withPath("memory://data/" + nanos + ".parquet")
                    .withPartition(partition).withFileSizeInBytes(100).withRecordCount(1).build());
        }
        append.commit();
        table.updateSpec().removeField("ts").commit();
        Assertions.assertAll(
                () -> Assertions.assertEquals(List.of(1L), plannedNanos(table, conflict)),
                () -> Assertions.assertEquals(List.of(1L), plannedNanos(table, rewrite)));
    }

    private static List<Long> plannedNanos(Table table, List<Expression> filters) throws Exception {
        Assertions.assertEquals(1, filters.size());
        List<Long> result = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().filter(filters.get(0)).planFiles()) {
            for (FileScanTask task : tasks) {
                result.add(task.file().partition().get(0, Long.class));
            }
        }
        Collections.sort(result);
        return result;
    }

    @Test
    public void droppedHistoricalPartitionSourceDoesNotBreakMetadata() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));
        Table table = catalog.createTable(TableIdentifier.of("db", "dropped_source"), schema,
                PartitionSpec.builderFor(schema).day("ts").build(),
                Collections.singletonMap("format-version", "1"));
        table.updateSpec().removeField("ts_day").commit();
        table.updateSchema().deleteColumn("ts").commit();
        table.refresh();
        // V1 retains a void partition field after its source column has been removed.
        Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(table));
    }

    @Test
    public void negatedPartialConjunctionMustNotPruneMatchingRows() {
        Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts", Types.DateType.get()));
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        Table table = catalog.createTable(TableIdentifier.of("db", "negated"), schema,
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "3"));
        org.apache.iceberg.TableOperations ops = ((org.apache.iceberg.HasTableOperations) table).operations();
        org.apache.iceberg.TableMetadata base = ops.current();
        ops.commit(base, org.apache.iceberg.TableMetadata.buildFrom(base).setCurrentSchema(new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts", Types.TimestampNanoType.withoutZone())), 2).build());
        table.refresh();
        ConnectorComparison ts = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("ts", ConnectorType.of("TIMESTAMP_NS")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-02"));
        ConnectorComparison id = new ConnectorComparison(ConnectorComparison.Operator.GT,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), 0));
        IcebergPredicateConverter converter = IcebergPredicateConverter.forTable(
                table, table.schema(), ZoneId.of("UTC"), IcebergPredicateConverter.Mode.SCAN);
        ConnectorAnd partial = new ConnectorAnd(java.util.Arrays.asList(ts, id));
        Assertions.assertEquals(1, converter.convert(partial).size());
        // id=1, ts=Jan 3 must survive NOT(ts=Jan 2 AND id>0); NOT(id>0) would lose it.
        Assertions.assertTrue(converter.convert(new ConnectorNot(partial)).isEmpty());
        Assertions.assertEquals(1, converter.convert(new ConnectorNot(id)).size());
    }

    @Test
    public void nanosecondCalendarPartitionsDoNotBuildOutOfRangeMvBoundaries() {
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));

        for (PartitionSpec spec : new PartitionSpec[] {
                PartitionSpec.builderFor(schema).year("ts").build(),
                PartitionSpec.builderFor(schema).month("ts").build(),
                PartitionSpec.builderFor(schema).day("ts").build(),
                PartitionSpec.builderFor(schema).hour("ts").build()}) {
            InMemoryCatalog catalog = new InMemoryCatalog();
            catalog.initialize("test", Collections.emptyMap());
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "t"), schema, spec,
                    Collections.singletonMap("format-version", "3"));
            Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(table));
        }
    }

    @Test
    public void nanosecondTimestampRoundTripsWithoutTimezone() {
        ConnectorType mapped = IcebergTypeMapping.fromIcebergType(
                Types.TimestampNanoType.withoutZone(), false, false);
        Assertions.assertEquals("TIMESTAMP_NS", mapped.getTypeName());
        Assertions.assertEquals(Types.TimestampNanoType.withoutZone(),
                IcebergTypeMapping.toIcebergPrimitive(ConnectorType.of("TIMESTAMP_NS")));
        Assertions.assertEquals("UNSUPPORTED", IcebergTypeMapping.fromIcebergType(
                Types.TimestampNanoType.withZone(), false, false).getTypeName());
    }

    @Test
    public void predicatesPreserveNanosecondsInEveryMode() {
        Schema schema = new Schema(Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()));
        for (IcebergPredicateConverter.Mode mode : IcebergPredicateConverter.Mode.values()) {
            for (String zone : new String[] {"UTC", "Asia/Shanghai", "America/New_York"}) {
                IcebergPredicateConverter converter = new IcebergPredicateConverter(schema, ZoneId.of(zone), mode);
                for (String text : new String[] {"2024-01-02 03:04:05.123456789",
                        "1969-12-31 23:59:59.999999999", "1677-09-21 00:12:43.145224192",
                        "2262-04-11 23:47:16.854775807"}) {
                    long expected = (long) IcebergPartitionUtils.parsePartitionValueFromString(
                            text, Types.TimestampNanoType.withoutZone(), ZoneId.of(zone));
                    for (ConnectorLiteral literal : new ConnectorLiteral[] {
                            new ConnectorLiteral(ConnectorType.of("STRING"), text),
                            new ConnectorLiteral(ConnectorType.of("TIMESTAMP_NS"),
                                    LocalDateTime.parse(text.replace(' ', 'T')))}) {
                        List<Expression> expressions = converter.convert(new ConnectorComparison(
                                ConnectorComparison.Operator.EQ,
                                new ConnectorColumnRef("ts", ConnectorType.of("TIMESTAMP_NS")), literal));
                        Assertions.assertEquals(1, expressions.size(), mode + " " + text);
                        Assertions.assertEquals(expected,
                                ((UnboundPredicate<?>) expressions.get(0)).literal().value());
                    }
                }
            }
        }
    }

    @Test
    public void offsetPartitionsUseSessionCivilTimeAndKeepNanoseconds() {
        String input = "2024-01-01 00:00:00.123456789+08:00";
        String[] zones = {"UTC", "Asia/Shanghai", "America/New_York"};
        String[] expected = {"2023-12-31 16:00:00.123456789", "2024-01-01 00:00:00.123456789",
                "2023-12-31 11:00:00.123456789"};
        for (int i = 0; i < zones.length; i++) {
            ZoneId zone = ZoneId.of(zones[i]);
            Assertions.assertEquals(IcebergPartitionUtils.parsePartitionValueFromString(
                    expected[i], Types.TimestampNanoType.withoutZone(), zone),
                    IcebergPartitionUtils.parsePartitionValueFromString(
                            input, Types.TimestampNanoType.withoutZone(), zone));
        }
    }

    @Test
    public void writeDefaultsPreserveNanoseconds() {
        for (long nanos : new long[] {Long.MIN_VALUE, -1, 0, 1, 123456789, Long.MAX_VALUE}) {
            String sql = IcebergWriteSchemaContext.toDorisSql(
                    Types.TimestampNanoType.withoutZone(), nanos, false, false);
            Assertions.assertTrue(sql.startsWith("'") && sql.endsWith("'"));
            String text = sql.substring(1, sql.length() - 1);
            Assertions.assertEquals(nanos, IcebergPartitionUtils.parsePartitionValueFromString(
                    text, Types.TimestampNanoType.withoutZone(), ZoneId.of("UTC")));
        }
    }

    @Test
    public void addColumnDefaultsAcceptNanosecondDateTimes() {
        String text = "2024-01-02 03:04:05.123456789";
        Assertions.assertEquals(1704164645123456789L, IcebergSchemaBuilder.parseDefaultLiteral(
                text, Types.TimestampNanoType.withoutZone()).value());
        Assertions.assertEquals(Long.MIN_VALUE, IcebergSchemaBuilder.parseDefaultLiteral(
                "1677-09-21 00:12:43.145224192", Types.TimestampNanoType.withoutZone()).value());
        Assertions.assertThrows(IllegalArgumentException.class, () -> IcebergSchemaBuilder.parseDefaultLiteral(
                "2262-04-11 23:47:16.854775808", Types.TimestampNanoType.withoutZone()));
    }

    @Test
    public void addColumnDefaultSurvivesSchemaCommitAndWritePlanning() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        Table table = catalog.createTable(TableIdentifier.of("db", "defaults"),
                new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "3"));
        String text = "2024-01-02 03:04:05.123456789";
        table.updateSchema().addColumn("ts", Types.TimestampNanoType.withoutZone(), null,
                IcebergSchemaBuilder.parseDefaultLiteral(text, Types.TimestampNanoType.withoutZone())).commit();
        Assertions.assertEquals(1704164645123456789L, table.schema().findField("ts").initialDefault());
        Assertions.assertEquals(1704164645123456789L, table.schema().findField("ts").writeDefault());
        IcebergWriteSchemaContext context = IcebergWriteSchemaContext.create(
                table, "defaults", Optional.empty(), false, false);
        Assertions.assertEquals("'" + text + "'", context.getColumns().get(1).getDefaultValueSql());
    }

    @Test
    public void staticIdentityPartitionAcceptsDateOnly() {
        for (String zone : new String[] {"UTC", "Asia/Shanghai", "America/New_York"}) {
            Object expected = IcebergPartitionUtils.parsePartitionValueFromString(
                    "2024-01-01 00:00:00", Types.TimestampNanoType.withoutZone(), ZoneId.of(zone));
            Assertions.assertEquals(expected, IcebergPartitionUtils.parsePartitionValueFromString(
                    "2024-01-01", Types.TimestampNanoType.withoutZone(), ZoneId.of(zone)));
        }
    }

    @Test
    public void identityPartitionsPreserveNanosecondsAcrossEpochAndTimezones() {
        for (String zone : new String[] {"UTC", "Asia/Shanghai", "America/New_York"}) {
            for (long nanos : new long[] {Long.MIN_VALUE, -1, 0, 1, 123456789, Long.MAX_VALUE}) {
                String text = IcebergPartitionUtils.serializePartitionValue(
                        Types.TimestampNanoType.withoutZone(), nanos, ZoneId.of(zone));
                Assertions.assertEquals(nanos, IcebergPartitionUtils.parsePartitionValueFromString(
                        text, Types.TimestampNanoType.withoutZone(), ZoneId.of(zone)));
            }
        }
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergPartitionUtils.parsePartitionValueFromString("2262-04-11 23:47:16.854775808",
                        Types.TimestampNanoType.withoutZone(), ZoneId.of("UTC")));
    }
}
