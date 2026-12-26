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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsPartitionFilterSaturatedException;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorFilterConstraint;
import org.apache.doris.connector.spi.pushdown.ConnectorFunctionCall;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;

import org.apache.hadoop.hive.metastore.PartFilterExprUtil;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree;
import org.apache.hadoop.hive.metastore.parser.ExpressionTree.LeafNode;
import org.apache.hadoop.hive.metastore.parser.FilterLexer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Tests {@link HiveConnectorMetadata#applyFilter} partition pruning (P3-T07 batch C).
 *
 * <p>WHY: this is the direct analog of fe-connector-hudi's HudiPartitionPruningTest —
 * both exercise the same EQ/IN partition-pruning helpers (the Hudi T05 fix was mirrored
 * from this Hive code). The tests are intentionally near-identical; they differ only in
 * the handle type and that Hive resolves matched partition NAMES to
 * {@link HmsPartitionInfo} via {@code getPartitions} (capped at 100000), whereas Hudi
 * keeps the matched relative paths. Consolidating the two is deferred to the P7 Hive
 * migration. These assertions pin: EQ / IN on partition columns prune; predicates on
 * non-partition columns never prune; a no-effect predicate leaves the handle untouched
 * ({@code Optional.empty()}); a zero-match predicate yields an empty pruned set.</p>
 */
public class HiveConnectorMetadataPartitionPruningTest {

    private static final List<String> PARTITIONS = Arrays.asList(
            "year=2023/month=12",
            "year=2024/month=01",
            "year=2024/month=02");

    private static final List<String> PART_KEYS = Arrays.asList("year", "month");

    @Test
    public void testLocalFallbackPrunesIntegralValuesNumerically() {
        // A quoted/API-created partition key is not a valid Hive filter identifier, so the connector falls back
        // to the local prefilter - whose result IS the logical selected view. It must therefore compare INT
        // values the way the typed pruner does: `p-x = 1` selects the partitions rendered as `1` AND `01`.
        List<String> parts = Arrays.asList("p-x=1", "p-x=01", "p-x=2");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("p-x"))
                .partitionKeyTypes(Collections.singletonMap("p-x", "INT"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("p-x", "1")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Arrays.asList("p-x=1", "p-x=01"), prunedLocations(result));
    }

    @Test
    public void testLocalFallbackComparesDecimalValuesNumerically() {
        List<String> parts = Arrays.asList("d=1", "d=1.00", "d=1.0000", "d=2");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("d"))
                .partitionKeyTypes(Collections.singletonMap("d", "DECIMAL(10,2)"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("d", "1")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Arrays.asList("d=1", "d=1.00", "d=1.0000"), prunedLocations(result));
    }

    @Test
    public void testLocalFallbackComparesFloatingPointValuesNumerically() {
        assertFloatingPointValuesMatch(
                "FLOAT", Arrays.asList("p-x=1.0", "p-x=1.00", "p-x=1e0", "p-x=1.00000001", "p-x=2.0"));
        assertFloatingPointValuesMatch(
                "DOUBLE", Arrays.asList(
                        "p-x=1.0", "p-x=1.00", "p-x=1e0", "p-x=1.00000000000000001", "p-x=2.0"));
    }

    private void assertFloatingPointValuesMatch(String typeName, List<String> parts) {
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("p-x"))
                .partitionKeyTypes(Collections.singletonMap("p-x", typeName))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("p-x", "1.0")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(parts.subList(0, 4), prunedLocations(result));
    }

    @Test
    public void testLocalFallbackComparesBooleanValuesByValue() {
        // Hive accepts `true`/`false` and `1`/`0` interchangeably for a boolean partition key, and the predicate
        // literal carries whichever spelling the query used. `b = TRUE` and `b = 1` are the same predicate, so
        // both must keep every partition stored under either spelling; a raw text compare drops all of them.
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(Arrays.asList("b=true", "b=false", "b=1", "b=0")),
                HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = typedHandle("b", "BOOLEAN");

        Assertions.assertEquals(Arrays.asList("b=true", "b=1"),
                prunedLocations(applyFilter(metadata, handle, eq("b", "TRUE"))));
        Assertions.assertEquals(Arrays.asList("b=true", "b=1"),
                prunedLocations(applyFilter(metadata, handle, eq("b", "1"))));
        Assertions.assertEquals(Arrays.asList("b=false", "b=0"),
                prunedLocations(applyFilter(metadata, handle, eq("b", "false"))));
    }

    @Test
    public void testLocalFallbackComparesDateValuesByValue() {
        // The DDL may spell the partition value `2024-1-1` while the predicate's canonical text is
        // `2024-01-01`. Both are the same day, and only the day is what the typed Nereids pruner compares.
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(Arrays.asList("d=2024-1-1", "d=2024-01-01", "d=2023-01-01")),
                HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = typedHandle("d", "DATEV2");

        Assertions.assertEquals(Arrays.asList("d=2024-1-1", "d=2024-01-01"),
                prunedLocations(applyFilter(metadata, handle, eq("d", "2024-01-01"))));
    }

    @Test
    public void testLocalFallbackPreservesCompactAndTwoDigitDatePartitions() {
        // Doris decodes both HMS/API-created spellings as 2024-01-01. Dropping either here also removes
        // it from the connector-filtered logical view, before the engine's typed pruner can inspect it.
        assertDatePartitionsMatch(LocalDate.of(2024, 1, 1),
                Arrays.asList("d=20240101", "d=240101", "d=24-01-01", "d=2024-01-01", "d=2024-1-1",
                        "d=20240102", "d=240102", "d=24-01-02", "d=2024-01-02"),
                Arrays.asList("d=20240101", "d=240101", "d=24-01-01", "d=2024-01-01", "d=2024-1-1"));
    }

    @Test
    public void testLocalFallbackUsesDorisTwoDigitYearBoundary() {
        // Doris maps 00..69 to 2000..2069 and 70..99 to 1970..1999, for separated and compact dates.
        List<String> parts = Arrays.asList("d=00-01-01", "d=000101", "d=2000-01-01",
                "d=69-01-01", "d=690101", "d=2069-01-01",
                "d=70-01-01", "d=700101", "d=1970-01-01",
                "d=99-01-01", "d=990101", "d=1999-01-01");
        assertDatePartitionsMatch(LocalDate.of(2000, 1, 1), parts,
                Arrays.asList("d=00-01-01", "d=000101", "d=2000-01-01"));
        assertDatePartitionsMatch(LocalDate.of(2069, 1, 1), parts,
                Arrays.asList("d=69-01-01", "d=690101", "d=2069-01-01"));
        assertDatePartitionsMatch(LocalDate.of(1970, 1, 1), parts,
                Arrays.asList("d=70-01-01", "d=700101", "d=1970-01-01"));
        assertDatePartitionsMatch(LocalDate.of(1999, 1, 1), parts,
                Arrays.asList("d=99-01-01", "d=990101", "d=1999-01-01"));
    }

    @Test
    public void testLocalFallbackDoesNotExpandFourDigitDateYears() {
        List<String> parts = Arrays.asList("d=0024-01-01", "d=00240101", "d=24-01-01", "d=240101",
                "d=2024-01-01", "d=0000-01-01", "d=00000101", "d=00-01-01", "d=000101");
        assertDatePartitionsMatch(LocalDate.of(24, 1, 1), parts,
                Arrays.asList("d=0024-01-01", "d=00240101"));
        assertDatePartitionsMatch(LocalDate.of(0, 1, 1), parts,
                Arrays.asList("d=0000-01-01", "d=00000101"));
    }

    @Test
    public void testLocalFallbackKeepsDateFormsItCannotParse() {
        // This prefilter need not understand every Doris spelling. Unknown or invalid text stays in the
        // selected superset so the typed engine parser, not a raw-string fallback, decides its meaning.
        assertDatePartitionsMatch(LocalDate.of(2024, 1, 1),
                Arrays.asList("d=2024.01.01", "d=2024-01-01 00%3A00%3A00", "d=024-01-01", "d=4-01-01",
                        "d=2024-02-30", "d=2024-01-01", "d=2024-01-02"),
                Arrays.asList("d=2024.01.01", "d=2024-01-01 00%3A00%3A00", "d=024-01-01", "d=4-01-01",
                        "d=2024-02-30", "d=2024-01-01"));
    }

    @Test
    public void testLocalFallbackKeepsDatePartitionsForUnparsedPredicate() {
        List<String> parts = Arrays.asList("d=2024-01-01", "d=2024-01-02");
        for (String typeName : Arrays.asList("DATE", "DATEV2")) {
            HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                    new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
            HiveTableHandle handle = typedHandle("d", typeName);
            ConnectorExpression expr = in("d", "2024-01-01", "2024.01.02");

            Assertions.assertFalse(applyFilter(metadata, handle, expr).isPresent());
            Assertions.assertEquals(parts, partitionNames(metadata.listPartitions(null, handle, Optional.of(expr))));
        }
    }

    @Test
    public void testLocalFallbackComparesTimestampValuesByValue() {
        // A literal without a sub-second part renders as `2024-01-01 10:00:00` (hiveDateTimeString), so a stored
        // partition carrying an all-zero fractional suffix denotes the same instant and must survive. A real
        // fractional part is a different instant and must still be pruned out.
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(Arrays.asList("ts=2024-01-01 10:00:00.000", "ts=2024-01-01 10:00:00",
                        "ts=2024-01-01 10:00:00.500", "ts=2024-01-02 10:00:00")),
                HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = typedHandle("ts", "DATETIMEV2");

        Assertions.assertEquals(Arrays.asList("ts=2024-01-01 10:00:00.000", "ts=2024-01-01 10:00:00"),
                prunedLocations(applyFilter(metadata, handle, eq("ts", "2024-01-01 10:00:00"))));
        Assertions.assertEquals(Collections.singletonList("ts=2024-01-01 10:00:00.500"),
                prunedLocations(applyFilter(metadata, handle, eq("ts", "2024-01-01 10:00:00.500000"))));
    }

    @Test
    public void testTimestampTzFallbackKeepsPartitionsForOffsetAndLocalLiterals() {
        List<String> parts = Arrays.asList("ts=2024-01-01 00%3A00%3A00/region=west",
                "ts=2024-01-01 08%3A00%3A00/region=west",
                "ts=2024-01-01 00%3A00%3A00/region=east");
        HmsFilterClient client = new HmsFilterClient(parts, Collections.emptyList());
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Arrays.asList("ts", "region"))
                .partitionKeyTypes(Map.of("ts", "TIMESTAMPTZ", "region", "STRING"))
                .build();
        ConnectorType type = ConnectorType.of("TIMESTAMPTZ", 6, 0);
        OffsetDateTime offsetValue = OffsetDateTime.parse("2024-01-01T08:00:00+08:00");
        for (LocalDateTime value : Arrays.asList(offsetValue.toLocalDateTime(),
                offsetValue.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime())) {
            ConnectorColumnRef column = new ConnectorColumnRef("ts", type);
            ConnectorLiteral literal = new ConnectorLiteral(type, value);
            for (ConnectorExpression timestampPredicate : Arrays.asList(
                    new ConnectorComparison(ConnectorComparison.Operator.EQ, column, literal),
                    new ConnectorIn(column, Collections.singletonList(literal), false))) {
                Assertions.assertFalse(applyFilter(metadata, handle, timestampPredicate).isPresent());
                Assertions.assertEquals(parts, partitionNames(metadata.listPartitions(
                        null, handle, Optional.of(timestampPredicate))));
                ConnectorExpression combined = and(timestampPredicate, eq("region", "west"));
                Optional<FilterApplicationResult<ConnectorTableHandle>> result = applyFilter(metadata, handle,
                        combined);
                Assertions.assertTrue(result.isPresent());
                Assertions.assertEquals(parts.subList(0, 2), prunedLocations(result));
                Assertions.assertEquals(parts.subList(0, 2),
                        partitionNames(metadata.listPartitions(null, handle, Optional.of(combined))));
            }
        }
        Assertions.assertNull(client.filter);
        Assertions.assertTrue(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testLocalFallbackRetainsExcessTimestampPrecisionForEqualityAndIn() {
        // DATETIMEV2(6) decoding can round these down/up, including second and day carries. This
        // prefilter must not compare their nanoseconds with a microsecond literal and drop matching rows.
        List<String> unknown = Arrays.asList("ts=2024-01-01 10:00:00.1234561",
                "ts=2024-01-01 10:00:00.12345601", "ts=2024-01-01 10:00:00.123456001",
                "ts=2024-01-01 10:00:00.1234569", "ts=2024-01-01 10:00:00.12345699",
                "ts=2024-01-01 10:00:00.123456999", "ts=2024-01-01 10:00:00.999999999",
                "ts=2024-01-01 23:59:59.999999999");
        List<String> parts = new ArrayList<>(unknown);
        parts.addAll(Arrays.asList("ts=2024-01-01 10:00:00.123456", "ts=2024-01-01 10:00:00.123457",
                "ts=2024-01-01 10:00:01", "ts=2024-01-02 00:00:00", "ts=2024-01-03 00:00:00"));
        for (String literal : Arrays.asList("2024-01-01 10:00:00.123456", "2024-01-01 10:00:00.123457",
                "2024-01-01 10:00:01", "2024-01-02 00:00:00")) {
            List<String> expected = new ArrayList<>(unknown);
            expected.add("ts=" + literal);
            for (ConnectorExpression predicate : Arrays.asList(eq("ts", literal), in("ts", literal))) {
                HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                        new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
                Assertions.assertEquals(expected,
                        prunedLocations(applyFilter(metadata, typedHandle("ts", "DATETIMEV2"), predicate)));
            }
        }
    }

    @Test
    public void testLocalFallbackPreservesTwoDigitTimestampYears() {
        List<String> parts = Arrays.asList("ts=24-01-01 10:00:00", "ts=2024-01-01 10:00:00",
                "ts=0024-01-01 10:00:00", "ts=2024-01-02 10:00:00", "ts=2-01-01 10:00:00");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = typedHandle("ts", "DATETIMEV2");
        Assertions.assertEquals(Arrays.asList("ts=24-01-01 10:00:00", "ts=2024-01-01 10:00:00",
                        "ts=2-01-01 10:00:00"),
                prunedLocations(applyFilter(metadata, handle, eq("ts", "2024-01-01 10:00:00"))));
        Assertions.assertEquals(Arrays.asList("ts=0024-01-01 10:00:00", "ts=2-01-01 10:00:00"),
                prunedLocations(applyFilter(metadata, handle, eq("ts", "0024-01-01 10:00:00"))));
    }

    @Test
    public void testLocalFallbackTimestampYearPivotMatchesDateParser() {
        List<String> parts = Arrays.asList("ts=00-01-01 00:00:00", "ts=69-01-01 00:00:00",
                "ts=70-01-01 00:00:00", "ts=99-01-01 00:00:00");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = typedHandle("ts", "DATETIMEV2");
        for (String date : Arrays.asList("2000", "2069", "1970", "1999")) {
            String shortYear = date.substring(2);
            Assertions.assertEquals(Collections.singletonList("ts=" + shortYear + "-01-01 00:00:00"),
                    prunedLocations(applyFilter(metadata, handle, eq("ts", date + "-01-01 00:00:00"))));
        }
    }

    @Test
    public void testHmsFilterDeclinesReservedWordAndAllDigitPartitionKeys() {
        // `date` is a valid partition key, but the metastore filter lexer tokenizes it as KW_DATE and an
        // all-digit name as an IntegralLiteral, while a key operand must be an Identifier: the connector must
        // decline the direct path (which could only fail and taint the pooled client) and prune locally.
        for (String partKey : Arrays.asList("date", "20240101", "in", "IN", "In",
                "between", "BETWEEN", "Between")) {
            String renderedKey = partKey.toLowerCase(Locale.ROOT);
            List<String> parts = Arrays.asList(renderedKey + "=2024-01-01", renderedKey + "=2023-01-01");
            boolean[] filterAttempted = {false};
            FakeHmsClient client = new FakeHmsClient(parts) {
                @Override
                public List<HmsPartitionInfo> listPartitionsByFilter(String dbName, String tableName,
                        String filter) {
                    filterAttempted[0] = true;
                    return super.listPartitionsByFilter(dbName, tableName, filter);
                }
            };
            HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                    client, HiveTestProperties.minimal(), new FakeConnectorContext());
            HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                    .partitionKeyNames(Collections.singletonList(partKey))
                    .partitionKeyTypes(Collections.singletonMap(partKey, "STRING"))
                    .build();

            for (ConnectorExpression predicate : Arrays.asList(
                    eq(partKey, "2024-01-01"), in(partKey, "2024-01-01", "2022-01-01"))) {
                Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                        null, handle, new ConnectorFilterConstraint(predicate));

                Assertions.assertTrue(result.isPresent(), partKey);
                Assertions.assertEquals(Collections.singletonList(renderedKey + "=2024-01-01"),
                        prunedLocations(result), partKey);
                Assertions.assertFalse(filterAttempted[0], partKey + " must not build an HMS filter");
                Assertions.assertTrue(client.wasListPartitionNamesCalled(), partKey + " prunes locally");
            }
        }
    }

    @Test
    public void testHiveParserRejectsReservedIdentifiersRegardlessOfCase() {
        for (String partKey : Arrays.asList("in", "IN", "In", "between", "BETWEEN", "Between")) {
            int tokenType = partKey.equalsIgnoreCase("in") ? FilterLexer.IN : FilterLexer.BETWEEN;
            FilterLexer lexer = new FilterLexer(new ExpressionTree.ANTLRNoCaseStringStream(partKey));
            Assertions.assertEquals(tokenType, lexer.nextToken().getType(), partKey);
            String filter = "(" + partKey + " = '2024-01-01')";
            Assertions.assertThrows(MetaException.class, () -> PartFilterExprUtil.getFilterParser(filter), partKey);
        }
    }

    @Test
    public void testHmsFilterAcceptsIdentifiersContainingReservedWords() throws Exception {
        for (String partKey : Arrays.asList("inside", "between1")) {
            String partitionName = partKey + "=2024-01-01";
            HmsFilterClient client = new HmsFilterClient(Collections.singletonList(partitionName));
            HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                    client, HiveTestProperties.minimal(), new FakeConnectorContext());
            HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                    .partitionKeyNames(Collections.singletonList(partKey))
                    .partitionKeyTypes(Collections.singletonMap(partKey, "STRING"))
                    .build();

            Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                    null, handle, new ConnectorFilterConstraint(eq(partKey, "2024-01-01")));

            Assertions.assertTrue(result.isPresent(), partKey);
            Assertions.assertEquals(Collections.singletonList(partitionName), prunedLocations(result), partKey);
            Assertions.assertEquals("(" + partKey + " = '2024-01-01')", client.filter);
            FilterLexer lexer = new FilterLexer(new ExpressionTree.ANTLRNoCaseStringStream(partKey));
            Assertions.assertEquals(FilterLexer.Identifier, lexer.nextToken().getType(), partKey);
            LeafNode parsed = (LeafNode) PartFilterExprUtil.getFilterParser(client.filter).tree.getRoot();
            Assertions.assertEquals(partKey, parsed.keyName);
            Assertions.assertEquals("2024-01-01", parsed.value);
            Assertions.assertFalse(client.wasListPartitionNamesCalled(), partKey + " must use HMS filtering");
        }
    }

    @Test
    public void testHmsFilterDeclinesCharAndVarcharPartitionKeys() {
        for (String typeName : Arrays.asList("CHAR", "VARCHAR")) {
            List<String> parts = Arrays.asList("code=a", "code=b");
            boolean[] filterAttempted = {false};
            FakeHmsClient client = new FakeHmsClient(parts) {
                @Override
                public List<HmsPartitionInfo> listPartitionsByFilter(String dbName, String tableName,
                        String filter) {
                    filterAttempted[0] = true;
                    return super.listPartitionsByFilter(dbName, tableName, filter);
                }
            };
            HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                    client, HiveTestProperties.minimal(), new FakeConnectorContext());
            HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                    .partitionKeyNames(Collections.singletonList("code"))
                    .partitionKeyTypes(Collections.singletonMap("code", typeName))
                    .build();

            Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                    null, handle, new ConnectorFilterConstraint(eq("code", "a")));

            Assertions.assertTrue(result.isPresent(), typeName);
            Assertions.assertEquals(Collections.singletonList("code=a"), prunedLocations(result), typeName);
            Assertions.assertFalse(filterAttempted[0], typeName + " must not build an HMS filter");
            Assertions.assertTrue(client.wasListPartitionNamesCalled(), typeName + " must prune locally");
        }
    }

    @Test
    public void testHmsFilterDeclinesNativeBinaryMappedToString() {
        List<String> parts = Arrays.asList("code=a", "code=b");
        boolean[] filterAttempted = {false};
        FakeHmsClient client = new FakeHmsClient(parts) {
            @Override
            public List<HmsPartitionInfo> listPartitionsByFilter(String dbName, String tableName, String filter) {
                filterAttempted[0] = true;
                return super.listPartitionsByFilter(dbName, tableName, filter);
            }
        };
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("code"))
                .partitionKeyTypes(Collections.singletonMap("code", "STRING"))
                .partitionKeyHiveTypes(Collections.singletonMap("code", "binary"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("code", "a")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("code=a"), prunedLocations(result));
        Assertions.assertFalse(filterAttempted[0], "native binary must not build an HMS filter");
        Assertions.assertTrue(client.wasListPartitionNamesCalled(), "native binary must prune locally");
    }

    @Test
    public void testHmsFilterDeclinesUppercasePartitionKeyForJdoCaseMismatch() {
        // HMS stores a partition key's directory name LOWERCASED: a STRING key declared `P` is stored as
        // `p=x`. The JDO filter path (ExpressionTree) accepts the emitted `P = 'x'` fragment's key
        // case-insensitively but then compares it against that stored lowercase name, returning a SUCCESSFUL
        // EMPTY partition set - which Doris would adopt as the logical and physical selected view, silently
        // losing every row. Model that JDO response (any filter path yields nothing) and require the connector
        // to decline the direct path and prune locally instead.
        List<String> parts = Arrays.asList("p=1", "p=2");
        HmsFilterClient client = new HmsFilterClient(parts, Collections.emptyList());
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("P"))
                .partitionKeyTypes(Collections.singletonMap("P", "STRING"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("P", "1")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("p=1"), prunedLocations(result));
        Assertions.assertNull(client.filter, "an uppercase key must not build an HMS filter");
        Assertions.assertTrue(client.wasListPartitionNamesCalled(), "uppercase keys must prune locally");
    }

    @Test
    public void testEqOnPartitionColumnPrunes() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), eq("year", "2024"));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2024/month=01", "year=2024/month=02"),
                prunedLocations(result));
        HiveTableHandle prunedHandle = (HiveTableHandle) result.get().getHandle();
        Assertions.assertNotNull(prunedHandle.getPruningBatchStats());
        Assertions.assertEquals(2, prunedHandle.getPruningBatchStats().getRequestedItems());
    }

    @Test
    public void testInOnPartitionColumnPrunes() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), in("month", "01", "12"));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2023/month=12", "year=2024/month=01"),
                prunedLocations(result));
    }

    @Test
    public void testAndOfTwoPartitionColumnsPrunes() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), and(eq("year", "2024"), eq("month", "01")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Collections.singletonList("year=2024/month=01"),
                prunedLocations(result));
    }

    @Test
    public void testHmsFilterPrunesWithoutListingAllPartitionNames() {
        HmsFilterClient client = new HmsFilterClient(Collections.singletonList("year=2024/month=01"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, partitionedHandle(), new ConnectorFilterConstraint(and(eq("year", "2024"), eq("month", "01"))));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("year=2024/month=01"), prunedLocations(result));
        Assertions.assertEquals("(year = '2024' AND month = '01')", client.filter);
        Assertions.assertFalse(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testIntegralPredicateUsesFullNamesAndTypedLocalPruning() {
        // With integral JDO pushdown enabled, Hive can successfully return only p=1 for `p = 1`, omitting the
        // type-equal p=01 partition because JDO compares the rendered partition-name fragment as text. Model
        // that incomplete successful response here: the connector must not call it, and must instead list every
        // name and apply its typed numeric comparison so both partitions remain in the logical selected view.
        HmsFilterClient client = new HmsFilterClient(
                Arrays.asList("p=01", "p=1", "p=2"), Collections.singletonList("p=1"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("p"))
                .partitionKeyTypes(Collections.singletonMap("p", "INT"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("p", "1")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Arrays.asList("p=01", "p=1"), prunedLocations(result));
        Assertions.assertNull(client.filter, "integral predicates must not use an HMS filter");
        Assertions.assertTrue(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testUnknownPartitionTypeDeclinesHmsAndKeepsLocalCandidates() {
        List<String> untypedParts = Arrays.asList("p=01", "p=1", "p=2");
        HmsFilterClient untypedClient = new HmsFilterClient(untypedParts, Collections.singletonList("p=1"));
        HiveConnectorMetadata untypedMetadata = new HiveConnectorMetadata(
                untypedClient, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle untypedHandle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("p"))
                .build();
        for (ConnectorExpression predicate : Arrays.asList(eq("p", "1"), in("p", "1"))) {
            Assertions.assertFalse(applyFilter(untypedMetadata, untypedHandle, predicate).isPresent());
            Assertions.assertEquals(untypedParts, partitionNames(untypedMetadata.listPartitions(
                    null, untypedHandle, Optional.of(predicate))));
        }
        Assertions.assertNull(untypedClient.filter);
        Assertions.assertTrue(untypedClient.wasListPartitionNamesCalled());

        List<String> parts = Arrays.asList("p=01/region=west", "p=1/region=west", "p=2/region=east");
        HmsFilterClient client = new HmsFilterClient(parts, Collections.singletonList("p=1/region=west"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Arrays.asList("p", "region"))
                .partitionKeyTypes(Collections.singletonMap("region", "STRING"))
                .build();
        ConnectorExpression unknownPredicate = eq("p", "1");

        Assertions.assertFalse(applyFilter(metadata, handle, unknownPredicate).isPresent());
        Assertions.assertEquals(parts, partitionNames(metadata.listPartitions(
                null, handle, Optional.of(unknownPredicate))));
        ConnectorExpression combined = and(unknownPredicate, eq("region", "west"));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result = applyFilter(metadata, handle, combined);
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(parts.subList(0, 2), prunedLocations(result));
        Assertions.assertEquals(parts.subList(0, 2),
                partitionNames(metadata.listPartitions(null, handle, Optional.of(combined))));
        Assertions.assertNull(client.filter);
        Assertions.assertTrue(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testFilteredPartitionViewUsesHmsFilterWithoutListingAllPartitionNames() {
        HmsFilterClient client = new HmsFilterClient(Collections.singletonList("year=2024/month=01"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());

        List<ConnectorPartitionInfo> partitions = metadata.listPartitions(null, partitionedHandle(),
                Optional.of(and(eq("year", "2024"), eq("month", "01"))));

        Assertions.assertEquals(1, partitions.size());
        Assertions.assertEquals("year=2024/month=01", partitions.get(0).getPartitionName());
        Assertions.assertEquals("(year = '2024' AND month = '01')", client.filter);
        Assertions.assertFalse(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testPrunedHandleReusesFilteredPartitionView() {
        HmsFilterClient client = new HmsFilterClient(Collections.singletonList("year=2024/month=01"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, partitionedHandle(), new ConnectorFilterConstraint(and(eq("year", "2024"), eq("month", "01"))));
        Assertions.assertTrue(result.isPresent());

        List<ConnectorPartitionInfo> partitions = metadata.listPartitions(null, result.get().getHandle(),
                Optional.empty());

        Assertions.assertEquals(1, partitions.size());
        Assertions.assertEquals("year=2024/month=01", partitions.get(0).getPartitionName());
        Assertions.assertFalse(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testUnsupportedHmsFilterFallsBackToLocalPruning() {
        FakeHmsClient client = new FakeHmsClient(PARTITIONS);
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, partitionedHandle(), new ConnectorFilterConstraint(eq("year", "2024")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2024/month=01", "year=2024/month=02"), prunedLocations(result));
        Assertions.assertTrue(client.wasListPartitionNamesCalled());
    }

    @Test
    public void testSaturatedHmsFilterFallsBackToFullNamesAndTypedStringPruning() {
        List<String> parts = Arrays.asList("code=US%3ACA/n=01", "code=US%3ACA/n=1",
                "code=EU%3ADE/n=01", "code=US%2FCA/n=01");
        List<String> expected = parts.subList(0, 2);
        SaturatedFilterClient client = new SaturatedFilterClient(parts);
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Arrays.asList("code", "n"))
                .partitionKeyTypes(Map.of("code", "STRING", "n", "INT"))
                .build();
        ConnectorExpression predicate = eq("code", "US:CA");

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = applyFilter(metadata, handle, predicate);

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(expected, prunedLocations(result));
        Assertions.assertEquals("(code = 'US:CA')", client.filter);
        Assertions.assertEquals(1, client.filterCalls);
        Assertions.assertTrue(client.wasListPartitionNamesCalled());
        Assertions.assertEquals(-1, client.lastMaxParts);
        Assertions.assertEquals(expected, client.lastRequestedNames);
        Assertions.assertEquals(expected,
                partitionNames(metadata.listPartitions(null, result.get().getHandle(), Optional.empty())));
        Assertions.assertEquals(1, client.filterCalls);
        Assertions.assertEquals(expected,
                partitionNames(metadata.listPartitions(null, handle, Optional.of(predicate))));
        Assertions.assertEquals(2, client.filterCalls);
        Assertions.assertEquals(expected, client.lastRequestedNames);
    }

    @Test
    public void testNonPartitionColumnInAndIsIgnored() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), and(eq("year", "2024"), eq("price", "100")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2024/month=01", "year=2024/month=02"),
                prunedLocations(result));
    }

    @Test
    public void testNonPartitionPredicateOnlyLeavesHandleUntouched() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), eq("price", "100"));
        Assertions.assertFalse(result.isPresent());
    }

    @Test
    public void testPredicateMatchingAllPartitionsHasNoEffect() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), in("year", "2023", "2024"));
        Assertions.assertFalse(result.isPresent());
    }

    @Test
    public void testPredicateMatchingNoPartitionYieldsEmptyPrunedList() {
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), eq("year", "1999"));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertTrue(prunedLocations(result).isEmpty());
    }

    @Test
    public void testHmsFilterDebugSummaryIsBounded() {
        String filter = "x".repeat(HiveConnectorMetadata.MAX_DEBUG_HMS_FILTER_LENGTH + 1);
        String lengthSuffix = "... (length=" + filter.length() + ")";

        String summary = HiveConnectorMetadata.summarizeHmsFilterForDebug(filter);

        Assertions.assertEquals(HiveConnectorMetadata.MAX_DEBUG_HMS_FILTER_LENGTH + lengthSuffix.length(),
                summary.length());
        Assertions.assertTrue(summary.startsWith("x".repeat(HiveConnectorMetadata.MAX_DEBUG_HMS_FILTER_LENGTH)));
        Assertions.assertTrue(summary.endsWith(lengthSuffix));
    }

    @Test
    public void testUnpartitionedTableIsNotTouched() {
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.emptyList())
                .build();
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(handle, eq("year", "2024"));
        Assertions.assertFalse(result.isPresent());
    }

    @Test
    public void parsePartitionNameUnescapesValues() {
        // H1 (unit, durable): the pruning-decision parse must unescape values the same way the sibling
        // HiveWriteUtils.toPartitionValues does, or an escaped partition value never string-equals the
        // unescaped predicate literal. RED before the fix: "US%3ACA".
        Map<String, String> values = HiveConnectorMetadata.parsePartitionName(
                "code=US%3ACA", Collections.singletonList("code"));
        Assertions.assertEquals("US:CA", values.get("code"), "colon-escaped value must be decoded");
    }

    @Test
    public void parsePartitionNameBindsValuesToTheDeclaredKeysPositionally() {
        // Hive's FileUtils.makePartName LOWERCASES the rendered key, so a declared key `P-X` comes back as
        // `p-x`. Binding by the rendered spelling would find no value for the declared key, and because this
        // prefilter's result IS the logical selected view, that silently pruned the whole table to zero rows.
        // MUTATION: keying by the decoded segment name makes values.get("P-X") null here.
        Map<String, String> values = HiveConnectorMetadata.parsePartitionName(
                "p-x=1/part%3D1=v2", Arrays.asList("P-X", "PART=1"));
        Assertions.assertEquals("1", values.get("P-X"),
                "a lowercased rendered key must still bind to the declared key at the same position");
        Assertions.assertEquals("v2", values.get("PART=1"),
                "escaped declared keys bind positionally too");
    }

    @Test
    public void parsePartitionNameRejectsASegmentCountThatCannotBeBound() {
        // Not interpretable -> null, NOT "matches nothing": the caller keeps such a name instead of dropping
        // it, because only the positions tie a value to a key. A sentence like "year=2024" against two
        // declared keys gives no way to say which value belongs to which key.
        Assertions.assertNull(HiveConnectorMetadata.parsePartitionName(
                "year=2024", Arrays.asList("year", "month")));
    }

    @Test
    public void testLocalFallbackBindsUppercaseSpecialCharKeyPositionally() {
        // The metastore filter grammar cannot name `P-X` (dash), so this prunes through the local fallback,
        // where HMS renders the key LOWERCASED (`p-x=1`). RED before the positional binding: the declared key
        // finds no value, every partition is rejected, and the pruned set is EMPTY (silent row loss).
        List<String> parts = Arrays.asList("p-x=1", "p-x=2");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("P-X"))
                .partitionKeyTypes(Collections.singletonMap("P-X", "INT"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("P-X", "1")));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("p-x=1"), prunedLocations(result));
    }

    @Test
    public void testLocalFallbackKeepsNamesItCannotDecode() {
        // A metastore name whose segment count does not match the declared partition keys cannot be bound, so
        // it must be KEPT: dropping it would drop the only partitions that could hold the rows. With nothing
        // prunable left the connector declines the filter entirely (handle untouched = scan everything).
        List<String> parts = Arrays.asList("p-x=1", "p-x=2");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Arrays.asList("P-X", "M"))
                .partitionKeyTypes(Collections.singletonMap("P-X", "INT"))
                .build();

        Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                null, handle, new ConnectorFilterConstraint(eq("P-X", "1")));

        Assertions.assertFalse(result.isPresent(),
                "an undecodable name must survive the prefilter, leaving nothing to prune");
    }

    @Test
    public void testLocalFallbackKeepsNamesWithOtherPartitionKeys() {
        // The table was re-created outside Doris as (q, p) and its names were reloaded before the cached table,
        // which still says (p, q). Integer keys are always pruned here. MUTATION: binding by position only reads
        // q=20/p=10 as p = 20, so `p = 10` prunes every partition away and the query silently returns no rows.
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(Arrays.asList("q=20/p=10", "q=21/p=11")),
                HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Arrays.asList("p", "q"))
                .partitionKeyTypes(Map.of("p", "INT", "q", "INT"))
                .build();
        ConnectorExpression predicate = eq("p", "10");

        Assertions.assertFalse(applyFilter(metadata, handle, predicate).isPresent());
        // With nothing pruned the engine reads the full view, which refuses the names.
        String message = Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.listPartitions(null, handle, Optional.of(predicate))).getMessage();
        Assertions.assertTrue(message.contains("does not match the table's partition keys"), message);
    }

    @Test
    public void testEscapedPartitionValuePrunesInsteadOfDropping() {
        // H1 (end-to-end via applyFilter): a partition value with a Hive-escaped char (":" stored as "%3A")
        // must still match its unescaped predicate literal. RED before the fix: both escaped names fail the
        // string compare -> the pruned set is EMPTY, dropping the real partition (silent row loss).
        List<String> escaped = Arrays.asList("code=US%3ACA", "code=EU%3ADE");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(escaped), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("code"))
                .partitionKeyTypes(Collections.singletonMap("code", "STRING"))
                .build();
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(eq("code", "US:CA")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("code=US%3ACA"), prunedLocations(result));
    }

    @Test
    public void hiveDateTimeStringRendersHiveCanonicalText() {
        // H2 (unit): a DATETIME/TIMESTAMP predicate literal (LocalDateTime) must render Hive-canonical text.
        // String.valueOf would yield ISO "2024-01-01T10:00", never matching "2024-01-01 10:00:00". RED before.
        Assertions.assertEquals("2024-01-01 10:00:00",
                HiveConnectorMetadata.hiveDateTimeString(LocalDateTime.of(2024, 1, 1, 10, 0, 0)));
        Assertions.assertEquals("2024-01-01 00:00:00",
                HiveConnectorMetadata.hiveDateTimeString(LocalDateTime.of(2024, 1, 1, 0, 0, 0)));
        Assertions.assertEquals("2024-01-01 10:00:30",
                HiveConnectorMetadata.hiveDateTimeString(LocalDateTime.of(2024, 1, 1, 10, 0, 30)));
        Assertions.assertEquals("2024-01-01 10:00:00.123456",
                HiveConnectorMetadata.hiveDateTimeString(LocalDateTime.of(2024, 1, 1, 10, 0, 0, 123456 * 1000)));
        Assertions.assertEquals("2024-01-01 10:00:00.1",
                HiveConnectorMetadata.hiveDateTimeString(LocalDateTime.of(2024, 1, 1, 10, 0, 0, 100000 * 1000)));
    }

    @Test
    public void testDatePartitionPredicatePrunesUnchanged() {
        // H2 non-regression: a DATE predicate literal arrives as a LocalDate (not LocalDateTime), so it is NOT
        // diverted to hiveDateTimeString -- String.valueOf(LocalDate) = "2024-01-01" already matches the stored
        // Hive DATE partition value. Guards against the datetime branch accidentally catching DATE columns.
        List<String> parts = Arrays.asList("dt=2024-01-01", "dt=2024-01-02");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("dt"))
                .partitionKeyTypes(Collections.singletonMap("dt", "DATEV2"))
                .build();
        ConnectorComparison dateEq = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("dt", ConnectorType.of("DATEV2")),
                new ConnectorLiteral(ConnectorType.of("DATEV2"), LocalDate.of(2024, 1, 1)));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(dateEq));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("dt=2024-01-01"), prunedLocations(result));
    }

    @Test
    public void testDatetimePartitionPredicatePrunesWithHiveCanonicalText() {
        // H1+H2 composed end-to-end: a DATETIME partition value stored escaped in HMS ("dt=2024-01-01 10%3A00%3A00")
        // must prune-in against a DATETIME predicate literal. RED before H2: the literal renders ISO
        // "2024-01-01T10:00" and matches nothing; RED before H1: the stored ":" stays "%3A". Both are required for
        // the real partition to survive pruning (else silent row loss).
        List<String> parts = Arrays.asList("dt=2024-01-01 10%3A00%3A00", "dt=2024-01-02 00%3A00%3A00");
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList("dt"))
                .partitionKeyTypes(Collections.singletonMap("dt", "DATETIMEV2"))
                .build();
        ConnectorComparison dtEq = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("dt", ConnectorType.of("DATETIMEV2", 6, 0)),
                new ConnectorLiteral(ConnectorType.of("DATETIMEV2", 6, 0), LocalDateTime.of(2024, 1, 1, 10, 0, 0)));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(dtEq));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Collections.singletonList("dt=2024-01-01 10%3A00%3A00"), prunedLocations(result));
    }

    // ===== helpers =====

    private void assertDatePartitionsMatch(LocalDate date, List<String> parts, List<String> expected) {
        for (String typeName : Arrays.asList("DATE", "DATEV2")) {
            HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                    new FakeHmsClient(parts), HiveTestProperties.minimal(), new FakeConnectorContext());
            HiveTableHandle handle = typedHandle("d", typeName);
            ConnectorType type = ConnectorType.of(typeName);
            ConnectorExpression expr = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("d", type), new ConnectorLiteral(type, date));
            Optional<FilterApplicationResult<ConnectorTableHandle>> result = applyFilter(metadata, handle, expr);

            Assertions.assertTrue(result.isPresent());
            Assertions.assertEquals(expected, prunedLocations(result));
            Assertions.assertEquals(expected,
                    partitionNames(metadata.listPartitions(null, handle, Optional.of(expr))));
            Assertions.assertEquals(expected,
                    partitionNames(metadata.listPartitions(null, result.get().getHandle(), Optional.empty())));
        }
    }

    @Test
    public void testComplexLiteralIsNeverAPartitionValue() {
        // p = CAST([TRUE] AS STRING): the engine strips the CAST, so the literal arrives as the element list [true]
        // while BE renders the cast as "[1]"; a MAP or STRUCT literal arrives as its display text. Read as a
        // partition value, either would ask HMS for p = '[true]' and drop the p=[1] partition, and in an IN,
        // skipping just that item would narrow the list to 'x'.
        List<String> parts = Arrays.asList("p=%5B1%5D", "p=x");
        for (ConnectorLiteral literal : complexLiterals()) {
            HmsFilterClient client = new HmsFilterClient(parts, Collections.emptyList());
            HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                    client, HiveTestProperties.minimal(), new FakeConnectorContext());
            HiveTableHandle handle = typedHandle("p", "STRING");
            for (ConnectorExpression expr : Arrays.asList(
                    new ConnectorComparison(ConnectorComparison.Operator.EQ, colRef("p"), literal),
                    new ConnectorIn(colRef("p"), Arrays.asList(literal, lit("x")), false))) {
                Assertions.assertFalse(applyFilter(metadata, handle, expr).isPresent(), expr.toString());
                Assertions.assertEquals(parts,
                        partitionNames(metadata.listPartitions(null, handle, Optional.of(expr))), expr.toString());
            }
            Assertions.assertNull(client.filter, literal.toString());
        }
    }

    @Test
    public void testInListWithAnItemThatIsNotALiteralDoesNotPrune() {
        // p IN (f(), 'x') with a call the planner did not fold: skipping the call would keep only p=x and lose the
        // rows whose p equals what f() returns. A NULL item matches no partition, so the IN still prunes without it.
        HmsFilterClient client = new HmsFilterClient(Arrays.asList("p=a", "p=x"), Collections.singletonList("p=x"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext());
        HiveTableHandle handle = typedHandle("p", "STRING");
        ConnectorExpression withCall = new ConnectorIn(colRef("p"), Arrays.asList(
                new ConnectorFunctionCall("f", ConnectorType.of("STRING"), Collections.emptyList()), lit("x")), false);
        ConnectorExpression withNull = new ConnectorIn(colRef("p"),
                Arrays.asList(ConnectorLiteral.ofNull(ConnectorType.of("STRING")), lit("x")), false);

        Assertions.assertFalse(applyFilter(metadata, handle, withCall).isPresent());
        Assertions.assertNull(client.filter);
        Assertions.assertEquals(Collections.singletonList("p=x"),
                prunedLocations(applyFilter(metadata, handle, withNull)));
    }

    /** An ARRAY, a MAP and a STRUCT literal, each with the value the engine's converter gives that type. */
    private static List<ConnectorLiteral> complexLiterals() {
        return Arrays.asList(
                new ConnectorLiteral(ConnectorType.arrayOf(ConnectorType.of("BOOLEAN")),
                        Collections.singletonList(true)),
                new ConnectorLiteral(ConnectorType.mapOf(ConnectorType.of("STRING"), ConnectorType.of("INT")),
                        "{\"k\":1}"),
                new ConnectorLiteral(ConnectorType.structOf(Collections.singletonList("f"),
                        Collections.singletonList(ConnectorType.of("INT"))), "{\"f\":1}"));
    }

    private List<String> partitionNames(List<ConnectorPartitionInfo> partitions) {
        List<String> names = new ArrayList<>();
        for (ConnectorPartitionInfo partition : partitions) {
            names.add(partition.getPartitionName());
        }
        return names;
    }

    private Optional<FilterApplicationResult<ConnectorTableHandle>> applyFilter(
            HiveTableHandle handle, ConnectorExpression expr) {
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                new FakeHmsClient(PARTITIONS), HiveTestProperties.minimal(), new FakeConnectorContext());
        return metadata.applyFilter(null, handle, new ConnectorFilterConstraint(expr));
    }

    /** A handle over one declared partition key of {@code typeName}, as {@code HmsTypeMapping} names it. */
    private HiveTableHandle typedHandle(String partitionKey, String typeName) {
        return new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(Collections.singletonList(partitionKey))
                .partitionKeyTypes(Collections.singletonMap(partitionKey, typeName))
                .build();
    }

    private Optional<FilterApplicationResult<ConnectorTableHandle>> applyFilter(
            HiveConnectorMetadata metadata, HiveTableHandle handle, ConnectorExpression expr) {
        return metadata.applyFilter(null, handle, new ConnectorFilterConstraint(expr));
    }

    private HiveTableHandle partitionedHandle() {
        return new HiveTableHandle.Builder("db", "t", HiveTableType.HIVE)
                .partitionKeyNames(PART_KEYS)
                .partitionKeyTypes(Map.of("year", "STRING", "month", "STRING"))
                .build();
    }

    private List<String> prunedLocations(Optional<FilterApplicationResult<ConnectorTableHandle>> result) {
        List<HmsPartitionInfo> pruned =
                ((HiveTableHandle) result.get().getHandle()).getPrunedPartitions();
        List<String> locations = new ArrayList<>();
        for (HmsPartitionInfo p : pruned) {
            locations.add(p.getLocation());
        }
        return locations;
    }

    private static ConnectorColumnRef colRef(String name) {
        return new ConnectorColumnRef(name, ConnectorType.of("STRING"));
    }

    private static ConnectorLiteral lit(String value) {
        return new ConnectorLiteral(ConnectorType.of("STRING"), value);
    }

    private static ConnectorComparison eq(String col, String value) {
        return new ConnectorComparison(ConnectorComparison.Operator.EQ, colRef(col), lit(value));
    }

    private static ConnectorIn in(String col, String... values) {
        List<ConnectorExpression> inList = new ArrayList<>();
        for (String v : values) {
            inList.add(lit(v));
        }
        return new ConnectorIn(colRef(col), inList, false);
    }

    private static ConnectorAnd and(ConnectorExpression... children) {
        return new ConnectorAnd(Arrays.asList(children));
    }

    /**
     * Minimal {@link HmsClient} double. {@code listPartitionNames} returns a fixed list;
     * {@code getPartitions} echoes each requested name back as an {@link HmsPartitionInfo}
     * whose location IS the partition name (so the pruning selection can be asserted).
     * The rest fail loud.
     */
    private static class FakeHmsClient implements HmsClient {
        private final List<String> partitionNames;
        private boolean listPartitionNamesCalled;

        FakeHmsClient(List<String> partitionNames) {
            this.partitionNames = partitionNames;
        }

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            listPartitionNamesCalled = true;
            return partitionNames;
        }

        boolean wasListPartitionNamesCalled() {
            return listPartitionNamesCalled;
        }

        @Override
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName,
                List<String> partNames) {
            List<HmsPartitionInfo> result = new ArrayList<>();
            for (String name : partNames) {
                result.add(new HmsPartitionInfo(HiveWriteUtils.toPartitionValues(name), name,
                        null, null, null, Collections.emptyMap()));
            }
            return result;
        }

        @Override
        public List<String> listDatabases() {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsDatabaseInfo getDatabase(String dbName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listTables(String dbName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean tableExists(String dbName, String tableName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsTableInfo getTable(String dbName, String tableName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, String> getDefaultColumnValues(String dbName, String tableName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsPartitionInfo getPartition(String dbName, String tableName, List<String> values) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }

    private static final class HmsFilterClient extends FakeHmsClient {
        private final List<String> filteredPartitionNames;
        private String filter;

        HmsFilterClient(List<String> filteredPartitionNames) {
            this(Collections.emptyList(), filteredPartitionNames);
        }

        HmsFilterClient(List<String> partitionNames, List<String> filteredPartitionNames) {
            super(partitionNames);
            this.filteredPartitionNames = filteredPartitionNames;
        }

        @Override
        public List<HmsPartitionInfo> listPartitionsByFilter(String dbName, String tableName, String filter) {
            this.filter = filter;
            return getPartitions(dbName, tableName, filteredPartitionNames);
        }
    }

    private static final class SaturatedFilterClient extends FakeHmsClient {
        private String filter;
        private int filterCalls;
        private int lastMaxParts;
        private List<String> lastRequestedNames;

        SaturatedFilterClient(List<String> partitionNames) {
            super(partitionNames);
        }

        @Override
        public List<HmsPartitionInfo> listPartitionsByFilter(String dbName, String tableName, String filter) {
            this.filter = filter;
            filterCalls++;
            throw new HmsPartitionFilterSaturatedException(1);
        }

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            lastMaxParts = maxParts;
            return super.listPartitionNames(dbName, tableName, maxParts);
        }

        @Override
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName, List<String> partNames) {
            lastRequestedNames = new ArrayList<>(partNames);
            return super.getPartitions(dbName, tableName, partNames);
        }
    }
}
