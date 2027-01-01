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

package org.apache.doris.connector.hudi;

import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorType;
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
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

/**
 * Tests {@link HudiConnectorMetadata#applyFilter} partition pruning (P3-T05).
 *
 * <p>WHY: the SPI Hudi path previously listed ALL partitions unconditionally and
 * stored them as {@code prunedPartitionPaths}, doing no EQ/IN pruning at all and
 * silently forcing the partition source to HMS for any filtered query. These tests
 * pin the corrected behavior, mirroring {@code HiveConnectorMetadata}:
 * <ul>
 *   <li>EQ / IN predicates on partition columns reduce the scanned partition set;</li>
 *   <li>predicates on non-partition columns (or range predicates) never prune;</li>
 *   <li>when no partition predicate applies, the handle is left untouched
 *       ({@code Optional.empty()}) so scan planning falls back to Hudi's own listing;</li>
 *   <li>a predicate that matches every / no partition is handled correctly.</li>
 * </ul>
 * A test that passed against the old stub (which always returned all partitions)
 * would be wrong — each assertion checks the precise pruned set.</p>
 */
public class HudiPartitionPruningTest {

    private static final List<String> PARTITIONS = Arrays.asList(
            "year=2023/month=12",
            "year=2024/month=01",
            "year=2024/month=02");

    private static final List<String> PART_KEYS = Arrays.asList("year", "month");

    @Test
    public void testEqOnPartitionColumnPrunes() {
        // year = '2024' -> only the two 2024 partitions
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), eq("year", "2024"));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2024/month=01", "year=2024/month=02"),
                prunedPaths(result));
    }

    @Test
    public void testInOnPartitionColumnPrunes() {
        // month IN ('01', '12') -> spans years, keeps original order
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), in("month", "01", "12"));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2023/month=12", "year=2024/month=01"),
                prunedPaths(result));
    }

    @Test
    public void testAndOfTwoPartitionColumnsPrunes() {
        // year = '2024' AND month = '01' -> a single partition
        ConnectorExpression expr = and(eq("year", "2024"), eq("month", "01"));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), expr);

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Collections.singletonList("year=2024/month=01"),
                prunedPaths(result));
    }

    @Test
    public void testNonPartitionColumnInAndIsIgnored() {
        // year = '2024' AND price = '100' -> prune on year only; non-partition pred ignored
        ConnectorExpression expr = and(eq("year", "2024"), eq("price", "100"));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), expr);

        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2024/month=01", "year=2024/month=02"),
                prunedPaths(result));
    }

    @Test
    public void testNonPartitionPredicateOnlyLeavesHandleUntouched() {
        // price = '100' -> no partition predicate -> Optional.empty() (no source switch)
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), eq("price", "100"));

        Assertions.assertFalse(result.isPresent());
    }

    @Test
    public void testPredicateMatchingAllPartitionsHasNoEffect() {
        // year IN ('2023', '2024') -> matches every partition -> Optional.empty()
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), in("year", "2023", "2024"));

        Assertions.assertFalse(result.isPresent());
    }

    @Test
    public void testPredicateMatchingNoPartitionYieldsEmptyPrunedList() {
        // year = '1999' -> matches nothing -> present handle with empty pruned set (scan 0)
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(partitionedHandle(), eq("year", "1999"));

        Assertions.assertTrue(result.isPresent());
        Assertions.assertTrue(prunedPaths(result).isEmpty());
    }

    @Test
    public void testUnpartitionedTableIsNotTouched() {
        HudiTableHandle handle = new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(Collections.emptyList())
                .build();
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                applyFilter(handle, eq("year", "2024"));

        Assertions.assertFalse(result.isPresent());
    }

    @Test
    public void testNonHiveStylePositionalPathsPruneToRelativePaths() {
        // H3 core: a non-hive-style Hudi table (hive_style_partitioning=false, the DEFAULT) has a POSITIONAL
        // physical layout ("2024/01"), NOT the HMS hive-style name ("year=2024/month=01"). applyFilter must prune
        // the RELATIVE storage paths (the Hudi metadata listing that the scan also feeds fsView), so the pruned
        // set is the shape fsView is keyed by. RED before the fix: applyFilter fed HMS hive-style names to fsView,
        // which finds nothing on a non-hive-style table -> 0 splits for any filtered query.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS),                 // HMS hive-style names -- must NOT be used here
                HudiTestProperties.minimal(),                  // use_hive_sync_partition=false -> non-hive-sync
                new StubMetaClientExecutor(Arrays.asList("2024/01", "2024/02", "2023/12")));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, partitionedHandle(), new ConnectorFilterConstraint(eq("year", "2024")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Arrays.asList("2024/01", "2024/02"), prunedPaths(result));
    }

    @Test
    public void uuidPartitionPredicatesRemainForTypedFiltering() {
        List<String> paths = Arrays.asList("u=00112233-4455-6677-8899-AABBCCDDEEFF/region=east",
                "u=00112233445566778899aabbccddeeff/region=west");
        HudiTableHandle handle = partitionedHandle().toBuilder()
                .partitionKeyNames(Arrays.asList("u", "region")).build();
        ConnectorType type = ConnectorType.of("UUID");
        ConnectorColumnRef column = new ConnectorColumnRef("u", type);
        ConnectorLiteral uuid = new ConnectorLiteral(type, "00112233-4455-6677-8899-aabbccddeeff");
        ConnectorExpression equality = new ConnectorComparison(ConnectorComparison.Operator.EQ, column, uuid);
        ConnectorExpression inList = new ConnectorIn(column, Collections.singletonList(uuid), false);
        for (boolean hiveSync : Arrays.asList(false, true)) {
            HudiConnectorMetadata metadata = metadata(new FakeHmsClient(paths),
                    HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, String.valueOf(hiveSync)),
                    new StubMetaClientExecutor(paths));
            for (ConnectorExpression predicate : Arrays.asList(equality, inList)) {
                Assertions.assertFalse(metadata.applyFilter(null, handle,
                        new ConnectorFilterConstraint(predicate)).isPresent());
                ConnectorExpression conjunction = and(predicate, eq("region", "east"));
                Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                        null, handle, new ConnectorFilterConstraint(conjunction));
                // A second partition key can prune, but the physical UUID path must retain its case.
                Assertions.assertEquals(Collections.singletonList(paths.get(0)), prunedPaths(result));
                Assertions.assertSame(conjunction, result.get().getRemainingFilter());
            }
        }
    }

    @Test
    public void timestampTzPredicatesRemainForTypedFiltering() {
        List<String> paths = Arrays.asList("dt=2023-12-01 08%3A00%3A00/region=east",
                "dt=2023-12-01 10%3A00%3A00/region=west");
        HudiTableHandle handle = partitionedHandle().toBuilder()
                .partitionKeyNames(Arrays.asList("dt", "region")).build();
        ConnectorType type = ConnectorType.of("TIMESTAMPTZ", 6, 0);
        ConnectorColumnRef column = new ConnectorColumnRef("dt", type);
        // The neutral converter carries TIMESTAMPTZ fields in UTC, while the path has session-local text.
        ConnectorLiteral instant = new ConnectorLiteral(type, LocalDateTime.of(2023, 12, 1, 0, 0));
        ConnectorExpression equality = new ConnectorComparison(ConnectorComparison.Operator.EQ, column, instant);
        ConnectorExpression inList = new ConnectorIn(column, Collections.singletonList(instant), false);
        for (boolean hiveSync : Arrays.asList(false, true)) {
            HudiConnectorMetadata metadata = metadata(new FakeHmsClient(paths),
                    HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, String.valueOf(hiveSync)),
                    new StubMetaClientExecutor(paths));
            for (ConnectorExpression predicate : Arrays.asList(equality, inList)) {
                Assertions.assertFalse(metadata.applyFilter(null, handle,
                        new ConnectorFilterConstraint(predicate)).isPresent());
                ConnectorExpression conjunction = and(predicate, eq("region", "east"));
                Optional<FilterApplicationResult<ConnectorTableHandle>> result = metadata.applyFilter(
                        null, handle, new ConnectorFilterConstraint(conjunction));
                Assertions.assertEquals(Collections.singletonList(paths.get(0)), prunedPaths(result));
                Assertions.assertSame(conjunction, result.get().getRemainingFilter(),
                        "the BE must still evaluate the instant predicate");
            }
        }
    }

    @Test
    public void testHiveSyncPrunesPhysicalPathsWithoutDecodingLiteralPercentTwice() {
        List<String> names = Arrays.asList("dt=08%253A00", "dt=%25253A", "dt=other");
        FakeHmsClient hms = new FakeHmsClient(names);
        hms.locations = Map.of(names.get(0), "s3://b/t/dt=08%3A00",
                names.get(1), "s3://b/t/dt=%253A", names.get(2), "s3://b/t/dt=other");
        HudiConnectorMetadata metadata = metadata(hms,
                HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, "true"),
                new StubMetaClientExecutor(Collections.emptyList()));
        HudiTableHandle handle = partitionedHandle().toBuilder()
                .partitionKeyNames(Collections.singletonList("dt")).build();
        Assertions.assertEquals(Collections.singletonList("dt=08%3A00"), prunedPaths(
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(eq("dt", "08:00")))));
        Assertions.assertEquals(Collections.singletonList("dt=%253A"), prunedPaths(
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(eq("dt", "%3A")))));
        Assertions.assertEquals(names.subList(0, 2), hms.loadedNames);
    }

    @Test
    public void testHiveSyncBranchPrunesHmsNames() {
        // Plain hive-style names need no location lookup or Hudi metadata listing.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS),
                HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, "true"),
                new StubMetaClientExecutor(Collections.emptyList()));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, partitionedHandle(), new ConnectorFilterConstraint(eq("year", "2024")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(
                Arrays.asList("year=2024/month=01", "year=2024/month=02"), prunedPaths(result));
    }

    @Test
    public void testHiveSyncPrunesAcrossEquivalentS3Schemes() {
        List<String> names = Arrays.asList("dt=08%253A00", "dt=%25253A", "dt=plain");
        for (String baseScheme : Arrays.asList("s3", "s3a")) {
            for (String partitionScheme : Arrays.asList("s3", "s3a")) {
                FakeHmsClient hms = new FakeHmsClient(names);
                hms.locations = Map.of(names.get(0), partitionScheme + "://b/t/dt=08%3A00",
                        names.get(1), partitionScheme + "://b/t/dt=%253A");
                HudiConnectorMetadata metadata = metadata(hms,
                        HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, "true"),
                        new StubMetaClientExecutor(Collections.emptyList()));
                HudiTableHandle handle = new HudiTableHandle.Builder("db", "t",
                        baseScheme + "://b/t", "COPY_ON_WRITE")
                        .partitionKeyNames(Collections.singletonList("dt")).build();
                for (String value : Arrays.asList("08:00", "%3A", "plain")) {
                    String path = value.equals("08:00") ? "dt=08%3A00"
                            : value.equals("%3A") ? "dt=%253A" : "dt=plain";
                    Assertions.assertEquals(Collections.singletonList(path), prunedPaths(metadata.applyFilter(
                            null, handle, new ConnectorFilterConstraint(eq("dt", value)))));
                }
            }
        }
    }

    /**
     * A pinned read on a hive-sync table prunes the Hudi metadata listing, never HMS. HMS holds the
     * partitions of NOW: a partition that held data at the pin and was dropped - and hive-unsynced - since
     * is gone from it, so pruning {@code part = GONE} against HMS yields an empty list, which the scan
     * reads as "zero paths" and the query silently comes back short. The metadata listing is the universe
     * the unpruned pinned scan walks itself, so pruning it can only ever keep what that scan would read.
     */
    @Test
    public void testPinnedHiveSyncReadPrunesTheMetadataListingNotHms() {
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(Collections.singletonList("year=2024/month=01")),   // GONE already unsynced
                HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, "true"),
                new StubMetaClientExecutor(Arrays.asList("year=2024/month=01", "year=2023/month=12")));
        HudiTableHandle pinned = partitionedHandle().toBuilder().queryInstant("20240101000000000").build();
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, pinned, new ConnectorFilterConstraint(eq("year", "2023")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("year=2023/month=12"), prunedPaths(result),
                "the partition dropped since the pin is still read: it came from the metadata listing");
        Assertions.assertEquals("20240101000000000",
                ((HudiTableHandle) result.get().getHandle()).getQueryInstant(), "the pin survives the pruning");
    }

    /** The shape the pinned case exists to prevent, shown on the latest read where it is the right answer. */
    @Test
    public void testLatestHiveSyncReadPrunesAgainstHmsAndMayPruneToNothing() {
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(Collections.singletonList("year=2024/month=01")),
                HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, "true"),
                new StubMetaClientExecutor(Arrays.asList("year=2024/month=01", "year=2023/month=12")));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, partitionedHandle(), new ConnectorFilterConstraint(eq("year", "2023")));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.emptyList(), prunedPaths(result),
                "at the latest instant HMS is the truth, and a dropped partition has no rows to read");
    }

    @Test
    public void prunePartitionPathsMatchesPositionalLayout() {
        // Direct offline unit for the non-hive-sync prune helper: positional relative paths matched by the values
        // parsePartitionValues extracts positionally.
        Assertions.assertEquals(
                Arrays.asList("2024/01", "2024/02"),
                HudiConnectorMetadata.prunePartitionPaths(
                        Arrays.asList("2024/01", "2024/02", "2023/12"),
                        PART_KEYS,
                        Collections.singletonMap("year", Collections.singletonList("2024")), true));
    }

    @Test
    public void testDatePartitionPredicatePrunesUnchanged() {
        // H2 non-regression: a DATE predicate literal is a LocalDate (not LocalDateTime), so it is NOT diverted to
        // hiveDateTimeString -- String.valueOf(LocalDate) = "2024-01-01" already matches the stored DATE value.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS), HudiTestProperties.minimal(),
                new StubMetaClientExecutor(Arrays.asList("2024-01-01", "2024-01-02")));
        HudiTableHandle handle = new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(Collections.singletonList("dt"))
                .build();
        ConnectorComparison dateEq = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("dt", ConnectorType.of("DATEV2")),
                new ConnectorLiteral(ConnectorType.of("DATEV2"), LocalDate.of(2024, 1, 1)));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(dateEq));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("2024-01-01"), prunedPaths(result));
    }

    @Test
    public void testDecimalPartitionPredicatePrunesTrailingZeros() {
        // WHY: a DECIMAL predicate literal arrives as a BigDecimal carrying the column's declared scale
        // (decimal(8,4) -> "1.0000"), while the stored Hudi partition value is Hive-canonical trailing-zero
        // trimmed ("1"). String.valueOf(BigDecimal) keeps the scale, so the prune string-compare misses and
        // every row under d=1 is silently dropped. extractLiteralValue must render "1" via
        // stripTrailingZeros().toPlainString() to string-equal the stored value. Mirrors the sibling
        // HiveConnectorMetadata fix (#65473).
        // MUTATION: dropping the `instanceof BigDecimal` branch (falling through to String.valueOf) ->
        // literal renders "1.0000", ["1.0000"].contains("1") == false -> partition dropped -> prunedPaths
        // empty -> red.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS), HudiTestProperties.minimal(),
                new StubMetaClientExecutor(Arrays.asList("1", "2")));
        HudiTableHandle handle = new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(Collections.singletonList("d"))
                .build();
        ConnectorComparison decimalEq = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("d", ConnectorType.of("DECIMALV3")),
                new ConnectorLiteral(ConnectorType.of("DECIMALV3"), new BigDecimal("1.0000")));
        Optional<FilterApplicationResult<ConnectorTableHandle>> result =
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(decimalEq));
        Assertions.assertTrue(result.isPresent());
        Assertions.assertEquals(Collections.singletonList("1"), prunedPaths(result));
    }

    @Test
    public void complexLiteralIsNeverAPartitionValue() {
        // p = CAST([TRUE] AS STRING): the engine strips the CAST, so the literal arrives as the element list [true]
        // while BE renders the cast as "[1]"; a MAP or STRUCT literal arrives as its display text. Read as a
        // partition value, either would prune the p=[1] partition away, and in an IN, skipping just that item
        // would narrow the list to 'x'.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS), HudiTestProperties.minimal(),
                new StubMetaClientExecutor(Arrays.asList("[1]", "x")));
        HudiTableHandle handle = singleKeyHandle("p");
        for (ConnectorLiteral literal : complexLiterals()) {
            ConnectorExpression equality =
                    new ConnectorComparison(ConnectorComparison.Operator.EQ, colRef("p"), literal);
            ConnectorExpression inList = new ConnectorIn(colRef("p"), Arrays.asList(literal, lit("x")), false);
            Assertions.assertFalse(metadata.applyFilter(null, handle, new ConnectorFilterConstraint(equality))
                    .isPresent(), equality.toString());
            Assertions.assertFalse(metadata.applyFilter(null, handle, new ConnectorFilterConstraint(inList))
                    .isPresent(), inList.toString());
        }
    }

    @Test
    public void inListWithAnItemThatIsNotALiteralDoesNotPrune() {
        // p IN (f(), 'x') with a call the planner did not fold: skipping the call would keep only p=x and lose the
        // rows whose p equals what f() returns. A NULL item matches no partition, so the IN still prunes without it.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS), HudiTestProperties.minimal(),
                new StubMetaClientExecutor(Arrays.asList("a", "x")));
        HudiTableHandle handle = singleKeyHandle("p");
        ConnectorExpression withCall = new ConnectorIn(colRef("p"), Arrays.asList(
                new ConnectorFunctionCall("f", ConnectorType.of("STRING"), Collections.emptyList()), lit("x")), false);
        ConnectorExpression withNull = new ConnectorIn(colRef("p"),
                Arrays.asList(ConnectorLiteral.ofNull(ConnectorType.of("STRING")), lit("x")), false);

        Assertions.assertFalse(
                metadata.applyFilter(null, handle, new ConnectorFilterConstraint(withCall)).isPresent());
        Assertions.assertEquals(Collections.singletonList("x"),
                prunedPaths(metadata.applyFilter(null, handle, new ConnectorFilterConstraint(withNull))));
    }

    @Test
    public void filterPartitionPathsByRequiredPartitionsCoversAllLayoutsAndEncodings() {
        // 1. Pure range filter on positional Hudi layout ("2023/12", "2024/01", "2024/02")
        List<String> positional = Arrays.asList("2023/12", "2024/01", "2024/02");
        Assertions.assertEquals(
                Collections.singletonList("2024/02"),
                filterPartitionPathsByRequiredPartitions(
                        positional, PART_KEYS, Collections.singletonList("year=2024/month=02"),
                        true, Collections.emptySet()));

        // 2. Mixed applyFilter EQ subset + Nereids range subset (year = '2024' AND month > '01')
        List<String> eqPruned = Arrays.asList("year=2024/month=01", "year=2024/month=02");
        Assertions.assertEquals(
                Collections.singletonList("year=2024/month=02"),
                filterPartitionPathsByRequiredPartitions(
                        eqPruned, PART_KEYS, Collections.singletonList("year=2024/month=02"),
                        true, Collections.emptySet()));

        // 3. Empty/null requiredPartitions means unpruned by Nereids -> keep all candidate paths
        Assertions.assertEquals(positional, filterPartitionPathsByRequiredPartitions(
                positional, PART_KEYS, Collections.emptyList(), true, Collections.emptySet()));
        Assertions.assertEquals(positional, filterPartitionPathsByRequiredPartitions(
                positional, PART_KEYS, null, true, Collections.emptySet()));

        // 4. Single-column slash-valued partition ("2024/01/02" -> "dt=2024%2F01%2F02")
        Assertions.assertEquals(
                Collections.singletonList("2024/01/02"),
                filterPartitionPathsByRequiredPartitions(
                        Arrays.asList("2024/01/02", "2024/03/04"),
                        Collections.singletonList("dt"),
                        Collections.singletonList("dt=2024%2F01%2F02"),
                        true, Collections.emptySet()));

        // 5. Spark SQL escaped timestamp key + non-URL-encoded literal "%3A" string key
        List<String> tsPaths = Arrays.asList(
                "event_time=2024-01-01 10%3A00%3A00/label=%3A",
                "event_time=2024-01-02 11%3A00%3A00/label=%3A");
        Set<String> tsKeys = Collections.singleton("event_time");
        List<ConnectorPartitionInfoRef> expectedName = Collections.singletonList(
                new ConnectorPartitionInfoRef("event_time=2024-01-02 11%3A00%3A00/label=%253A"));
        Assertions.assertEquals(
                Collections.singletonList(tsPaths.get(1)),
                filterPartitionPathsByRequiredPartitions(
                        tsPaths, Arrays.asList("event_time", "label"),
                        Collections.singletonList(expectedName.get(0).name),
                        false, tsKeys));

        // 6. SQL NULL partition values in both __HIVE_DEFAULT_PARTITION__ and \N spellings
        List<String> nullPaths = Arrays.asList("dt=__HIVE_DEFAULT_PARTITION__", "dt=\\N", "dt=2024-01-01");
        Assertions.assertEquals(
                Arrays.asList("dt=__HIVE_DEFAULT_PARTITION__", "dt=\\N"),
                filterPartitionPathsByRequiredPartitions(
                        nullPaths, Collections.singletonList("dt"),
                        Arrays.asList("dt=__HIVE_DEFAULT_PARTITION__", "dt=%5CN"),
                        true, Collections.emptySet()));
    }

    @Test
    public void filterPartitionPathsResolvesHiveSyncSlashEncodedPartitionsViaHmsLocations() {
        // SlashEncodedDayPartitionValueExtractor registers physical "2024/01/02" in HMS as "dt=2024-01-02"
        // (no '%', so listPartitions emits "dt=2024-01-02" without calling HMS getPartitions).
        List<String> hmsNames = Arrays.asList("dt=2024-01-02", "dt=2024-01-03");
        FakeHmsClient hms = new FakeHmsClient(hmsNames);
        hms.locations = Map.of(
                "dt=2024-01-02", "s3a://b/t/2024/01/02",
                "dt=2024-01-03", "s3a://b/t/2024/01/03");
        HudiTableHandle handle = new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(Collections.singletonList("dt"))
                .build();
        HudiConnectorMetadata metadata = metadata(
                hms,
                HudiTestProperties.with(HudiCatalogProperties.USE_HIVE_SYNC_PARTITION, "true"),
                new HudiMetaClientExecutor() {
                    @SuppressWarnings("unchecked")
                    @Override
                    public <T> T execute(Callable<T> action) {
                        return (T) new HudiConnectorMetadata.PartitionState(7L, true);
                    }
                });
        List<ConnectorPartitionInfo> listed = metadata.listPartitions(null, handle, Optional.empty());
        Assertions.assertEquals(hmsNames, listed.stream()
                .map(ConnectorPartitionInfo::getPartitionName)
                .collect(Collectors.toList()));
        Assertions.assertNull(hms.loadedNames, "plain HMS listing must not call getPartitions");

        // Both Nereids-only range pruning and an already narrowed equality must produce the same
        // file directory and SQL column value. Equality can fetch the single selected location directly.
        HudiScanPlanProvider provider = new HudiScanPlanProvider(
                Collections.emptyMap(), null, null, true, () -> hms);
        List<String> physicalPaths = Arrays.asList("2024/01/02", "2024/01/03");

        HudiTableHandle narrowed = (HudiTableHandle) metadata.applyFilter(null, handle,
                new ConnectorFilterConstraint(eq("dt", "2024-01-03"))).orElseThrow().getHandle();
        List<String> selected = List.of("dt=2024-01-03");
        for (HudiTableHandle scan : Arrays.asList(handle, narrowed)) {
            HudiScanPlanProvider.ScanPartitions result = provider.resolvePartitions(null, scan, selected, true,
                    new ConnectorScanContext(), () -> {
                        Assertions.assertSame(handle, scan, "equality should not list every physical partition");
                        return physicalPaths;
                    });
            Assertions.assertEquals(List.of("2024/01/03"), result.paths);
            Assertions.assertEquals(Map.of("dt", "2024-01-03"), result.values(result.paths.get(0), scan, true));
            Assertions.assertEquals(selected, hms.loadedNames);
        }
        HudiScanPlanProvider.ScanPartitions all = provider.resolvePartitions(null, handle, Collections.emptyList(),
                true, null, () -> physicalPaths);
        Assertions.assertEquals(physicalPaths, all.paths);
        Assertions.assertEquals(Map.of("dt", "2024-01-03"), all.values("2024/01/03", handle, true));

        hms.loadedNames = null;
        Assertions.assertEquals(List.of("2024/02"), provider.resolvePartitions(null, partitionedHandle(),
                List.of("year=2024/month=02"), true, null, () -> List.of("2024/01", "2024/02")).paths);
        Assertions.assertNull(hms.loadedNames);
    }

    private static List<String> filterPartitionPathsByRequiredPartitions(List<String> paths,
            List<String> keys, List<String> required, boolean urlEncoded, Set<String> timestamps) {
        HudiTableHandle handle = new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(keys).timestampPartitionKeys(timestamps).build();
        return new HudiScanPlanProvider(Collections.emptyMap(), null)
                .resolvePartitions(null, handle, required, urlEncoded, null, () -> paths).paths;
    }

    @Test
    public void doPlanScanShortCircuitsWhenPartitionsPrunedToEmpty() {
        HudiScanPlanProvider provider = new HudiScanPlanProvider(Collections.emptyMap(), null);
        ConnectorScanRequest request = ConnectorScanRequest.builder(partitionedHandle(), Collections.emptyList())
                .partitionsPrunedToEmpty(true)
                .build();
        // metaClient is null: a failure to short-circuit would immediately NPE on metaClient.getTableType().
        Assertions.assertTrue(provider.doPlanScan(
                null, request, new HudiScanPlanProvider.HudiStatementTable(null, "gen", null)).isEmpty());
    }

    private static final class ConnectorPartitionInfoRef {
        private final String name;

        private ConnectorPartitionInfoRef(String name) {
            this.name = name;
        }
    }

    // ========== helpers ==========

    private static HudiTableHandle singleKeyHandle(String partitionKey) {
        return new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(Collections.singletonList(partitionKey))
                .build();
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

    private Optional<FilterApplicationResult<ConnectorTableHandle>> applyFilter(
            HudiTableHandle handle, ConnectorExpression expr) {
        // Default (use_hive_sync_partition=false) -> the non-hive-sync branch, whose candidate source is the Hudi
        // metadata listing. Feed the canned partition list via the stub executor (no live metaClient). The
        // hive-style names here parse the same via parsePartitionValues, so the pruning assertions are unchanged.
        HudiConnectorMetadata metadata = metadata(
                new FakeHmsClient(PARTITIONS), HudiTestProperties.minimal(),
                new StubMetaClientExecutor(PARTITIONS));
        return metadata.applyFilter(null, handle, new ConnectorFilterConstraint(expr));
    }

    private HudiTableHandle partitionedHandle() {
        return new HudiTableHandle.Builder("db", "t", "s3://b/t", "COPY_ON_WRITE")
                .partitionKeyNames(PART_KEYS)
                .build();
    }

    @SuppressWarnings("unchecked")
    private List<String> prunedPaths(Optional<FilterApplicationResult<ConnectorTableHandle>> result) {
        return ((HudiTableHandle) result.get().getHandle()).getPrunedPartitionPaths();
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
     * Minimal {@link HmsClient} double returning partition names and locations.
     * Unrelated HMS operations fail loudly.
     */
    private static final class FakeHmsClient implements HmsClient {
        private final List<String> partitionNames;
        private Map<String, String> locations = Collections.emptyMap();
        private List<String> loadedNames;

        FakeHmsClient(List<String> partitionNames) {
            this.partitionNames = partitionNames;
        }

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            return partitionNames;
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
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName,
                List<String> partNames) {
            loadedNames = new ArrayList<>(partNames);
            List<HmsPartitionInfo> result = new ArrayList<>();
            for (String name : partNames) {
                List<String> values = Arrays.stream(name.split("/"))
                        .map(part -> HudiScanPlanProvider.unescapePathName(part.substring(part.indexOf('=') + 1)))
                        .collect(Collectors.toList());
                result.add(new HmsPartitionInfo(values,
                        locations.getOrDefault(name, "s3://b/t/" + name), null, null, null, null));
            }
            return result;
        }

        @Override
        public HmsPartitionInfo getPartition(String dbName, String tableName, List<String> values) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }

    private static HudiConnectorMetadata metadata(HmsClient hms, HudiCatalogProperties props,
            HudiMetaClientExecutor executor) {
        return new HudiConnectorMetadata(hms, props, executor) {
            @Override
            boolean urlEncodePartitioning(HudiTableHandle handle, List<String> paths) {
                return true;
            }
        };
    }

    /**
     * {@link HudiMetaClientExecutor} test double that returns a canned value WITHOUT running the action, so a test
     * can supply the non-hive-sync {@code applyFilter} branch's {@code listAllPartitionPaths} result offline (no
     * live metaClient / filesystem). Mirrors the stub pattern in HudiConnectorPartitionListingTest.
     */
    private static final class StubMetaClientExecutor implements HudiMetaClientExecutor {
        private final List<String> canned;

        StubMetaClientExecutor(List<String> canned) {
            this.canned = canned;
        }

        @SuppressWarnings("unchecked")
        @Override
        public <T> T execute(Callable<T> action) {
            return (T) HudiConnectorMetadata.unpinnedListing(0, canned, true);
        }
    }
}
