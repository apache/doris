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

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Parity oracle for {@link IcebergPartitionUtils} — the self-contained port of legacy
 * {@code IcebergUtils.{getIdentityPartitionColumns,getIdentityPartitionInfoMap,getPartitionValues,
 * getPartitionDataJson,serializePartitionValue}} (P6.2-T03). The value matrix mirrors legacy
 * {@code serializePartitionValue} cell-by-cell; the identity/json helpers are driven against real iceberg
 * {@link PartitionData}/{@link PartitionSpec}/{@link Table} objects (no Mockito). The connector cannot
 * import fe-core, so these are reproduced byte-faithfully with two deliberate, documented deltas: the
 * timezone argument is a resolved {@link ZoneId} (not a raw String, so a non-canonical session zone cannot
 * crash), and {@code partition_data_json} is rendered via iceberg's bundled Jackson (BE re-parses the JSON
 * array — value-identical to legacy Gson).
 */
public class IcebergPartitionUtilsTest {

    @Test
    public void rangeRowsUseIndividualCountsAtThePinnedSnapshot() {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, spec);
        appendRangeFile(table, spec, "ts_day=1970-04-11", 100);
        appendRangeFile(table, spec, "ts_day=1970-07-20", 10);
        long beforeAppend = table.currentSnapshot().snapshotId();
        appendRangeFile(table, spec, "ts_day=1970-10-28", 1);
        List<ConnectorMvccPartition> current = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(Arrays.asList(100L, 10L, 1L),
                current.stream().map(ConnectorMvccPartition::getEstimatedRowCount).collect(Collectors.toList()));
        List<ConnectorMvccPartition> unpinned =
                IcebergPartitionUtils.buildMvccPartitionView(table, -1).getPartitions();
        Assertions.assertEquals(3, unpinned.size());
        Assertions.assertTrue(unpinned.stream()
                .allMatch(part -> part.getEstimatedRowCount() == ConnectorPartitionInfo.UNKNOWN));
        List<ConnectorMvccPartition> pinned =
                IcebergPartitionUtils.buildMvccPartitionView(table, beforeAppend).getPartitions();
        Assertions.assertEquals(Arrays.asList(100L, 10L),
                pinned.stream().map(ConnectorMvccPartition::getEstimatedRowCount).collect(Collectors.toList()));
    }

    @Test
    public void oneManifestCanContainSeveralFilesAndPartitions() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        table.newFastAppend()
                .appendFile(rangeFile(day, "ts_day=2024-01-01", 50))
                .appendFile(rangeFile(day, "ts_day=2024-01-01", 30))
                .appendFile(rangeFile(day, "ts_day=2024-01-01", 20))
                .appendFile(rangeFile(day, "ts_day=2024-01-02", 7)).commit();
        Assertions.assertEquals(1, table.currentSnapshot().dataManifests(table.io()).size());
        Assertions.assertEquals(List.of(100L, 7L), IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions()
                .stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList());
    }

    @Test
    public void nullDatePartitionDisablesRowsForEveryRange() {
        Schema schema = new Schema(Types.NestedField.optional(1, "dt", Types.DateType.get()));
        PartitionSpec day = PartitionSpec.builderFor(schema).day("dt").build();
        Table table = tableWith(schema, day);
        appendRangeFile(table, day, "dt_day=2024-01-01", 1);
        long beforeNull = table.currentSnapshot().snapshotId();
        DataFile nullPartition = DataFiles.builder(day).withPath("s3://b/null.parquet").withFileSizeInBytes(100)
                .withRecordCount(2000).withPartition(new PartitionData(day.partitionType()))
                .withFormat(FileFormat.PARQUET).build();
        table.newAppend().appendFile(nullPartition).commit();

        List<ConnectorMvccPartition> parts = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(2, parts.size());
        ConnectorMvccPartition nullRange = parts.stream()
                .filter(part -> part.getName().equals("dt_day=null")).findFirst().orElseThrow();
        Assertions.assertEquals(Collections.singletonList("0000-01-01"), nullRange.getLowerBound());
        Assertions.assertTrue(nullRange.getUpperBound().isEmpty());
        Assertions.assertEquals(Arrays.asList(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN),
                parts.stream().map(ConnectorMvccPartition::getEstimatedRowCount).collect(Collectors.toList()));
        Assertions.assertEquals(1, IcebergPartitionUtils.buildMvccPartitionView(table, beforeNull)
                .getPartitions().get(0).getEstimatedRowCount());
    }

    @Test
    public void expiredOriginInSingleSpecKeepsRangeCounts() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        appendRangeFile(table, day, "ts_day=2024-02-12", 2000);
        long origin = table.currentSnapshot().snapshotId();
        appendRangeFile(table, day, "ts_day=2024-03-01", 1);
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredFiles(false).commit();

        List<ConnectorMvccPartition> parts = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(Arrays.asList(2000L, 1L),
                parts.stream().map(ConnectorMvccPartition::getEstimatedRowCount).collect(Collectors.toList()));
    }

    @Test
    public void positionDeletesKeepPreDeleteEstimate() {
        assertDeleteKeepsPreDeleteEstimate(false);
    }

    @Test
    public void equalityDeletesKeepPreDeleteEstimate() {
        assertDeleteKeepsPreDeleteEstimate(true);
    }

    private static DataFile appendRangeFile(Table table, PartitionSpec spec, String partitionPath, long rows) {
        DataFile file = rangeFile(spec, partitionPath, rows);
        table.newFastAppend().appendFile(file).commit();
        return file;
    }

    private static DataFile rangeFile(PartitionSpec spec, String partitionPath, long rows) {
        return DataFiles.builder(spec).withPath("s3://b/" + partitionPath + "/" + rows + ".parquet")
                .withFileSizeInBytes(100).withRecordCount(rows).withPartitionPath(partitionPath)
                .withFormat(FileFormat.PARQUET).build();
    }

    @Test
    public void zeroRecordsWithLiveDataFilesReturnsUnknown() {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, spec);
        String day = "ts_day=2024-01-02";
        table.newFastAppend().appendFile(rangeFile(spec, day, Long.MAX_VALUE))
                .appendFile(rangeFile(spec, day, Long.MAX_VALUE - 1))
                .appendFile(rangeFile(spec, day, 3)).commit();
        var manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(1, manifests.size());
        Assertions.assertEquals(3, manifests.get(0).addedFilesCount());
        Assertions.assertEquals(0L, manifests.get(0).addedRowsCount(), "the stored sum wrapped to zero");
        assertSingleRangeRowCount(table, ConnectorPartitionInfo.UNKNOWN);
    }

    @Test
    public void overflowAcrossSingleFileManifestsReturnsUnknown() {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, spec);
        String day = "ts_day=2024-01-02";
        appendRangeFile(table, spec, day, Long.MAX_VALUE);
        appendRangeFile(table, spec, day, 1);
        var manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(2, manifests.size());
        Assertions.assertTrue(manifests.stream().allMatch(manifest -> manifest.addedFilesCount() == 1));
        assertSingleRangeRowCount(table, ConnectorPartitionInfo.UNKNOWN);
    }

    @Test
    public void rewritingManifestsPreservesThePartitionEstimate() {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, spec);
        String day = "ts_day=2024-01-02";
        appendRangeFile(table, spec, day, 100);
        appendRangeFile(table, spec, day, 10);
        table.rewriteManifests().clusterBy(file -> file.location()).commit();
        var separate = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(2, separate.size());
        Assertions.assertTrue(separate.stream().allMatch(manifest -> manifest.existingFilesCount() == 1));
        assertSingleRangeRowCount(table, 110);

        table.rewriteManifests().clusterBy(file -> 0).commit();
        var merged = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(1, merged.size());
        Assertions.assertEquals(2, merged.get(0).existingFilesCount());
        assertSingleRangeRowCount(table, 110);
    }

    @Test
    public void oneAddedAndOneExistingFileInTheSameManifestRequireARepresentableSum() {
        assertMergedManifestEstimate(100, 10, 110);
        assertMergedManifestEstimate(Long.MAX_VALUE, 1, ConnectorPartitionInfo.UNKNOWN);
    }

    private static void assertMergedManifestEstimate(long existingRows, long addedRows, long expected) {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, spec);
        String day = "ts_day=2024-01-02";
        appendRangeFile(table, spec, day, existingRows);
        table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2").commit();
        table.newAppend().appendFile(rangeFile(spec, day, addedRows)).commit();

        var manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(1, manifests.size());
        Assertions.assertEquals(1, manifests.get(0).addedFilesCount());
        Assertions.assertEquals(1, manifests.get(0).existingFilesCount());
        assertSingleRangeRowCount(table, expected);
    }

    @Test
    public void singleEvolvedSpecUsesItsOwnRecordCount() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        Assertions.assertEquals(1, table.spec().specId());
        appendRangeFile(table, table.spec(), "ts_month=649", 5000);
        assertSingleRangeRowCount(table, 5000);
    }

    @Test
    public void expiredMonthOverwriteCannotReuseTheEnclosedDayVersion() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        PartitionSpec month = table.spec();
        DataFile original = rangeFile(month, "ts_month=648", 10);
        table.newFastAppend().appendFile(rangeFile(day, "ts_day=2024-01-02", 100))
                .appendFile(original).commit();
        long refreshed = table.currentSnapshot().snapshotId();
        Assertions.assertEquals(refreshed, IcebergPartitionUtils.buildMvccPartitionView(table, refreshed)
                .getPartitions().get(0).getFreshnessValue());
        table.newOverwrite().deleteFile(original).addFile(rangeFile(month, "ts_month=648", 30)).commit();
        long overwrite = table.currentSnapshot().snapshotId();
        appendRangeFile(table, month, "ts_month=649", 1);
        long pin = table.currentSnapshot().snapshotId();
        table.expireSnapshots().expireSnapshotId(overwrite).cleanExpiredFiles(false).commit();
        Assertions.assertNotNull(table.snapshot(refreshed));
        Assertions.assertNull(table.snapshot(overwrite));
        appendRangeFile(table, month, "ts_month=650", 7);

        List<ConnectorMvccPartition> parts = IcebergPartitionUtils.buildMvccPartitionView(table, pin).getPartitions();
        Assertions.assertEquals(2, parts.size());
        Assertions.assertEquals("ts_month=648", parts.get(0).getName());
        Assertions.assertEquals(130L, parts.get(0).getEstimatedRowCount());
        Assertions.assertEquals(pin, parts.get(0).getFreshnessValue());
    }

    private static DataFile nullTimeFile(PartitionSpec spec) {
        return DataFiles.builder(spec).withPath("s3://b/null-" + spec.specId() + ".parquet")
                .withFileSizeInBytes(100).withRecordCount(3).withPartition(new PartitionData(spec.partitionType()))
                .withFormat(FileFormat.PARQUET).build();
    }

    @Test
    public void expiredNullFromDroppedSourceKeepsReportedProjection() {
        assertDroppedSourceProjection(true);
    }

    @Test
    public void expiredNonNullFromDroppedSourceDoesNotShadowCurrentNull() {
        assertDroppedSourceProjection(false);
    }

    private static void assertDroppedSourceProjection(boolean oldNull) {
        Schema schema = new Schema(Types.NestedField.optional(1, "cur_dt", Types.DateType.get()),
                Types.NestedField.optional(2, "old_dt", Types.DateType.get()));
        Table table = tableWith(schema, PartitionSpec.builderFor(schema).year("cur_dt").build());
        table.updateSpec().removeField("cur_dt_year").addField(Expressions.day("old_dt")).commit();
        table.newFastAppend().appendFile(oldNull ? nullTimeFile(table.spec())
                : rangeFile(table.spec(), "old_dt_day=2024-01-02", 10)).commit();
        long origin = table.currentSnapshot().snapshotId();
        table.updateSpec().removeField("old_dt_day").addField(Expressions.day("cur_dt")).commit();
        table.newFastAppend().appendFile(oldNull ? rangeFile(table.spec(), "cur_dt_day=2024-01-02", 7)
                : nullTimeFile(table.spec())).commit();
        table.updateSchema().deleteColumn("old_dt").commit();
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredMetadata(false).cleanExpiredFiles(false).commit();

        // The expired partition projects no field. Keep the SDK display instead of guessing a NULL.
        List<String> names = List.of(oldNull ? "cur_dt_day=19724" : "cur_dt_day=null", "cur_dt_year=null");
        Assertions.assertEquals(names, IcebergPartitionUtils.listPartitionNames(table).stream().sorted().toList());
        Assertions.assertEquals(names, IcebergPartitionUtils.listPartitions(table).stream()
                .map(ConnectorPartitionInfo::getPartitionName).sorted().toList());
    }

    @Test
    public void rawCacheCountsRecoveredNameOutsideTheReflectiveSample() {
        Table table = tableWith(RELATED_SCHEMA, PartitionSpec.builderFor(RELATED_SCHEMA).year("ts").build());
        String longName = "d".repeat(16384);
        table.updateSpec().removeField("ts_year").addField(longName, Expressions.day("ts")).commit();
        PartitionData day = new PartitionData(table.spec().partitionType());
        day.set(0, 19728);
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("s3://b/short.parquet")
                .withFileSizeInBytes(100).withRecordCount(1).withFormat(FileFormat.PARQUET).withPartition(day).build())
                .commit();
        long origin = table.currentSnapshot().snapshotId();
        table.updateSpec().removeField(longName).addField(Expressions.year("ts")).commit();
        // With six rows the reflective estimator skips index 4, the recovered day in this fixture.
        table.newFastAppend().appendFile(rangeFile(table.spec(), "ts_year=3", 1))
                .appendFile(rangeFile(table.spec(), "ts_year=12", 1))
                .appendFile(rangeFile(table.spec(), "ts_year=1", 1))
                .appendFile(rangeFile(table.spec(), "ts_year=10", 1))
                .appendFile(rangeFile(table.spec(), "ts_year=5", 1)).commit();
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredFiles(false).commit();
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            CacheSpec budget = CacheSpec.ofWeight(true, 100L, 1000L, 8192L);
            IcebergPartitionCache cache = new IcebergPartitionCache(owner, budget);
            List<String> names = IcebergPartitionUtils.listPartitionNames(table, TableIdentifier.of("db1", "t"), cache);
            Assertions.assertEquals(6, names.size());
            Assertions.assertTrue(names.contains(longName + "=19728"));
            Assertions.assertEquals(0, cache.size(), "the recovered range name alone exceeds the cache budget");
        }
    }

    @Test
    public void expiredNullMonthDoesNotBecomeTheFirstManifestSpec() {
        for (boolean dropUnused : List.of(false, true)) {
            PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
            Table table = tableWith(RELATED_SCHEMA, day);
            table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
            table.newFastAppend().appendFile(nullTimeFile(table.spec())).commit();
            long origin = table.currentSnapshot().snapshotId();
            appendRangeFile(table, table.spec(), "ts_month=648", 10);
            table.updateSpec().removeField("ts_month").addField(Expressions.year("ts")).commit();
            appendRangeFile(table, table.spec(), "ts_year=55", 7);
            long pin = table.currentSnapshot().snapshotId();
            TableIdentifier id = TableIdentifier.of("db1", "t");
            IcebergPartitionCache cache = new IcebergPartitionCache(3600, 10);
            List<String> names = List.of("ts_month=648", "ts_month=null", "ts_year=55");
            Assertions.assertEquals(names, IcebergPartitionUtils.listPartitionNames(table, id, cache)
                    .stream().sorted().toList());

            table.expireSnapshots().expireSnapshotId(origin).cleanExpiredMetadata(dropUnused)
                    .cleanExpiredFiles(false).commit();
            Assertions.assertEquals(!dropUnused, table.specs().containsKey(0));
            Assertions.assertNull(table.snapshot(origin));
            Assertions.assertEquals(names, IcebergPartitionUtils.listPartitionNames(table, id, cache)
                    .stream().sorted().toList());
            cache.invalidate(id);
            Assertions.assertEquals(names, IcebergPartitionUtils.listPartitions(table, pin, id, cache)
                    .stream().map(ConnectorPartitionInfo::getPartitionName).sorted().toList());
            List<ConnectorMvccPartition> parts = IcebergPartitionUtils.buildMvccPartitionView(table, pin, id, cache)
                    .getPartitions();
            Assertions.assertEquals(names, parts.stream().map(ConnectorMvccPartition::getName).toList());
            Assertions.assertTrue(parts.stream().allMatch(
                    part -> part.getEstimatedRowCount() == ConnectorPartitionInfo.UNKNOWN));
        }
    }

    @Test
    public void expiredNullWithAmbiguousFieldsKeepsDefaultTimeSpec() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        PartitionSpec month = table.spec();
        table.updateSpec().removeField("ts_month").addField(Expressions.year("ts")).commit();
        table.newFastAppend().appendFile(nullTimeFile(month)).appendFile(nullTimeFile(table.spec())).commit();
        long origin = table.currentSnapshot().snapshotId();
        appendRangeFile(table, table.spec(), "ts_year=55", 7);
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        Assertions.assertFalse(table.specs().containsKey(0));
        IcebergPartitionCache cache = new IcebergPartitionCache(3600, 10);
        Assertions.assertEquals(List.of("ts_year=55", "ts_year=null"),
                IcebergPartitionUtils.listPartitionNames(table, TableIdentifier.of("db1", "t"), cache).stream()
                        .sorted().toList());
    }

    @ParameterizedTest
    @CsvSource({
            "0,-719528", "1,0001-01-01", "9999,9999-01-01", "10000,2932897", "65537,23217370"
    })
    public void recoveredDayOnlyRendersSupportedSqlYears(int year, String expected) {
        Table table = tableWith(DAY_SCHEMA, PartitionSpec.builderFor(DAY_SCHEMA).year("d").build());
        table.updateSpec().removeField("d_year").addField(Expressions.day("d")).commit();
        LocalDate date = LocalDate.of(year, 1, 1);
        int ordinal = Math.toIntExact(date.toEpochDay());
        PartitionData day = new PartitionData(table.spec().partitionType());
        day.set(0, ordinal);
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("s3://b/day.parquet")
                .withFileSizeInBytes(100).withRecordCount(1).withFormat(FileFormat.PARQUET).withPartition(day).build())
                .commit();
        long origin = table.currentSnapshot().snapshotId();
        table.newFastAppend().appendFile(nullTimeFile(table.spec())).commit();
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredFiles(false).commit();

        ConnectorPartitionInfo recovered = IcebergPartitionUtils.listPartitions(table).stream()
                .filter(part -> part.getPartitionName().equals("d_day=" + ordinal)).findFirst().orElseThrow();
        // The TVF must still see the raw ordinal for unsupported years, including 65537 (wraps to 1).
        Assertions.assertEquals(expected, recovered.getPartitionValues().get("d"));
        Assertions.assertEquals(List.of(expected), recovered.getOrderedPartitionValues());
    }

    @Test
    public void recoveredDayKeepsPhysicalNameAndUsesSqlDateInList() {
        Schema schema = new Schema(Types.NestedField.optional(1, "dt", Types.DateType.get()));
        Table table = tableWith(schema, PartitionSpec.builderFor(schema).year("dt").build());
        table.updateSpec().removeField("dt_year").addField(Expressions.day("dt")).commit();
        appendRangeFile(table, table.spec(), "dt_day=2024-01-02", 10);
        long origin = table.currentSnapshot().snapshotId();
        table.newFastAppend().appendFile(nullTimeFile(table.spec())).commit();
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredFiles(false).commit();
        long pin = table.currentSnapshot().snapshotId();
        TableIdentifier id = TableIdentifier.of("db1", "t");
        IcebergPartitionCache cache = new IcebergPartitionCache(3600, 10);

        for (boolean removeSpecZero : List.of(false, true)) {
            if (removeSpecZero) {
                table.expireSnapshots().cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
                Assertions.assertFalse(table.specs().containsKey(0));
            }
            // An evolved DATE table with a true NULL stays ineligible for range tracking.
            Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                    IcebergPartitionUtils.buildMvccPartitionView(table, pin, id, cache).getStyle());
            List<ConnectorPartitionInfo> listed = IcebergPartitionUtils.listPartitions(table, pin, id, cache);
            Assertions.assertEquals(2, listed.size());
            ConnectorPartitionInfo day = listed.stream().filter(part -> part.getPartitionName().equals("dt_day=19724"))
                    .findFirst().orElseThrow();
            Assertions.assertEquals("2024-01-02", day.getPartitionValues().get("dt"));
            Assertions.assertEquals(List.of("2024-01-02"), day.getOrderedPartitionValues());
            Assertions.assertEquals(List.of(false), day.getPartitionValueNullFlags());
            Assertions.assertEquals(List.of("dt_day=19724", "dt_day=null"),
                    IcebergPartitionUtils.listPartitionNames(table, id, cache).stream().sorted().toList());
        }
        Assertions.assertEquals(2, cache.loadCountForTest());
    }

    @Test
    public void adjacentSpecsKeepSeparateEstimatesAfterNonzeroOriginExpires() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        appendRangeFile(table, day, "ts_day=2024-01-31", 100);
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        appendRangeFile(table, table.spec(), "ts_month=649", 5000);
        long february = table.currentSnapshot().snapshotId();
        appendRangeFile(table, table.spec(), "ts_month=650", 7);
        long pin = table.currentSnapshot().snapshotId();

        assertAdjacentEstimates(table, pin);
        table.expireSnapshots().expireSnapshotId(february).cleanExpiredFiles(false).commit();
        Assertions.assertNull(table.snapshot(february));
        assertAdjacentEstimates(table, pin);
    }

    private static void assertAdjacentEstimates(Table table, long pin) {
        List<ConnectorMvccPartition> parts = IcebergPartitionUtils.buildMvccPartitionView(table, pin).getPartitions();
        Assertions.assertEquals(List.of("ts_day=19753", "ts_month=649", "ts_month=650"),
                parts.stream().map(ConnectorMvccPartition::getName).toList());
        Assertions.assertEquals(List.of(100L, 5000L, 7L),
                parts.stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList());
    }

    @Test
    public void overflowingOrUnknownMemberOnlyDisablesTheMergedRange() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        appendRangeFile(table, day, "ts_day=2024-01-02", Long.MAX_VALUE);
        appendRangeFile(table, day, "ts_day=2024-02-02", Long.MAX_VALUE);
        appendRangeFile(table, day, "ts_day=2024-02-02", 1);
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        appendRangeFile(table, table.spec(), "ts_month=648", 1);
        appendRangeFile(table, table.spec(), "ts_month=649", 10);
        appendRangeFile(table, table.spec(), "ts_month=650", 7);
        List<ConnectorMvccPartition> parts = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, 7L),
                parts.stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList());
    }

    @Test
    public void activeAliasesForOneFieldDisableEstimates() {
        PartitionSpec day = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = tableWith(RELATED_SCHEMA, day);
        appendRangeFile(table, day, "ts_day=2024-01-02", 100);
        table.updateSpec().renameField("ts_day", "renamed_day").commit();
        appendRangeFile(table, table.spec(), "renamed_day=2024-01-02", 10);
        assertSingleRangeRowCount(table, ConnectorPartitionInfo.UNKNOWN);
    }

    private static void assertSingleRangeRowCount(Table table, long expected) {
        List<ConnectorMvccPartition> parts = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(1, parts.size());
        Assertions.assertEquals(expected, parts.get(0).getEstimatedRowCount());
    }

    private void assertDeleteKeepsPreDeleteEstimate(boolean equality) {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test-deletes", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "t"), RELATED_SCHEMA, spec,
                Collections.singletonMap("format-version", "2"));
        DataFile data = appendRangeFile(table, spec, "ts_day=1970-04-11", 10);
        appendRangeFile(table, spec, "ts_day=1970-07-20", 1);
        FileMetadata.Builder builder = equality ? FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(1)
                : FileMetadata.deleteFileBuilder(spec).ofPositionDeletes();
        DeleteFile delete = builder.withPath("s3://b/delete.parquet").withFileSizeInBytes(100)
                .withRecordCount(1).withPartition(data.partition()).withFormat(FileFormat.PARQUET).build();
        table.newRowDelta().addDeletes(delete).commit();
        List<ConnectorMvccPartition> parts = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(2, parts.size());
        Assertions.assertEquals(List.of(10L, 1L),
                parts.stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList());
    }

    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");

    private static Table tableWith(Schema schema, PartitionSpec spec) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        return catalog.createTable(TableIdentifier.of("db1", "t"), schema, spec);
    }

    // ---- serializePartitionValue: legacy type matrix (direct, package-private) ----

    @Test
    public void binaryBucketPartitionsCarryTheTransformedType() {
        Schema schema = new Schema(Types.NestedField.optional(1, "b", Types.BinaryType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).bucket("b", 16).build();
        Table table = tableWith(schema, spec);
        for (Integer bucket : Arrays.asList(3, 7, null)) {
            PartitionData data = new PartitionData(spec.partitionType());
            data.set(0, bucket);
            table.newAppend().appendFile(DataFiles.builder(spec).withPath("bucket-" + bucket + ".parquet")
                    .withFormat(FileFormat.PARQUET).withPartition(data).withFileSizeInBytes(100)
                    .withRecordCount(1).build()).commit();
        }
        List<ConnectorPartitionInfo> partitions = IcebergPartitionUtils.listPartitions(table);
        Assertions.assertEquals(3, partitions.size());
        for (ConnectorPartitionInfo partition : partitions) {
            Assertions.assertEquals(Collections.singletonList(org.apache.doris.connector.spi.ConnectorType.of("INT")),
                    partition.getPartitionValueTypes());
        }
    }

    @Test
    public void binaryIdentityScanValuesDistinguishEmptyNullAndNonUtf8() {
        Schema schema = new Schema(Types.NestedField.optional(1, "b", Types.BinaryType.get()),
                Types.NestedField.optional(2, "f", Types.FixedType.ofLength(2)));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("b").identity("f").build();
        PartitionData data = new PartitionData(spec.partitionType());
        data.set(1, ByteBuffer.wrap(new byte[] {(byte) 0xab, 0}));
        Assertions.assertEquals("0xab00",
                IcebergPartitionUtils.getIdentityPartitionInfoMap(data, spec, schema, ZoneOffset.UTC).get("f"));
        Assertions.assertTrue(IcebergPartitionUtils.getIdentityPartitionInfoMap(data, spec, schema, ZoneOffset.UTC)
                .containsKey("b"));
        Assertions.assertNull(IcebergPartitionUtils.getIdentityPartitionInfoMap(data, spec, schema, ZoneOffset.UTC)
                .get("b"));
        data.set(0, ByteBuffer.allocate(0));
        Assertions.assertEquals("0x",
                IcebergPartitionUtils.getIdentityPartitionInfoMap(data, spec, schema, ZoneOffset.UTC).get("b"));
    }

    @Test
    public void listBinaryIdentityPartitionsPreservesBytesAndNulls() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("binary_partitions", Collections.emptyMap());
        Namespace ns = Namespace.of("db");
        catalog.createNamespace(ns);
        Schema schema = new Schema(Types.NestedField.optional(1, "b", Types.BinaryType.get()),
                Types.NestedField.optional(2, "f", Types.FixedType.ofLength(2)));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("b").identity("f").build();
        Table table = catalog.createTable(TableIdentifier.of(ns, "tbl"), schema, spec);
        for (int i = 0; i < 3; i++) {
            PartitionData data = new PartitionData(spec.partitionType());
            data.set(0, i == 2 ? null : ByteBuffer.wrap(i == 0 ? new byte[] {(byte) 0xff}
                    : new byte[] {(byte) 0xff, 0}));
            data.set(1, ByteBuffer.wrap(new byte[] {0, (byte) 0x80}));
            table.newAppend().appendFile(DataFiles.builder(spec).withPath("file-" + i + ".parquet")
                    .withFormat(FileFormat.PARQUET).withPartition(data).withFileSizeInBytes(100)
                    .withRecordCount(1).build()).commit();
        }
        List<ConnectorPartitionInfo> parts = IcebergPartitionUtils.listPartitions(table);
        Assertions.assertEquals(3, parts.size());
        Assertions.assertEquals(new HashSet<>(Arrays.asList("b=0xff/f=0x0080", "b=0xff00/f=0x0080",
                "b=null/f=0x0080")), parts.stream().map(ConnectorPartitionInfo::getPartitionName)
                .collect(Collectors.toSet()));
        Assertions.assertEquals(Arrays.asList(true, false), parts.stream()
                .filter(part -> part.getPartitionName().startsWith("b=null/"))
                .findFirst().get().getPartitionValueNullFlags());
    }

    @Test
    public void listUuidIdentityPartitionsUsesTypedCanonicalValues() {
        Schema schema = new Schema(Types.NestedField.optional(1, "u", Types.UUIDType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("u").build();
        Table table = tableWith(schema, spec);
        List<UUID> values = Arrays.asList(UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"),
                UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"), null);
        for (int i = 0; i < values.size(); i++) {
            PartitionData data = new PartitionData(spec.partitionType());
            data.set(0, values.get(i));
            table.newAppend().appendFile(DataFiles.builder(spec).withPath("uuid-" + i + ".parquet")
                    .withFormat(FileFormat.PARQUET).withPartition(data).withFileSizeInBytes(100)
                    .withRecordCount(1).build()).commit();
        }
        List<ConnectorPartitionInfo> partitions = IcebergPartitionUtils.listPartitions(table);
        Assertions.assertEquals(3, partitions.size());
        Set<UUID> actual = new HashSet<>();
        for (ConnectorPartitionInfo partition : partitions) {
            Assertions.assertEquals(Collections.singletonList(org.apache.doris.connector.spi.ConnectorType.of("UUID")),
                    partition.getPartitionValueTypes());
            if (partition.getPartitionValueNullFlags().get(0)) {
                actual.add(null);
            } else {
                String value = partition.getPartitionValues().get("u");
                Assertions.assertFalse(value.startsWith("0x"), "UUID partition values must be parseable UUID text");
                actual.add(UUID.fromString(value));
                Assertions.assertEquals("u=" + value, partition.getPartitionName());
            }
        }
        Assertions.assertEquals(new HashSet<>(values), actual);
    }

    @Test
    public void uuidIdentityPartitionRetainsCanonicalText() {
        Schema schema = new Schema(Types.NestedField.optional(1, "key", Types.UUIDType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("key").build();
        Table table = tableWith(schema, spec);
        PartitionData data = new PartitionData(spec.partitionType());
        UUID value = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        data.set(0, value);
        Assertions.assertEquals("00112233-4455-6677-8899-aabbccddeeff",
                IcebergPartitionUtils.getIdentityPartitionInfoMap(
                        data, spec, table.schema(), ZoneOffset.UTC).get("key"));
        Assertions.assertEquals(value.toString(),
                IcebergPartitionUtils.serializePartitionValue(Types.UUIDType.get(), value, ZoneOffset.UTC));
        data.set(0, null);
        Assertions.assertNull(IcebergPartitionUtils.getIdentityPartitionInfoMap(
                data, spec, table.schema(), ZoneOffset.UTC).get("key"));
    }

    @Test
    public void serializePrimitiveValuesUseToString() {
        Assertions.assertEquals("true",
                IcebergPartitionUtils.serializePartitionValue(Types.BooleanType.get(), Boolean.TRUE, ZoneOffset.UTC));
        Assertions.assertEquals("42",
                IcebergPartitionUtils.serializePartitionValue(Types.IntegerType.get(), 42, ZoneOffset.UTC));
        Assertions.assertEquals("42",
                IcebergPartitionUtils.serializePartitionValue(Types.LongType.get(), 42L, ZoneOffset.UTC));
        Assertions.assertEquals("abc",
                IcebergPartitionUtils.serializePartitionValue(Types.StringType.get(), "abc", ZoneOffset.UTC));
        Assertions.assertEquals("1.50",
                IcebergPartitionUtils.serializePartitionValue(Types.DecimalType.of(10, 2),
                        new BigDecimal("1.50"), ZoneOffset.UTC));
    }

    @Test
    public void serializeFloatAndDoubleUseTypedToString() {
        // MUTATION: value.toString() (the primitive branch) would print "1.5" for both, but legacy routes
        // FLOAT/DOUBLE through Float/Double.toString explicitly. Pin the typed branch.
        Assertions.assertEquals("1.5",
                IcebergPartitionUtils.serializePartitionValue(Types.FloatType.get(), 1.5f, ZoneOffset.UTC));
        Assertions.assertEquals("2.5",
                IcebergPartitionUtils.serializePartitionValue(Types.DoubleType.get(), 2.5d, ZoneOffset.UTC));
    }

    @Test
    public void serializeDateAndTimeUseIso() {
        // DATE stored as days-since-epoch (Integer); 18628 = 2021-01-01.
        Assertions.assertEquals("2021-01-01",
                IcebergPartitionUtils.serializePartitionValue(Types.DateType.get(), 18628, ZoneOffset.UTC));
        // TIME stored as micros-since-midnight (Long); 3661_000_000 micros = 01:01:01.
        Assertions.assertEquals("01:01:01",
                IcebergPartitionUtils.serializePartitionValue(Types.TimeType.get(), 3661_000_000L, ZoneOffset.UTC));
    }

    @Test
    public void serializeTimestampWithoutZoneIsUtcWallClock() {
        // micros since epoch; 1609459200_000_000 = 2021-01-01T00:00:00Z. No zone adjust -> UTC wall clock.
        Assertions.assertEquals("2021-01-01T00:00:00",
                IcebergPartitionUtils.serializePartitionValue(Types.TimestampType.withoutZone(),
                        1609459200_000_000L, SHANGHAI));
    }

    @Test
    public void serializeTimestamptzRetainsExplicitUtcOffset() {
        // A session-local rendering would conflate the two instants of a DST overlap.
        Assertions.assertEquals("2021-01-01T00:00:00Z",
                IcebergPartitionUtils.serializePartitionValue(Types.TimestampType.withZone(),
                        1609459200_000_000L, SHANGHAI));
    }

    @Test
    public void serializeNullValueReturnsNull() {
        Assertions.assertNull(
                IcebergPartitionUtils.serializePartitionValue(Types.StringType.get(), null, ZoneOffset.UTC));
        Assertions.assertNull(
                IcebergPartitionUtils.serializePartitionValue(Types.TimestampType.withZone(), null, SHANGHAI));
    }

    @Test
    public void serializeBinaryPreservesOnlyRemainingBytes() {
        ByteBuffer bytes = ByteBuffer.wrap(new byte[] {42, 0, (byte) 0xff, 7});
        bytes.position(1);
        bytes.limit(3);
        Assertions.assertEquals("0x00ff", IcebergPartitionUtils.serializePartitionValue(
                Types.BinaryType.get(), bytes, ZoneOffset.UTC));
        Assertions.assertEquals(1, bytes.position());
        Assertions.assertEquals(3, bytes.limit());
    }

    // ---- getIdentityPartitionColumns ----

    @Test
    public void identityPartitionColumnsAreIdentityOnlyCasePreservedAndDeduped() {
        // Schema with an UPPERCASE column to prove case preservation; spec mixes identity + a bucket transform.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "P", Types.IntegerType.get()),
                Types.NestedField.required(3, "region", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema)
                .identity("P")
                .identity("region")
                .bucket("id", 4)
                .build();
        Table table = tableWith(schema, spec);

        List<String> cols =
                IcebergPartitionUtils.getIdentityPartitionColumns(table, table.schema());

        // Only the two identity columns, CASE-PRESERVED (#65094 read-path alignment), in spec order; the
        // bucket(id) transform is excluded. MUTATION: including non-identity transforms -> "id_bucket"/"id"
        // leaks -> red. MUTATION: re-lowercasing -> "p" != "P" -> red.
        Assertions.assertEquals(java.util.Arrays.asList("P", "region"), cols);
    }

    @Test
    public void identityPartitionColumnsUnionEverySpecUnderPartitionEvolution() {
        // Partition evolution (#65870): a column classified as an identity partition column by a NEWER spec can
        // still be stored physically in files written by an OLDER spec, and vice versa. This list is the
        // path_partition_keys payload, i.e. exactly the names FileQueryScanNode.classifyColumn turns into
        // TColumnCategory.PARTITION_KEY (non-file slots, filled from the per-file columns_from_path instead of
        // decoded from the data file). It must therefore be the union over table.specs() (ALL specs) rather than
        // table.spec() (the current one): a key dropped by the current spec would otherwise be decoded from old
        // files that also carry it in their partition metadata (the CI #968880 double-fill).
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "payload", Types.StringType.get()),
                Types.NestedField.required(3, "int_col", Types.LongType.get()));
        Table table = tableWith(schema, PartitionSpec.builderFor(schema).identity("payload").build());
        // Evolve the spec: payload stops being a partition column, int_col starts being one.
        table.updateSpec().removeField("payload").addField("int_col").commit();
        Assertions.assertEquals(2, table.specs().size());

        List<String> cols =
                IcebergPartitionUtils.getIdentityPartitionColumns(table, table.schema());

        // Both specs contribute, in first-seen (spec id) order. MUTATION: iterating table.spec() instead of
        // table.specs() -> ["int_col"] -> red. MUTATION: dropping the LinkedHashSet dedup -> duplicates -> red.
        Assertions.assertEquals(Arrays.asList("payload", "int_col"), cols);
    }

    @Test
    public void identityPartitionColumnsUseAuthoritativeScanSchemaAfterCaseRename() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "P", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("P").build();
        Table table = tableWith(schema, spec);
        Schema pinnedSchema = table.schema();

        table.updateSchema().renameColumn("P", "p").commit();

        Assertions.assertEquals(Collections.singletonList("P"),
                IcebergPartitionUtils.getIdentityPartitionColumns(table, pinnedSchema));
        Assertions.assertEquals(Collections.singletonList("p"),
                IcebergPartitionUtils.getIdentityPartitionColumns(table, table.schema()));
    }

    // ---- toPartitionFieldKeys ----

    @Test
    public void staticPartitionKeysResolveTheSourceColumnToThePartitionField() {
        // ADD PARTITION KEY id AS id_identity: the engine's PARTITION clause names the SOURCE column "id", while
        // the BE sink matches static_partition_values against the partition FIELD name and the commit row filter
        // resolves that field to its source column. Both consumers therefore need the field-keyed spec.
        // MUTATION: passing the engine's spelling through -> BE sees no static column (write silently becomes
        // dynamic) and the commit filter stops matching -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema)
                .identity("id", "id_identity")
                .identity("region")
                .build();

        Map<String, String> canonical = IcebergPartitionUtils.toPartitionFieldKeys(
                new HashMap<>(Collections.singletonMap("id", "7")), schema, spec);
        Assertions.assertEquals(Collections.singletonMap("id_identity", "7"), canonical);

        // A field name (the un-renamed spelling, and the bucket-style field name a caller may already hold) is
        // canonicalized to itself, and the lookup folds case like every Doris identifier.
        Map<String, String> mixed = new HashMap<>();
        mixed.put("REGION", "us");
        mixed.put("ID_IDENTITY", "8");
        Map<String, String> expected = new HashMap<>();
        expected.put("region", "us");
        expected.put("id_identity", "8");
        Assertions.assertEquals(expected, IcebergPartitionUtils.toPartitionFieldKeys(mixed, schema, spec));

        // A name the current spec does not know is kept verbatim: the callers own the fail-loud guard for it.
        Map<String, String> unknown = IcebergPartitionUtils.toPartitionFieldKeys(
                new HashMap<>(Collections.singletonMap("ghost", "1")), schema, spec);
        Assertions.assertEquals(Collections.singletonMap("ghost", "1"), unknown);
    }

    @Test
    public void staticPartitionKeysPreferTheIdentitySourceOverACaseFoldedFieldAlias() {
        // A partition field may carry a name that collides with another column's name in a different case
        // (`identity(other, "ID")` beside `identity(id, "id_identity")`), because the spec builder checks names
        // case-SENSITIVELY. The engine's PARTITION name is the SOURCE column, so the key must follow the identity
        // field over that source rather than the earlier alias.
        // MUTATION: matching field names first -> the key becomes "ID" (source "other") -> BE stamps and the commit
        // filters the WRONG partition -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "other", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema)
                .identity("other", "ID")
                .identity("id", "id_identity")
                .build();

        Assertions.assertEquals(Collections.singletonMap("id_identity", "7"),
                IcebergPartitionUtils.toPartitionFieldKeys(
                        new HashMap<>(Collections.singletonMap("id", "7")), schema, spec));
    }

    @Test
    public void staticPartitionKeysFindTheIdentityFieldRegardlessOfFieldOrder() {
        // bucket(8, id) may be declared before identity(id); the static target is still the identity field.
        // MUTATION: taking the first source match -> the bucket field's name is returned -> red.
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).bucket("id", 8).identity("id").build();

        Assertions.assertEquals(Collections.singletonMap("id", "7"),
                IcebergPartitionUtils.toPartitionFieldKeys(
                        new HashMap<>(Collections.singletonMap("id", "7")), schema, spec));
    }

    // ---- getIdentityPartitionInfoMap ----

    @Test
    public void identityPartitionInfoMapSkipsNonIdentityAndPreservesKeyCase() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "P", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema)
                .identity("P")
                .bucket("id", 4)
                .build();
        Table table = tableWith(schema, spec);
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, 7);          // P = 7  (identity)
        pd.set(1, 2);          // id_bucket = 2 (non-identity -> skipped)

        Map<String, String> info =
                IcebergPartitionUtils.getIdentityPartitionInfoMap(
                        pd, spec, table.schema(), ZoneOffset.UTC);

        // Only the identity column survives, key CASE-PRESERVED (#65094 read-path alignment). MUTATION:
        // emitting id_bucket -> size 2 -> red. MUTATION: re-lowercasing the key -> "p" != "P" -> red.
        Assertions.assertEquals(Collections.singletonMap("P", "7"), info);
    }

    @Test
    public void identityPartitionInfoMapKeepsNullValue() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = tableWith(schema, spec);
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, null);       // genuine null partition value

        Map<String, String> info =
                IcebergPartitionUtils.getIdentityPartitionInfoMap(
                        pd, spec, table.schema(), ZoneOffset.UTC);

        Assertions.assertTrue(info.containsKey("p"));
        Assertions.assertNull(info.get("p"));
    }

    @Test
    public void identityPartitionInfoMapUsesAuthoritativeScanSchemaAfterCaseRename() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "P", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("P").build();
        Table table = tableWith(schema, spec);
        Schema pinnedSchema = table.schema();

        table.updateSchema().renameColumn("P", "p").commit();

        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, 7);
        Assertions.assertEquals(Collections.singletonMap("P", "7"),
                IcebergPartitionUtils.getIdentityPartitionInfoMap(
                        pd, spec, pinnedSchema, ZoneOffset.UTC));
        Assertions.assertEquals(Collections.singletonMap("p", "7"),
                IcebergPartitionUtils.getIdentityPartitionInfoMap(
                        pd, spec, table.schema(), ZoneOffset.UTC));
    }

    // ---- getPartitionDataJson ----

    @Test
    public void partitionDataJsonIsJsonArrayOverAllFields() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.IntegerType.get()),
                Types.NestedField.required(3, "region", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").identity("region").build();
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, 5);
        pd.set(1, "cn");

        String json = IcebergPartitionUtils.getPartitionDataJson(pd, spec, ZoneOffset.UTC);

        // A JSON array of the serialized partition values, in spec order. MUTATION: dropping a field -> red.
        Assertions.assertEquals("[\"5\",\"cn\"]", json);
    }

    // ---- getPartitionDataObjectJson ($position_deletes, upstream #65135) ----

    /** The metadata table's `partition` struct fields, i.e. what {@code outputPartitionFields} carries. */
    private static List<Types.NestedField> outputFields(Types.NestedField... fields) {
        return Arrays.asList(fields);
    }

    @Test
    public void partitionDataObjectJsonIsTypeNativeObjectNotStringArray() {
        // WHY: the two renderers travel in the SAME thrift field (TIcebergFileDesc.partition_data_json) on
        // different paths and are NOT interchangeable. BE does not parse this as JSON — it feeds it to the
        // STRUCT text serde, which requires a leading '{' and matches keys by name; and
        // DataTypeNullableSerDe::from_string SWALLOWS a parse failure into a NULL partition while returning
        // OK. So handing it getPartitionDataJson's `["10"]` array would be silent wrong data, never an error.
        // The int must also stay UNQUOTED (the regression suite's pd_int_partitioned pins "p":10, not "p":"10").
        // MUTATION: delegating to getPartitionDataJson -> array -> red; quoting the int -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, 10);
        Types.NestedField out = Types.NestedField.optional(
                spec.fields().get(0).fieldId(), "p", Types.IntegerType.get());

        String json = IcebergPartitionUtils.getPartitionDataObjectJson(
                pd, spec, outputFields(out), false, ZoneOffset.UTC);

        Assertions.assertEquals("{\"p\":10}", json);
    }

    @Test
    public void partitionDataObjectJsonKeysByOutputFieldIdNotSpecPosition() {
        // WHY: the $position_deletes metadata table REASSIGNS partition field ids and rebuilds each spec via
        // BaseMetadataTable.transformSpec, keeping the field ID but taking the OUTPUT (metadata-table) name.
        // A rename therefore shows up as: same id, new name. Rendering by spec position (or by the writing
        // spec's name) would emit the stale key, BE's struct serde would find no matching field, and the
        // column would come back NULL — silently. This is the FE half of the suite's pd_partition_rename case.
        // MUTATION: keying the JSON off the writing spec's field name -> {"p":10} -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, 10);
        // Same field id, renamed to p2 on the metadata table.
        Types.NestedField renamed = Types.NestedField.optional(
                spec.fields().get(0).fieldId(), "p2", Types.IntegerType.get());

        Assertions.assertEquals("{\"p2\":10}", IcebergPartitionUtils.getPartitionDataObjectJson(
                pd, spec, outputFields(renamed), false, ZoneOffset.UTC));
    }

    @Test
    public void partitionDataObjectJsonRendersFieldMissingFromWritingSpecAsNull() {
        // WHY: under partition evolution a delete file's own spec is a SUBSET of the metadata table's union
        // partition type. The absent field must materialize as NULL, not shift the remaining values over.
        // The suite pins exactly this: the old-spec row's JSON contains ":null", the new-spec row's does not.
        // MUTATION: skipping unmatched output fields entirely and letting BE positionally bind the rest -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, 10);
        Types.NestedField present = Types.NestedField.optional(
                spec.fields().get(0).fieldId(), "p", Types.IntegerType.get());
        // A field only the LATER spec has (id 9999 is in no writing spec here).
        Types.NestedField evolved = Types.NestedField.optional(9999, "id_bucket", Types.IntegerType.get());

        String json = IcebergPartitionUtils.getPartitionDataObjectJson(
                pd, spec, outputFields(present, evolved), false, ZoneOffset.UTC);

        Assertions.assertEquals("{\"p\":10,\"id_bucket\":null}", json);
    }

    @Test
    public void partitionDataObjectJsonKeepsDecimalScaleExact() {
        // WHY: stock Jackson's JsonNodeFactory has bigDecimalExact=false, so valueToTree(new BigDecimal("10"))
        // renders 1E+1 and BigDecimal("1.50") renders 1.5 — the first is a JSON *syntax* change, not just lost
        // scale. Legacy fe-core rendered these through Gson, which is scale-exact. Verified empirically
        // against gson 2.10.1 / jackson 2.16.0. Whether BE's decimal text parser even accepts 1E+1 is
        // untested — the point is to never emit it.
        // MUTATION: using the stock JsonUtil.mapper() instead of the withExactBigDecimals copy -> red on both.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.DecimalType.of(10, 2)));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, new BigDecimal("1.50"));
        Types.NestedField out = Types.NestedField.optional(
                spec.fields().get(0).fieldId(), "p", Types.DecimalType.of(10, 2));

        Assertions.assertEquals("{\"p\":1.50}", IcebergPartitionUtils.getPartitionDataObjectJson(
                pd, spec, outputFields(out), false, ZoneOffset.UTC));

        PartitionData integral = new PartitionData(spec.partitionType());
        integral.set(0, new BigDecimal("10"));
        Assertions.assertEquals("{\"p\":10}", IcebergPartitionUtils.getPartitionDataObjectJson(
                        integral, spec, outputFields(out), false, ZoneOffset.UTC),
                "an integral decimal must not degrade to scientific notation (1E+1)");
    }

    @Test
    public void partitionDataObjectJsonPreservesBinaryAndFixedPartitionValues() {
        // Arbitrary bytes use hex so the nullable struct serde cannot silently replace them with NULL.
        for (Types.NestedField field : outputFields(
                Types.NestedField.required(2, "p", Types.BinaryType.get()),
                Types.NestedField.required(2, "p", Types.FixedType.ofLength(2)))) {
            Schema schema = new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()), field);
            PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
            PartitionData pd = new PartitionData(spec.partitionType());
            pd.set(0, ByteBuffer.wrap(new byte[] {0, (byte) 0xff}));
            Types.NestedField out = Types.NestedField.optional(
                    spec.fields().get(0).fieldId(), "p", field.type());

            Assertions.assertEquals("{\"p\":\"0x00FF\"}", IcebergPartitionUtils.getPartitionDataObjectJson(
                    pd, spec, outputFields(out), false, ZoneOffset.UTC));
        }
    }

    @Test
    public void partitionDataObjectJsonPreservesUuidRegardlessOfLegacyFlag() {
        // UUID is a fixed 16-byte value under both legacy flag settings.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.UUIDType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        UUID uuid = UUID.fromString("00000000-0000-0000-0000-00000000002a");
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, uuid);
        Types.NestedField out = Types.NestedField.optional(
                spec.fields().get(0).fieldId(), "p", Types.UUIDType.get());

        for (boolean flag : new boolean[] {false, true}) {
            Assertions.assertEquals("{\"p\":\"00000000-0000-0000-0000-00000000002a\"}",
                    IcebergPartitionUtils.getPartitionDataObjectJson(
                            pd, spec, outputFields(out), flag, ZoneOffset.UTC));
        }
    }

    @Test
    public void partitionDataJsonRendersNullAsJsonNull() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        PartitionData pd = new PartitionData(spec.partitionType());
        pd.set(0, null);

        Assertions.assertEquals("[null]",
                IcebergPartitionUtils.getPartitionDataJson(pd, spec, ZoneOffset.UTC));
    }

    @Test
    public void partitionDataJsonRejectsFieldWhoseSourceColumnWasDropped() {
        // From branch-4.x #68481: once the source column of a historical identity field is dropped, the field has no
        // type and its value cannot be serialized. The JSON is the partition of the delete files BE writes for DML,
        // so it must fail rather than carry a null entry. MUTATION: restoring the null fallback -> "[null]" -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()));
        Table table = tableWith(schema, PartitionSpec.builderFor(schema).identity("p").build());
        table.updateSpec().removeField("p").commit();
        table.updateSchema().deleteColumn("p").commit();
        PartitionSpec historical = table.specs().get(0);
        PartitionData pd = new PartitionData(historical.partitionType());
        pd.set(0, 7);

        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> IcebergPartitionUtils.getPartitionDataJson(pd, historical, ZoneOffset.UTC));
    }

    @Test
    public void partitionDataJsonKeepsNullOfFieldWhoseSourceColumnWasDropped() {
        // A null needs no type: the void field a v1 table keeps for a removed partition field is always null, and a
        // historical NULL partition is one, so both still serialize after the source column is dropped.
        // MUTATION: serializing a null by its type -> UnsupportedOperationException -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()));
        Table table = tableWith(schema, PartitionSpec.builderFor(schema).identity("p").build());
        table.updateSpec().removeField("p").commit();
        table.updateSchema().deleteColumn("p").commit();
        PartitionSpec historical = table.specs().get(0);
        PartitionData pd = new PartitionData(historical.partitionType());
        pd.set(0, null);

        Assertions.assertEquals("[null]", IcebergPartitionUtils.getPartitionDataJson(pd, historical, ZoneOffset.UTC));
    }

    @Test
    public void rawPartitionKeyIdentifiesTupleThatCannotBeSerialized() {
        // The scanned-partition count keys such a tuple by its raw values: binary as hex (a ByteBuffer has no
        // content-based toString), and a null apart from the string "null".
        Schema schema = new Schema(
                Types.NestedField.optional(1, "p", Types.IntegerType.get()),
                Types.NestedField.optional(2, "b", Types.BinaryType.get()),
                Types.NestedField.optional(3, "s", Types.StringType.get()));
        Table table = tableWith(schema, PartitionSpec.builderFor(schema).identity("p").identity("b").identity("s")
                .build());
        table.updateSpec().removeField("p").removeField("b").commit();
        table.updateSchema().deleteColumn("p").deleteColumn("b").commit();
        PartitionSpec historical = table.specs().get(0);
        PartitionData pd = new PartitionData(historical.partitionType());
        pd.set(0, 7);
        pd.set(1, ByteBuffer.wrap(new byte[] {0x61, 0x62}));
        pd.set(2, null);

        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> IcebergPartitionUtils.getPartitionDataJson(pd, historical, ZoneOffset.UTC));
        Assertions.assertEquals("[\"7\",\"0x6162\",null]", IcebergPartitionUtils.getRawPartitionKey(pd));
        pd.set(2, "null");
        Assertions.assertEquals("[\"7\",\"0x6162\",\"null\"]", IcebergPartitionUtils.getRawPartitionKey(pd));
    }

    // ---- parsePartitionValueFromString: legacy IcebergUtils.parsePartitionValueFromString matrix (T04) ----
    // The write-direction inverse of serializePartitionValue: BE sends human-readable partition strings, the
    // connector converts them to iceberg internal partition objects for PartitionData. Mirrors legacy cell-by-cell.

    @Test
    public void parseNullValueReturnsNull() {
        Assertions.assertNull(IcebergPartitionUtils.parsePartitionValueFromString(
                null, Types.StringType.get(), ZoneOffset.UTC));
        Assertions.assertNull(IcebergPartitionUtils.parsePartitionValueFromString(
                null, Types.TimestampType.withZone(), SHANGHAI));
    }

    @Test
    public void parsePrimitiveValuesByType() {
        Assertions.assertEquals("abc", IcebergPartitionUtils.parsePartitionValueFromString(
                "abc", Types.StringType.get(), ZoneOffset.UTC));
        // INTEGER -> Integer, LONG -> Long: the typed object distinguishes int32 from int64 partitions.
        Assertions.assertEquals(Integer.valueOf(42), IcebergPartitionUtils.parsePartitionValueFromString(
                "42", Types.IntegerType.get(), ZoneOffset.UTC));
        Assertions.assertEquals(Long.valueOf(42L), IcebergPartitionUtils.parsePartitionValueFromString(
                "42", Types.LongType.get(), ZoneOffset.UTC));
        Assertions.assertEquals(Boolean.TRUE, IcebergPartitionUtils.parsePartitionValueFromString(
                "true", Types.BooleanType.get(), ZoneOffset.UTC));
        Assertions.assertEquals(new BigDecimal("1.50"), IcebergPartitionUtils.parsePartitionValueFromString(
                "1.50", Types.DecimalType.of(10, 2), ZoneOffset.UTC));
    }

    @Test
    public void parseFloatAndDoubleAreTyped() {
        // MUTATION: returning a Double for a FLOAT partition would break the iceberg PartitionData type check.
        Assertions.assertEquals(Float.valueOf(1.5f), IcebergPartitionUtils.parsePartitionValueFromString(
                "1.5", Types.FloatType.get(), ZoneOffset.UTC));
        Assertions.assertEquals(Double.valueOf(2.5d), IcebergPartitionUtils.parsePartitionValueFromString(
                "2.5", Types.DoubleType.get(), ZoneOffset.UTC));
    }

    @Test
    public void parseFloatNormalizesNanAndInfinity() {
        // Legacy normalizes Doris's "nan"/"inf"/"-inf"/"infinity" spellings to Java's NaN/Infinity tokens
        // before Float/Double.parse. MUTATION: passing the raw token straight to parseFloat -> NumberFormatException.
        Assertions.assertTrue(Float.isNaN((Float) IcebergPartitionUtils.parsePartitionValueFromString(
                "nan", Types.FloatType.get(), ZoneOffset.UTC)));
        Assertions.assertEquals(Float.POSITIVE_INFINITY, IcebergPartitionUtils.parsePartitionValueFromString(
                "inf", Types.FloatType.get(), ZoneOffset.UTC));
        Assertions.assertEquals(Double.NEGATIVE_INFINITY, IcebergPartitionUtils.parsePartitionValueFromString(
                "-infinity", Types.DoubleType.get(), ZoneOffset.UTC));
    }

    @Test
    public void parseDateReturnsEpochDay() {
        // DATE stored as days-since-epoch (Integer); 2021-01-01 = 18628. Inverse of serializeDateAndTimeUseIso.
        Assertions.assertEquals(Integer.valueOf(18628), IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-01-01", Types.DateType.get(), ZoneOffset.UTC));
    }

    @Test
    public void parseTimestampWithoutZoneIsInterpretedInUtc() {
        // No zone-adjust: the wall-clock string is interpreted in UTC -> micros. Round-trips
        // serializeTimestampWithoutZoneIsUtcWallClock (1609459200_000_000 = 2021-01-01T00:00:00Z).
        Assertions.assertEquals(1609459200_000_000L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-01-01 00:00:00", Types.TimestampType.withoutZone(), SHANGHAI));
    }

    @Test
    public void parseTimestamptzIsInterpretedInSessionZone() {
        // timestamptz (shouldAdjustToUTC): the wall-clock string is read in the session zone, stored as UTC
        // micros. 2021-01-01T08:00:00 Asia/Shanghai (+08) = 2021-01-01T00:00:00Z. Inverse of
        // serializeTimestamptzRetainsExplicitUtcOffset. MUTATION: ignoring the zone -> 8h off -> red.
        Assertions.assertEquals(1609459200_000_000L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-01-01 08:00:00", Types.TimestampType.withZone(), SHANGHAI));
    }

    @Test
    public void parseSkippedLocalTimePreservesPositionAndFraction() {
        ZoneId zone = ZoneId.of("America/New_York");
        // The one-hour gap moves 02:30 to 03:30-04:00, or 07:30 UTC.
        Assertions.assertEquals(1615707000_123456L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-03-14 02:30:00.123456", Types.TimestampType.withZone(), zone));
        Assertions.assertEquals(1615707000_123456L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-03-14 02:30:00.123456-05:00", Types.TimestampType.withZone(), zone));
        Assertions.assertEquals(1615689000_123456L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-03-14 02:30:00.123456", Types.TimestampType.withoutZone(), zone));
        // Lord Howe has a 30-minute gap. Local 02:15 becomes 02:45+11:00.
        Assertions.assertEquals(1728143100_123456L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2024-10-06 02:15:00.123456", Types.TimestampType.withZone(), ZoneId.of("Australia/Lord_Howe")));
    }

    @Test
    public void parseTimestampKeepsMicrosecondFraction() {
        // BE may send sub-second precision; the micros fraction must survive (not be truncated to seconds).
        Assertions.assertEquals(1609459200_123456L, IcebergPartitionUtils.parsePartitionValueFromString(
                "2021-01-01 00:00:00.123456", Types.TimestampType.withoutZone(), ZoneOffset.UTC));
    }

    @Test
    public void parseTimeIsInverseOfSerialize() {
        // From branch-4.x #68481: a DELETE on a file of a historical TIME partition commits its delete file under
        // the partition parsed back from partition_data_json, so the parse must accept what serialize renders.
        long micros = 3661_123_456L;
        String serialized = IcebergPartitionUtils.serializePartitionValue(Types.TimeType.get(), micros, ZoneOffset.UTC);
        Assertions.assertEquals("01:01:01.123456", serialized);
        Assertions.assertEquals(Long.valueOf(micros), IcebergPartitionUtils.parsePartitionValueFromString(
                serialized, Types.TimeType.get(), ZoneOffset.UTC));
    }

    @Test
    public void parseUnsupportedTypeThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergPartitionUtils.parsePartitionValueFromString(
                        "x", Types.BinaryType.get(), ZoneOffset.UTC));
    }

    // ---- parsePartitionValuesFromJson: legacy IcebergUtils.parsePartitionValuesFromJson (T04) ----

    @Test
    public void parseJsonRoundTripsGetPartitionDataJson() {
        // Inverse of getPartitionDataJson: ["5","cn"] -> ["5","cn"].
        Assertions.assertEquals(java.util.Arrays.asList("5", "cn"),
                IcebergPartitionUtils.parsePartitionValuesFromJson("[\"5\",\"cn\"]"));
    }

    @Test
    public void parseJsonKeepsNullElement() {
        // A genuine null partition value renders as JSON null and must parse back to a null list element.
        List<String> values = IcebergPartitionUtils.parsePartitionValuesFromJson("[null]");
        Assertions.assertEquals(1, values.size());
        Assertions.assertNull(values.get(0));
    }

    @Test
    public void parseJsonBlankReturnsEmptyList() {
        Assertions.assertTrue(IcebergPartitionUtils.parsePartitionValuesFromJson(null).isEmpty());
        Assertions.assertTrue(IcebergPartitionUtils.parsePartitionValuesFromJson("").isEmpty());
        Assertions.assertTrue(IcebergPartitionUtils.parsePartitionValuesFromJson("   ").isEmpty());
    }

    // ─────────── B-2: MTMV RANGE partition view — transform math (buildRange), port of getPartitionRange ───────────
    // The transform value is the iceberg partition ordinal: HOUR=hours-since-epoch, DAY=days, MONTH=months, YEAR=years.
    // Bounds are pre-rendered [lower, upper); a TIMESTAMP source -> "yyyy-MM-dd HH:mm:ss", a DATE source -> "yyyy-MM-dd".

    @Test
    public void buildRangeDayWithTimestampSourceRendersDatetimeBounds() {
        // day ordinal 100 = 1970-01-01 + 100 days = 1970-04-11; upper = +1 day. Source TIMESTAMP -> datetime form.
        IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                "ts_day=100", "100", "day", Types.TimestampType.withoutZone(), 5L, 99L);
        Assertions.assertEquals(Collections.singletonList("1970-04-11 00:00:00"), rb.getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1970-04-12 00:00:00"), rb.getUpperBound());
    }

    @Test
    public void buildRangeDayWithDateSourceRendersDateBounds() {
        // Same day ordinal, but a DATE source -> "yyyy-MM-dd". MUTATION: a single fixed formatter would render
        // the datetime form here (or the date form in the timestamp test) -> red.
        IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                "d_day=100", "100", "day", Types.DateType.get(), 5L, 99L);
        Assertions.assertEquals(Collections.singletonList("1970-04-11"), rb.getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1970-04-12"), rb.getUpperBound());
    }

    @Test
    public void buildRangeHourTruncatesToHourBoundary() {
        // hour ordinal 5 = 1970-01-01 05:00:00; upper = +1 hour. HOUR's source is always a timestamp.
        IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                "ts_hour=5", "5", "hour", Types.TimestampType.withoutZone(), 1L, 1L);
        Assertions.assertEquals(Collections.singletonList("1970-01-01 05:00:00"), rb.getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1970-01-01 06:00:00"), rb.getUpperBound());
    }

    @Test
    public void buildRangeMonthTruncatesToMonthBoundary() {
        // month ordinal 2 = 1970-03-01; upper = +1 month = 1970-04-01.
        IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                "ts_month=2", "2", "month", Types.TimestampType.withoutZone(), 1L, 1L);
        Assertions.assertEquals(Collections.singletonList("1970-03-01 00:00:00"), rb.getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1970-04-01 00:00:00"), rb.getUpperBound());
    }

    @Test
    public void buildRangeYearTruncatesToYearBoundary() {
        // year ordinal 2 = 1972; upper = 1973. DATE source -> "yyyy-MM-dd".
        IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                "d_year=2", "2", "year", Types.DateType.get(), 1L, 1L);
        Assertions.assertEquals(Collections.singletonList("1972-01-01"), rb.getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1973-01-01"), rb.getUpperBound());
    }

    @Test
    public void buildRangeNullValueEmitsSuccessorSignal() {
        // A NULL partition value -> lower "0000-01-01" + EMPTY upper (the generic model derives lower.successor()).
        // MUTATION: rendering a concrete upper here would not match master's nullLowKey.successor() per scale.
        IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                "ts_day=null", null, "day", Types.TimestampType.withoutZone(), 1L, 1L);
        Assertions.assertEquals(Collections.singletonList("0000-01-01"), rb.getLowerBound());
        Assertions.assertTrue(rb.getUpperBound().isEmpty());
    }

    @Test
    public void buildRangeUnsupportedTransformThrows() {
        Assertions.assertThrows(RuntimeException.class, () -> IcebergPartitionUtils.buildRange(
                "id_bucket=2", "2", "bucket[4]", Types.IntegerType.get(), 1L, 1L));
    }

    // ─────────── B-2: overlap merge + snapshot-id resolution (port mergeOverlapPartitions / getLatestSnapshotId) ───────────

    private static IcebergPartitionUtils.RangeBuild rangeBuild(String name, LocalDateTime lower, LocalDateTime upper,
            long lastUpdateTime, long lastSnapshotId) {
        return new IcebergPartitionUtils.RangeBuild(name, lower, upper,
                Collections.singletonList(lower.toString()), Collections.singletonList(upper.toString()),
                lastUpdateTime, lastSnapshotId, ConnectorPartitionInfo.UNKNOWN);
    }

    @Test
    public void mergeEnclosedDayIntoEnclosingMonth() {
        // MONTH [1970-03-01, 1970-04-01) encloses DAY [1970-03-15, 1970-03-16): the day is merged away and the
        // month becomes the single surviving Doris partition (parity master mergeOverlapPartitions on aligned ranges).
        IcebergPartitionUtils.RangeBuild month = rangeBuild("ts_month=2",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 4, 1, 0, 0), 10L, 100L);
        IcebergPartitionUtils.RangeBuild day = rangeBuild("ts_day=73",
                LocalDateTime.of(1970, 3, 15, 0, 0), LocalDateTime.of(1970, 3, 16, 0, 0), 20L, 200L);

        Set<String> survivors = new LinkedHashSet<>(Arrays.asList("ts_month=2", "ts_day=73"));
        Map<String, Set<String>> mergeMap = IcebergPartitionUtils.mergeOverlapPartitions(
                Arrays.asList(month, day), survivors);

        Assertions.assertEquals(Collections.singleton("ts_month=2"), survivors);
        Assertions.assertEquals(new HashSet<>(Arrays.asList("ts_month=2", "ts_day=73")),
                mergeMap.get("ts_month=2"));
    }

    @Test
    public void nonOverlappingPartitionsAreNotMerged() {
        // Two disjoint days: neither encloses the other, both survive, no merge map entry. MUTATION: an encloses
        // that returns true for disjoint ranges would wrongly drop one.
        IcebergPartitionUtils.RangeBuild d1 = rangeBuild("ts_day=1",
                LocalDateTime.of(1970, 1, 2, 0, 0), LocalDateTime.of(1970, 1, 3, 0, 0), 10L, 100L);
        IcebergPartitionUtils.RangeBuild d2 = rangeBuild("ts_day=2",
                LocalDateTime.of(1970, 1, 3, 0, 0), LocalDateTime.of(1970, 1, 4, 0, 0), 20L, 200L);

        Set<String> survivors = new LinkedHashSet<>(Arrays.asList("ts_day=1", "ts_day=2"));
        Map<String, Set<String>> mergeMap = IcebergPartitionUtils.mergeOverlapPartitions(
                Arrays.asList(d1, d2), survivors);

        Assertions.assertEquals(new HashSet<>(Arrays.asList("ts_day=1", "ts_day=2")), survivors);
        Assertions.assertTrue(mergeMap.isEmpty());
    }

    @Test
    public void mergeTieBreaksEqualLowerByLargerUpperFirst() {
        // SAME lower bound (1970-03-01), different uppers: MONTH [03-01,04-01) and first-of-month DAY
        // [03-01,03-02). The comparator's tie-break (equal lower -> LARGER upper first) must place the month
        // first so it encloses the day -> one survivor. Inputs are passed day-first to prove the COMPARATOR (not
        // input order) decides. MUTATION: an ascending tie-break sorts the day first, encloses() is false, both
        // survive (2 where master yields 1) -> red.
        IcebergPartitionUtils.RangeBuild month = rangeBuild("ts_month=2",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 4, 1, 0, 0), 10L, 100L);
        IcebergPartitionUtils.RangeBuild firstDay = rangeBuild("ts_day=59",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 3, 2, 0, 0), 20L, 200L);

        Set<String> survivors = new LinkedHashSet<>(Arrays.asList("ts_month=2", "ts_day=59"));
        Map<String, Set<String>> mergeMap = IcebergPartitionUtils.mergeOverlapPartitions(
                Arrays.asList(firstDay, month), survivors);

        Assertions.assertEquals(Collections.singleton("ts_month=2"), survivors);
        Assertions.assertEquals(new HashSet<>(Arrays.asList("ts_month=2", "ts_day=59")),
                mergeMap.get("ts_month=2"));
    }

    @Test
    public void mergeIdenticalNameSelfEnclosesSoCallerMustDedupeFirst() {
        // Two entries with the SAME name + byte-identical range: encloses() is true on equal endpoints, so the
        // merge removes the (shared) secondKey -> the name vanishes from survivors. This is exactly WHY
        // buildMvccPartitionView dedupes the raw rows into allByName (last-wins) BEFORE calling this — master
        // keys nameToPartitionItem by name (loadPartitionInfo), so a name can never enclose its own twin.
        // Documents the invariant the merge-input-dedup fix restores.
        IcebergPartitionUtils.RangeBuild a = rangeBuild("ts_day=100",
                LocalDateTime.of(1970, 4, 11, 0, 0), LocalDateTime.of(1970, 4, 12, 0, 0), 10L, 100L);
        IcebergPartitionUtils.RangeBuild b = rangeBuild("ts_day=100",
                LocalDateTime.of(1970, 4, 11, 0, 0), LocalDateTime.of(1970, 4, 12, 0, 0), 20L, 200L);

        Set<String> survivors = new LinkedHashSet<>(Collections.singletonList("ts_day=100"));
        IcebergPartitionUtils.mergeOverlapPartitions(Arrays.asList(a, b), survivors);

        Assertions.assertTrue(survivors.isEmpty(),
                "identical-name entries self-enclose; buildMvccPartitionView must dedupe by name before merging");
    }

    @Test
    public void latestSnapshotIdForMergedPicksMostRecentUpdate() {
        // The merged month's freshness is the snapshot id of the most-recently-updated member (the day, t=20>10).
        IcebergPartitionUtils.RangeBuild month = rangeBuild("ts_month=2",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 4, 1, 0, 0), 10L, 100L);
        IcebergPartitionUtils.RangeBuild day = rangeBuild("ts_day=73",
                LocalDateTime.of(1970, 3, 15, 0, 0), LocalDateTime.of(1970, 3, 16, 0, 0), 20L, 200L);
        Map<String, IcebergPartitionUtils.RangeBuild> all = new HashMap<>();
        all.put("ts_month=2", month);
        all.put("ts_day=73", day);
        Map<String, Set<String>> mergeMap = Collections.singletonMap(
                "ts_month=2", new HashSet<>(Arrays.asList("ts_month=2", "ts_day=73")));

        Assertions.assertEquals(200L, IcebergPartitionUtils.latestSnapshotId("ts_month=2", mergeMap, all));

        all.put("ts_month=2", rangeBuild("ts_month=2",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 4, 1, 0, 0), 20L, 100L));
        Assertions.assertEquals(-1L, IcebergPartitionUtils.latestSnapshotId("ts_month=2", mergeMap, all),
                "a tie between different origins must fall back to the pin");
    }

    @Test
    public void latestSnapshotIdForStandalonePartitionIsOwnSnapshot() {
        // A partition that encloses nothing (absent from the merge map) reports its OWN last snapshot id.
        IcebergPartitionUtils.RangeBuild day = rangeBuild("ts_day=1",
                LocalDateTime.of(1970, 1, 2, 0, 0), LocalDateTime.of(1970, 1, 3, 0, 0), 10L, 77L);
        Map<String, IcebergPartitionUtils.RangeBuild> all =
                Collections.singletonMap("ts_day=1", day);

        Assertions.assertEquals(77L,
                IcebergPartitionUtils.latestSnapshotId("ts_day=1", Collections.emptyMap(), all));
    }

    @Test
    public void latestSnapshotIdSkipsInvalidUpdateTimesAndAllInvalidReturnsMinusOne() {
        IcebergPartitionUtils.RangeBuild month = rangeBuild("ts_month=2",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 4, 1, 0, 0), 10L, 100L);
        // day has an UNKNOWN (<=0) update time -> skipped; the month (t=10) wins.
        IcebergPartitionUtils.RangeBuild day = rangeBuild("ts_day=73",
                LocalDateTime.of(1970, 3, 15, 0, 0), LocalDateTime.of(1970, 3, 16, 0, 0), -1L, 200L);
        Map<String, IcebergPartitionUtils.RangeBuild> all = new HashMap<>();
        all.put("ts_month=2", month);
        all.put("ts_day=73", day);
        Map<String, Set<String>> mergeMap = Collections.singletonMap(
                "ts_month=2", new HashSet<>(Arrays.asList("ts_month=2", "ts_day=73")));
        Assertions.assertEquals(100L, IcebergPartitionUtils.latestSnapshotId("ts_month=2", mergeMap, all));

        // Both members have invalid update times -> no snapshot id resolvable (-1); the caller then falls back
        // to the table snapshot id.
        IcebergPartitionUtils.RangeBuild month0 = rangeBuild("ts_month=2",
                LocalDateTime.of(1970, 3, 1, 0, 0), LocalDateTime.of(1970, 4, 1, 0, 0), 0L, 100L);
        Map<String, IcebergPartitionUtils.RangeBuild> allInvalid = new HashMap<>();
        allInvalid.put("ts_month=2", month0);
        allInvalid.put("ts_day=73", day);
        Assertions.assertEquals(-1L, IcebergPartitionUtils.latestSnapshotId("ts_month=2", mergeMap, allInvalid));
    }

    // ─────────── B-2: eligibility gate (isValidRelatedTable), port of IcebergExternalTable.isValidRelatedTable ───────────

    private static final Schema RELATED_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(3, "ts2", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(4, "region", Types.StringType.get()));

    @Test
    public void validRelatedTableSingleTimeTransform() {
        Table table = tableWith(RELATED_SCHEMA, PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build());
        Assertions.assertTrue(IcebergPartitionUtils.isValidRelatedTable(table));
    }

    @Test
    public void invalidRelatedTableMultipleFields() {
        // Two partition fields -> not a valid related table (master supports a single field only).
        Table table = tableWith(RELATED_SCHEMA,
                PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").identity("region").build());
        Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(table));
    }

    @Test
    public void invalidRelatedTableNonTimeTransform() {
        // A non year/month/day/hour transform (bucket) -> invalid. MUTATION: accepting any transform -> red.
        Table table = tableWith(RELATED_SCHEMA, PartitionSpec.builderFor(RELATED_SCHEMA).bucket("id", 4).build());
        Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(table));
    }

    @Test
    public void invalidRelatedTableUnpartitioned() {
        Table table = tableWith(RELATED_SCHEMA, PartitionSpec.unpartitioned());
        Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(table));
    }

    @Test
    public void invalidRelatedTableEvolutionRetainsVoidFieldSoMultiField() {
        // V1 retains the removed field as VOID, so the current spec still has two fields.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "t"), RELATED_SCHEMA,
                PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build(), Map.of("format-version", "1"));
        table.updateSpec().removeField("ts_day")
                .addField(org.apache.iceberg.expressions.Expressions.day("ts2")).commit();
        Table evolved = catalog.loadTable(TableIdentifier.of("db1", "t"));
        Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(evolved));
    }

    // ─────────── B-2: end-to-end PARTITIONS-metadata scan (buildMvccPartitionView / listPartitionNames) ───────────
    // Real InMemoryCatalog tables with appended partitioned data files; the PARTITIONS metadata table is scanned
    // exactly as in production (no Mockito). This covers the gate -> RANGE/UNPARTITIONED style decision, the scan,
    // and the per-partition freshness wiring on top of the unit-tested math/merge above.

    // partitionPaths use the iceberg human-readable form (a DAY transform takes the DATE string, e.g.
    // "ts_day=1970-04-11"); the PARTITIONS metadata table stores/returns the integer ordinal (100), which is
    // what the connector reads back into the partition name "ts_day=100".
    private static Table dayPartitionedTable(PartitionSpec spec, String... partitionPaths) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "t"), RELATED_SCHEMA, spec);
        org.apache.iceberg.AppendFiles append = table.newAppend();
        int i = 0;
        for (String partitionPath : partitionPaths) {
            append.appendFile(DataFiles.builder(spec)
                    .withPath("s3://b/db1/t/f" + (i++) + ".parquet")
                    .withFileSizeInBytes(100)
                    .withRecordCount(1)
                    .withPartitionPath(partitionPath)
                    .withFormat(FileFormat.PARQUET)
                    .build());
        }
        append.commit();
        return catalog.loadTable(TableIdentifier.of("db1", "t"));
    }

    private static final Schema DAY_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "d", Types.DateType.get()));

    private static Table dateTable() {
        return tableWith(DAY_SCHEMA, PartitionSpec.unpartitioned());
    }

    private static DataFile appendFile(Table table, String path, String partition) {
        DataFile file = DataFiles.builder(table.spec()).withPath(path).withPartitionPath(partition)
                .withFileSizeInBytes(100).withRecordCount(1).build();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private static void appendDay(Table table, String day) {
        appendFile(table, "data-" + day + ".parquet", "d_day=" + day);
    }

    @ParameterizedTest
    @CsvSource({
            "date,year", "date,month", "date,day",
            "timestamp,year", "timestamp,month", "timestamp,day", "timestamp,hour",
            "timestamptz,year", "timestamptz,month", "timestamptz,day", "timestamptz,hour"
    })
    public void unusedSpecsDoNotChangeTimeRanges(String type, String transform) {
        Type source = switch (type) {
            case "date" -> Types.DateType.get();
            case "timestamp" -> Types.TimestampType.withoutZone();
            default -> Types.TimestampType.withZone();
        };
        Schema schema = new Schema(Types.NestedField.optional(1, "d", source),
                Types.NestedField.optional(2, "id", Types.IntegerType.get()));
        Table table = tableWith(schema, PartitionSpec.unpartitioned());
        table.updateSpec().addField("d").commit();
        table.updateSpec().removeField("d").addField("b", Expressions.bucket("id", 4)).commit();
        table.updateSpec().removeField("b").addField("tr", Expressions.truncate("id", 10)).commit();
        var time = switch (transform) {
            case "year" -> Expressions.year("d");
            case "month" -> Expressions.month("d");
            case "day" -> Expressions.day("d");
            default -> Expressions.hour("d");
        };
        table.updateSpec().removeField("tr").addField(time).commit();
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
        Table direct = tableWith(schema, table.spec());
        for (Table target : List.of(direct, table)) {
            PartitionData data = new PartitionData(target.spec().partitionType());
            data.set(0, -1);
            target.newAppend().appendFile(DataFiles.builder(target.spec()).withPath("event.parquet")
                    .withPartition(data).withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        }
        ConnectorMvccPartition expected = IcebergPartitionUtils.buildMvccPartitionView(direct, -1L)
                .getPartitions().get(0);
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertEquals(1, view.getPartitions().size());
        Assertions.assertEquals(0L, view.getNewestUpdateMonotonicMarker());
        Assertions.assertEquals(expected.getLowerBound(), view.getPartitions().get(0).getLowerBound());
        Assertions.assertEquals(expected.getUpperBound(), view.getPartitions().get(0).getUpperBound());
        Assertions.assertEquals(table.currentSnapshot().snapshotId(), view.getPartitions().get(0).getFreshnessValue());
    }

    @Test
    public void unusedUnpartitionedAndIdentitySpecsKeepDailyFreshness() {
        Table table = dateTable();
        table.updateSpec().addField("d").commit();
        table.updateSpec().removeField("d").addField(Expressions.day("d")).commit();
        Assertions.assertEquals(3, table.specs().size());
        appendDay(table, "2024-02-29");
        long first = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-01");
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertEquals(2, view.getPartitions().size());
        ConnectorMvccPartition leapDay = view.getPartitions().get(0);
        Assertions.assertEquals(List.of("2024-02-29"), leapDay.getLowerBound());
        Assertions.assertEquals(List.of("2024-03-01"), leapDay.getUpperBound());
        // Iceberg orders partition updates by milliseconds. Ties require a conservative refresh.
        long expected = table.snapshot(first).timestampMillis() < table.currentSnapshot().timestampMillis()
                ? first : table.currentSnapshot().snapshotId();
        Assertions.assertEquals(expected, leapDay.getFreshnessValue());
        Assertions.assertEquals(table.currentSnapshot().snapshotId(), view.getPartitions().get(1).getFreshnessValue());
    }

    @Test
    public void oldFilesBlockOnlySnapshotsThatStillReferenceThem() {
        Table table = dateTable();
        DataFile old = DataFiles.builder(table.spec()).withPath("old.parquet")
                .withFileSizeInBytes(100).withRecordCount(1).build();
        table.newAppend().appendFile(old).commit();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        long mixed = table.currentSnapshot().snapshotId();
        table.newDelete().deleteFile(old).commit();
        long clean = table.currentSnapshot().snapshotId();
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, clean).getStyle());
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, mixed).getStyle());
        table.manageSnapshots().rollbackTo(mixed).commit();
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, clean).getStyle());
    }

    @Test
    public void repeatedPhysicalNamesDoNotMultiplyTheMergedEstimate() {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.month("d")).commit();
        appendRangeFile(table, table.spec(), "d_month=0", 100);
        table.updateSpec().removeField("d_month").addField(Expressions.year("d")).commit();
        appendRangeFile(table, table.spec(), "d_year=0", 10);
        appendRangeFile(table, table.spec(), "d_year=1", 7);
        List<ConnectorMvccPartition> parts = IcebergPartitionUtils
                .buildMvccPartitionView(table, table.currentSnapshot().snapshotId()).getPartitions();
        Assertions.assertEquals(List.of("d_month=0@time", "d_year=0@time", "d_year=1@time"),
                parts.stream().map(ConnectorMvccPartition::getName).toList());
        Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, 7L),
                parts.stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList());
    }

    @Test
    public void mergedTimeRangePreservesPhysicalPartitionCount() {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.month("d")).commit();
        appendFile(table, "jan.parquet", "d_month=0");
        appendFile(table, "feb.parquet", "d_month=1");
        table.updateSpec().removeField("d_month").addField(Expressions.year("d")).commit();
        appendFile(table, "year.parquet", "d_year=0");

        List<ConnectorMvccPartition> partitions = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions();
        Assertions.assertEquals(3, partitions.stream().map(ConnectorMvccPartition::getName).distinct().count());
        for (ConnectorMvccPartition partition : partitions) {
            Assertions.assertEquals(List.of("1970-01-01"), partition.getLowerBound());
            Assertions.assertEquals(List.of("1971-01-01"), partition.getUpperBound());
            Assertions.assertEquals(table.currentSnapshot().snapshotId(), partition.getFreshnessValue());
        }
    }

    @Test
    public void removingDeleteFileDuringAppendRestoresRowsInAnotherPartition() {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        DeleteFile deletion = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withPartitionPath("d_day=2024-03-01").withPath("delete.parquet")
                .withFileSizeInBytes(100).withRecordCount(1).build();
        table.newRowDelta().addDeletes(deletion).commit();
        ConnectorMvccPartition before = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions().get(0);

        DataFile next = DataFiles.builder(table.spec()).withPartitionPath("d_day=2024-03-02")
                .withPath("next.parquet").withFileSizeInBytes(100).withRecordCount(1).build();
        table.newRowDelta().removeDeletes(deletion).addRows(next).commit();
        Assertions.assertEquals(DataOperations.APPEND, table.currentSnapshot().operation());
        ConnectorMvccPartition after = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions().get(0);
        Assertions.assertEquals(before.getName(), after.getName());
        Assertions.assertNotEquals(before.getFreshnessValue(), after.getFreshnessValue());
    }

    @Test
    public void liveUnpartitionedDeletePreventsDailyTracking() {
        Table table = dateTable();
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(1)
                .withPath("delete.parquet").withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        Assertions.assertFalse(table.currentSnapshot().deleteManifests(table.io()).isEmpty());
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
    }

    @Test
    public void liveIdentityFilesAreNotConvertedToDayPartitions() {
        Table table = dateTable();
        table.updateSpec().addField("d").commit();
        appendFile(table, "identity.parquet", "d=2024-03-01");
        table.updateSpec().removeField("d").addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
    }

    @Test
    public void versionOneAppendsWithZeroSequenceNumbersStillRefresh() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "v1"), DAY_SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "1"));
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        long first = table.currentSnapshot().snapshotId();
        appendFile(table, "more.parquet", "d_day=2024-03-01");
        Assertions.assertEquals(0, table.currentSnapshot().sequenceNumber());
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertNotEquals(first, view.getPartitions().get(0).getFreshnessValue());
    }

    @Test
    public void expiredAppendStillUsesTheLiveDaySpec() {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        long expired = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-02");
        Set<String> names = new HashSet<>(IcebergPartitionUtils.listPartitionNames(table));
        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).commit();
        Assertions.assertEquals(names, new HashSet<>(IcebergPartitionUtils.listPartitionNames(table)));
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(2, view.getPartitions().size());
        Assertions.assertEquals(List.of("2024-03-01"), view.getPartitions().get(0).getLowerBound());
        Assertions.assertEquals(table.currentSnapshot().snapshotId(), view.getPartitions().get(0).getFreshnessValue());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void expiredDailyFileWithRetainedIdentityStillLists(boolean keepIdentityFile) {
        Table table = dateTable();
        table.updateSpec().addField("d").commit();
        DataFile old = appendFile(table, "old.parquet", "d=2024-03-01");
        if (!keepIdentityFile) {
            table.newDelete().deleteFile(old).commit();
        }
        table.updateSpec().removeField("d").addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        long expired = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-02");
        TableIdentifier id = TableIdentifier.of("db1", "t");
        IcebergPartitionCache cache = new IcebergPartitionCache(100, 1000);
        Set<String> names = new HashSet<>(IcebergPartitionUtils.listPartitionNames(table, id, cache));
        Assertions.assertEquals(keepIdentityFile ? 3 : 2, names.size());
        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).cleanExpiredMetadata(true).commit();
        Assertions.assertEquals(Set.of(1, 2), table.specs().keySet());
        Assertions.assertEquals(names, new HashSet<>(IcebergPartitionUtils.listPartitionNames(table, id, cache)));
        Assertions.assertEquals(names.size(), IcebergPartitionUtils.listPartitions(table, id, cache).size());
        if (!keepIdentityFile) {
            Assertions.assertEquals(names, new HashSet<>(IcebergPartitionUtils.listPartitionNames(table)));
        }
        Assertions.assertEquals(keepIdentityFile ? ConnectorMvccPartitionView.Style.UNPARTITIONED
                        : ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L, id, cache).getStyle());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void physicalNamesSurviveExpiryOfNullPartitionCreator(boolean startWithMonth) {
        Table table = tableWith(RELATED_SCHEMA, startWithMonth
                ? PartitionSpec.builderFor(RELATED_SCHEMA).month("ts").build() : PartitionSpec.unpartitioned());
        if (!startWithMonth) {
            table.updateSpec().addField(Expressions.month("ts")).commit();
        }
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("null.parquet")
                .withPartition(new PartitionData(table.spec().partitionType()))
                .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        long expired = table.currentSnapshot().snapshotId();
        table.updateSpec().removeField("ts_month").addField(Expressions.day("ts")).commit();
        appendFile(table, "day.parquet", "ts_day=2024-03-01");
        TableIdentifier id = TableIdentifier.of("db1", "t");
        IcebergPartitionCache cache = new IcebergPartitionCache(100, 1000);
        Set<String> names = new HashSet<>(IcebergPartitionUtils.listPartitionNames(table));
        Assertions.assertTrue(names.contains("ts_month=null"));
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L, id, cache).getStyle());
        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).cleanExpiredMetadata(false).commit();
        Assertions.assertEquals(names, new HashSet<>(IcebergPartitionUtils.listPartitionNames(table, id, cache)));
        Assertions.assertEquals(2, cache.loadCountForTest(), "expiry changed the metadata publication");
        if (startWithMonth) {
            Assertions.assertEquals(names, new HashSet<>(IcebergPartitionUtils.listPartitionNames(table)));
        }
    }

    @Test
    public void cleanupPreservesCachedPartitionProjectionWithoutNewSnapshot() {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        long first = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-02");
        long second = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-03");
        table.expireSnapshots().expireSnapshotId(first).cleanExpiredFiles(false).cleanExpiredMetadata(false).commit();
        TableIdentifier id = TableIdentifier.of("db1", "t");
        IcebergPartitionCache cache = new IcebergPartitionCache(100, 1000);
        IcebergPartitionUtils.listPartitions(table, id, cache);
        table.expireSnapshots().expireSnapshotId(second).cleanExpiredFiles(false).cleanExpiredMetadata(true).commit();
        Assertions.assertEquals(1, table.specs().size());
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L, id, cache);
        Assertions.assertEquals(3, view.getPartitions().size());
        Assertions.assertEquals(List.of("2024-03-01"), view.getPartitions().get(0).getLowerBound());
    }

    @Test
    public void expiredDayFileSurvivesCleanupAndNewDefaultSpec() {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        long expired = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-02");
        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).cleanExpiredMetadata(true).commit();
        table.updateSpec().removeField("d_day").addField(Expressions.month("d")).commit();
        Assertions.assertFalse(table.specs().containsKey(0));
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(2, view.getPartitions().size());
        Assertions.assertEquals(List.of("2024-03-01"), view.getPartitions().get(0).getLowerBound());
        Assertions.assertEquals(List.of("2024-03-02"), view.getPartitions().get(0).getUpperBound());
        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitions(table).size());

        appendFile(table, "april.parquet", "d_month=" + ((2024 - 1970) * 12 + 3));
        view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(3, view.getPartitions().size());
        Assertions.assertEquals(List.of("2024-03-02"), view.getPartitions().get(0).getUpperBound());
        Assertions.assertEquals(List.of("2024-05-01"), view.getPartitions().get(2).getUpperBound());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void removingOlderFileChangesFreshnessAcrossCleanup(boolean keepInitialMonth) {
        Table table = keepInitialMonth
                ? tableWith(DAY_SCHEMA, PartitionSpec.builderFor(DAY_SCHEMA).month("d").build()) : dateTable();
        if (keepInitialMonth) {
            appendFile(table, "month.parquet", "d_month=1");
            table.updateSpec().removeField("d_month").commit();
        }
        table.updateSpec().addField(Expressions.day("d")).commit();
        DataFile old = appendFile(table, "older.parquet", "d_day=2024-03-01");
        long expired = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-01");
        ConnectorMvccPartition before = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions().get(0);
        table.newDelete().deleteFile(old).commit();
        appendDay(table, "2024-03-02");
        ConnectorMvccPartition changed = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions().get(0);
        Assertions.assertEquals(before.getName(), changed.getName());
        Assertions.assertNotEquals(before.getFreshnessValue(), changed.getFreshnessValue());

        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).cleanExpiredMetadata(true).commit();
        Assertions.assertEquals(keepInitialMonth, table.specs().containsKey(0));
        ConnectorMvccPartition cleaned = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions().get(0);
        Assertions.assertEquals(before.getLowerBound(), cleaned.getLowerBound());
        Assertions.assertNotEquals(before.getName(), cleaned.getName());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void reusedNameCannotHideAnExpiredPartitionWithDifferentBounds(boolean keepSpecZero) {
        Table table = keepSpecZero
                ? tableWith(DAY_SCHEMA, PartitionSpec.builderFor(DAY_SCHEMA).day("d", "p").build()) : dateTable();
        if (keepSpecZero) {
            table.updateSpec().removeField("p").addNonDefaultSpec().commit();
        } else {
            table.updateSpec().addField("p", Expressions.day("d")).commit();
        }
        appendFile(table, "jan2.parquet", "p=1970-01-02");
        table.updateSpec().renameField("p", "q").commit();
        appendFile(table, "jan3.parquet", "q=1970-01-03");
        table.updateSpec().removeField("q").addField("p", Expressions.month("d")).commit();
        appendFile(table, "feb.parquet", "p=1");
        long expired = table.currentSnapshot().snapshotId();
        appendFile(table, "march.parquet", "p=2");
        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).cleanExpiredMetadata(true).commit();
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(keepSpecZero, table.specs().containsKey(0));
        // Both January 2 and February render as p=1. Losing either range would skip data.
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED, view.getStyle());
    }

    @Test
    public void rollbackWithNewerEmptySpecCannotReuseOldRefreshVersion() {
        Table table = tableWith(DAY_SCHEMA, PartitionSpec.builderFor(DAY_SCHEMA).month("d").build());
        table.updateSpec().removeField("d_month").addField(Expressions.day("d")).commit();
        DataFile old = appendFile(table, "old.parquet", "d_day=2024-03-01");
        long expired = table.currentSnapshot().snapshotId();
        appendDay(table, "2024-03-01");
        long both = table.currentSnapshot().snapshotId();
        table.newDelete().deleteFile(old).commit();
        ConnectorMvccPartition before = IcebergPartitionUtils.buildMvccPartitionView(table, -1L)
                .getPartitions().get(0);
        table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false).cleanExpiredMetadata(true).commit();
        table.updateSpec().removeField("d_day").addNonDefaultSpec().commit();
        table.manageSnapshots().rollbackTo(both).commit();
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertNotEquals(before.getName(), view.getPartitions().get(0).getName());
    }

    @Test
    public void reusedInitialDaySpecCanIgnoreEmptyHistory() {
        Table table = tableWith(DAY_SCHEMA, PartitionSpec.builderFor(DAY_SCHEMA).day("d").build());
        table.updateSpec().removeField("d_day").commit();
        table.updateSpec().addField(Expressions.day("d")).commit();
        Assertions.assertEquals(0, table.spec().specId());
        Assertions.assertEquals(2, table.specs().size());
        appendDay(table, "2024-03-01");
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "d,x", " d", "d "})
    public void unbindableSourceCannotSupplyMvRanges(String name) {
        Table table = dateTable();
        table.updateSpec().addField(Expressions.day("d")).commit();
        appendDay(table, "2024-03-01");
        table.updateSchema().renameColumn("d", name).commit();
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
    }

    @Test
    public void liveBucketFilesBlockTrackingUntilRemoved() {
        Table table = dateTable();
        table.updateSpec().addField("b", Expressions.bucket("id", 4)).commit();
        DataFile old = appendFile(table, "old.parquet", "b=1");
        table.updateSpec().removeField("b").addField(Expressions.month("d")).commit();
        appendFile(table, "new.parquet", "d_month=1");
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
        table.newDelete().deleteFile(old).commit();
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE,
                IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle());
    }

    @Test
    public void evolvedDayRequiresRepresentableDateBounds() {
        for (String day : List.of("0000-01-01", "9999-12-31")) {
            Table table = dateTable();
            table.updateSpec().addField(Expressions.day("d")).commit();
            appendDay(table, "2024-03-01");
            long expired = table.currentSnapshot().snapshotId();
            appendDay(table, day);
            Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                    IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle(), day);
            table.expireSnapshots().expireSnapshotId(expired).cleanExpiredFiles(false)
                    .cleanExpiredMetadata(true).commit();
            Assertions.assertEquals(1, table.specs().size());
            Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED,
                    IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getStyle(), day);
            Assertions.assertEquals(2, IcebergPartitionUtils.listPartitions(table).size());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void evolvedNullPartitionDependsOnSourceType(boolean date) {
        Table table = date ? dateTable() : tableWith(RELATED_SCHEMA, PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day(date ? "d" : "ts")).commit();
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("null.parquet")
                .withPartition(new PartitionData(table.spec().partitionType()))
                .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(date ? ConnectorMvccPartitionView.Style.UNPARTITIONED
                : ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
    }

    @Test
    public void buildMvccPartitionViewEnumeratesRangePartitions() {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = dayPartitionedTable(spec, "ts_day=1970-04-11", "ts_day=1970-07-20");
        long snapshotId = table.currentSnapshot().snapshotId();

        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);

        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertEquals(ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID, view.getFreshness());
        List<ConnectorMvccPartition> parts = view.getPartitions();
        Assertions.assertEquals(2, parts.size());
        // Sorted by name: "ts_day=100" < "ts_day=200".
        Assertions.assertEquals(Arrays.asList("ts_day=100", "ts_day=200"),
                parts.stream().map(ConnectorMvccPartition::getName).collect(Collectors.toList()));
        // The day=100 partition's pre-rendered datetime bounds match the unit-tested transform math.
        Assertions.assertEquals(Collections.singletonList("1970-04-11 00:00:00"), parts.get(0).getLowerBound());
        Assertions.assertEquals(Collections.singletonList("1970-04-12 00:00:00"), parts.get(0).getUpperBound());
        // Freshness is a resolved iceberg snapshot id (the single commit's snapshot, whether read directly from
        // last_updated_snapshot_id or fallen back to the table snapshot id). MUTATION: a 0/-1 sentinel -> red.
        for (ConnectorMvccPartition part : parts) {
            Assertions.assertEquals(snapshotId, part.getFreshnessValue());
        }
        // The view also carries the table's newest-update-time (max last_updated_at), the MONOTONIC marker the
        // generic model answers the dictionary auto-refresh probe with (snapshot ids are non-monotonic). A real
        // committed table has a positive value. MUTATION: mapping lastUpdateTime->0 (or orElse over no rows) -> red.
        Assertions.assertTrue(view.getNewestUpdateMonotonicMarker() > 0,
                "a committed RANGE table must report a positive newest-update-time for dictionary refresh");
        // The view ALSO carries a wall-clock epoch-millis for the SqlCache quiet-window gate, normalized from the
        // micros marker (last_updated_at is an iceberg timestamp in microseconds). MUTATION: passing the raw
        // micros marker as the wall clock (no /1000) -> red, which is exactly the bug that kept iceberg out of
        // SqlCache (a ~1.7e15 value dominating wall-clock now).
        Assertions.assertEquals(view.getNewestUpdateMonotonicMarker() / 1000, view.getNewestUpdateWallClockMillis(),
                "the wall-clock gate value must be the micros marker normalized to millis");
    }

    @Test
    public void partitionScanIsCachedAcrossRepeatsAndConsumersAtSameSnapshot() {
        // PERF-02 metric gate: buildMvccPartitionView (MTMV/RANGE) and listPartitions (selectedPartitionNum) both
        // funnel through loadRawPartitions keyed by (table, currentSnapshotId). A shared IcebergPartitionCache must
        // collapse repeated calls -- across queries AND across the two consumers at the same snapshot -- onto ONE
        // remote PARTITIONS scan (restoring legacy cross-query partition-info caching + collapsing the MTMV 4~6x
        // re-enumeration). MUTATION: not threading the cache into loadRawPartitions -> each call re-scans ->
        // loadCountForTest > 1 -> red.
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = dayPartitionedTable(spec, "ts_day=1970-04-11", "ts_day=1970-07-20");
        TableIdentifier id = TableIdentifier.of("db1", "t");
        IcebergPartitionCache cache = new IcebergPartitionCache(100, 1000);

        ConnectorMvccPartitionView v1 = IcebergPartitionUtils.buildMvccPartitionView(table, -1L, id, cache);
        IcebergPartitionUtils.buildMvccPartitionView(table, -1L, id, cache);
        List<ConnectorPartitionInfo> parts = IcebergPartitionUtils.listPartitions(table, id, cache);

        Assertions.assertEquals(1, cache.loadCountForTest(),
                "the PARTITIONS scan must run exactly once across repeated views + both consumers at one snapshot");
        Assertions.assertEquals(1, cache.size(), "one (table, snapshot) entry");
        Assertions.assertEquals(2, parts.size(), "listPartitions still returns the two physical partitions");
        // Parity: the cached view matches a fresh (uncached) enumeration.
        List<String> cachedNames = v1.getPartitions().stream()
                .map(ConnectorMvccPartition::getName).collect(Collectors.toList());
        List<String> liveNames = IcebergPartitionUtils.buildMvccPartitionView(table, -1L).getPartitions().stream()
                .map(ConnectorMvccPartition::getName).collect(Collectors.toList());
        Assertions.assertEquals(liveNames, cachedNames, "cached partition view must equal a live enumeration");
    }

    @Test
    public void buildMvccPartitionViewResolvesPerPartitionSnapshotId() {
        // Two SEPARATE commits: ts_day=100 lands in snapshot S1, ts_day=200 in S2. Each partition's freshness is
        // the snapshot that last updated IT (S1 vs S2), NOT the table's current snapshot (S2 for both). This pins
        // the per-partition snapshot-id resolution AND the `latest > 0 ? latest : tableSnapshotId` branch: a
        // fallback-to-table mutation would make the first partition report S2 instead of its own S1.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        TableIdentifier id = TableIdentifier.of("db1", "t");
        Table table = catalog.createTable(id, RELATED_SCHEMA, spec);
        table.newAppend().appendFile(DataFiles.builder(spec).withPath("s3://b/db1/t/f0.parquet")
                .withFileSizeInBytes(100).withRecordCount(1).withPartitionPath("ts_day=1970-04-11")
                .withFormat(FileFormat.PARQUET).build()).commit();
        long s1 = catalog.loadTable(id).currentSnapshot().snapshotId();
        table.newAppend().appendFile(DataFiles.builder(spec).withPath("s3://b/db1/t/f1.parquet")
                .withFileSizeInBytes(100).withRecordCount(1).withPartitionPath("ts_day=1970-07-20")
                .withFormat(FileFormat.PARQUET).build()).commit();
        long s2 = catalog.loadTable(id).currentSnapshot().snapshotId();
        Assertions.assertNotEquals(s1, s2, "the two appends must create distinct snapshots");

        List<ConnectorMvccPartition> parts = IcebergPartitionUtils.buildMvccPartitionView(
                catalog.loadTable(id), -1L).getPartitions();
        Assertions.assertEquals(2, parts.size());
        // Sorted by name: ts_day=100 (committed in S1), ts_day=200 (committed in S2).
        Assertions.assertEquals("ts_day=100", parts.get(0).getName());
        Assertions.assertEquals(s1, parts.get(0).getFreshnessValue());
        Assertions.assertEquals("ts_day=200", parts.get(1).getName());
        Assertions.assertEquals(s2, parts.get(1).getFreshnessValue());

        // pinnedSnapshotId = S1 enumerates AT the older snapshot: only ts_day=100 existed then. This pins the
        // partition set + freshness to the query's MVCC snapshot (so the generic model keeps them consistent
        // with the data-scan pin) instead of always reading the live latest. MUTATION: ignoring the pin and
        // using currentSnapshot() -> 2 partitions -> red.
        List<ConnectorMvccPartition> atS1 = IcebergPartitionUtils.buildMvccPartitionView(
                catalog.loadTable(id), s1).getPartitions();
        Assertions.assertEquals(Collections.singletonList("ts_day=100"),
                atS1.stream().map(ConnectorMvccPartition::getName).collect(Collectors.toList()));
        Assertions.assertEquals(s1, atS1.get(0).getFreshnessValue());

        // newest-update-time is max() (NOT min()) over the two partitions' last_updated_at. p2 was committed in
        // the later snapshot S2, so the full-table marker tracks S2 and must STRICTLY EXCEED the S1-only value
        // whenever the two commits landed in different clock ticks (a min() would equal the S1-only value). This
        // relationally kills the max->min mutation in practice without a flaky absolute-timestamp assertion.
        long s1ts = catalog.loadTable(id).snapshot(s1).timestampMillis();
        long s2ts = catalog.loadTable(id).snapshot(s2).timestampMillis();
        long fullNewest = IcebergPartitionUtils.buildMvccPartitionView(catalog.loadTable(id), -1L)
                .getNewestUpdateMonotonicMarker();
        long s1OnlyNewest = IcebergPartitionUtils.buildMvccPartitionView(catalog.loadTable(id), s1)
                .getNewestUpdateMonotonicMarker();
        if (s2ts > s1ts) {
            Assertions.assertTrue(fullNewest > s1OnlyNewest,
                    "newest-update must be max (track the later snapshot S2), not min; full=" + fullNewest
                    + " s1Only=" + s1OnlyNewest);
        } else {
            Assertions.assertTrue(fullNewest >= s1OnlyNewest,
                    "newest-update must be monotonic (the two commits tied on the clock; max==min)");
        }
    }

    @Test
    public void buildMvccPartitionViewInvalidTableIsUnpartitioned() {
        // A bucket-partitioned table fails the eligibility gate -> UNPARTITIONED (NOT a degraded LIST).
        Table table = dayPartitionedTable(
                PartitionSpec.builderFor(RELATED_SCHEMA).bucket("id", 4).build(), "id_bucket=1");
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED, view.getStyle());
        Assertions.assertTrue(view.getPartitions().isEmpty());
        // An unpartitioned view reports newest-update-time 0 (the gate failed before any PARTITIONS scan;
        // dictionary treats it as "unchanged"). MUTATION: a non-zero default -> red.
        Assertions.assertEquals(0L, view.getNewestUpdateMonotonicMarker());
    }

    @Test
    public void buildMvccPartitionViewSnapshotButNoPartitionRowsReportsZeroNewestUpdate() {
        // A valid related table that HAS a snapshot but whose PARTITIONS scan yields zero rows (an empty
        // append still advances the current snapshot). This is the only path that reaches the
        // max(...).orElse(0L) reduction with an EMPTY stream, so it pins the orElse fallback to 0.
        // MUTATION: orElse(1L) (or any non-zero) -> red.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        TableIdentifier id = TableIdentifier.of("db1", "t");
        Table table = catalog.createTable(id, RELATED_SCHEMA, spec);
        table.newAppend().commit();   // empty append: advances the snapshot with no data files
        Table loaded = catalog.loadTable(id);
        // Fail LOUD (not assumeTrue/skip): this is the SOLE test that reaches the max(...).orElse(0L) reduction
        // with an EMPTY stream. If a future iceberg version made an empty append a no-op (no snapshot), a silent
        // skip would drop the orElse(0L) mutation coverage undetected — assertNotNull surfaces that regression.
        Assertions.assertNotNull(loaded.currentSnapshot(),
                "empty append must create a snapshot so this case reaches the orElse(0L) empty-stream path");

        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(loaded, -1L);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertTrue(view.getPartitions().isEmpty(),
                "a snapshot with no data files has no partitions");
        Assertions.assertEquals(0L, view.getNewestUpdateMonotonicMarker(),
                "an empty partition stream must reduce to newest-update-time 0 (orElse fallback)");
    }

    @Test
    public void buildMvccPartitionViewEmptyValidTableIsRangeWithNoPartitions() {
        // A valid related spec but no data yet: RANGE on the spec alone, empty partition set (parity master:
        // getPartitionType=RANGE, getIcebergPartitionItems empty). MUTATION: returning UNPARTITIONED -> red.
        Table table = tableWith(RELATED_SCHEMA, PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build());
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, -1L);
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertTrue(view.getPartitions().isEmpty());
        // No partitions yet -> newest-update-time 0 (parity master max(...).orElse(0)). MUTATION: orElse non-zero -> red.
        Assertions.assertEquals(0L, view.getNewestUpdateMonotonicMarker());
    }

    @Test
    public void listPartitionNamesReturnsRawIcebergNames() {
        PartitionSpec spec = PartitionSpec.builderFor(RELATED_SCHEMA).day("ts").build();
        Table table = dayPartitionedTable(spec, "ts_day=1970-04-11", "ts_day=1970-07-20");
        List<String> names = IcebergPartitionUtils.listPartitionNames(table);
        Assertions.assertEquals(new HashSet<>(Arrays.asList("ts_day=100", "ts_day=200")), new HashSet<>(names));
    }

    @Test
    public void listPartitionNamesUnpartitionedIsEmpty() {
        Table table = tableWith(RELATED_SCHEMA, PartitionSpec.unpartitioned());
        Assertions.assertTrue(IcebergPartitionUtils.listPartitionNames(table).isEmpty());
    }

    @Test
    public void listPartitionsEmitsOneValuePerDistinctSourceColumn() {
        // An iceberg spec may carry TWO partition fields over ONE source column -- bucket(4, id) +
        // truncate(100, id) here, or the ADD PARTITION KEY year(ts) then month(ts) shape from
        // external_table_p0/iceberg/test_iceberg_partition_evolution_ddl. fe-core declares the table's
        // partition COLUMNS from IcebergConnectorMetadata's deduped CSV (one entry per DISTINCT source
        // column) and zips them positionally against these ordered values -- the load-bearing
        // checkState(partitionValues.size() == types.size()) in
        // PluginDrivenExternalTable.toListPartitionItem -- then binds each column to exactly ONE scan
        // slot in PruneFileScanPartition. So the two sides MUST dedupe identically:
        //   - one value per FIELD + one column per FIELD  -> the planner crashes with guava's
        //     "Multiple entries with same key" (OneListPartitionEvaluator collects Slot -> literal into an
        //     ImmutableMap). That was the ExtReg 1005641 failure.
        //   - one value per FIELD + one column per DISTINCT source column -> the arity check throws inside
        //     listLatestPartitions' per-partition catch, every partition is skipped, and partition pruning
        //     is silently disabled while the query still "passes".
        // MUTATION: rebuilding orderedValues from raw.columnNames (per field) -> 2 values -> red.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema)
                .bucket("id", 4)
                .truncate("id", 100)
                .identity("region")
                .build();
        TableIdentifier id = TableIdentifier.of("db1", "t");
        Table table = catalog.createTable(id, schema, spec);
        table.newAppend().appendFile(DataFiles.builder(spec)
                .withPath("s3://b/db1/t/f0.parquet")
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .withPartitionPath("id_bucket=1/id_trunc=100/region=east")
                .withFormat(FileFormat.PARQUET)
                .build()).commit();

        List<ConnectorPartitionInfo> parts =
                IcebergPartitionUtils.listPartitions(catalog.loadTable(id), id, null);

        Assertions.assertEquals(1, parts.size(), "one physical partition");
        ConnectorPartitionInfo part = parts.get(0);
        Assertions.assertEquals(Arrays.asList("id", "region"),
                new java.util.ArrayList<>(part.getPartitionValues().keySet()),
                "the value map is keyed by DISTINCT source column, in first-occurrence spec order");
        Assertions.assertEquals(2, part.getOrderedPartitionValues().size(),
                "the ordered tuple must have one entry per DISTINCT source column (2), not per spec field (3)");
        Assertions.assertEquals(Arrays.asList("100", "east"), part.getOrderedPartitionValues(),
                "a source column feeding two fields keeps the LAST field's value, matching the value map");
        // The DISPLAY name still enumerates every spec field: partition names key selectedPartitions and
        // drive EXPLAIN partition=N/M, so deduping values must not collapse two physical partitions.
        Assertions.assertEquals("id_bucket=1/id_trunc=100/region=east", part.getPartitionName(),
                "the rendered partition name keeps every spec field");
    }

    @Test
    public void listPartitionsKeepsEveryValueWhenSourceColumnsAreDistinct() {
        // Control for listPartitionsEmitsOneValuePerDistinctSourceColumn: with one field per source column
        // the dedupe is a no-op and every transform value still surfaces, in spec order. MUTATION: deduping
        // by anything other than the source column name (e.g. by value) -> fewer values -> red.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).bucket("id", 4).identity("region").build();
        TableIdentifier id = TableIdentifier.of("db1", "t");
        Table table = catalog.createTable(id, schema, spec);
        table.newAppend().appendFile(DataFiles.builder(spec)
                .withPath("s3://b/db1/t/f0.parquet")
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .withPartitionPath("id_bucket=1/region=east")
                .withFormat(FileFormat.PARQUET)
                .build()).commit();

        List<ConnectorPartitionInfo> parts =
                IcebergPartitionUtils.listPartitions(catalog.loadTable(id), id, null);

        Assertions.assertEquals(1, parts.size());
        Assertions.assertEquals(Arrays.asList("1", "east"), parts.get(0).getOrderedPartitionValues(),
                "distinct source columns keep one value each, in spec order");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void expiredIdentityFileKeepsItsValueWhileTheOriginalBucketSpecIsLive(boolean multiField) {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        var original = PartitionSpec.builderFor(schema).bucket("id", 8);
        if (multiField) {
            original.identity("region");
        }
        Table table = tableWith(schema, original.build());
        String bucket = multiField ? "id_bucket=1/region=west" : "id_bucket=1";
        appendFile(table, "bucket.parquet", bucket);
        var update = table.updateSpec().removeField("id_bucket");
        if (multiField) {
            update.removeField("region");
        }
        update.addField("id").commit();
        appendFile(table, "five.parquet", "id=5");
        long origin = table.currentSnapshot().snapshotId();
        appendFile(table, "six.parquet", "id=6");
        TableIdentifier id = TableIdentifier.of("db1", "t");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        List<String> expected = List.of("id=5", "id=6", bucket);
        Assertions.assertEquals(expected,
                IcebergPartitionUtils.listPartitionNames(table, id, raw).stream().sorted().toList());
        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredFiles(false).commit();
        Assertions.assertEquals(expected,
                IcebergPartitionUtils.listPartitionNames(table, id, raw).stream().sorted().toList());
        ConnectorPartitionInfo five = IcebergPartitionUtils.listPartitions(table, id, raw).stream()
                .filter(part -> part.getPartitionName().equals("id=5")).findFirst().orElseThrow();
        Assertions.assertEquals("5", five.getPartitionValues().get("id"));
        Assertions.assertEquals(List.of("5"), five.getOrderedPartitionValues());
    }

    @Test
    public void listPartitionsDegradesWhenDroppedPartitionSourceCannotBeRepresented() {
        // Partition-evolution regression (external_table_p0/iceberg/test_iceberg_partition_evolution): a
        // HISTORICAL spec references a source column that is later DROPPED, while the CURRENT spec stays
        // partitioned on a surviving column. Iceberg 1.11 removes the historical field from the unified
        // partition type, so distinct old buckets become unrepresentable and must not be reported as null.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        TableIdentifier id = TableIdentifier.of("db1", "t");
        // format-version 2 so a partition field can be removed (v1 partition specs are append-only).
        Table table = catalog.createTable(id, schema,
                PartitionSpec.builderFor(schema).bucket("region", 8).build(),
                Collections.singletonMap("format-version", "2"));
        // A data file under the original (bucket-on-region) spec so the PARTITIONS metadata scan has a row whose
        // spec must be unified.
        table.newAppend()
                .appendFile(DataFiles.builder(table.spec())
                        .withPath("s3://b/db1/t/f0.parquet").withFileSizeInBytes(100).withRecordCount(1)
                        .withPartitionPath("region_bucket=1").withFormat(FileFormat.PARQUET).build())
                .appendFile(DataFiles.builder(table.spec())
                        .withPath("s3://b/db1/t/f1.parquet").withFileSizeInBytes(100).withRecordCount(1)
                        .withPartitionPath("region_bucket=2").withFormat(FileFormat.PARQUET).build())
                .commit();
        // Evolve: drop the bucket(region) partition field and add identity(id) — the CURRENT spec stays
        // PARTITIONED (on the surviving id column), so listPartitions passes the isUnpartitioned() early-return
        // and genuinely reaches the metadata scan (guards this test against a vacuous unpartitioned pass).
        table.updateSpec().removeField("region_bucket").addField("id").commit();
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://b/db1/t/f2.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath("id=5").withFormat(FileFormat.PARQUET).build()).commit();
        IcebergPartitionCache cache = new IcebergPartitionCache(100, 1000);
        List<String> beforeDrop = IcebergPartitionUtils.listPartitions(catalog.loadTable(id), id, cache).stream()
                .map(ConnectorPartitionInfo::getPartitionName).sorted().collect(Collectors.toList());
        Assertions.assertEquals(Arrays.asList("id=5", "region_bucket=1", "region_bucket=2"), beforeDrop);
        long snapshotBeforeDrop = table.currentSnapshot().snapshotId();
        // Drop the source column referenced only by the historical spec, leaving that spec dangling.
        table.updateSchema().deleteColumn("region").commit();
        Table evolved = catalog.loadTable(id);
        Assertions.assertEquals(snapshotBeforeDrop, evolved.currentSnapshot().snapshotId(),
                "schema-only evolution must keep the same snapshot and exercise the cache-key boundary");
        Assertions.assertTrue(evolved.spec().isPartitioned(),
                "current spec must stay partitioned so listPartitions reaches the metadata scan, not the "
                        + "unpartitioned early-return (otherwise this test would pass vacuously)");

        Assertions.assertTrue(IcebergPartitionUtils.listPartitions(evolved, id, cache).isEmpty(),
                "unrepresentable historical buckets must degrade to an empty partition display");
        Assertions.assertEquals(2, cache.loadCountForTest(),
                "a schema-only commit must not reuse partition metadata cached under the preceding schema");
    }

    @Test
    public void listPartitionsIgnoresUnrepresentableSpecWithoutLiveFiles() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        TableIdentifier id = TableIdentifier.of("db1", "live_specs_only");
        Table table = catalog.createTable(id, schema,
                PartitionSpec.builderFor(schema).bucket("region", 8).build(),
                Collections.singletonMap("format-version", "2"));
        table.updateSpec().removeField("region_bucket").addField("id").commit();
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://b/db1/live_specs_only/f.parquet")
                .withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath("id=5").withFormat(FileFormat.PARQUET).build()).commit();
        table.updateSchema().deleteColumn("region").commit();

        List<ConnectorPartitionInfo> partitions = IcebergPartitionUtils.listPartitions(
                catalog.loadTable(id), id, null);

        Assertions.assertEquals(1, partitions.size());
        Assertions.assertEquals("id=5", partitions.get(0).getPartitionName(),
                "an unrepresentable historical spec with no live files must not hide live partitions");
    }

    @Test
    public void listPartitionsReadsValuesFromUnifiedPartitionStructByFieldId() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "region", Types.StringType.get()));
        TableIdentifier id = TableIdentifier.of("db1", "unified_partition_values");
        Table table = catalog.createTable(id, schema,
                PartitionSpec.builderFor(schema).bucket("region", 8).build(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://b/db1/t/f0.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath("region_bucket=1").withFormat(FileFormat.PARQUET).build()).commit();
        table.updateSpec().removeField("region_bucket").addField("id").commit();
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://b/db1/t/f1.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath("id=5").withFormat(FileFormat.PARQUET).build()).commit();

        List<ConnectorPartitionInfo> partitions = IcebergPartitionUtils.listPartitions(
                catalog.loadTable(id), id, null);
        List<String> names = partitions.stream().map(ConnectorPartitionInfo::getPartitionName)
                .sorted().collect(java.util.stream.Collectors.toList());

        Assertions.assertEquals(Arrays.asList("id=5", "region_bucket=1"), names);
    }

    @Test
    public void listPartitionNamesForNonRelatedPartitionedTableStillLists() {
        // SHOW PARTITIONS is NOT gated on the MTMV eligibility rules: a bucket-partitioned table still lists its
        // physical partitions (M-10: master rejected iceberg SHOW PARTITIONS, so an empty default would be a
        // silent-zero-rows regression).
        Table table = dayPartitionedTable(
                PartitionSpec.builderFor(RELATED_SCHEMA).bucket("id", 4).build(), "id_bucket=1");
        Assertions.assertEquals(Collections.singletonList("id_bucket=1"),
                IcebergPartitionUtils.listPartitionNames(table));
    }

    @Test
    public void listPartitionsKeepsPartitionColumnCaseForNameLookup() {
        // #65094 read-path alignment regression: the ConnectorPartitionInfo value map that listPartitions
        // returns is keyed by the partition-field SOURCE column name (generateRawPartition). fe-core
        // PluginDrivenExternalTable.getNameToPartitionItems looks each value up by the CASE-PRESERVED
        // partition_columns remote name (IcebergConnectorMetadata.buildTableSchema emits the source name
        // verbatim). If the key were lower-cased, a mixed-case partition column ("Pt") would key the map "pt"
        // while the lookup uses "Pt" -> the partition value is silently dropped (MTMV / partition pruning sees
        // null). Pin the key to the case-preserving name.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "Pt", Types.IntegerType.get()));
        TableIdentifier id = TableIdentifier.of("db1", "t");
        Table table = catalog.createTable(id, schema,
                PartitionSpec.builderFor(schema).identity("Pt").build());
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://b/db1/t/f0.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath("Pt=7").withFormat(FileFormat.PARQUET).build()).commit();

        List<ConnectorPartitionInfo> parts = IcebergPartitionUtils.listPartitions(catalog.loadTable(id));

        Assertions.assertEquals(1, parts.size());
        Map<String, String> values = parts.get(0).getPartitionValues();
        // Case-preserved key so getNameToPartitionItems' "Pt" remote-name lookup hits.
        Assertions.assertTrue(values.containsKey("Pt"),
                "partition value map must be keyed by the case-preserved partition column name");
        Assertions.assertEquals("7", values.get("Pt"));
        // MUTATION: re-lowercase generateRawPartition's key -> "pt" present, "Pt" absent -> the case-preserving
        // remote-name lookup misses -> red.
        Assertions.assertFalse(values.containsKey("pt"));
    }

    @Test
    public void timestampPartitionsRoundTripNegativeEpochAndDstOverlap() {
        for (long micros : new long[] {-1L, 1699173000123456L, 1699176600123456L}) {
            String encoded = IcebergPartitionUtils.serializePartitionValue(
                    Types.TimestampType.withZone(), micros, ZoneId.of("America/Los_Angeles"));
            Assertions.assertEquals(micros, IcebergPartitionUtils.parsePartitionValueFromString(
                    encoded, Types.TimestampType.withZone(), SHANGHAI));
        }
    }

    @Test
    public void timestampPartitionsRoundTripInEverySessionZone() {
        for (ZoneId zone : Arrays.asList(ZoneOffset.UTC, SHANGHAI, ZoneId.of("America/New_York"))) {
            for (Types.TimestampType type : Arrays.asList(
                    Types.TimestampType.withZone(), Types.TimestampType.withoutZone())) {
                // 1636263000123456 and 1636266600123456 are both 01:30:00.123456 in New York.
                for (long micros : new long[] {-1L, -1_000_001L, 1636263000123456L, 1636266600123456L}) {
                    String encoded = IcebergPartitionUtils.serializePartitionValue(type, micros, zone);
                    Assertions.assertEquals(micros, IcebergPartitionUtils.parsePartitionValueFromString(
                            encoded, type, zone), type + " " + zone + " " + micros);
                }
            }
        }
    }

    @Test
    public void parseCommittedTimestampsHonorTheirExplicitOffsets() {
        for (ZoneId zone : Arrays.asList(ZoneOffset.UTC, SHANGHAI, ZoneId.of("America/New_York"))) {
            // BE commits carry an offset, so the session zone must not reinterpret either fold instant.
            for (String value : Arrays.asList("2021-11-07 01:30:00.123456-04:00",
                    "2021-11-07 01:30:00.123456-05:00", "1969-12-31 23:59:59.999999+00:00")) {
                java.time.Instant instant = java.time.OffsetDateTime.parse(value.replace(' ', 'T')).toInstant();
                long expected = instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1000;
                Assertions.assertEquals(expected, IcebergPartitionUtils.parsePartitionValueFromString(
                        value, Types.TimestampType.withZone(), zone), value + " " + zone);
            }
            Assertions.assertEquals(-1L, IcebergPartitionUtils.parsePartitionValueFromString(
                    "1969-12-31 23:59:59.999999", Types.TimestampType.withoutZone(), zone));
        }
    }

    @Test
    public void parseBinaryAndUuidPartitionValuesFromCommits() {
        byte[] bytes = new byte[] {0, (byte) 0xde, (byte) 0xad, (byte) 0xff};
        for (org.apache.iceberg.types.Type type : Arrays.asList(
                Types.BinaryType.get(), Types.FixedType.ofLength(bytes.length))) {
            Assertions.assertEquals(ByteBuffer.wrap(bytes), IcebergPartitionUtils.parsePartitionValueFromString(
                    "0x00deadff", type, ZoneOffset.UTC));
            Assertions.assertEquals("0x00deadff", IcebergPartitionUtils.serializePartitionValue(
                    type, ByteBuffer.wrap(bytes), ZoneOffset.UTC));
        }
        Assertions.assertEquals(ByteBuffer.allocate(0), IcebergPartitionUtils.parsePartitionValueFromString(
                "0x", Types.BinaryType.get(), ZoneOffset.UTC));
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        Assertions.assertEquals(uuid, IcebergPartitionUtils.parsePartitionValueFromString(
                "0x00112233445566778899aabbccddeeff", Types.UUIDType.get(), ZoneOffset.UTC));
        Assertions.assertEquals(uuid, IcebergPartitionUtils.parsePartitionValueFromString(
                uuid.toString(), Types.UUIDType.get(), ZoneOffset.UTC));
        // A wrong byte count or a value without the 0x prefix must not become a different partition.
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergPartitionUtils.parsePartitionValueFromString(
                        "0xdead", Types.FixedType.ofLength(4), ZoneOffset.UTC));
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergPartitionUtils.parsePartitionValueFromString(
                        "0xdead", Types.UUIDType.get(), ZoneOffset.UTC));
        for (String malformed : Arrays.asList("DEAD", "0xD", "0xGG")) {
            Assertions.assertThrows(IllegalArgumentException.class, () ->
                    IcebergPartitionUtils.parsePartitionValueFromString(
                            malformed, Types.BinaryType.get(), ZoneOffset.UTC), malformed);
        }
    }

    @Test
    public void buildRangeTimestamptzBoundsCarryUtcOffset() {
        // Transform ordinals describe UTC boundaries; the offset keeps fe-core from reading them in the session zone.
        Map<String, String> uppers = new HashMap<>();
        uppers.put("hour", "1970-01-01 01:00:00+00:00");
        uppers.put("day", "1970-01-02 00:00:00+00:00");
        uppers.put("month", "1970-02-01 00:00:00+00:00");
        uppers.put("year", "1971-01-01 00:00:00+00:00");
        for (Map.Entry<String, String> entry : uppers.entrySet()) {
            IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                    "ts_" + entry.getKey() + "=0", "0", entry.getKey(), Types.TimestampType.withZone(), 1L, 1L);
            Assertions.assertEquals(Collections.singletonList("1970-01-01 00:00:00+00:00"), rb.getLowerBound());
            Assertions.assertEquals(Collections.singletonList(entry.getValue()), rb.getUpperBound());
        }
    }

    @Test
    public void buildRangeYearZeroUsesProlepticYear() {
        // Year-of-era formatting would render both year zero and year one as 0001.
        Map<org.apache.iceberg.types.Type, String> suffixes = new HashMap<>();
        suffixes.put(Types.DateType.get(), "");
        suffixes.put(Types.TimestampType.withoutZone(), " 00:00:00");
        suffixes.put(Types.TimestampType.withZone(), " 00:00:00+00:00");
        for (Map.Entry<org.apache.iceberg.types.Type, String> entry : suffixes.entrySet()) {
            IcebergPartitionUtils.RangeBuild rb = IcebergPartitionUtils.buildRange(
                    "y=-1970", "-1970", "year", entry.getKey(), 1L, 1L);
            Assertions.assertEquals(Collections.singletonList("0000-01-01" + entry.getValue()), rb.getLowerBound());
            Assertions.assertEquals(Collections.singletonList("0001-01-01" + entry.getValue()), rb.getUpperBound());
        }
    }

}
