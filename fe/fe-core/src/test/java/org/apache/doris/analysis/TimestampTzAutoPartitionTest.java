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

package org.apache.doris.analysis;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.AutoBucketCalculator;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

class TimestampTzAutoPartitionTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase("tz_auto");
    }

    private OlapTable create(String name, String partition) throws Exception {
        createTable("CREATE TABLE tz_auto." + name + " (id INT, ts TIMESTAMPTZ(6) NOT NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY " + partition
                + " DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        return (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto")
                .getTableOrAnalysisException(name);
    }

    private TCreatePartitionResult request(OlapTable table, String... values) throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(db.getId());
        request.setTableId(table.getId());
        List<List<TNullableStringLiteral>> rows = new ArrayList<>();
        for (String value : values) {
            rows.add(List.of(new TNullableStringLiteral().setValue(value)));
        }
        request.setPartitionValues(rows);
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        return result;
    }

    private List<Range<PartitionKey>> ranges(OlapTable table) {
        return table.getPartitionInfo().getIdToItem(false).values().stream()
                .map(item -> ((RangePartitionItem) item).getItems())
                .sorted(Comparator.comparing(Range::lowerEndpoint)).collect(Collectors.toList());
    }

    @Test
    void listUsesOneIdentityForEquivalentOffsetsAndPrecision() throws Exception {
        OlapTable table = create("list_offsets", "LIST (ts) ()");
        TCreatePartitionResult first = request(table, "2024-06-17 00:00:00+00:00",
                "2024-06-17 08:00:00.000000+08:00", "2024-06-17 05:45:00.000+05:45");
        Assertions.assertEquals(1, table.getPartitionNum());
        Assertions.assertEquals(1, first.getPartitionsSize());
        long id = table.getPartitions().iterator().next().getId();
        TCreatePartitionResult repeat = request(table, "2024-06-16 20:00:00-04:00");
        Assertions.assertEquals(1, table.getPartitionNum());
        Assertions.assertEquals(id, repeat.getPartitions().get(0).getId());
    }

    @Test
    void listReusesPersistedNonCanonicalName() throws Exception {
        OlapTable table = create("list_legacy", "LIST (ts) (PARTITION old_shanghai "
                + "VALUES IN ('2024-06-17 08:00:00+08:00'))");
        long id = table.getPartition("old_shanghai").getId();
        TCreatePartitionResult result = request(table, "2024-06-17 00:00:00.000000+00:00");
        Assertions.assertEquals(1, table.getPartitionNum());
        Assertions.assertEquals(id, result.getPartitions().get(0).getId());
    }

    @Test
    void listAcceptsHistoricalOffsetsAndKeepsDistinctMicroseconds() throws Exception {
        OlapTable table = create("list_historical", "LIST (ts) (PARTITION old_shanghai "
                + "VALUES IN ('1890-01-01 08:05:43.123456+08:05:43'))");
        long oldId = table.getPartition("old_shanghai").getId();
        TCreatePartitionResult result = request(table, "1890-01-01 08:05:43.123456+08:05:43",
                "1890-01-01 00:00:00.123456+00:00", "1890-01-01 08:05:43.123457+08:05:43");
        Assertions.assertEquals(2, table.getPartitionNum());
        Assertions.assertEquals(2, result.getPartitionsSize());
        Assertions.assertTrue(result.getPartitions().stream().anyMatch(p -> p.getId() == oldId));
        TCreatePartitionResult repeat = request(table, "1890-01-01 00:00:00.123457+00:00");
        Assertions.assertEquals(1, repeat.getPartitionsSize());
        Assertions.assertNotEquals(oldId, repeat.getPartitions().get(0).getId());
        Assertions.assertEquals(2, table.getPartitionNum());
        TCreatePartitionResult negativeOffset = request(table, "1879-12-31 19:03:58.123456-04:56:02",
                "1880-01-01 00:00:00.123456+00:00");
        Assertions.assertEquals(1, negativeOffset.getPartitionsSize());
        Assertions.assertEquals(3, table.getPartitionNum());
    }

    @Test
    void listReadsPartitionHistoryOncePerRequest() throws Exception {
        OlapTable table = create("list_history", "LIST (ts) (PARTITION legacy "
                + "VALUES IN ('2024-01-01 08:00:00+08:00'))");
        PartitionInfo info = Mockito.spy(table.getPartitionInfo());
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        for (int day = 1; day <= 20; day++) {
            values.add(List.of(new TNullableStringLiteral()
                    .setValue(String.format("2024-01-%02d 00:00:00+00:00", day))));
        }
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(table, values, info);
        Assertions.assertEquals(19, plan.getNewPartitionNames().size());
        Assertions.assertFalse(plan.getNewPartitionNames().contains("legacy"));
        Mockito.verify(info, Mockito.times(1)).getIdToItem(false);
    }

    @Test
    void listIndexKeepsCompositeNullAndFormalKeyIdentity() throws Exception {
        createTable("CREATE TABLE tz_auto.list_composite (id INT, ts TIMESTAMPTZ(6) NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY LIST(id, ts) "
                + "(PARTITION legacy VALUES IN ((1, '2024-01-01 08:00:00+08:00'), (2, NULL))) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto")
                .getTableOrAnalysisException("list_composite");
        alterTableSync("ALTER TABLE tz_auto.list_composite ADD TEMPORARY PARTITION temporary_key "
                + "VALUES IN ((3, '2024-01-01 00:00:00+00:00'))");
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setValue("1"),
                new TNullableStringLiteral().setValue("2024-01-01 00:00:00+00:00")));
        values.add(List.of(new TNullableStringLiteral().setValue("2"),
                new TNullableStringLiteral().setIsNull(true)));
        values.add(List.of(new TNullableStringLiteral().setValue("3"),
                new TNullableStringLiteral().setValue("2024-01-01 00:00:00+00:00")));
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(
                table, values, table.getPartitionInfo());
        Assertions.assertEquals(1, plan.getNewPartitionNames().size());
        Assertions.assertFalse(plan.getNewPartitionNames().contains("legacy"));
        Assertions.assertFalse(plan.buildAddPartitionOps(table).containsKey("temporary_key"));
    }

    @Test
    void rangeKeepsUtcBoundaryInNonUtcFeContext() throws Exception {
        String original = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("Asia/Shanghai");
            OlapTable table = create("range_offsets", "RANGE (date_trunc(ts, 'day')) ()");
            request(table, "2024-01-04 00:00:00.000000+00:00");
            request(table, "2024-01-04 05:45:00.000000+05:45");
            Assertions.assertEquals(1, table.getPartitionNum());
            Range<PartitionKey> range = ranges(table).get(0);
            Assertions.assertEquals("2024-01-04 00:00:00.000000+00:00",
                    range.lowerEndpoint().getKeys().get(0).getStringValue());
            Assertions.assertEquals("2024-01-05 00:00:00.000000+00:00",
                    range.upperEndpoint().getKeys().get(0).getStringValue());
        } finally {
            connectContext.getSessionVariable().setTimeZone(original);
        }
    }

    @Test
    void rangeFillsBothGapsAndReturnsExistingTablets() throws Exception {
        OlapTable table = create("range_legacy", "RANGE (date_trunc(ts, 'day')) (PARTITION middle "
                + "VALUES [('2024-01-04 08:00:00.123456+00:00'), "
                + "('2024-01-04 16:00:00.123456+00:00')))");
        long originalId = table.getPartition("middle").getId();
        TCreatePartitionResult result = request(table, "2024-01-04 00:00:00+00:00");
        Assertions.assertEquals(3, table.getPartitionNum());
        Assertions.assertEquals(3, result.getPartitionsSize());
        Assertions.assertEquals(originalId, table.getPartition("middle").getId());
        List<Range<PartitionKey>> ranges = ranges(table);
        Assertions.assertEquals("2024-01-04 00:00:00.000000+00:00",
                ranges.get(0).lowerEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals(ranges.get(0).upperEndpoint(), ranges.get(1).lowerEndpoint());
        Assertions.assertEquals(ranges.get(1).upperEndpoint(), ranges.get(2).lowerEndpoint());
        Assertions.assertEquals("2024-01-05 00:00:00.000000+00:00",
                ranges.get(2).upperEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertTrue(table.getPartitions().stream()
                .allMatch(partition -> partition.getName().length() <= 50));
        TCreatePartitionResult repeat = request(table, "2024-01-04 08:00:00+08:00");
        Assertions.assertEquals(3, table.getPartitionNum());
        Assertions.assertEquals(3, repeat.getPartitionsSize());
    }

    @Test
    void rangeGapDoesNotReturnTemporaryTablets() throws Exception {
        OlapTable table = create("range_temp_name", "RANGE (date_trunc(ts, 'day')) (PARTITION middle "
                + "VALUES [('2024-01-04 08:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))");
        String gapName = "p20240104000000000000_20240104080000000000";
        alterTableSync("ALTER TABLE tz_auto.range_temp_name ADD TEMPORARY PARTITION " + gapName
                + " VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-04 08:00:00+00:00'))");
        long temporaryId = table.getPartition(gapName, true).getId();
        TCreatePartitionResult result = request(table, "2024-01-04 00:00:00+00:00");
        Assertions.assertEquals(3, table.getPartitionNum());
        Assertions.assertEquals(3, result.getPartitionsSize());
        Assertions.assertTrue(result.getPartitions().stream().noneMatch(p -> p.getId() == temporaryId));
        Assertions.assertTrue(result.getPartitions().stream()
                .allMatch(p -> table.getPartitionInfo().getIdToItem(false).containsKey(p.getId())));
        Assertions.assertEquals(temporaryId, table.getPartition(gapName, true).getId());
    }

    @Test
    void rangeReuseDoesNotCalculateAutoBuckets() throws Exception {
        OlapTable table = create("range_reuse_buckets", "RANGE (date_trunc(ts, 'day')) (PARTITION existing "
                + "VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-05 00:00:00+00:00')))");
        table.setIsAutoBucket(true);
        Assertions.assertTrue(table.isAutoBucket());
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setValue("2024-01-04 00:00:00+00:00")));
        try (MockedStatic<AutoBucketCalculator> calculator = Mockito.mockStatic(AutoBucketCalculator.class)) {
            PartitionExprUtil.planAutomaticPartitions(table, values, table.getPartitionInfo());
            calculator.verifyNoInteractions();
        }
    }

    @Test
    void rangeCalculatesBucketsOnlyForNewGaps() throws Exception {
        OlapTable table = create("range_gap_buckets", "RANGE (date_trunc(ts, 'day')) (PARTITION middle "
                + "VALUES [('2024-01-04 08:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))");
        table.setIsAutoBucket(true);
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setValue("2024-01-04 00:00:00+00:00")));
        try (MockedStatic<AutoBucketCalculator> calculator = Mockito.mockStatic(AutoBucketCalculator.class)) {
            calculator.when(() -> AutoBucketCalculator.calculateAutoBucketsWithBoundsCheck(Mockito.any()))
                    .thenReturn(1);
            PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(
                    table, values, table.getPartitionInfo());
            Assertions.assertEquals(2, plan.buildAddPartitionOps(table).size());
            calculator.verify(() -> AutoBucketCalculator.calculateAutoBucketsWithBoundsCheck(Mockito.any()),
                    Mockito.times(2));
        }
    }

    @Test
    void rangeRejectsTemporaryNameCreatedAfterPlanning() throws Exception {
        OlapTable table = create("range_temp_race", "RANGE (date_trunc(ts, 'day')) ()");
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setValue("2024-01-04 00:00:00+00:00")));
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(
                table, values, table.getPartitionInfo());
        String name = plan.buildAddPartitionOps(table).keySet().iterator().next();
        alterTableSync("ALTER TABLE tz_auto.range_temp_race ADD TEMPORARY PARTITION " + name
                + " VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-05 00:00:00+00:00'))");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        Env.getCurrentEnv().addPartition(db, table.getName(), plan.buildAddPartitionOps(table).get(name),
                false, 0, true, null, true);
        table.readLock();
        try {
            Assertions.assertNull(table.getPartition(name, false));
            Assertions.assertThrows(AnalysisException.class, () -> plan.getPartitionIds(table));
        } finally {
            table.readUnlock();
        }
    }

    @Test
    void rangeRejectsChangedFormalBoundsAfterPlanning() throws Exception {
        OlapTable table = create("range_bounds_race", "RANGE (date_trunc(ts, 'day')) (PARTITION existing "
                + "VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-05 00:00:00+00:00')))");
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setValue("2024-01-04 00:00:00+00:00")));
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(
                table, values, table.getPartitionInfo());
        alterTableSync("ALTER TABLE tz_auto.range_bounds_race DROP PARTITION existing FORCE");
        alterTableSync("ALTER TABLE tz_auto.range_bounds_race ADD PARTITION existing "
                + "VALUES [('2024-01-05 00:00:00+00:00'), ('2024-01-06 00:00:00+00:00'))");
        table.readLock();
        try {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> plan.getPartitionIds(table));
            Assertions.assertTrue(error.getMessage().contains("changed during automatic partition creation"));
        } finally {
            table.readUnlock();
        }
    }

    @Test
    void listAllocatesFreeNameAndValidatesMembership() throws Exception {
        String name = "p20242d062d1720003a003a002e0000002b003a0032";
        OlapTable table = create("list_name_conflict", "LIST (ts) (PARTITION " + name
                + " VALUES IN ('2024-06-18 00:00:00+00:00'))");
        long oldId = table.getPartition(name).getId();
        alterTableSync("ALTER TABLE tz_auto.list_name_conflict ADD TEMPORARY PARTITION " + name
                + "_1 VALUES IN ('2024-06-20 00:00:00+00:00')");
        TCreatePartitionResult result = request(table, "2024-06-17 08:00:00+08:00");
        Assertions.assertEquals(2, table.getPartitionNum());
        Assertions.assertEquals(1, result.getPartitionsSize());
        Assertions.assertNotEquals(oldId, result.getPartitions().get(0).getId());

        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setValue("2024-06-18 00:00:00+00:00")));
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(
                table, values, table.getPartitionInfo());
        alterTableSync("ALTER TABLE tz_auto.list_name_conflict DROP PARTITION " + name + " FORCE");
        alterTableSync("ALTER TABLE tz_auto.list_name_conflict ADD PARTITION " + name
                + " VALUES IN ('2024-06-19 00:00:00+00:00')");
        table.readLock();
        try {
            Assertions.assertThrows(AnalysisException.class, () -> plan.getPartitionIds(table));
        } finally {
            table.readUnlock();
        }
    }

    @Test
    void yearZeroFirstWeekEndsAtFirstMonday() throws Exception {
        OlapTable table = create("range_first_week", "RANGE (date_trunc(ts, 'week')) ()");
        request(table, "0000-01-01 00:00:00+00:00", "0000-01-02 00:00:00+00:00");
        List<Range<PartitionKey>> ranges = ranges(table);
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertEquals("0000-01-02 00:00:00.000000+00:00",
                ranges.get(0).upperEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals(ranges.get(0).upperEndpoint(), ranges.get(1).lowerEndpoint());
        Assertions.assertEquals("0000-01-09 00:00:00.000000+00:00",
                ranges.get(1).upperEndpoint().getKeys().get(0).getStringValue());
    }

    @Test
    void yearZeroSkipsLeapDayForDailyAndWeeklyBounds() throws Exception {
        OlapTable daily = create("range_zero_day", "RANGE (date_trunc(ts, 'day')) ()");
        request(daily, "0000-02-28 00:00:00+00:00", "0000-03-01 00:00:00+00:00");
        Assertions.assertEquals(2, daily.getPartitionNum());
        Assertions.assertEquals("0000-03-01 00:00:00.000000+00:00",
                ranges(daily).get(0).upperEndpoint().getKeys().get(0).getStringValue());
        OlapTable weekly = create("range_zero_week", "RANGE (date_trunc(ts, 'week')) ()");
        request(weekly, "0000-02-27 00:00:00+00:00");
        Assertions.assertEquals("0000-03-06 00:00:00.000000+00:00",
                ranges(weekly).get(0).upperEndpoint().getKeys().get(0).getStringValue());
    }

    @Test
    void rangeReadsHistoryOnceAndSubtractsEarlierPlannedGaps() throws Exception {
        OlapTable table = create("range_request_index", "RANGE (date_trunc(ts, 'day')) (PARTITION wide "
                + "VALUES [('2024-01-01 12:00:00+00:00'), ('2024-01-02 12:00:00+00:00')))");
        PartitionInfo info = Mockito.spy(table.getPartitionInfo());
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        for (int day = 1; day <= 20; day++) {
            values.add(List.of(new TNullableStringLiteral()
                    .setValue(String.format("2024-01-%02d 00:00:00+00:00", day))));
        }
        PartitionExprUtil.planAutomaticPartitions(table, values, info);
        Mockito.verify(info, Mockito.times(1)).getIdToItem(false);
        // Old and upgraded writers can supply different bucket starts in consecutive requests.
        request(table, "2024-01-01 00:00:00+00:00", "2024-01-01 08:00:00+00:00");
        List<Range<PartitionKey>> ranges = ranges(table);
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertEquals(ranges.get(0).upperEndpoint(), ranges.get(1).lowerEndpoint());
    }

    @Test
    void rangeLimitRejectsBeforeAutoBucketCalculation() throws Exception {
        OlapTable table = create("range_limit_buckets", "RANGE (date_trunc(ts, 'day')) (PARTITION middle "
                + "VALUES [('2024-01-04 08:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))");
        table.setIsAutoBucket(true);
        int originalLimit = Config.max_auto_partition_num;
        try (MockedStatic<AutoBucketCalculator> calculator = Mockito.mockStatic(AutoBucketCalculator.class)) {
            Config.max_auto_partition_num = 2;
            TCreatePartitionRequest request = new TCreatePartitionRequest();
            request.setDbId(Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto").getId());
            request.setTableId(table.getId());
            request.setPartitionValues(List.of(List.of(new TNullableStringLiteral()
                    .setValue("2024-01-04 00:00:00+00:00"))));
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode());
            Assertions.assertEquals(1, table.getPartitionNum());
            calculator.verifyNoInteractions();
        } finally {
            Config.max_auto_partition_num = originalLimit;
        }
    }

    @Test
    void shortUnitsSkipYearZeroLeapDayAndUpperOverflowStillUsesMax() throws Exception {
        String[] units = {"hour", "minute", "second"};
        String[] starts = {"23:00:00", "23:59:00", "23:59:59"};
        for (int i = 0; i < units.length; i++) {
            OlapTable table = create("range_zero_" + units[i], "RANGE (date_trunc(ts, '" + units[i] + "')) ()");
            request(table, "0000-02-28 " + starts[i] + "+00:00");
            Assertions.assertEquals("0000-03-01 00:00:00.000000+00:00",
                    ranges(table).get(0).upperEndpoint().getKeys().get(0).getStringValue());
        }
        OlapTable leap = create("range_leap_day", "RANGE (date_trunc(ts, 'day')) ()");
        request(leap, "2024-02-28 00:00:00+00:00");
        Assertions.assertEquals("2024-02-29 00:00:00.000000+00:00",
                ranges(leap).get(0).upperEndpoint().getKeys().get(0).getStringValue());
        OlapTable maximum = create("range_max_day", "RANGE (date_trunc(ts, 'day')) ()");
        request(maximum, "9999-12-31 00:00:00+00:00");
        Assertions.assertTrue(ranges(maximum).get(0).upperEndpoint().isMaxValue());
    }

    @Test
    void listReusesSubsetOfMultiKeyPartition() throws Exception {
        OlapTable table = create("list_multi_key", "LIST (ts) (PARTITION legacy VALUES IN "
                + "('2024-06-17 00:00:00+00:00', '2024-06-18 00:00:00+00:00'))");
        TCreatePartitionResult result = request(table, "2024-06-17 00:00:00+00:00");
        Assertions.assertEquals(1, result.getPartitionsSize());
        Assertions.assertEquals(table.getPartition("legacy").getId(), result.getPartitions().get(0).getId());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 8192})
    void listMembershipValidationScansCurrentKeysOnce(int requestedKeyCount) throws Exception {
        int keyCount = 8192;
        List<String> literals = new ArrayList<>();
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        for (int i = 0; i < keyCount; i++) {
            String value = String.format("2024-06-17 00:00:00.%06d+00:00", i);
            literals.add("'" + value + "'");
            if (i < requestedKeyCount) {
                values.add(List.of(new TNullableStringLiteral().setValue(value)));
            }
        }
        OlapTable table = create("list_membership_cost_" + requestedKeyCount,
                "LIST (ts) (PARTITION legacy VALUES IN (" + String.join(",", literals) + "))");
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(
                table, values, table.getPartitionInfo());
        Assertions.assertTrue(plan.getNewPartitionNames().isEmpty());
        long partitionId = table.getPartition("legacy").getId();
        CountingPartitionKeyList keys;
        table.writeLock();
        try {
            keys = new CountingPartitionKeyList(((ListPartitionItem) table.getPartitionInfo()
                    .getItem(partitionId)).getItems());
            table.getPartitionInfo().setItem(partitionId, false, new ListPartitionItem(keys));
        } finally {
            table.writeUnlock();
        }
        table.readLock();
        try {
            Assertions.assertEquals(Set.of(partitionId), plan.getPartitionIds(table));
            // Requests contain the first keys, so validation can stop after this prefix.
            Assertions.assertTrue(keys.elementVisits <= requestedKeyCount,
                    () -> "Repeated LIST scans: " + keys.elementVisits + " element visits");
        } finally {
            table.readUnlock();
        }

        // Validation must preserve the planned keys and reject a later metadata change.
        table.writeLock();
        try {
            table.getPartitionInfo().setItem(partitionId, false,
                    new ListPartitionItem(new ArrayList<>(keys.subList(1, keys.size()))));
        } finally {
            table.writeUnlock();
        }
        table.readLock();
        try {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> plan.getPartitionIds(table));
            Assertions.assertTrue(error.getMessage().contains("changed during automatic partition creation"));
        } finally {
            table.readUnlock();
        }
    }

    private static class CountingPartitionKeyList extends AbstractList<PartitionKey> {
        private final List<PartitionKey> keys;
        private int elementVisits;

        private CountingPartitionKeyList(List<PartitionKey> keys) {
            this.keys = keys;
        }

        @Override
        public PartitionKey get(int index) {
            elementVisits++;
            return keys.get(index);
        }

        @Override
        public int size() {
            return keys.size();
        }
    }

}
