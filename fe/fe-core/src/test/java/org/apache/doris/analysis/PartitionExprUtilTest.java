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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.AutoBucketUtils;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TOlapTablePartition;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class PartitionExprUtilTest extends TestWithFeService {

    ExecuteEnv exeEnv;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        FeConstants.default_scheduler_interval_millisecond = 100;
        Config.dynamic_partition_enable = true;
        Config.dynamic_partition_check_interval_seconds = 1;
        Config.autobucket_max_buckets = 10000;
        Config.max_bucket_num_per_partition = 0;
        createDatabase("test");
        exeEnv = ExecuteEnv.getInstance();
    }

    @Test
    public void testAutoBucketLargeDataCalculatesBuckets() throws Exception {
        String createOlapTblStmt = "CREATE TABLE test.auto_bucket_calc_large (\n"
                + "  event_day DATETIME NOT NULL,\n"
                + "  site_id INT,\n"
                + "  v INT\n"
                + ")\n"
                + "DUPLICATE KEY(event_day, site_id)\n"
                + "AUTO PARTITION BY range (date_trunc(event_day,'day')) (\n"
                + "\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(event_day) BUCKETS AUTO\n"
                + "PROPERTIES(\"replication_num\"=\"1\");";

        createTable(createOlapTblStmt);
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("auto_bucket_calc_large");

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);

        // Create 3 historical partitions: 2023-08-01, 02, 03
        String[] days = {"2023-08-01 00:00:00", "2023-08-02 00:00:00", "2023-08-03 00:00:00"};
        String[] partNames = {"p20230801000000", "p20230802000000", "p20230803000000"};
        for (String day : days) {
            List<List<TNullableStringLiteral>> partitionValues = new ArrayList<>();
            List<TNullableStringLiteral> values = new ArrayList<>();
            TNullableStringLiteral start = new TNullableStringLiteral();
            start.setValue(day);
            values.add(start);
            partitionValues.add(values);

            TCreatePartitionRequest request = new TCreatePartitionRequest();
            request.setDbId(db.getId());
            request.setTableId(table.getId());
            request.setPartitionValues(partitionValues);
            TCreatePartitionResult result = impl.createPartition(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
        }

        // Mark them as having data (visibleVersion >= 2)
        table.writeLockOrDdlException();
        try {
            for (String pn : partNames) {
                Partition p = table.getPartition(pn);
                Assertions.assertNotNull(p);
                p.setVisibleVersionAndTime(2L, System.currentTimeMillis());
            }
        } finally {
            table.writeUnlock();
        }

        // Mock large compressed data sizes for each historical partition
        final long GB = 1024L * 1024L * 1024L;
        Partition p1 = table.getPartition(partNames[0]);
        Partition p2 = table.getPartition(partNames[1]);
        Partition p3 = table.getPartition(partNames[2]);

        Partition spyP1 = Mockito.spy(p1);
        Partition spyP2 = Mockito.spy(p2);
        Partition spyP3 = Mockito.spy(p3);
        Mockito.doReturn(1000 * GB).when(spyP1).getDataSizeExcludeEmptyReplica(true); // ~1 TB uncompressed
        Mockito.doReturn(1500 * GB).when(spyP2).getDataSizeExcludeEmptyReplica(true); // ~1.5 TB uncompressed
        Mockito.doReturn(2000 * GB).when(spyP3).getDataSizeExcludeEmptyReplica(true); // ~2 TB uncompressed

        // Replace partition objects with spied versions in the table's internal maps
        Map<String, Partition> nameToPartition = Deencapsulation.getField(table, "nameToPartition");
        @SuppressWarnings("unchecked")
        ConcurrentHashMap<Long, Partition> idToPartition = Deencapsulation.getField(table, "idToPartition");
        nameToPartition.put(partNames[0], spyP1);
        nameToPartition.put(partNames[1], spyP2);
        nameToPartition.put(partNames[2], spyP3);
        idToPartition.put(p1.getId(), spyP1);
        idToPartition.put(p2.getId(), spyP2);
        idToPartition.put(p3.getId(), spyP3);

        // Directly mock BE disk cap to a very large value so AutoBucketUtils doesn't limit by disks
        try (MockedStatic<AutoBucketUtils> mockedAutoBucket = Mockito.mockStatic(AutoBucketUtils.class, Mockito.CALLS_REAL_METHODS)) {
            mockedAutoBucket.when(AutoBucketUtils::getBucketsNumByBEDisks).thenReturn(Integer.MAX_VALUE);

            // Compute expected bucket by reusing scheduler helpers before creating the new partition (2023-08-04)
            String newPartName = "p20230804000000";

            // Create the new partition (2023-08-04) and verify bucket num
            List<List<TNullableStringLiteral>> partitionValues4 = new ArrayList<>();
            List<TNullableStringLiteral> values4 = new ArrayList<>();
            TNullableStringLiteral start4 = new TNullableStringLiteral();
            start4.setValue("2023-08-04 00:00:00");
            values4.add(start4);
            partitionValues4.add(values4);

            TCreatePartitionRequest request4 = new TCreatePartitionRequest();
            request4.setDbId(db.getId());
            request4.setTableId(table.getId());
            request4.setPartitionValues(partitionValues4);
            TCreatePartitionResult result4 = impl.createPartition(request4);
            Assertions.assertEquals(TStatusCode.OK, result4.getStatus().getStatusCode());

            Partition p4 = table.getPartition(newPartName);
            Assertions.assertNotNull(p4);
            Assertions.assertEquals(p4.getDistributionInfo().getBucketNum(), 500);
        }
    }

    @Test
    public void testAutoBucketReusePrevPartitionBuckets() throws Exception {
        String createOlapTblStmt = "CREATE TABLE test.auto_bucket_calc (\n"
                + "  event_day DATETIME NOT NULL,\n"
                + "  site_id INT,\n"
                + "  v INT\n"
                + ")\n"
                + "DUPLICATE KEY(event_day, site_id)\n"
                + "AUTO PARTITION BY range (date_trunc(event_day,'day')) (\n"
                + "\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(event_day) BUCKETS AUTO\n"
                + "PROPERTIES(\"replication_num\"=\"1\");";

        createTable(createOlapTblStmt);
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("auto_bucket_calc");

        // Create first partition via RPC (acts as historical partition)
        List<List<TNullableStringLiteral>> partitionValues = new ArrayList<>();
        List<TNullableStringLiteral> values = new ArrayList<>();
        TNullableStringLiteral start = new TNullableStringLiteral();
        start.setValue("2023-08-05 00:00:00");
        values.add(start);
        partitionValues.add(values);

        FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(db.getId());
        request.setTableId(table.getId());
        request.setPartitionValues(partitionValues);
        TCreatePartitionResult result = impl.createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());

        Partition p1 = table.getPartition("p20230805000000");
        Assertions.assertNotNull(p1);
        // Mark the partition as having data (visibleVersion >= 2) to be counted by filterDataPartitions
        table.writeLockOrDdlException();
        try {
            p1.setVisibleVersionAndTime(2L, System.currentTimeMillis());
        } finally {
            table.writeUnlock();
        }
        // Create next partition; PartitionExprUtil should reuse previous partition buckets (8)
        List<List<TNullableStringLiteral>> partitionValues2 = new ArrayList<>();
        List<TNullableStringLiteral> values2 = new ArrayList<>();
        TNullableStringLiteral start2 = new TNullableStringLiteral();
        start2.setValue("2023-08-06 00:00:00");
        values2.add(start2);
        partitionValues2.add(values2);

        TCreatePartitionRequest request2 = new TCreatePartitionRequest();
        request2.setDbId(db.getId());
        request2.setTableId(table.getId());
        request2.setPartitionValues(partitionValues2);
        TCreatePartitionResult result2 = impl.createPartition(request2);
        Assertions.assertEquals(TStatusCode.OK, result2.getStatus().getStatusCode());

        Partition p2 = table.getPartition("p20230806000000");
        Assertions.assertNotNull(p2);
        Assertions.assertEquals(p1.getDistributionInfo().getBucketNum(), p2.getDistributionInfo().getBucketNum());
    }

    @Test
    public void testAutoPartitionDateTruncTimestampTzKeepsUtcBoundary() throws Exception {
        String originalTimeZone = connectContext.getSessionVariable().getTimeZone();
        try {
            connectContext.getSessionVariable().setTimeZone("+00:00");
            String createOlapTblStmt = "CREATE TABLE test.auto_timestamptz_day_partition (\n"
                    + "  id INT,\n"
                    + "  ts_tz TIMESTAMPTZ(6) NOT NULL\n"
                    + ")\n"
                    + "DUPLICATE KEY(id)\n"
                    + "AUTO PARTITION BY RANGE (date_trunc(ts_tz, 'day')) ()\n"
                    + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                    + "PROPERTIES(\"replication_num\"=\"1\");";

            createTable(createOlapTblStmt);
            Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
            OlapTable table = (OlapTable) db.getTableOrAnalysisException("auto_timestamptz_day_partition");

            List<List<TNullableStringLiteral>> partitionValues = new ArrayList<>();
            List<TNullableStringLiteral> values = new ArrayList<>();
            TNullableStringLiteral truncatedValue = new TNullableStringLiteral();
            truncatedValue.setValue("2024-06-15 00:00:00");
            values.add(truncatedValue);
            partitionValues.add(values);

            FrontendServiceImpl impl = new FrontendServiceImpl(exeEnv);
            TCreatePartitionRequest request = new TCreatePartitionRequest();
            request.setDbId(db.getId());
            request.setTableId(table.getId());
            request.setPartitionValues(partitionValues);

            TCreatePartitionResult result = impl.createPartition(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
            Assertions.assertNotNull(table.getPartition("p20240615000000"));

            List<String> createTableStmt = new ArrayList<>();
            Env.getDdlStmt(table, createTableStmt, null, null, false, true, -1L);
            Assertions.assertTrue(createTableStmt.get(0).contains(
                    "PARTITION p20240615000000 VALUES [('2024-06-15 00:00:00.000000+00:00'), ('2024-06-16 00:00:00.000000+00:00'))"));
        } finally {
            connectContext.getSessionVariable().setTimeZone(originalTimeZone);
        }
    }

    private static TNullableStringLiteral partitionValue(String value) {
        TNullableStringLiteral literal = new TNullableStringLiteral();
        if (value == null) {
            literal.setIsNull(true);
        } else {
            literal.setValue(value);
        }
        return literal;
    }

    private TCreatePartitionResult createPartitions(OlapTable table, String... values) throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
        List<List<TNullableStringLiteral>> partitionValues = new ArrayList<>();
        for (String value : values) {
            List<TNullableStringLiteral> row = new ArrayList<>();
            row.add(partitionValue(value));
            partitionValues.add(row);
        }
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(db.getId());
        request.setTableId(table.getId());
        request.setPartitionValues(partitionValues);
        return new FrontendServiceImpl(exeEnv).createPartition(request);
    }

    private static Range<PartitionKey> rangeOf(OlapTable table, String partitionName) {
        RangePartitionInfo info = (RangePartitionInfo) table.getPartitionInfo();
        return info.getItem(table.getPartition(partitionName).getId()).getItems();
    }

    @Test
    public void testAutoRangeNullableColumnPutsNullInMinPartition() throws Exception {
        createTable("CREATE TABLE test.auto_range_nullable_dt (\n"
                + "  event_time DATETIME(6) NULL,\n"
                + "  v INT\n"
                + ")\n"
                + "DUPLICATE KEY(event_time)\n"
                + "AUTO PARTITION BY RANGE (date_trunc(event_time, 'day')) ()\n"
                + "DISTRIBUTED BY HASH(v) BUCKETS 1\n"
                + "PROPERTIES(\"replication_num\"=\"1\");");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("auto_range_nullable_dt");
        Assertions.assertTrue(table.getPartitionInfo().getPartitionColumns().get(0).isAllowNull());

        TCreatePartitionResult result = createPartitions(table, (String) null);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertEquals(1, table.getPartitionNames().size());
        Range<PartitionKey> nullRange = rangeOf(table, "p00000101000000");
        Assertions.assertTrue(nullRange.lowerEndpoint().isMinValue());
        String upper = nullRange.upperEndpoint().getKeys().get(0).getStringValue();
        Assertions.assertTrue(upper.startsWith("0000-01-02 00:00:00"), upper);
        // BE routes NULL by the absence of a start key: NULL is below every bound, so only an open lower
        // bound contains it.
        Assertions.assertEquals(1, result.getPartitions().size());
        TOlapTablePartition tPartition = result.getPartitions().get(0);
        Assertions.assertFalse(tPartition.isSetStartKeys());
        Assertions.assertTrue(tPartition.isSetEndKeys());

        // NULL again, the type's minimum in the same batch, and an ordinary day (BE sends values already
        // truncated by the partition function): the first two share the
        // partition that already exists.
        result = createPartitions(table, null, "0000-01-01 00:00:00", "2024-03-05 00:00:00");
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertEquals(2, table.getPartitionNames().size());
        Assertions.assertNotNull(table.getPartition("p20240305000000"));
    }

    @Test
    public void testAutoRangeNullableDateMonth() throws Exception {
        createTable("CREATE TABLE test.auto_range_nullable_month (\n"
                + "  d DATE NULL,\n"
                + "  v INT\n"
                + ")\n"
                + "DUPLICATE KEY(d)\n"
                + "AUTO PARTITION BY RANGE (date_trunc(d, 'month')) ()\n"
                + "DISTRIBUTED BY HASH(v) BUCKETS 1\n"
                + "PROPERTIES(\"replication_num\"=\"1\");");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("auto_range_nullable_month");

        TCreatePartitionResult result = createPartitions(table, (String) null);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Range<PartitionKey> nullRange = rangeOf(table, "p00000101000000");
        Assertions.assertTrue(nullRange.lowerEndpoint().isMinValue());
        Assertions.assertEquals("0000-02-01", nullRange.upperEndpoint().getKeys().get(0).getStringValue());
    }

    private OlapTable createAutoRangeDateTable(String table, String nullability, String partitionExpr)
            throws Exception {
        createTable("CREATE TABLE test." + table + " (\n"
                + "  d DATE " + nullability + ",\n"
                + "  v INT\n"
                + ")\n"
                + "DUPLICATE KEY(d)\n"
                + "AUTO PARTITION BY RANGE (" + partitionExpr + ") ()\n"
                + "DISTRIBUTED BY HASH(v) BUCKETS 1\n"
                + "PROPERTIES(\"replication_num\"=\"1\");");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("test");
        return (OlapTable) db.getTableOrAnalysisException(table);
    }

    private void assertCreated(OlapTable table, String... values) throws Exception {
        TCreatePartitionResult result = createPartitions(table, values);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
    }

    private static void assertMinPartitionEnd(OlapTable table, String expectedUpper) {
        Range<PartitionKey> range = rangeOf(table, "p00000101000000");
        Assertions.assertTrue(range.lowerEndpoint().isMinValue());
        Assertions.assertEquals(expectedUpper, range.upperEndpoint().getKeys().get(0).getStringValue());
    }

    @Test
    public void testAutoRangeMinPartitionEndsAtFirstWeek() throws Exception {
        // In BE's calendar 0000-01-01 is a Sunday, which date_trunc(.., 'week') leaves unchanged, and the first
        // full week starts on Monday 0000-01-02. BE sends that week's values as 0000-01-02.
        OlapTable nullFirst = createAutoRangeDateTable("auto_range_week_null_first", "NULL",
                "date_trunc(d, 'week')");
        assertCreated(nullFirst, (String) null);
        assertMinPartitionEnd(nullFirst, "0000-01-02");
        assertCreated(nullFirst, "0000-01-02");
        Range<PartitionKey> firstWeek = rangeOf(nullFirst, "p00000102000000");
        Assertions.assertEquals("0000-01-02", firstWeek.lowerEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals("0000-01-09", firstWeek.upperEndpoint().getKeys().get(0).getStringValue());

        OlapTable weekFirst = createAutoRangeDateTable("auto_range_week_week_first", "NULL",
                "date_trunc(d, 'week')");
        assertCreated(weekFirst, "0000-01-02");
        assertCreated(weekFirst, (String) null);
        assertMinPartitionEnd(weekFirst, "0000-01-02");
        Assertions.assertEquals(2, weekFirst.getPartitionNames().size());

        // The minimum itself, on a NOT NULL column, gets the same partition.
        OlapTable notNull = createAutoRangeDateTable("auto_range_week_not_null", "NOT NULL",
                "date_trunc(d, 'week')");
        assertCreated(notNull, "0000-01-01", "0000-01-02");
        assertMinPartitionEnd(notNull, "0000-01-02");
    }

    private static void assertRange(OlapTable table, String partitionName, String lower, String upper) {
        Range<PartitionKey> range = rangeOf(table, partitionName);
        Assertions.assertEquals(lower, range.lowerEndpoint().getKeys().get(0).getStringValue(), partitionName);
        Assertions.assertEquals(upper, range.upperEndpoint().getKeys().get(0).getStringValue(), partitionName);
    }

    @Test
    public void testAutoRangeSkipsYearZeroLeapDay() throws Exception {
        // BE's calendar has no 0000-02-29 (java.time has), so a range crossing it ends one day later than
        // java.time counts. BE truncates 0000-03-05 (a Sunday there) to the week of Monday 0000-02-27, and
        // its next week starts on 0000-03-06.
        OlapTable week = createAutoRangeDateTable("auto_range_leap_week", "NULL", "date_trunc(d, 'week')");
        assertCreated(week, "0000-02-27", "0000-03-06");
        assertRange(week, "p00000227000000", "0000-02-27", "0000-03-06");
        assertRange(week, "p00000306000000", "0000-03-06", "0000-03-13");

        OlapTable day = createAutoRangeDateTable("auto_range_leap_day", "NULL", "date_trunc(d, 'day')");
        assertCreated(day, "0000-02-28", "0000-03-01");
        assertRange(day, "p00000228000000", "0000-02-28", "0000-03-01");
        assertRange(day, "p00000301000000", "0000-03-01", "0000-03-02");

        createTable("CREATE TABLE test.auto_range_leap_hour (\n"
                + "  t DATETIME NULL,\n"
                + "  v INT\n"
                + ")\n"
                + "DUPLICATE KEY(t)\n"
                + "AUTO PARTITION BY RANGE (date_trunc(t, 'hour')) ()\n"
                + "DISTRIBUTED BY HASH(v) BUCKETS 1\n"
                + "PROPERTIES(\"replication_num\"=\"1\");");
        OlapTable hour = (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("test")
                .getTableOrAnalysisException("auto_range_leap_hour");
        assertCreated(hour, "0000-02-28 23:00:00");
        assertRange(hour, "p00000228230000", "0000-02-28 23:00:00", "0000-03-01 00:00:00");

        // later in year 0 and in other years both calendars agree
        assertCreated(week, "0000-03-13", "2024-02-26");
        assertRange(week, "p00000313000000", "0000-03-13", "0000-03-20");
        assertRange(week, "p20240226000000", "2024-02-26", "2024-03-04");
    }

    private static void assertFirstBoundaryAfterMinimum(String fnName, String timeUnit, long interval,
            String expected) throws Exception {
        PartitionExprUtil.FunctionIntervalInfo info = new PartitionExprUtil().new FunctionIntervalInfo(
                fnName, timeUnit, interval);
        Assertions.assertEquals(LocalDateTime.parse(expected), PartitionExprUtil.getFirstBoundaryAfterMinimum(info),
                fnName + " " + interval + " " + timeUnit);
    }

    @Test
    public void testFirstBoundaryAfterMinimum() throws Exception {
        // date_trunc: every unit but week starts a bucket at 0000-01-01; in BE's calendar that day is a Sunday.
        assertFirstBoundaryAfterMinimum("date_trunc", "year", 1, "0001-01-01T00:00");
        assertFirstBoundaryAfterMinimum("date_trunc", "quarter", 1, "0000-04-01T00:00");
        assertFirstBoundaryAfterMinimum("date_trunc", "month", 1, "0000-02-01T00:00");
        assertFirstBoundaryAfterMinimum("date_trunc", "week", 1, "0000-01-02T00:00");
        assertFirstBoundaryAfterMinimum("date_trunc", "day", 1, "0000-01-02T00:00");
        assertFirstBoundaryAfterMinimum("date_trunc", "hour", 1, "0000-01-01T01:00");
        assertFirstBoundaryAfterMinimum("date_trunc", "second", 1, "0000-01-01T00:00:01");
        // *_floor / *_ceil count buckets from 0001-01-01, 365 days after 0000-01-01 in BE's calendar.
        // 365 = 73 * 5: the minimum starts a 5-day bucket.
        assertFirstBoundaryAfterMinimum("day_floor", "day", 5, "0000-01-06T00:00");
        // 365 = 52 * 7 + 1
        assertFirstBoundaryAfterMinimum("day_ceil", "day", 7, "0000-01-02T00:00");
        // 365 = 3 * 100 + 65: 300 days before 0001-01-01 is 0000-03-07, past the February 29 that java.time,
        // unlike BE, gives year 0.
        assertFirstBoundaryAfterMinimum("day_floor", "day", 100, "0000-03-07T00:00");
        // an interval longer than year 0 ends at the origin
        assertFirstBoundaryAfterMinimum("day_floor", "day", 1000, "0001-01-01T00:00");
        // 12 = 2 * 5 + 2
        assertFirstBoundaryAfterMinimum("month_floor", "month", 5, "0000-03-01T00:00");
        // 8760 = 1251 * 7 + 3
        assertFirstBoundaryAfterMinimum("hour_floor", "hour", 7, "0000-01-01T03:00");
    }

    @Test
    public void testAutoRangeNullableRejectsTimestampTypes() {
        for (String type : new String[] {"TIMESTAMP_NS", "TIMESTAMPTZ(6)"}) {
            Exception e = Assertions.assertThrows(Exception.class, () -> createTable(
                    "CREATE TABLE test.auto_range_nullable_reject (\n"
                    + "  k0 " + type + " NULL\n"
                    + ")\n"
                    + "DUPLICATE KEY(k0)\n"
                    + "AUTO PARTITION BY RANGE (date_trunc(k0, 'day')) ()\n"
                    + "DISTRIBUTED BY HASH(k0) BUCKETS 1\n"
                    + "PROPERTIES(\"replication_num\"=\"1\");"));
            Assertions.assertTrue(e.getMessage().contains("AUTO RANGE PARTITION doesn't support NULL column of type"),
                    type + ": " + e.getMessage());
        }
    }
}
