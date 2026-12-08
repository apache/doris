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
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.util.AutoBucketCalculator;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.persist.gson.GsonUtils;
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
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.LocalDateTime;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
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
        if (table.getPartitionInfo().getType() == PartitionType.RANGE) {
            request.setOriginalPartitionValues(rows);
        }
        return request(request);
    }

    private TCreatePartitionResult request(TCreatePartitionRequest request) throws Exception {
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        return result;
    }

    private List<Range<PartitionKey>> ranges(OlapTable table) {
        return table.getPartitionInfo().getIdToItem(false).values().stream()
                .map(item -> ((RangePartitionItem) item).getItems())
                .sorted(Comparator.comparing(Range::lowerEndpoint)).collect(Collectors.toList());
    }

    private TCreatePartitionRequest rangeRequest(OlapTable table, String floor, String... originalValues)
            throws Exception {
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto").getId());
        request.setTableId(table.getId());
        for (String value : originalValues) {
            request.addToPartitionValues(List.of(new TNullableStringLiteral().setValue(floor)));
            request.addToOriginalPartitionValues(List.of(new TNullableStringLiteral().setValue(value)));
        }
        return request;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void listReusesNullAfterMetadataReplay(boolean planBeforeReplay) throws Exception {
        String name = "list_replayed_null_" + planBeforeReplay;
        createTable("CREATE TABLE tz_auto." + name + " (id INT, ts TIMESTAMPTZ(6) NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY LIST(ts) (PARTITION pX VALUES IN (NULL)) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto")
                .getTableOrAnalysisException(name);
        long id = table.getPartition("pX").getId();
        ArrayList<List<TNullableStringLiteral>> values = new ArrayList<>();
        values.add(List.of(new TNullableStringLiteral().setIsNull(true)));
        PartitionExprUtil.AutoPartitionPlan plan = planBeforeReplay
                ? PartitionExprUtil.planAutomaticPartitions(table, values, table.getPartitionInfo()) : null;
        table.writeLock();
        try {
            ListPartitionItem original = (ListPartitionItem) table.getPartitionInfo().getItem(id);
            ListPartitionItem replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(original),
                    ListPartitionItem.class);
            Assertions.assertEquals(original, replayed);
            table.getPartitionInfo().setItem(id, false, replayed);
        } finally {
            table.writeUnlock();
        }
        if (!planBeforeReplay) {
            plan = PartitionExprUtil.planAutomaticPartitions(table, values, table.getPartitionInfo());
        }
        table.readLock();
        try {
            Assertions.assertTrue(plan.getNewPartitionNames().isEmpty());
            Assertions.assertEquals(Set.of(id), plan.getPartitionIds(table));
        } finally {
            table.readUnlock();
        }
    }

    @Test
    void rangeReusesCoveringRowAtPartitionLimit() throws Exception {
        OlapTable table = create("range_covered_cap", "RANGE (date_trunc(ts, 'day')) "
                + "(PARTITION p20240104000000 VALUES [('2024-01-04 00:00:00+00:00'), "
                + "('2024-01-04 08:00:00+00:00')))");
        int oldLimit = Config.max_auto_partition_num;
        try {
            Config.max_auto_partition_num = 1;
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                    rangeRequest(table, "2024-01-04 00:00:00+00:00", "2024-01-04 02:00:00+00:00"));
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
            Assertions.assertEquals(1, table.getPartitionNum());
            Assertions.assertEquals(table.getPartition("p20240104000000").getId(),
                    result.getPartitions().get(0).getId());
        } finally {
            Config.max_auto_partition_num = oldLimit;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rangeCreatesOnlyGapsContainingOriginalRows(boolean bothGaps) throws Exception {
        OlapTable table = create("range_needed_gaps_" + bothGaps, "RANGE (date_trunc(ts, 'day')) "
                + "(PARTITION middle VALUES [('2024-01-04 08:00:00+00:00'), "
                + "('2024-01-04 16:00:00+00:00')))");
        String[] originals = bothGaps
                ? new String[] {"2024-01-04 02:00:00+00:00", "2024-01-04 20:00:00+00:00"}
                : new String[] {"2024-01-04 02:00:00+00:00"};
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                rangeRequest(table, "2024-01-04 00:00:00+00:00", originals));
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertEquals(originals.length + 1, table.getPartitionNum());
        Assertions.assertEquals(originals.length, result.getPartitionsSize());
        Assertions.assertTrue(result.getPartitions().stream()
                .noneMatch(partition -> partition.getId() == table.getPartition("middle").getId()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rangeBuildsOneBucketForDenseOriginalKeys(boolean existing) throws Exception {
        OlapTable table = create("range_dense_" + existing, "RANGE (date_trunc(ts, 'day')) "
                + (existing ? "(PARTITION existing VALUES [('2024-01-04 00:00:00+00:00'), "
                        + "('2024-01-05 00:00:00+00:00')))" : "()"));
        LocalDateTime start = LocalDateTime.of(2024, 1, 4, 0, 0);
        String[] originals = new String[8192];
        for (int i = 0; i < originals.length; i++) {
            originals[i] = timestampKey(table, start.plusSeconds(i)).getKeys().get(0).getStringValue();
        }
        TCreatePartitionRequest request = rangeRequest(table, "2024-01-04 00:00:00+00:00", originals);
        PartitionExprUtil.AutoPartitionPlan plan;
        AtomicLong bucketParses = new AtomicLong();
        try (MockedStatic<DateLiteralUtils> literals = Mockito.mockStatic(
                DateLiteralUtils.class, Mockito.CALLS_REAL_METHODS)) {
            literals.when(() -> DateLiteralUtils.createLiteral(Mockito.anyString(), Mockito.any()))
                    .thenAnswer(invocation -> {
                        bucketParses.incrementAndGet();
                        return invocation.callRealMethod();
                    });
            plan = PartitionExprUtil.planAutomaticPartitions(table, request.getOriginalPartitionValues(),
                    table.getPartitionInfo());
        }
        Assertions.assertEquals(existing ? 0 : 1, plan.getNewPartitionNames().size());
        if (existing) {
            Assertions.assertEquals(Set.of(table.getPartition("existing").getId()), plan.getPartitionIds(table));
        } else {
            PartitionKeyDesc desc = plan.buildAddPartitionOps(table).values().iterator().next()
                    .getSingeRangePartitionDesc().getPartitionKeyDesc();
            Assertions.assertEquals(Range.closedOpen(timestampKey(table, start), timestampKey(table, start.plusDays(1))),
                    Range.closedOpen(PartitionKey.createPartitionKey(desc.getLowerValues(),
                            table.getPartitionInfo().getPartitionColumns()),
                            PartitionKey.createPartitionKey(desc.getUpperValues(),
                                    table.getPartitionInfo().getPartitionColumns())));
        }
        Assertions.assertEquals(existing ? 0 : 1, bucketParses.get(),
                "Covered originals must not be parsed again to construct bucket bounds");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 1025})
    void rangeFindsManyGapsWithoutRepeatedBucketScans(int gapCount) throws Exception {
        int existingCount = 1024;
        OlapTable table = create("range_gap_cost_" + gapCount, "RANGE (date_trunc(ts, 'year')) ()");
        LocalDateTime start = LocalDateTime.of(2024, 1, 1, 0, 0);
        AtomicLong keyReads = new AtomicLong();
        table.writeLock();
        try {
            // Alternate one-minute gaps and one-minute formal partitions inside one year.
            // No tablets are needed: this test exercises planning, not DDL publication.
            for (int i = 0; i < existingCount; i++) {
                long id = Env.getCurrentEnv().getNextId();
                table.addPartition(new Partition(id, "existing_" + i,
                        new MaterializedIndex(id, MaterializedIndex.IndexState.NORMAL),
                        table.getDefaultDistributionInfo()));
                Range<PartitionKey> range = Range.closedOpen(
                        new CountingPartitionKey(timestampKey(table, start.plusMinutes(2L * i + 1)), keyReads),
                        new CountingPartitionKey(timestampKey(table, start.plusMinutes(2L * i + 2)), keyReads));
                table.getPartitionInfo().setItem(id, false, new RangePartitionItem(range));
            }
        } finally {
            table.writeUnlock();
        }
        Set<Range<PartitionKey>> expected = new HashSet<>();
        List<String> originals = new ArrayList<>();
        for (int i = 0; i < gapCount; i++) {
            LocalDateTime lower = start.plusMinutes(2L * i);
            LocalDateTime upper = i == existingCount ? start.plusYears(1) : lower.plusMinutes(1);
            expected.add(Range.closedOpen(timestampKey(table, lower), timestampKey(table, upper)));
            // Distinct rows in an already planned gap must reuse that gap.
            originals.add(timestampKey(table, lower).getKeys().get(0).getStringValue());
            originals.add(timestampKey(table, lower.plusSeconds(30)).getKeys().get(0).getStringValue());
        }
        TCreatePartitionRequest request = rangeRequest(table, "2024-01-01 00:00:00+00:00",
                originals.toArray(new String[0]));
        // Measure the one-time index build using this exact metadata iteration order. Its
        // tree insertion cost depends on allocated partition IDs and unrelated test order.
        keyReads.set(0);
        Assertions.assertTrue(PartitionExprUtil.planAutomaticPartitions(table, List.of(), table.getPartitionInfo()).getNewPartitionNames().isEmpty());
        long indexKeyReads = keyReads.get();
        keyReads.set(0);
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(table,
                request.getOriginalPartitionValues(), table.getPartitionInfo());
        long planningKeyReads = keyReads.get() - indexKeyReads;
        Assertions.assertEquals(gapCount, plan.getNewPartitionNames().size());
        Set<Range<PartitionKey>> actual = new HashSet<>();
        for (AddPartitionOp op : plan.buildAddPartitionOps(table).values()) {
            PartitionKeyDesc desc = op.getSingeRangePartitionDesc().getPartitionKeyDesc();
            actual.add(Range.closedOpen(
                    PartitionKey.createPartitionKey(desc.getLowerValues(),
                            table.getPartitionInfo().getPartitionColumns()),
                    PartitionKey.createPartitionKey(desc.getUpperValues(),
                            table.getPartitionInfo().getPartitionColumns())));
        }
        Assertions.assertEquals(expected, actual);
        // Bound per-request gap work after index construction. Repeated bucket scans exceed it.
        Assertions.assertTrue(planningKeyReads <= 128L * originals.size(),
                () -> "Repeated RANGE scans: " + planningKeyReads + " catalog endpoint-key reads for "
                        + gapCount + " gaps");
    }

    @ParameterizedTest
    @CsvSource({"1, false", "65, false", "65, true"})
    void newGapsShareOneAutoBucketHistory(int gapCount, boolean concurrentPublication) throws Exception {
        String name = "range_auto_bucket_cost_" + gapCount + "_" + concurrentPublication;
        createTable("CREATE TABLE tz_auto." + name + " (id INT, ts TIMESTAMPTZ(6) NOT NULL) "
                + "DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'year')) () "
                + "DISTRIBUTED BY HASH(id) BUCKETS AUTO PROPERTIES(\"replication_num\"=\"1\")");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto")
                .getTableOrAnalysisException(name);
        LocalDateTime start = LocalDateTime.of(2024, 1, 1, 0, 0);
        List<Partition> history = new ArrayList<>();
        table.writeLock();
        try {
            for (int i = 0; i < 64; i++) {
                long id = Env.getCurrentEnv().getNextId();
                Partition partition = Mockito.spy(new Partition(id, "history_" + i,
                        new MaterializedIndex(id, MaterializedIndex.IndexState.NORMAL),
                        new HashDistributionInfo(24,
                                ((HashDistributionInfo) table.getDefaultDistributionInfo()).getDistributionColumns())));
                partition.setVisibleVersionAndTime(2, 0);
                table.addPartition(partition);
                table.getPartitionInfo().setItem(id, false, new RangePartitionItem(Range.closedOpen(
                        timestampKey(table, start.plusMinutes(2L * i + 1)),
                        timestampKey(table, start.plusMinutes(2L * i + 2)))));
                history.add(partition);
            }
        } finally {
            table.writeUnlock();
        }
        List<String> originals = new ArrayList<>();
        for (int i = 0; i < gapCount; i++) {
            originals.add(timestampKey(table, start.plusMinutes(2L * i)).getKeys().get(0).getStringValue());
        }
        TCreatePartitionRequest request = rangeRequest(table, "2024-01-01 00:00:00+00:00",
                originals.toArray(new String[0]));
        PartitionExprUtil.AutoPartitionPlan plan = PartitionExprUtil.planAutomaticPartitions(table,
                request.getOriginalPartitionValues(), table.getPartitionInfo());
        if (concurrentPublication) {
            // Publish the first planned name before sizing. It must remain in the history,
            // even if that name supplies the diagnostic label for the batch calculation.
            String publishedName = plan.getNewPartitionNames().iterator().next();
            PartitionKeyDesc desc = plan.buildAddPartitionOps(table).get(publishedName)
                    .getSingeRangePartitionDesc().getPartitionKeyDesc();
            long id = Env.getCurrentEnv().getNextId();
            Partition published = Mockito.spy(new Partition(id, publishedName,
                    new MaterializedIndex(id, MaterializedIndex.IndexState.NORMAL),
                    new HashDistributionInfo(24,
                            ((HashDistributionInfo) table.getDefaultDistributionInfo()).getDistributionColumns())));
            published.setVisibleVersionAndTime(2, 0);
            table.writeLock();
            try {
                table.addPartition(published);
                table.getPartitionInfo().setItem(id, false, new RangePartitionItem(Range.closedOpen(
                        PartitionKey.createPartitionKey(desc.getLowerValues(),
                                table.getPartitionInfo().getPartitionColumns()),
                        PartitionKey.createPartitionKey(desc.getUpperValues(),
                                table.getPartitionInfo().getPartitionColumns()))));
            } finally {
                table.writeUnlock();
            }
            history.add(published);
            history.forEach(Mockito::clearInvocations);
        }
        try (MockedStatic<Partition> snapshots = Mockito.mockStatic(Partition.class, Mockito.CALLS_REAL_METHODS)) {
            Map<String, AddPartitionOp> operations = plan.buildAddPartitionOps(table);
            Assertions.assertEquals(gapCount, operations.size());
            for (AddPartitionOp op : operations.values()) {
                Assertions.assertEquals(Math.max(24, Config.autobucket_min_buckets),
                        op.getDistributionDesc().getBuckets());
            }
            snapshots.verify(() -> Partition.getVisibleVersions(Mockito.anyList()), Mockito.times(1));
            for (Partition partition : history) {
                Mockito.verify(partition, Mockito.times(1)).getDataSizeExcludeEmptyReplica(true);
            }
        }
    }

    private PartitionKey timestampKey(OlapTable table, LocalDateTime value) throws AnalysisException {
        String text = new DateLiteral(value, table.getPartitionInfo().getPartitionColumns().get(0).getType())
                .getStringValue();
        return PartitionKey.createPartitionKey(List.of(new PartitionValue(text)),
                table.getPartitionInfo().getPartitionColumns());
    }

    @Test
    void rangeClipsNeighborGapToUtcBucket() throws Exception {
        OlapTable table = create("range_outside_neighbors", "RANGE (date_trunc(ts, 'day')) "
                + "(PARTITION earlier VALUES [('2024-01-01 00:00:00+00:00'), ('2024-01-02 00:00:00+00:00')), "
                + "PARTITION later VALUES [('2024-01-06 00:00:00+00:00'), ('2024-01-07 00:00:00+00:00')))");
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                rangeRequest(table, "2024-01-04 00:00:00+00:00", "2024-01-04 12:00:00+00:00"));
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertEquals(1, result.getPartitionsSize());
        Assertions.assertEquals(3, table.getPartitionNum());
        Assertions.assertEquals(Range.closedOpen(timestampKey(table, LocalDateTime.of(2024, 1, 4, 0, 0)),
                timestampKey(table, LocalDateTime.of(2024, 1, 5, 0, 0))), ranges(table).get(1));
    }

    @Test
    void rangeNeighborGapPreservesMaxValue() throws Exception {
        OlapTable table = create("range_last_gap", "RANGE (date_trunc(ts, 'day')) "
                + "(PARTITION earlier VALUES [('9999-12-31 00:00:00+00:00'), ('9999-12-31 12:00:00+00:00')))");
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                rangeRequest(table, "9999-12-31 00:00:00+00:00", "9999-12-31 23:59:59.999999+00:00"));
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertEquals(1, result.getPartitionsSize());
        Assertions.assertEquals(2, table.getPartitionNum());
        Assertions.assertEquals(timestampKey(table, LocalDateTime.of(9999, 12, 31, 12, 0)),
                ranges(table).get(1).lowerEndpoint());
        Assertions.assertTrue(ranges(table).get(1).upperEndpoint().isMaxValue());
    }

    private static class CountingPartitionKey extends PartitionKey {
        private final AtomicLong reads;

        private CountingPartitionKey(PartitionKey key, AtomicLong reads) {
            super.getKeys().addAll(key.getKeys());
            getTypes().addAll(key.getTypes());
            this.reads = reads;
        }

        @Override
        public List<LiteralExpr> getKeys() {
            reads.incrementAndGet();
            return super.getKeys();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"LIST", "RANGE"})
    void concurrentTimeZonesUseOnePartition(String type) throws Exception {
        boolean isRange = "RANGE".equals(type);
        OlapTable table = create("concurrent_time_zones_" + type,
                isRange ? "RANGE (date_trunc(ts, 'day')) ()" : "LIST (ts) ()");
        TCreatePartitionRequest shanghai = rangeRequest(table, "2024-01-05 00:00:00+08:00",
                "2024-01-04 20:00:00+00:00");
        TCreatePartitionRequest utc = rangeRequest(table, "2024-01-04 00:00:00+00:00",
                "2024-01-04 20:00:00+00:00");
        if (!isRange) {
            shanghai.unsetOriginalPartitionValues();
            utc.unsetOriginalPartitionValues();
            shanghai.setPartitionValues(List.of(List.of(
                    new TNullableStringLiteral().setValue("2024-06-17 08:00:00+08:00"))));
            utc.setPartitionValues(List.of(List.of(
                    new TNullableStringLiteral().setValue("2024-06-17 00:00:00+00:00"))));
        }
        CyclicBarrier beforePublication = new CyclicBarrier(2);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            beforePublication.await(30, TimeUnit.SECONDS);
            return invocation.callRealMethod();
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        try {
            List<Future<TCreatePartitionResult>> results = new ArrayList<>();
            for (TCreatePartitionRequest request : List.of(shanghai, utc)) {
                results.add(workers.submit(() -> {
                    try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                        mocked.when(Env::getCurrentEnv).thenReturn(env);
                        return new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
                    }
                }));
            }
            Set<Long> returnedIds = new HashSet<>();
            for (Future<TCreatePartitionResult> pending : results) {
                TCreatePartitionResult result = pending.get(60, TimeUnit.SECONDS);
                Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
                Assertions.assertEquals(1, result.getPartitionsSize());
                returnedIds.add(result.getPartitions().get(0).getId());
            }
            Assertions.assertEquals(1, table.getPartitionNum());
            Assertions.assertEquals(1, returnedIds.size());
            if (isRange) {
                Assertions.assertEquals("2024-01-04 00:00:00.000000+00:00",
                        ranges(table).get(0).lowerEndpoint().getKeys().get(0).getStringValue());
            } else {
                ListPartitionItem item = (ListPartitionItem) table.getPartitionInfo()
                        .getItem(returnedIds.iterator().next());
                Assertions.assertEquals("2024-06-17 00:00:00.000000+00:00",
                        item.getItems().get(0).getKeys().get(0).getStringValue());
            }
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void originalRowsUseDorisYearZeroWeekBoundaries() throws Exception {
        OlapTable table = create("range_original_zero_week", "RANGE (date_trunc(ts, 'week')) ()");
        TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                rangeRequest(table, "0000-01-01 00:00:00+00:00",
                        "0000-01-01 20:00:00+00:00", "0000-01-02 20:00:00+00:00"));
        Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
        Assertions.assertEquals(2, table.getPartitionNum());
        Assertions.assertEquals("0000-01-02 00:00:00.000000+00:00",
                ranges(table).get(0).upperEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals(ranges(table).get(0).upperEndpoint(), ranges(table).get(1).lowerEndpoint());
        TCreatePartitionResult march = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                rangeRequest(table, "0000-02-28 00:00:00+00:00", "0000-03-01 12:00:00+00:00"));
        Assertions.assertEquals(TStatusCode.OK, march.getStatus().getStatusCode(), march.toString());
        Assertions.assertEquals("0000-02-27 00:00:00.000000+00:00",
                ranges(table).get(2).lowerEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals("0000-03-06 00:00:00.000000+00:00",
                ranges(table).get(2).upperEndpoint().getKeys().get(0).getStringValue());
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
    void concurrentListKeysWithCollidingNames() throws Exception {
        createTable("CREATE TABLE tz_auto.concurrent_list_name_collision "
                + "(a VARCHAR(64) NOT NULL, ts TIMESTAMPTZ(0) NOT NULL, b VARCHAR(64) NOT NULL) "
                + "DUPLICATE KEY(a, ts, b) AUTO PARTITION BY LIST(a, ts, b) () "
                + "DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("concurrent_list_name_collision");
        List<List<String>> keys = List.of(
                List.of("a", "2024-06-17 08:00:00+08:00", "xx312024-06-17 00:00:00+00:0025"),
                List.of("a12024-06-17 00:00:00+00:0025xx", "2024-06-17 08:00:00+08:00", "3"));
        CyclicBarrier beforePublication = new CyclicBarrier(2);
        AtomicLong addCalls = new AtomicLong();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            // Both requests must plan against the empty table. A retry must not wait on this barrier.
            if (addCalls.incrementAndGet() <= 2) {
                beforePublication.await(30, TimeUnit.SECONDS);
            }
            return invocation.callRealMethod();
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        try {
            List<Future<TCreatePartitionResult>> results = new ArrayList<>();
            for (List<String> key : keys) {
                TCreatePartitionRequest request = new TCreatePartitionRequest();
                request.setDbId(db.getId());
                request.setTableId(table.getId());
                request.setPartitionValues(List.of(key.stream()
                        .map(value -> new TNullableStringLiteral().setValue(value)).collect(Collectors.toList())));
                results.add(workers.submit(() -> {
                    try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                        mocked.when(Env::getCurrentEnv).thenReturn(env);
                        return new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
                    }
                }));
            }
            List<TCreatePartitionResult> completed = new ArrayList<>();
            for (Future<TCreatePartitionResult> pending : results) {
                completed.add(pending.get(60, TimeUnit.SECONDS));
            }
            Set<Long> returnedIds = new HashSet<>();
            for (int i = 0; i < completed.size(); i++) {
                TCreatePartitionResult result = completed.get(i);
                Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
                Assertions.assertEquals(1, result.getPartitionsSize());
                long id = result.getPartitions().get(0).getId();
                returnedIds.add(id);
                PartitionKey expected = PartitionKey.createListPartitionKey(
                        keys.get(i).stream().map(PartitionValue::new).collect(Collectors.toList()),
                        table.getPartitionInfo().getPartitionColumns());
                Assertions.assertEquals(List.of(expected),
                        ((ListPartitionItem) table.getPartitionInfo().getItem(id)).getItems());
            }
            Assertions.assertEquals(2, returnedIds.size());
            Assertions.assertEquals(2, table.getPartitionNum());
            Assertions.assertEquals(3, addCalls.get());
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    void concurrentMultiKeyListRequestsReplanDuringAdd() throws Exception {
        createTable("CREATE TABLE tz_auto.multi_key_list_name_collision "
                + "(a VARCHAR(64) NOT NULL, ts TIMESTAMPTZ(0) NOT NULL, b VARCHAR(64) NOT NULL) "
                + "DUPLICATE KEY(a, ts, b) AUTO PARTITION BY LIST(a, ts, b) () "
                + "DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("multi_key_list_name_collision");
        List<List<String>> keys = List.of(
                List.of("a", "2024-06-17 08:00:00+08:00", "xx312024-06-17 00:00:00+00:0025"),
                List.of("a12024-06-17 00:00:00+00:0025xx", "2024-06-17 08:00:00+08:00", "3"));
        CyclicBarrier beforePublication = new CyclicBarrier(2);
        CountDownLatch firstPublished = new CountDownLatch(1);
        CountDownLatch finishFirstRequest = new CountDownLatch(1);
        AtomicLong addFailures = new AtomicLong();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            List<Future<TCreatePartitionResult>> results = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                boolean firstRequest = i == 0;
                AtomicLong addCalls = new AtomicLong();
                Env env = Mockito.spy(Env.getCurrentEnv());
                Mockito.doAnswer(invocation -> {
                    boolean firstAdd = addCalls.incrementAndGet() == 1;
                    if (firstAdd) {
                        beforePublication.await(30, TimeUnit.SECONDS);
                        if (!firstRequest) {
                            Assertions.assertTrue(firstPublished.await(30, TimeUnit.SECONDS));
                        }
                    }
                    Object result;
                    try {
                        result = invocation.callRealMethod();
                    } catch (DdlException ex) {
                        addFailures.incrementAndGet();
                        throw ex;
                    }
                    if (firstRequest && firstAdd) {
                        // Pause outside catalog locks with only one of this request's keys published.
                        firstPublished.countDown();
                        Assertions.assertTrue(finishFirstRequest.await(30, TimeUnit.SECONDS));
                    }
                    return result;
                }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                        Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(),
                        Mockito.eq(true));
                TCreatePartitionRequest request = new TCreatePartitionRequest();
                request.setDbId(db.getId());
                request.setTableId(table.getId());
                for (List<String> key : firstRequest ? keys : List.of(keys.get(1), keys.get(0))) {
                    request.addToPartitionValues(key.stream()
                            .map(value -> new TNullableStringLiteral().setValue(value)).collect(Collectors.toList()));
                }
                results.add(workers.submit(() -> {
                    try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                        mocked.when(Env::getCurrentEnv).thenReturn(env);
                        return new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
                    } finally {
                        if (!firstRequest) {
                            finishFirstRequest.countDown();
                        }
                    }
                }));
            }
            List<TCreatePartitionResult> completed = new ArrayList<>();
            for (Future<TCreatePartitionResult> pending : results) {
                completed.add(pending.get(60, TimeUnit.SECONDS));
            }
            Set<Long> expectedIds = table.getPartitions().stream().map(Partition::getId).collect(Collectors.toSet());
            Assertions.assertEquals(2, expectedIds.size());
            for (TCreatePartitionResult result : completed) {
                Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode(), result.toString());
                Assertions.assertEquals(2, result.getPartitionsSize());
                Assertions.assertEquals(expectedIds,
                        result.getPartitions().stream().map(p -> p.getId()).collect(Collectors.toSet()));
            }
            Set<PartitionKey> expectedKeys = new HashSet<>();
            for (List<String> key : keys) {
                expectedKeys.add(PartitionKey.createListPartitionKey(
                        key.stream().map(PartitionValue::new).collect(Collectors.toList()),
                        table.getPartitionInfo().getPartitionColumns()));
            }
            Set<PartitionKey> actualKeys = table.getPartitionInfo().getIdToItem(false).values().stream()
                    .flatMap(item -> ((ListPartitionItem) item).getItems().stream()).collect(Collectors.toSet());
            Assertions.assertEquals(expectedKeys, actualKeys);
            Assertions.assertEquals(1, addFailures.get());
        } finally {
            finishFirstRequest.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void listDoesNotRetryUnrelatedAddFailures() throws Exception {
        OlapTable table = create("list_unrelated_add_failure", "LIST (ts) ()");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        AtomicLong addCalls = new AtomicLong();
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            addCalls.incrementAndGet();
            throw new DdlException("No available backend");
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(db.getId());
        request.setTableId(table.getId());
        request.setPartitionValues(List.of(List.of(
                new TNullableStringLiteral().setValue("2024-06-17 00:00:00+00:00"))));
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains("No available backend"));
            Assertions.assertEquals(1, addCalls.get());
            Assertions.assertEquals(0, table.getPartitionNum());
        }
    }

    @Test
    void listKeepsCompositeKeysWithCollidingNames() throws Exception {
        createTable("CREATE TABLE tz_auto.list_name_collision "
                + "(a VARCHAR(64) NOT NULL, ts TIMESTAMPTZ(0) NOT NULL, b VARCHAR(64) NOT NULL) "
                + "DUPLICATE KEY(a, ts, b) AUTO PARTITION BY LIST(a, ts, b) () "
                + "DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES(\"replication_num\"=\"1\")");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        OlapTable table = (OlapTable) db.getTableOrAnalysisException("list_name_collision");
        List<List<String>> keys = List.of(
                List.of("a", "2024-06-17 08:00:00+08:00", "xx312024-06-17 00:00:00+00:0025"),
                List.of("a12024-06-17 00:00:00+00:0025xx", "2024-06-17 08:00:00+08:00", "3"));
        TCreatePartitionRequest request = new TCreatePartitionRequest();
        request.setDbId(db.getId());
        request.setTableId(table.getId());
        for (List<String> key : keys) {
            request.addToPartitionValues(key.stream().map(value -> new TNullableStringLiteral().setValue(value))
                    .collect(Collectors.toList()));
        }

        TCreatePartitionResult result = request(request);
        Assertions.assertEquals(2, result.getPartitionsSize());
        Assertions.assertEquals(2, table.getPartitionNum());
        Set<PartitionKey> expectedKeys = new HashSet<>();
        for (List<String> key : keys) {
            expectedKeys.add(PartitionKey.createListPartitionKey(
                    key.stream().map(PartitionValue::new).collect(Collectors.toList()),
                    table.getPartitionInfo().getPartitionColumns()));
        }
        Set<PartitionKey> actualKeys = table.getPartitionInfo().getIdToItem(false).values().stream()
                .flatMap(item -> ((ListPartitionItem) item).getItems().stream()).collect(Collectors.toSet());
        Assertions.assertEquals(expectedKeys, actualKeys);

        // Equivalent instants must reuse both partitions, including the one with a suffixed name.
        for (List<TNullableStringLiteral> key : request.getPartitionValues()) {
            key.get(1).setValue("2024-06-17 00:00:00+00:00");
        }
        request.addToPartitionValues(request.getPartitionValues().get(0));
        TCreatePartitionResult repeat = request(request);
        Assertions.assertEquals(2, table.getPartitionNum());
        Assertions.assertEquals(result.getPartitions().stream().map(p -> p.getId()).collect(Collectors.toSet()),
                repeat.getPartitions().stream().map(p -> p.getId()).collect(Collectors.toSet()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void listNameConflictRetryRespectsLimits(boolean reachPartitionLimit) throws Exception {
        OlapTable table = create("list_retry_limit_" + reachPartitionLimit, "LIST (ts) ()");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("tz_auto");
        AtomicLong addCalls = new AtomicLong();
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            AddPartitionOp operation = invocation.getArgument(2);
            String name = operation.getSingeRangePartitionDesc().getPartitionName();
            long day = 17 + addCalls.incrementAndGet();
            // Publish a different key under the chosen name before each automatic ADD.
            alterTableSync("ALTER TABLE tz_auto." + table.getName() + " ADD PARTITION " + name
                    + " VALUES IN ('2024-06-" + day + " 00:00:00+00:00')");
            return invocation.callRealMethod();
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        int oldLimit = Config.max_auto_partition_num;
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            if (reachPartitionLimit) {
                Config.max_auto_partition_num = 1;
            }
            TCreatePartitionRequest request = new TCreatePartitionRequest();
            request.setDbId(db.getId());
            request.setTableId(table.getId());
            request.setPartitionValues(List.of(List.of(
                    new TNullableStringLiteral().setValue("2024-06-17 08:00:00+08:00"))));
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode(), result.toString());
            Assertions.assertEquals(0, result.getPartitionsSize());
            Assertions.assertEquals(reachPartitionLimit ? 1 : 3, addCalls.get());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains(reachPartitionLimit
                    ? "max_auto_partition_num" : "changed during automatic partition creation"));
        } finally {
            Config.max_auto_partition_num = oldLimit;
        }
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
        TCreatePartitionResult result = request(rangeRequest(table, "2024-01-04 00:00:00+00:00",
                "2024-01-04 00:00:00+00:00", "2024-01-04 12:00:00+00:00", "2024-01-04 20:00:00+00:00"));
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
        TCreatePartitionResult repeat = request(rangeRequest(table, "2024-01-04 08:00:00+08:00",
                "2024-01-04 00:00:00+00:00", "2024-01-04 12:00:00+00:00", "2024-01-04 20:00:00+00:00"));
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
        TCreatePartitionResult result = request(rangeRequest(table, "2024-01-04 00:00:00+00:00",
                "2024-01-04 00:00:00+00:00", "2024-01-04 12:00:00+00:00", "2024-01-04 20:00:00+00:00"));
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

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void rangeReplansAfterConcurrentAdd(boolean covered, boolean sameName) throws Exception {
        OlapTable table = create("range_add_replan_" + covered + "_" + sameName, "RANGE (date_trunc(ts, 'day')) ()");
        AtomicLong addCalls = new AtomicLong();
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            AddPartitionOp operation = invocation.getArgument(2);
            if (addCalls.incrementAndGet() == 1) {
                String name = sameName ? operation.getSingeRangePartitionDesc().getPartitionName() : "morning";
                alterTableSync("ALTER TABLE tz_auto." + table.getName() + " ADD PARTITION " + name
                        + " VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-04 08:00:00+00:00'))");
            }
            return invocation.callRealMethod();
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        String original = covered ? "2024-01-04 02:00:00+00:00" : "2024-01-04 20:00:00+00:00";
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            String floor = covered ? "2024-01-04 00:00:00+08:00" : "2024-01-05 00:00:00+08:00";
            TCreatePartitionResult result = request(rangeRequest(table, floor, original));
            Assertions.assertEquals(1, result.getPartitionsSize());
            Range<PartitionKey> selected = ((RangePartitionItem) table.getPartitionInfo()
                    .getItem(result.getPartitions().get(0).getId())).getItems();
            PartitionKey key = PartitionKey.createListPartitionKey(List.of(new PartitionValue(original)),
                    table.getPartitionInfo().getPartitionColumns());
            Assertions.assertTrue(selected.contains(key));
            Assertions.assertEquals(covered ? 1 : 2, table.getPartitionNum());
            Assertions.assertEquals(covered ? 1 : 2, addCalls.get());
        }
    }

    @Test
    void rangeOverlapRetryStopsAtLimit() throws Exception {
        OlapTable table = create("range_overlap_retry_limit", "RANGE (date_trunc(ts, 'day')) ()");
        AtomicLong addCalls = new AtomicLong();
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            long hour = addCalls.incrementAndGet();
            alterTableSync("ALTER TABLE tz_auto." + table.getName() + " ADD PARTITION raced_" + hour
                    + " VALUES [('2024-01-04 0" + (hour - 1) + ":00:00+00:00'), ('2024-01-04 0"
                    + hour + ":00:00+00:00'))");
            return invocation.callRealMethod();
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                    rangeRequest(table, "2024-01-05 00:00:00+08:00", "2024-01-04 20:00:00+00:00"));
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode());
            Assertions.assertEquals(3, addCalls.get());
            Assertions.assertEquals(3, table.getPartitionNum());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains("is intersected"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"No available backend", "Range x is intersected with range: y"})
    void rangeDoesNotRetryUnrelatedAddFailures(String message) throws Exception {
        OlapTable table = create("range_unrelated_add_failure_" + message.charAt(0),
                "RANGE (date_trunc(ts, 'day')) ()");
        AtomicLong addCalls = new AtomicLong();
        Env env = Mockito.spy(Env.getCurrentEnv());
        Mockito.doAnswer(invocation -> {
            addCalls.incrementAndGet();
            throw new DdlException(message);
        }).when(env).addPartition(Mockito.any(), Mockito.eq(table.getName()), Mockito.any(),
                Mockito.anyBoolean(), Mockito.anyLong(), Mockito.anyBoolean(), Mockito.isNull(), Mockito.eq(true));
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(
                    rangeRequest(table, "2024-01-05 00:00:00+08:00", "2024-01-04 20:00:00+00:00"));
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains(message));
            Assertions.assertEquals(1, addCalls.get());
            Assertions.assertEquals(0, table.getPartitionNum());
        }
    }

    private static class CountingPartitionNames extends TreeSet<String> {
        private long probes;

        CountingPartitionNames() {
            super(String.CASE_INSENSITIVE_ORDER);
        }

        @Override
        public boolean add(String name) {
            probes++;
            return super.add(name);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void listSuffixAllocationHasLinearProbes(boolean distinctTruncatedNames) throws Exception {
        OlapTable table = create("list_suffix_cost_" + distinctTruncatedNames, "LIST (ts) ()");
        // Instrument the actual allocator's set operations, without a machine-dependent time limit.
        Class<?> lookupClass = Class.forName(PartitionExprUtil.class.getName() + "$PartitionLookup");
        Constructor<?> constructor = lookupClass.getDeclaredConstructor(OlapTable.class, PartitionInfo.class);
        constructor.setAccessible(true);
        Object lookup = constructor.newInstance(table, table.getPartitionInfo());
        Field namesField = lookupClass.getDeclaredField("occupiedNames");
        namesField.setAccessible(true);
        CountingPartitionNames names = new CountingPartitionNames();
        namesField.set(lookup, names);
        Method allocate = lookupClass.getDeclaredMethod("allocateName", String.class);
        allocate.setAccessible(true);
        int count = 8192;
        List<String> candidates = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            StringBuilder prefix = new StringBuilder("p");
            for (int bit = 0; bit < 47; bit++) {
                prefix.append(bit < 13 && ((i >>> bit) & 1) != 0 ? 'A' : 'a');
            }
            String candidate = distinctTruncatedNames ? prefix + "_" + i : prefix.toString();
            candidates.add(candidate);
            names.add(candidate);
        }
        names.probes = 0;
        Set<String> allocated = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String candidate : candidates) {
            String name = (String) allocate.invoke(lookup, candidate);
            Assertions.assertTrue(allocated.add(name));
            Assertions.assertTrue(name.length() <= 50);
        }
        Assertions.assertEquals(count, allocated.size());
        Assertions.assertTrue(names.probes <= 3L * count, "name probes=" + names.probes);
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
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> plan.getPartitionIds(table));
            Assertions.assertEquals(AnalysisException.class, error.getClass(),
                    "A replaced existing partition must fail without replanning");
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
        // Requests can contain distinct original instants within the same UTC bucket.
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
            TCreatePartitionRequest request = rangeRequest(table, "2024-01-04 00:00:00+00:00",
                    "2024-01-04 00:00:00+00:00", "2024-01-04 20:00:00+00:00");
            TCreatePartitionResult result = new FrontendServiceImpl(ExecuteEnv.getInstance()).createPartition(request);
            Assertions.assertEquals(TStatusCode.RUNTIME_ERROR, result.getStatus().getStatusCode());
            Assertions.assertTrue(result.getStatus().getErrorMsgs().get(0).contains("max_auto_partition_num"));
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
