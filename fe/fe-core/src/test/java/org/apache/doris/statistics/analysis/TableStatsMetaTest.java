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

package org.apache.doris.statistics.analysis;

import org.apache.doris.analysis.Expr;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Phaser;

class TableStatsMetaTest {

    private static final long BASE_INDEX_ID = 10001L;
    private static final long ROLLUP_INDEX_ID = 10002L;
    private static final String BASE_INDEX_NAME = "baseIndex";

    @Test
    void columnCollectionTimeSurvivesReplayAndKeepsTheWriterZone() {
        String local = "2025-01-01 10:00:00";
        long nineUtc = Instant.parse("2025-01-01T09:00:00Z").toEpochMilli();
        AnalysisInfo job = analyzeJob();
        job.recordCollectionTime("col1", local, ZoneOffset.UTC, 7);
        TableStatsMeta meta = new TableStatsMeta();
        meta.update(job, null);
        job.clearCollectionTimes();
        TableStatsMeta replayed = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(meta), TableStatsMeta.class);
        ColStatsMeta column = replayed.findColumnStatsMeta(BASE_INDEX_NAME, "col1");
        Assertions.assertNull(column.collectionBefore(local, nineUtc));
        Assertions.assertNull(column.collectionBefore(local, nineUtc + 3_600_999));
        ColStatsMeta.CollectionTime first = column.collectionBefore(local, nineUtc + 3_601_000);
        Assertions.assertNotNull(first);
        Assertions.assertNull(column.collectionBefore("2025-01-01 01:00:00", nineUtc + 3_601_000));

        // Publish a later result between the freshness check and the field check on the same column.
        job = analyzeJob();
        job.recordCollectionTime("col1", "2025-01-01 11:00:00", ZoneOffset.UTC, 7);
        replayed.update(job, null);
        Assertions.assertNull(column.collectionBefore(local, Long.MAX_VALUE));
        Assertions.assertTrue(first.matchesField(7));
        Assertions.assertFalse(first.matchesField(8));

        job.recordCollectionTime("col1", local, ZoneOffset.ofHours(8), 7);
        replayed.update(job, null);
        Assertions.assertNotNull(column.collectionBefore(local, nineUtc));
        job.recordCollectionTime("col1", "2025-11-02 01:30:00", ZoneId.of("America/New_York"), 7);
        replayed.update(job, null);
        Assertions.assertNull(column.collectionBefore("2025-11-02 01:30:00", Long.MAX_VALUE));
    }

    @Test
    void preUpgradeColumnDoesNotAuthorizeReplacingManualStatistics() {
        // Before per-column tracking, analyzing a different column could clear the table flag
        // while the cached row still contained a manual override.
        ColStatsMeta old = GsonUtils.GSON.fromJson("{\"updateTime\":1000,\"rowCount\":100}", ColStatsMeta.class);
        Assertions.assertEquals(100, old.rowCount);
        Assertions.assertNull(old.collectionBefore("2025-01-01 00:00:00", Long.MAX_VALUE));
    }

    private OlapTable mockOlapTable() {
        // The snapshot test repeatedly calls these getters from both threads.
        OlapTable table = Mockito.mock(OlapTable.class, Mockito.withSettings().stubOnly());
        Mockito.doReturn(Lists.newArrayList(BASE_INDEX_ID, ROLLUP_INDEX_ID)).when(table).getIndexIdList();
        Mockito.doReturn(BASE_INDEX_ID).when(table).getBaseIndexId();
        Mockito.doReturn(BASE_INDEX_NAME).when(table).getIndexNameById(BASE_INDEX_ID);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.doReturn(db).when(table).getDatabase();
        Mockito.doReturn(catalog).when(db).getCatalog();
        return table;
    }

    private AnalysisInfo analyzeJob() {
        return analyzeJob(100);
    }

    private AnalysisInfo analyzeJob(long collectedRows) {
        AnalysisInfo job = new AnalysisInfoBuilder().setRowCount(collectedRows)
                .setJobColumns(Sets.newHashSet(Pair.of(BASE_INDEX_NAME, "col1")))
                .setUpdateRows(collectedRows)
                .setTblUpdateTime(1000L)
                .setJobType(AnalysisInfo.JobType.MANUAL)
                .build();
        job.addIndexRowCount(BASE_INDEX_ID, collectedRows);
        return job;
    }

    // The table has a rollup index besides the base index. The schema is the one a real index has: a key
    // column, which carries no aggregation type at all, and a value column with the given one. A non null
    // where clause makes it a filtered index.
    private void mockRollupIndex(OlapTable table, long indexId, KeysType keysType, AggregateType valueType,
            Expr whereClause) {
        MaterializedIndexMeta indexMeta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.doReturn(keysType).when(indexMeta).getKeysType();
        Mockito.doReturn(whereClause).when(indexMeta).getWhereClause();
        Column keyColumn = new Column("col1", PrimitiveType.INT);
        keyColumn.setAggregationType(null, false);
        Column valueColumn = new Column("col2", PrimitiveType.INT);
        valueColumn.setAggregationType(valueType, false);
        Mockito.doReturn(Lists.newArrayList(keyColumn, valueColumn)).when(indexMeta).getSchema();
        Mockito.doReturn(indexMeta).when(table).getIndexMetaByIndexId(indexId);
    }

    @Test
    void update() {
        OlapTable table = Mockito.mock(OlapTable.class);
        TableStatsMeta tableStatsMeta = new TableStatsMeta();
        AnalysisInfo jobInfo = new AnalysisInfoBuilder().setRowCount(4)
                .setJobColumns(new HashSet<>()).setColName("col1").build();
        tableStatsMeta.update(jobInfo, table);
        Assertions.assertEquals(4, tableStatsMeta.rowCount);
    }

    @Test
    void testClearStaleIndexRowCount() {
        TableStatsMeta meta = new TableStatsMeta();
        meta.addIndexRowForTest(1, 1);
        meta.addIndexRowForTest(2, 2);
        meta.addIndexRowForTest(3, 3);
        Assertions.assertEquals(1, meta.getRowCount(1));
        Assertions.assertEquals(2, meta.getRowCount(2));
        Assertions.assertEquals(3, meta.getRowCount(3));
        Assertions.assertEquals(-1, meta.getRowCount(4));

        OlapTable table = Mockito.spy(new OlapTable());
        Mockito.doReturn(Lists.newArrayList(1L)).when(table).getIndexIdList();

        meta.clearStaleIndexRowCount(table);
        Assertions.assertEquals(1, meta.getRowCount(1));
        Assertions.assertEquals(-1, meta.getRowCount(2));
        Assertions.assertEquals(-1, meta.getRowCount(3));
        Assertions.assertEquals(-1, meta.getRowCount(4));
    }

    @Test
    void testRecordCreatedByALoadReportsTheLoadedRows() {
        OlapTable table = mockOlapTable();
        // The record a load creates for a table whose statistics were dropped, e.g. by TRUNCATE TABLE: no row
        // count has ever been collected, so every loaded row is a delta row.
        TableStatsMeta meta = new TableStatsMeta(table);
        Assertions.assertTrue(meta.isColumnsStatsEmpty());
        Assertions.assertEquals(0, meta.updatedTime);

        meta.updatedRows.set(30);
        Assertions.assertEquals(30, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(0, meta.getRowCount(BASE_INDEX_ID));
        // The planner reads this as the row count of the table while the backends have not reported the new
        // tablets yet.
        Assertions.assertEquals(30, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));

        // The rows of the next loads add up.
        meta.updatedRows.addAndGet(12);
        Assertions.assertEquals(42, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }

    @Test
    void testAnalyzedTableRemovesThenLoadsRows() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        meta.updatedRows.set(4);
        meta.update(analyzeJob(4), table);

        meta.updatedRows.addAndGet(-2);
        meta.updatedRows.addAndGet(1);

        Assertions.assertEquals(-1, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(3, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }

    @Test
    void testNeverAnalyzedTableRemovesThenLoadsRows() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta(table);
        meta.updatedRows.addAndGet(4);
        meta.updatedRows.addAndGet(-2);
        meta.updatedRows.addAndGet(1);

        Assertions.assertEquals(3, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(3, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }

    @Test
    void testEstimateIsClampedWhenRemovedRowsExceedCollectedRows() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        meta.updatedRows.set(4);
        meta.update(analyzeJob(4), table);
        meta.updatedRows.addAndGet(-6);

        Assertions.assertEquals(-6, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(0, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }

    @Test
    void testDeltaRowCountKeptAfterColumnStatsDropped() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        meta.updatedRows.set(100);
        meta.update(analyzeJob(), table);
        // 50 rows were loaded after the analysis.
        meta.updatedRows.set(150);
        Assertions.assertEquals(50, meta.getBaseIndexDeltaRowCount(table));

        // The baseline is recorded in the table stats, dropping all the column statistics of the table
        // must not turn the 100 collected rows into delta rows again.
        meta.removeColumn(BASE_INDEX_NAME, "col1");
        Assertions.assertTrue(meta.isColumnsStatsEmpty());
        Assertions.assertEquals(50, meta.getBaseIndexDeltaRowCount(table));
    }

    @Test
    void testDeltaRowCountOfLegacyRecord() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        meta.updatedRows.set(150);
        meta.update(analyzeJob(), table);
        // A record written before the baseline was recorded in the table stats has none of its own, it is
        // derived from the collected column statistics.
        meta.clearUpdatedRowsBaseForTest();
        Assertions.assertEquals(50, meta.getBaseIndexDeltaRowCount(table));

        // Once they are all dropped there is no baseline left, no row is reported as a delta row.
        meta.removeColumn(BASE_INDEX_NAME, "col1");
        Assertions.assertTrue(meta.isColumnsStatsEmpty());
        Assertions.assertEquals(0, meta.getBaseIndexDeltaRowCount(table));
    }

    @Test
    void testDeltaRowCountBaselineNotAdvancedWithoutBaseIndexRowCount() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        meta.updatedRows.set(100);
        meta.update(analyzeJob(), table);
        meta.updatedRows.set(150);
        Assertions.assertEquals(50, meta.getBaseIndexDeltaRowCount(table));

        // An analyze job which collected the row count of another index only (a materialized view) does not
        // refresh the collected row count of the base index, so it must not advance its baseline, otherwise
        // the rows loaded in between are no longer reported as delta rows.
        AnalysisInfo mvJob = new AnalysisInfoBuilder().setRowCount(100)
                .setJobColumns(Sets.newHashSet(Pair.of("mvIndex", "col1")))
                .setUpdateRows(150)
                .build();
        mvJob.addIndexRowCount(ROLLUP_INDEX_ID, 30);
        meta.update(mvJob, table);
        Assertions.assertEquals(50, meta.getBaseIndexDeltaRowCount(table));
    }

    @Test
    void testDeltaRowCountOfStaleSnapshotDeliveredAfterTheRecordWasRecreated() {
        OlapTable table = mockOlapTable();
        // The record of a table whose statistics were dropped, with 5 rows loaded into the table since.
        TableStatsMeta meta = new TableStatsMeta(table);
        meta.updatedRows.set(5);

        // An analyze job built before the statistics were dropped delivers its snapshot afterwards: it still
        // describes the 100 rows it collected and the baseline it carries is the same 100 rows. The stale row
        // count and the stale baseline cancel each other out, the table is still estimated with its 5 rows.
        meta.update(analyzeJob(), table);
        Assertions.assertEquals(100, meta.getRowCount(BASE_INDEX_ID));
        Assertions.assertEquals(-95, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(5, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }

    @Test
    void testDeltaRowCountOfInjectedRowCountAfterDropStats() {
        OlapTable table = mockOlapTable();
        // The statistics of the table were dropped and 5 rows are loaded into it.
        TableStatsMeta meta = new TableStatsMeta(table);
        meta.updatedRows.set(5);
        // The user supplies the row count of the table as of now.
        AnalysisInfo injected = new AnalysisInfoBuilder().setRowCount(5)
                .setJobColumns(new HashSet<>()).setUserInject(true).build();
        injected.addIndexRowCount(BASE_INDEX_ID, 5);
        meta.update(injected, table);
        Assertions.assertTrue(meta.userInjected);
        // The row count supplied by the user is reported as long as it applies.
        Assertions.assertEquals(0, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(5, meta.getRowCount(BASE_INDEX_ID));

        // Dropping the statistics of a column clears userInjected without clearing the row count. It and the
        // baseline describe the same snapshot, so the loaded rows are not counted twice.
        meta.userInjected = false;
        Assertions.assertEquals(0, meta.getBaseIndexDeltaRowCount(table));
        Assertions.assertEquals(5, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }

    @Test
    void testRowCountSnapshotIsCoherent() throws Exception {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta(table);
        AnalysisInfo first = analyzeJob(100);
        AnalysisInfo second = analyzeJob(120);
        meta.update(first, table);
        meta.updatedRows.set(150);

        // Both snapshots give 150 rows. Mixing the collected count from one with the baseline of
        // the other gives 130 or 170. Start each read and update in the same round.
        int rounds = 5000;
        Phaser startOfRound = new Phaser(2);
        FutureTask<Void> reader = new FutureTask<>(() -> {
            try {
                for (int i = 0; i < rounds; i++) {
                    startOfRound.arriveAndAwaitAdvance();
                    long rows = meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID);
                    Assertions.assertEquals(150L, rows, "row count at round " + i);
                }
            } finally {
                startOfRound.arriveAndDeregister();
            }
            return null;
        });
        new Thread(reader, "table-stats-snapshot-reader").start();
        try {
            for (int i = 0; i < rounds; i++) {
                startOfRound.arriveAndAwaitAdvance();
                meta.update(i % 2 == 0 ? second : first, table);
            }
        } finally {
            startOfRound.arriveAndDeregister();
        }
        reader.get();
        Assertions.assertEquals(0, Mockito.mockingDetails(table).getInvocations().size(),
                "the table mock retained snapshot test calls");
    }

    @Test
    void testRollupKeepingOneRowPerBaseRowReportsTheLoadedRows() {
        OlapTable table = mockOlapTable();
        mockRollupIndex(table, ROLLUP_INDEX_ID, KeysType.DUP_KEYS, AggregateType.NONE, null);
        TableStatsMeta meta = new TableStatsMeta(table);
        meta.updatedRows.set(150);

        Assertions.assertEquals(150, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
        Assertions.assertEquals(150, meta.getRowCountWithDeltaRows(table, ROLLUP_INDEX_ID));
    }

    @Test
    void testAggregatingRollupDoesNotReportTheLoadedRows() {
        OlapTable table = mockOlapTable();
        mockRollupIndex(table, ROLLUP_INDEX_ID, KeysType.AGG_KEYS, AggregateType.SUM, null);
        TableStatsMeta meta = new TableStatsMeta(table);
        meta.updatedRows.set(150);

        Assertions.assertEquals(150, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
        // The rollup aggregates the loaded rows, its row count is unknown until the backends report it, and
        // the rows of the base index must not be reported as its row count.
        Assertions.assertEquals(-1, meta.getRowCountWithDeltaRows(table, ROLLUP_INDEX_ID));
    }

    @Test
    void testFilteredMaterializedIndexDoesNotReportTheLoadedRows() {
        OlapTable table = mockOlapTable();
        mockRollupIndex(table, ROLLUP_INDEX_ID, KeysType.DUP_KEYS, AggregateType.NONE,
                Mockito.mock(Expr.class));
        TableStatsMeta meta = new TableStatsMeta(table);
        meta.updatedRows.set(150);

        Assertions.assertEquals(150, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
        // A filtered index only holds the rows which satisfy its predicate, it must not be reported with the
        // rows of the whole table.
        Assertions.assertEquals(-1, meta.getRowCountWithDeltaRows(table, ROLLUP_INDEX_ID));
    }

    /**
     * ALTER TABLE ADD ROLLUP keeps the record which the analysis of the table collected, so the new rollup
     * has no entry of its own, and its tablets are not reported by the backends until the next report cycle.
     * The rollup keeps one row per base row, so it is planned with the collected row count of the base index
     * plus the rows loaded since then, instead of one row which the unknown row count is clamped to.
     */
    @Test
    void testRollupAddedAfterTheRowCountWasCollectedReportsTheBaseRows() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        // The analysis collected the 100 rows which had been loaded, and the rollup does not exist yet.
        meta.updatedRows.set(100);
        meta.update(analyzeJob(), table);
        // ALTER TABLE ADD ROLLUP r_dup(k1, v): the record is left as it is, r_dup has no entry.
        mockRollupIndex(table, ROLLUP_INDEX_ID, KeysType.DUP_KEYS, AggregateType.NONE, null);
        // 50 more rows are loaded before the backends report the tablets of the new index.
        meta.updatedRows.addAndGet(50);

        Assertions.assertEquals(150, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
        Assertions.assertEquals(150, meta.getRowCountWithDeltaRows(table, ROLLUP_INDEX_ID));
    }

    @Test
    void testAggregatingRollupAddedAfterTheRowCountWasCollectedReportsNoRowCount() {
        OlapTable table = mockOlapTable();
        TableStatsMeta meta = new TableStatsMeta();
        meta.update(analyzeJob(), table);
        mockRollupIndex(table, ROLLUP_INDEX_ID, KeysType.AGG_KEYS, AggregateType.SUM, null);
        meta.updatedRows.addAndGet(50);

        // The rollup merges the rows of the base index, the collected row count of the base index must not be
        // reported as its own.
        Assertions.assertEquals(-1, meta.getRowCountWithDeltaRows(table, ROLLUP_INDEX_ID));
    }

    @Test
    void testRollupWithoutCollectedRowCountOfTheBaseIndexStaysUnknown() {
        OlapTable table = mockOlapTable();
        mockRollupIndex(table, ROLLUP_INDEX_ID, KeysType.DUP_KEYS, AggregateType.NONE, null);
        // A record which has never collected a row count, e.g. one written before updatedRowsBase existed.
        TableStatsMeta meta = new TableStatsMeta();
        meta.updatedRows.set(50);

        // The loaded rows are a delta relative to a collection which does not exist, neither the rollup nor
        // the base index can be reported with a row count.
        Assertions.assertEquals(-1, meta.getRowCountWithDeltaRows(table, ROLLUP_INDEX_ID));
        Assertions.assertEquals(-1, meta.getRowCountWithDeltaRows(table, BASE_INDEX_ID));
    }
}
