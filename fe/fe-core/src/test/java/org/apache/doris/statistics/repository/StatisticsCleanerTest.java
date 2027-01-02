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

package org.apache.doris.statistics.repository;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.TableStatsDeletionLog;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.repository.StatisticsCleaner.ExpiredStats;
import org.apache.doris.statistics.util.StatisticsUtil;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

class StatisticsCleanerTest {

    private static final List<Column> SCHEMA = ImmutableList.of(new Column("k", PrimitiveType.INT));
    // The order of the values in a row of StatisticsRepository.fetchStatsFullName.
    private static final List<String> COLUMNS = ImmutableList.of(
            "id", "catalog_id", "db_id", "tbl_id", "idx_id", "col_id", "part_id");

    // Used by the tests which run the whole cleaner.
    private final InternalCatalog catalog = new InternalCatalog();
    private final Database db = new Database(20002L, "db");
    private final List<ResultRow> columnStats = new ArrayList<>();
    private final List<ResultRow> partitionStats = new ArrayList<>();
    private Runnable onFirstRead = () -> { };
    private boolean deletesFail = false;

    @Test
    void testFindExpiredStats() {
        StatisticsCleaner cleaner = new StatisticsCleaner();
        ExpiredStats stat = new ExpiredStats();
        OlapTable olapTable = new OlapTable();
        for (int i = 0; i <= Config.max_allowed_in_element_num_of_delete; i++) {
            stat.expiredCatalog.add((long) i);
        }
        long expiredStats = cleaner.findExpiredStats(null, stat, 1, true);
        Assertions.assertEquals(expiredStats, 1);

        try (MockedStatic<StatisticsRepository> mockedRep = Mockito.mockStatic(StatisticsRepository.class)) {
            mockedRep.when(() -> StatisticsRepository.fetchStatsFullName(
                    ArgumentMatchers.anyLong(), ArgumentMatchers.anyLong(), ArgumentMatchers.anyBoolean()))
                    .thenReturn(Lists.newArrayList());
            stat.expiredCatalog.clear();
            expiredStats = cleaner.findExpiredStats(olapTable, stat, 0, true);
            Assertions.assertEquals(expiredStats, StatisticConstants.FETCH_LIMIT);
        }
    }

    /**
     * The record of a table which is in the recycle bin is removed under the table write lock, which the
     * recovery of that table and the load that recreates the record take as well. The deletion therefore
     * cannot be journaled after such a load recreated the record, which would leave the master with a record
     * that its followers removed.
     */
    @Test
    void testRecycledTableStatsAreRemovedUnderTheTableLock() {
        StatisticsCleaner cleaner = new StatisticsCleaner();
        AnalysisManager analysisManager = Mockito.mock(AnalysisManager.class);
        InternalCatalog catalog = new InternalCatalog();
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getId()).thenReturn(40001L);
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        List<String> calls = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            calls.add("writeLock");
            return null;
        }).when(table).writeLock();
        Mockito.doAnswer(invocation -> {
            calls.add("removeTableStats");
            return null;
        }).when(analysisManager).removeTableStats(40001L);
        Mockito.doAnswer(invocation -> {
            calls.add("logDeleteTableStats");
            return null;
        }).when(editLog).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        Mockito.doAnswer(invocation -> {
            calls.add("writeUnlock");
            return null;
        }).when(table).writeUnlock();

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(editLog);

            cleaner.removeRecycledTableStats(table, analysisManager, catalog);

            Assertions.assertEquals(ImmutableList.of("writeLock", "removeTableStats", "logDeleteTableStats",
                    "writeUnlock"), calls);
        }
    }

    /**
     * A table which was recovered from the recycle bin after its record was found orphaned keeps its
     * statistics: the catalog is checked again under the table lock, so the record is not removed just
     * because it was orphaned when the cleaner looked at it.
     */
    @Test
    void testTableRecoveredBeforeTheRemovalKeepsItsStats() {
        StatisticsCleaner cleaner = new StatisticsCleaner();
        AnalysisManager analysisManager = Mockito.mock(AnalysisManager.class);
        InternalCatalog catalog = new InternalCatalog();
        Database db = new Database(20001L, "test_recovered_table");
        catalog.unprotectCreateDb(db);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getId()).thenReturn(40002L);
        Mockito.when(table.getName()).thenReturn("t_recovered");
        db.registerTable(table);
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(editLog);

            cleaner.removeRecycledTableStats(table, analysisManager, catalog);

            Mockito.verify(analysisManager, Mockito.never()).removeTableStats(Mockito.anyLong());
            Mockito.verify(editLog, Mockito.never()).logDeleteTableStats(Mockito.any(TableStatsDeletionLog.class));
        }
    }

    /**
     * A full page of dropped tables gives more ids than one expression may have, so they need several DELETE
     * statements. The table behind that page is found when the cleaner starts again.
     */
    @Test
    void testFullPageOfDroppedTablesIsDeleted() {
        for (int i = 0; i <= StatisticConstants.FETCH_LIMIT; i++) {
            columnStats.add(statsRow(40003L + i, -1L, null));
        }

        runCleaner();

        Assertions.assertEquals(0, columnStats.size());
    }

    /**
     * Nothing is deleted from partition_statistics by the partition. So the partitions of a live table must not count
     * as work to do: the cleaner would read them for ever, or never get to the dropped table behind them.
     */
    @Test
    void testPartitionsOfLiveTableDoNotHideDroppedTable() {
        db.registerTable(newTable(40003L, "t"));
        for (int i = 0; i < StatisticConstants.FETCH_LIMIT; i++) {
            partitionStats.add(statsRow(40003L, -1L, "p" + i));
        }
        partitionStats.add(statsRow(40004L, -1L, "p"));

        runCleaner();

        Assertions.assertEquals(StatisticConstants.FETCH_LIMIT, partitionStats.size());
    }

    /**
     * When no DELETE succeeds, the cleaner gives up. It would find the same rows again.
     */
    @Test
    void testFailingDeletesEndTheRun() {
        for (int i = 0; i < Config.max_allowed_in_element_num_of_delete; i++) {
            columnStats.add(statsRow(40003L + i, -1L, null));
        }
        deletesFail = true;

        runCleaner();

        Assertions.assertEquals(Config.max_allowed_in_element_num_of_delete, columnStats.size());
    }

    /**
     * A rollup has no define statement, unlike a materialized view. It is a live index all the same.
     */
    @Test
    void testStatsOfLiveRollupAreKept() {
        OlapTable table = newTable(40003L, "t");
        table.setIndexMeta(40004L, "rollup", SCHEMA, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        db.registerTable(table);
        ResultRow liveRollup = statsRow(40003L, 40004L, null);
        columnStats.add(liveRollup);
        columnStats.add(statsRow(40003L, 40005L, null));
        ResultRow partitionOfLiveRollup = statsRow(40003L, 40004L, "p");
        partitionStats.add(partitionOfLiveRollup);
        partitionStats.add(statsRow(40003L, 40005L, "p"));

        runCleaner();

        Assertions.assertEquals(ImmutableList.of(liveRollup), columnStats);
        Assertions.assertEquals(ImmutableList.of(partitionOfLiveRollup), partitionStats);
    }

    /**
     * A run can take long. The statistics of a table which was created meanwhile are not expired.
     */
    @Test
    void testStatsOfTableCreatedDuringTheRunAreKept() {
        columnStats.add(statsRow(40003L, -1L, null));
        partitionStats.add(statsRow(40003L, -1L, "p"));
        onFirstRead = () -> db.registerTable(newTable(40003L, "t"));

        runCleaner();

        Assertions.assertEquals(1, columnStats.size());
        Assertions.assertEquals(1, partitionStats.size());
    }

    private static OlapTable newTable(long id, String name) {
        OlapTable table = new OlapTable(id, name, SCHEMA, KeysType.DUP_KEYS, new SinglePartitionInfo(),
                new RandomDistributionInfo(1));
        table.setBaseIndexId(id + 10000L);
        table.setIndexMeta(id + 10000L, name, SCHEMA, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        return table;
    }

    private static ResultRow statsRow(long tableId, long indexId, String partition) {
        return new ResultRow(Lists.newArrayList(tableId + "-" + indexId + "-k", "0", "20002", String.valueOf(tableId),
                String.valueOf(indexId), "k", partition));
    }

    /**
     * Run the whole cleaner. It reads `columnStats` and `partitionStats` page by page, and the DELETE statements it
     * sends are parsed and take rows away from them.
     */
    private void runCleaner() {
        catalog.unprotectCreateDb(db);
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        AnalysisManager analysisManager = Mockito.mock(AnalysisManager.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(env.getAnalysisManager()).thenReturn(analysisManager);
        Mockito.doReturn(ImmutableMap.of(InternalCatalog.INTERNAL_CATALOG_ID, catalog))
                .when(catalogMgr).getIdToCatalog();
        AtomicInteger reads = new AtomicInteger();

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class);
                MockedStatic<StatisticsRepository> mockedRep = Mockito.mockStatic(StatisticsRepository.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            mockedUtil.when(() -> StatisticsUtil.findTable(ArgumentMatchers.anyString(),
                    ArgumentMatchers.anyString(), ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> newTable(1L, invocation.getArgument(2)));
            mockedRep.when(() -> StatisticsRepository.fetchStatsFullName(
                    ArgumentMatchers.anyLong(), ArgumentMatchers.anyLong(), ArgumentMatchers.anyBoolean()))
                    .thenAnswer(invocation -> {
                        // Ends an endless loop. A timeout would not: the static mocks belong to this thread, and the
                        // cleaner ignores an interrupt.
                        Assertions.assertTrue(reads.incrementAndGet() <= 5, "the cleaner reads the same rows again");
                        if (reads.get() == 1) {
                            onFirstRead.run();
                        }
                        long limit = invocation.getArgument(0);
                        long offset = invocation.getArgument(1);
                        boolean isTableColumnStats = invocation.getArgument(2);
                        return (isTableColumnStats ? columnStats : partitionStats).stream()
                                .skip(offset).limit(limit).collect(Collectors.toList());
                    });
            mockedUtil.when(() -> StatisticsUtil.execUpdate(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        if (deletesFail) {
                            throw new Exception("DELETE failed");
                        }
                        // DELETE FROM <table> WHERE <column> IN ('<value>','<value>')
                        String sql = invocation.getArgument(0);
                        new NereidsParser().parseSQL(sql);
                        int column = COLUMNS.indexOf(sql.split(" ")[4]);
                        Set<String> values = Sets.newHashSet(sql.split("'"));
                        (sql.contains(StatisticConstants.PARTITION_STATISTIC_TBL_NAME) ? partitionStats : columnStats)
                                .removeIf(row -> values.contains(row.get(column)));
                        return null;
                    });

            new StatisticsCleaner().clear();
        }
    }
}
