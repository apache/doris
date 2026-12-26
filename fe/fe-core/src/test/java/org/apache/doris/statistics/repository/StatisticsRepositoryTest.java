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
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.nereids.trees.plans.commands.AlterColumnStatsCommand;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.cache.StatisticsCache;
import org.apache.doris.statistics.model.StatsType;
import org.apache.doris.statistics.util.DBObjects;
import org.apache.doris.statistics.util.StatisticsUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

class StatisticsRepositoryTest {

    @Test
    void testDropStatisticsEscapesColumnNamesAndPreservesTemplateTokens() throws Exception {
        String injectedCol = "x') OR ('1'='1";
        String backslashAndTokenCol = "a\\b'c${tblId}${partitionCondition}";
        Set<String> cols = new LinkedHashSet<>();
        cols.add(injectedCol);
        cols.add(backslashAndTokenCol);

        List<String> executedSqls = new ArrayList<>();
        try (MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedUtil.when(() -> StatisticsUtil.execUpdate(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        executedSqls.add(invocation.getArgument(0));
                        return null;
                    });

            StatisticsRepository.dropStatistics(0L, 10L, 20L, cols, null);
        }

        Assertions.assertEquals(2, executedSqls.size());
        String expectedIn = "AND col_id IN ('" + StatisticsUtil.escapeSQL(injectedCol) + "','"
                + StatisticsUtil.escapeSQL(backslashAndTokenCol) + "')";
        for (String sql : executedSqls) {
            Assertions.assertTrue(sql.contains(expectedIn), "Unexpected SQL: " + sql);
            Assertions.assertFalse(sql.contains("OR ('1'='1')"), "SQL injection payload was not escaped: " + sql);
        }
    }

    @Test
    void testDropStatisticsEscapesPartitionNamesAndPreservesTemplateTokens() throws Exception {
        String injectedPart = "p1') OR ('1'='1${tblId}";
        Set<String> parts = Collections.singleton(injectedPart);

        List<String> executedSqls = new ArrayList<>();
        try (MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedUtil.when(() -> StatisticsUtil.execUpdate(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        executedSqls.add(invocation.getArgument(0));
                        return null;
                    });

            StatisticsRepository.dropStatistics(0L, 10L, 20L, null, parts);
        }

        Assertions.assertEquals(1, executedSqls.size());
        String sql = executedSqls.get(0);
        Assertions.assertTrue(sql.contains("AND part_name IN ('" + StatisticsUtil.escapeSQL(injectedPart) + "')"),
                "Unexpected SQL: " + sql);
        Assertions.assertFalse(sql.contains("OR ('1'='1"), "SQL injection payload was not escaped: " + sql);
    }

    @Test
    void testAlterColumnStatisticsAndLoadColStatsPreserveEscapedLiteralNames() throws Exception {
        String specialCol = "col${tblId}${min}'\\x";
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(catalog.getId()).thenReturn(0L);
        Mockito.when(db.getId()).thenReturn(10L);
        Mockito.when(table.getId()).thenReturn(20L);
        Mockito.when(table.getBaseIndexId()).thenReturn(20L);
        Mockito.when(table.getColumn(specialCol)).thenReturn(new Column(specialCol, PrimitiveType.INT));

        AlterColumnStatsCommand cmd = Mockito.mock(AlterColumnStatsCommand.class);
        TableNameInfo tableNameInfo = new TableNameInfo("internal", "db", "tbl");
        Mockito.when(cmd.getTableNameInfo()).thenReturn(tableNameInfo);
        Mockito.when(cmd.getPartitionIds()).thenReturn(Collections.emptyList());
        Mockito.when(cmd.getValue(StatsType.ROW_COUNT)).thenReturn("100");
        Mockito.when(cmd.getValue(StatsType.NDV)).thenReturn("10");
        Mockito.when(cmd.getValue(StatsType.NUM_NULLS)).thenReturn("0");
        Mockito.when(cmd.getValue(StatsType.MIN_VALUE)).thenReturn("1");
        Mockito.when(cmd.getValue(StatsType.MAX_VALUE)).thenReturn("100");
        Mockito.when(cmd.getIndexId()).thenReturn(-1L);
        Mockito.when(cmd.getColumnName()).thenReturn(specialCol);

        Env env = Mockito.mock(Env.class);
        StatisticsCache statsCache = Mockito.mock(StatisticsCache.class);
        AnalysisManager analysisManager = Mockito.mock(AnalysisManager.class);
        Mockito.when(env.getStatisticsCache()).thenReturn(statsCache);
        Mockito.when(env.getAnalysisManager()).thenReturn(analysisManager);

        List<String> executedUpdateSqls = new ArrayList<>();
        List<String> executedQuerySqls = new ArrayList<>();
        try (MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class,
                Mockito.CALLS_REAL_METHODS);
                MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedUtil.when(() -> StatisticsUtil.convertTableNameToObjects(tableNameInfo))
                    .thenReturn(new DBObjects(catalog, db, table));
            mockedUtil.when(() -> StatisticsUtil.execUpdate(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        executedUpdateSqls.add(invocation.getArgument(0));
                        return null;
                    });
            mockedUtil.when(() -> StatisticsUtil.execStatisticQuery(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        executedQuerySqls.add(invocation.getArgument(0));
                        return Collections.emptyList();
                    });

            StatisticsRepository.alterColumnStatistics(cmd);
            StatisticsRepository.loadColStats(0L, 10L, 20L, -1L, specialCol);
        }

        Assertions.assertEquals(1, executedUpdateSqls.size());
        Assertions.assertEquals(1, executedQuerySqls.size());
        String expectedEscapedId = StatisticsUtil.escapeSQL("20--1-" + specialCol);
        String expectedEscapedCol = StatisticsUtil.escapeSQL(specialCol);
        String updateSql = executedUpdateSqls.get(0);
        String querySql = executedQuerySqls.get(0);
        Assertions.assertTrue(updateSql.contains("('" + expectedEscapedId + "', 0, 10, 20, '-1','"
                + expectedEscapedCol + "',"), "Unexpected update SQL: " + updateSql);
        Assertions.assertTrue(querySql.contains("WHERE `id` = '" + expectedEscapedId + "'"),
                "Unexpected query SQL: " + querySql);
    }
}
