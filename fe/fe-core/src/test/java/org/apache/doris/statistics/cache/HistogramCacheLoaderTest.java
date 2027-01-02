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

package org.apache.doris.statistics.cache;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.common.util.SqlUtils;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.statistics.analysis.AnalysisInfo;
import org.apache.doris.statistics.analysis.AnalysisInfoBuilder;
import org.apache.doris.statistics.analysis.HistogramTask;
import org.apache.doris.statistics.util.DBObjects;
import org.apache.doris.statistics.util.StatisticsUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

class HistogramCacheLoaderTest {

    @Test
    void testDoLoadEscapesColumnName() {
        String injectedCol = "x') OR ('1'='1${tblId}";
        StatisticsCacheKey key = new StatisticsCacheKey(0L, 10L, 20L, -1L, injectedCol);
        HistogramCacheLoader loader = new HistogramCacheLoader();

        List<String> executedSqls = new ArrayList<>();
        try (MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedUtil.when(() -> StatisticsUtil.execStatisticQuery(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        executedSqls.add(invocation.getArgument(0));
                        return Collections.emptyList();
                    });

            loader.doLoad(key);
        }

        Assertions.assertEquals(1, executedSqls.size());
        Assertions.assertTrue(
                executedSqls.get(0).contains("CONCAT('20', '-', -1, '-', '" + StatisticsUtil.escapeSQL(injectedCol)
                        + "')"),
                "Unexpected SQL: " + executedSqls.get(0));
    }

    @Test
    void testHistogramTaskAndLoaderAgreeOnLiteralColumnName() throws Exception {
        String specialCol = "col${tblId}'x";
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        DatabaseIf db = Mockito.mock(DatabaseIf.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(catalog.getId()).thenReturn(0L);
        Mockito.when(db.getId()).thenReturn(10L);
        Mockito.when(db.getFullName()).thenReturn("test_db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getId()).thenReturn(20L);
        Mockito.when(table.getName()).thenReturn("test_tbl");
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(table.getColumn(specialCol)).thenReturn(new Column(specialCol, PrimitiveType.INT));

        Env env = Mockito.mock(Env.class);
        StatisticsCache statsCache = Mockito.mock(StatisticsCache.class);
        Mockito.when(env.getStatisticsCache()).thenReturn(statsCache);

        AnalysisInfo info = new AnalysisInfoBuilder()
                .setCatalogId(0L)
                .setDBId(10L)
                .setTblId(20L)
                .setIndexId(-1L)
                .setColName(specialCol)
                .setAnalysisType(AnalysisInfo.AnalysisType.HISTOGRAM)
                .setAnalysisMethod(AnalysisInfo.AnalysisMethod.FULL)
                .setMaxBucketNum(128)
                .build();

        List<String> writeSqls = new ArrayList<>();
        List<String> readSqls = new ArrayList<>();
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class,
                        Mockito.CALLS_REAL_METHODS)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedUtil.when(() -> StatisticsUtil.convertIdToObjects(0L, 10L, 20L))
                    .thenReturn(new DBObjects(catalog, db, table));
            mockedUtil.when(() -> StatisticsUtil.execUpdate(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        writeSqls.add(invocation.getArgument(0));
                        return null;
                    });
            mockedUtil.when(() -> StatisticsUtil.execStatisticQuery(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        readSqls.add(invocation.getArgument(0));
                        return Collections.emptyList();
                    });

            new HistogramTask(info).doExecute();
            new HistogramCacheLoader().doLoad(new StatisticsCacheKey(0L, 10L, 20L, -1L, specialCol));
        }

        String escapedCol = StatisticsUtil.escapeSQL(specialCol);
        Assertions.assertEquals(1, writeSqls.size());
        Assertions.assertEquals(1, readSqls.size());
        Assertions.assertTrue(writeSqls.get(0).contains("CONCAT(20, '-', -1, '-', '" + escapedCol + "') AS id"),
                writeSqls.get(0));
        Assertions.assertTrue(writeSqls.get(0).contains("'" + escapedCol + "' AS col_id"), writeSqls.get(0));
        Assertions.assertTrue(writeSqls.get(0).contains("HISTOGRAM(" + SqlUtils.getIdentSql(specialCol) + ", 128)"),
                writeSqls.get(0));
        Assertions.assertTrue(readSqls.get(0).contains("CONCAT('20', '-', -1, '-', '" + escapedCol + "')"),
                readSqls.get(0));
    }
}
