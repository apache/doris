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

package org.apache.doris.statistics.util;

import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.TimeStampNsLiteral;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalDatabase;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.analysis.ColStatsMeta;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStorageType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class StatisticsUtilTest {
    @Test
    void testSpatialStatisticsEligibility() {
        for (String crs : new String[] {"OGC:CRS84", "EPSG:3857", "projjson:my_crs"}) {
            Assertions.assertTrue(StatisticsUtil.isUnsupportedType(ScalarType.createGeometryType(crs)));
            for (String algorithm : new String[] {"spherical", "vincenty", "thomas", "andoyer", "karney"}) {
                Assertions.assertTrue(StatisticsUtil.isUnsupportedType(
                        ScalarType.createGeographyType(crs, algorithm)));
            }
        }
        Assertions.assertFalse(StatisticsUtil.isUnsupportedType(Type.INT));
        Assertions.assertFalse(StatisticsUtil.isUnsupportedType(Type.STRING));
        Assertions.assertTrue(StatisticsUtil.isUnsupportedType(Type.ARRAY));
        Assertions.assertTrue(StatisticsUtil.isUnsupportedType(Type.JSONB));
    }

    @Test
    void testStatisticsScannerConcurrencyQueryOptions() {
        int previousMaxScanners = Config.statistics_sql_max_scanners_concurrency;
        int previousMaxFileScanners = Config.statistics_sql_max_file_scanners_concurrency;
        SessionVariable globalDefaults = VariableMgr.getDefaultSessionVariable();
        int previousGlobalMaxScanners = globalDefaults.getMaxScannersConcurrency();
        int previousGlobalMaxFileScanners = globalDefaults.maxFileScannersConcurrency;
        long previousSelectLimit = globalDefaults.getSqlSelectLimit();
        long previousOrderLimit = globalDefaults.getDefaultOrderByLimit();

        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(catalogMgr.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(catalog);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            globalDefaults.setMaxScannersConcurrency(6);
            globalDefaults.maxFileScannersConcurrency = 12;
            globalDefaults.setSqlSelectLimit(1);
            globalDefaults.setDefaultOrderByLimit(1);

            try (AutoCloseConnectContext context = StatisticsUtil.buildConnectContext(false)) {
                TQueryOptions options = context.connectContext.getSessionVariable().toThrift();
                Assertions.assertEquals(1, options.getMaxScannersConcurrency());
                Assertions.assertEquals(1, options.getMaxFileScannersConcurrency());
                Assertions.assertEquals(-1, context.connectContext.getSessionVariable().getSqlSelectLimit());
                Assertions.assertEquals(-1, context.connectContext.getSessionVariable().getDefaultOrderByLimit());
            }

            Config.statistics_sql_max_scanners_concurrency = 0;
            Config.statistics_sql_max_file_scanners_concurrency = 7;

            try (AutoCloseConnectContext context = StatisticsUtil.buildConnectContext(false)) {
                TQueryOptions options = context.connectContext.getSessionVariable().toThrift();
                Assertions.assertEquals(6, options.getMaxScannersConcurrency());
                Assertions.assertEquals(7, options.getMaxFileScannersConcurrency());
            }

            Config.statistics_sql_max_scanners_concurrency = 2;
            Config.statistics_sql_max_file_scanners_concurrency = 0;
            try (AutoCloseConnectContext context = StatisticsUtil.buildConnectContext(false)) {
                TQueryOptions options = context.connectContext.getSessionVariable().toThrift();
                Assertions.assertEquals(2, options.getMaxScannersConcurrency());
                Assertions.assertEquals(12, options.getMaxFileScannersConcurrency());
            }

            SessionVariable ordinaryQueryVariables = VariableMgr.newSessionVariable();
            Assertions.assertEquals(6, ordinaryQueryVariables.getMaxScannersConcurrency());
            Assertions.assertEquals(12, ordinaryQueryVariables.maxFileScannersConcurrency);
            Assertions.assertEquals(1, ordinaryQueryVariables.getSqlSelectLimit());
            Assertions.assertEquals(1, ordinaryQueryVariables.getDefaultOrderByLimit());
        } finally {
            Config.statistics_sql_max_scanners_concurrency = previousMaxScanners;
            Config.statistics_sql_max_file_scanners_concurrency = previousMaxFileScanners;
            globalDefaults.setMaxScannersConcurrency(previousGlobalMaxScanners);
            globalDefaults.maxFileScannersConcurrency = previousGlobalMaxFileScanners;
            globalDefaults.setSqlSelectLimit(previousSelectLimit < 0 ? Long.MAX_VALUE : previousSelectLimit);
            globalDefaults.setDefaultOrderByLimit(previousOrderLimit);
        }
    }

    @Test
    void testTimestampNsStatisticsValues() throws AnalysisException {
        String minValue = "1677-09-21 00:12:43.145224192";
        String negativeEpochValue = "1969-12-31 23:59:59.999999999";
        String oneSecondBeforeEpochValue = "1969-12-31 23:59:59.000000000";
        String epochValue = "1970-01-01 00:00:00.000000000";
        String maxValue = "2262-04-11 23:47:16.854775807";

        LiteralExpr minLiteral = StatisticsUtil.readableValue(Type.TIMESTAMP_NS, minValue);
        LiteralExpr negativeEpochLiteral = StatisticsUtil.readableValue(Type.TIMESTAMP_NS, negativeEpochValue);
        LiteralExpr maxLiteral = StatisticsUtil.readableValue(Type.TIMESTAMP_NS, maxValue);
        Assertions.assertInstanceOf(TimeStampNsLiteral.class, minLiteral);
        Assertions.assertInstanceOf(TimeStampNsLiteral.class, negativeEpochLiteral);
        Assertions.assertInstanceOf(TimeStampNsLiteral.class, maxLiteral);
        Assertions.assertEquals(minValue, minLiteral.getStringValue());
        Assertions.assertEquals(-1L, negativeEpochLiteral.getRealValue());
        Assertions.assertEquals(maxValue, maxLiteral.getStringValue());

        double min = StatisticsUtil.convertToDouble(Type.TIMESTAMP_NS, minValue);
        double oneSecondBeforeEpoch = StatisticsUtil.convertToDouble(Type.TIMESTAMP_NS, oneSecondBeforeEpochValue);
        double epoch = StatisticsUtil.convertToDouble(Type.TIMESTAMP_NS, epochValue);
        double max = StatisticsUtil.convertToDouble(Type.TIMESTAMP_NS, maxValue);
        Assertions.assertTrue(min < oneSecondBeforeEpoch);
        Assertions.assertTrue(oneSecondBeforeEpoch < epoch);
        Assertions.assertTrue(epoch < max);
    }

    @Test
    void testConvertToDouble() {
        try {
            //test DATE
            double date1 = StatisticsUtil.convertToDouble(Type.DATE, "1990-01-01");
            double date2 = StatisticsUtil.convertToDouble(Type.DATE, "1990-01-02");
            double date3 = StatisticsUtil.convertToDouble(Type.DATE, "1990-01-03");
            Assertions.assertTrue(date2 > date1);
            Assertions.assertTrue(date3 > date2);
            //test DATEV2
            date1 = StatisticsUtil.convertToDouble(Type.DATEV2, "1990-01-01");
            date2 = StatisticsUtil.convertToDouble(Type.DATEV2, "1990-01-02");
            date3 = StatisticsUtil.convertToDouble(Type.DATEV2, "1990-01-03");
            Assertions.assertTrue(date2 > date1);
            Assertions.assertTrue(date3 > date2);

            //test CHAR
            double str1 = StatisticsUtil.convertToDouble(Type.CHAR, "aaa");
            double str2 = StatisticsUtil.convertToDouble(Type.CHAR, "aab");
            double str3 = StatisticsUtil.convertToDouble(Type.CHAR, "abb");
            Assertions.assertTrue(str1 < str2);
            Assertions.assertTrue(str2 < str3);
            double str4 = StatisticsUtil.convertToDouble(Type.CHAR, "abbccdde");
            double str5 = StatisticsUtil.convertToDouble(Type.CHAR, "abbccddee");
            Assertions.assertTrue(str4 > str3);
            //we only count first 8 char, tailing chars are ignored
            Assertions.assertEquals(str4, str5);
            //test VARCHAR
            str1 = StatisticsUtil.convertToDouble(Type.VARCHAR, "aaa");
            str2 = StatisticsUtil.convertToDouble(Type.VARCHAR, "aab");
            str3 = StatisticsUtil.convertToDouble(Type.VARCHAR, "abb");
            Assertions.assertTrue(str1 < str2);
            Assertions.assertTrue(str2 < str3);
            str4 = StatisticsUtil.convertToDouble(Type.VARCHAR, "abbccdde");
            str5 = StatisticsUtil.convertToDouble(Type.VARCHAR, "abbccddee");
            Assertions.assertTrue(str4 > str3);
            //we only count first 8 char, tailing chars are ignored
            Assertions.assertEquals(str4, str5);

        } catch (AnalysisException e) {
            Assertions.fail();
        }
    }

    @Test
    void testInAnalyzeTime1() {
        try (MockedStatic<StatisticsUtil> ms = Mockito.mockStatic(StatisticsUtil.class, Mockito.CALLS_REAL_METHODS)) {
            SessionVariable sessionVariable = new SessionVariable();
            sessionVariable.autoAnalyzeStartTime = "00:00:00";
            sessionVariable.autoAnalyzeEndTime = "02:00:00";
            ms.when(() -> StatisticsUtil.findConfigFromGlobalSessionVar(Mockito.anyString()))
                    .thenReturn(sessionVariable);
            DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss");
            String now = "01:00:00";
            Assertions.assertTrue(StatisticsUtil.inAnalyzeTime(LocalTime.parse(now, timeFormatter)));
            now = "13:00:00";
            Assertions.assertFalse(StatisticsUtil.inAnalyzeTime(LocalTime.parse(now, timeFormatter)));
        }
    }

    @Test
    void testInAnalyzeTime2() {
        try (MockedStatic<StatisticsUtil> ms = Mockito.mockStatic(StatisticsUtil.class, Mockito.CALLS_REAL_METHODS)) {
            SessionVariable sessionVariable = new SessionVariable();
            sessionVariable.autoAnalyzeStartTime = "00:00:00";
            sessionVariable.autoAnalyzeEndTime = "23:00:00";
            ms.when(() -> StatisticsUtil.findConfigFromGlobalSessionVar(Mockito.anyString()))
                    .thenReturn(sessionVariable);
            DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss");
            String now = "15:00:00";
            Assertions.assertTrue(StatisticsUtil.inAnalyzeTime(LocalTime.parse(now, timeFormatter)));
            now = "23:30:00";
            Assertions.assertFalse(StatisticsUtil.inAnalyzeTime(LocalTime.parse(now, timeFormatter)));
        }
    }

    @Test
    void testEscape() {
        // \'"
        String origin = "\\'\"";
        // \\''""
        Assertions.assertEquals("\\\\''\"", StatisticsUtil.escapeSQL(origin));
    }

    @Test
    void testNeedAnalyzeColumn() throws DdlException {
        Column column = new Column("testColumn", PrimitiveType.INT);
        List<Column> schema = new ArrayList<>();
        schema.add(column);
        OlapTable realTable = new OlapTable(200, "testTable", schema, null, null, null);
        OlapTable table = Mockito.spy(realTable);
        PluginDrivenExternalCatalog externalCatalog = new PluginDrivenExternalCatalog(1, "name", "resource",
                new HashMap<>(), "", null);
        PluginDrivenExternalDatabase externalDatabase = new PluginDrivenExternalDatabase(externalCatalog, 1L,
                "dbName", "dbName");
        // Test olap table auto analyze disabled.
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_AUTO_ANALYZE_POLICY, "disable");
        table.setTableProperty(new TableProperty(properties));
        Assertions.assertFalse(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));
        table.setTableProperty(null);
        InternalCatalog catalog1 = Mockito.mock(InternalCatalog.class);
        Database db1 = Mockito.mock(Database.class);
        Mockito.when(db1.getId()).thenReturn(100L);
        Mockito.when(table.getDatabase()).thenReturn(db1);
        Mockito.when(db1.getCatalog()).thenReturn(catalog1);
        Mockito.when(catalog1.getId()).thenReturn(0L);

        // Test auto analyze catalog disabled.
        PluginDrivenExternalTable hmsTable = Mockito.spy(new PluginDrivenExternalTable(1, "name", "name",
                externalCatalog, externalDatabase) {
            @Override
            protected synchronized void makeSureInitialized() { }
        });
        Assertions.assertFalse(StatisticsUtil.needAnalyzeColumn(hmsTable, Pair.of("index", column.getName())));

        // Test catalog auto analyze enabled.
        Env mockEnv = Mockito.mock(Env.class);
        AnalysisManager mockAnalysisManager = Mockito.mock(AnalysisManager.class);
        Mockito.when(mockEnv.getAnalysisManager()).thenReturn(mockAnalysisManager);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(mockEnv);
            envStatic.when(Env::getServingEnv).thenReturn(mockEnv);

            Mockito.when(mockAnalysisManager.findTableStatsStatus(Mockito.anyLong())).thenReturn(null);
            externalCatalog.getCatalogProperty().addProperty(ExternalCatalog.ENABLE_AUTO_ANALYZE, "true");
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test external table auto analyze enabled.
            externalCatalog.getCatalogProperty().addProperty(ExternalCatalog.ENABLE_AUTO_ANALYZE, "false");
            PluginDrivenExternalTable hmsTable1 = Mockito.spy(new PluginDrivenExternalTable(1, "name", "name",
                    externalCatalog, externalDatabase) {
                @Override
                protected synchronized void makeSureInitialized() { }
            });
            externalCatalog.setAutoAnalyzePolicy("dbName", "name", "enable");
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(hmsTable1, Pair.of("index", column.getName())));

            // Test table stats meta is null.
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test user injected flag is set.
            TableStatsMeta tableMeta = Mockito.spy(new TableStatsMeta());
            tableMeta.userInjected = true;
            Mockito.when(mockAnalysisManager.findTableStatsStatus(Mockito.anyLong())).thenReturn(tableMeta);
            Assertions.assertFalse(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test column meta is null.
            tableMeta.userInjected = false;
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            Mockito.doReturn(new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 0, 0, 0, null))
                    .when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());

            // Test not supported external table type.
            PluginDrivenExternalCatalog pluginCatalog = new PluginDrivenExternalCatalog(1, "name", "resource",
                    new HashMap<>(), "", null);
            PluginDrivenExternalDatabase pluginDatabase = new PluginDrivenExternalDatabase(pluginCatalog, 1, "jdbcdb",
                    "jdbcdb");
            PluginDrivenExternalTable pluginTable = Mockito.spy(new PluginDrivenExternalTable(1, "jdbctable",
                    "jdbctable", pluginCatalog, pluginDatabase) {
                @Override
                protected synchronized void makeSureInitialized() { }
            });
            Assertions.assertFalse(StatisticsUtil.needAnalyzeColumn(pluginTable, Pair.of("index", column.getName())));

            // Test partition first load.
            tableMeta.partitionChanged.set(true);
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test empty table to non-empty table.
            Mockito.doReturn(100L).when(table).getRowCount();
            tableMeta.partitionChanged.set(false);
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test non-empty table to empty table.
            Mockito.doReturn(0L).when(table).getRowCount();
            Mockito.doReturn(new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 100, 0, 0, null))
                    .when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());
            tableMeta.partitionChanged.set(false);
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test table still empty.
            Mockito.doReturn(new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 0, 0, 0, null))
                    .when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());
            tableMeta.partitionChanged.set(false);
            Assertions.assertFalse(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test row count changed more than threshold.
            Mockito.doReturn(1000L).when(table).getRowCount();
            Mockito.doReturn(new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 500, 0, 0, null))
                    .when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());
            tableMeta.partitionChanged.set(false);
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test row count changed more than threshold.
            Mockito.doReturn(111L).when(table).getRowCount();
            Mockito.doReturn(new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 100, 80, 0, null))
                    .when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());
            tableMeta.partitionChanged.set(false);
            tableMeta.updatedRows.set(80);
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test update rows changed more than threshold
            Mockito.doReturn(101L).when(table).getRowCount();
            tableMeta.partitionChanged.set(false);
            tableMeta.updatedRows.set(91);
            Assertions.assertTrue(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));

            // Test row count and update rows changed less than threshold
            Mockito.doReturn(100L).when(table).getRowCount();
            tableMeta.partitionChanged.set(false);
            tableMeta.updatedRows.set(85);
            Assertions.assertFalse(StatisticsUtil.needAnalyzeColumn(table, Pair.of("index", column.getName())));
        }
    }

    @Test
    void testLongTimeNoAnalyze() {
        Column column = new Column("testColumn", PrimitiveType.INT);
        List<Column> schema = new ArrayList<>();
        schema.add(column);
        OlapTable table = Mockito.spy(new OlapTable(200, "testTable", schema, null, null, null));

        // Test column is null
        Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, null, 0));

        // Test table auto analyze is disabled.
        Mockito.doReturn(false).when(table).autoAnalyzeEnabled();
        Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 0));
        Mockito.doReturn(true).when(table).autoAnalyzeEnabled();

        // Test external table
        PluginDrivenExternalCatalog externalCatalog = new PluginDrivenExternalCatalog(1, "name", "resource",
                new HashMap<>(), "", null);
        PluginDrivenExternalDatabase externalDatabase = new PluginDrivenExternalDatabase(externalCatalog, 1L,
                "dbName", "dbName");
        PluginDrivenExternalTable externalTable = Mockito.spy(new PluginDrivenExternalTable(0, "name", "name",
                externalCatalog, externalDatabase) {
            @Override
            protected synchronized void makeSureInitialized() { }
        });
        Mockito.doReturn(true).when(externalTable).autoAnalyzeEnabled();
        Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(externalTable, Pair.of("index", column.getName()), 0));

        // Mock Env.getServingEnv().getAnalysisManager() for remaining tests
        Env mockEnv = Mockito.mock(Env.class);
        AnalysisManager mockAnalysisManager = Mockito.mock(AnalysisManager.class);
        Mockito.when(mockEnv.getAnalysisManager()).thenReturn(mockAnalysisManager);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getServingEnv).thenReturn(mockEnv);

            // Test table stats meta is null.
            Mockito.when(mockAnalysisManager.findTableStatsStatus(Mockito.anyLong())).thenReturn(null);
            Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 0));

            // Test column stats meta is null
            TableStatsMeta tableMeta = Mockito.spy(new TableStatsMeta());
            Mockito.when(mockAnalysisManager.findTableStatsStatus(Mockito.anyLong())).thenReturn(tableMeta);
            Mockito.doReturn(null).when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());
            Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 0));
            Mockito.doReturn(new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 100, 0, 0, null))
                    .when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());

            // Test table stats is user injected
            tableMeta.userInjected = true;
            Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 0));
            tableMeta.userInjected = false;

            // Test Config.auto_analyze_interval_seconds == 0
            Config.auto_analyze_interval_seconds = 0;
            Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 0));

            // Test column analyzed within the time interval
            Config.auto_analyze_interval_seconds = 86400;
            Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 0));

            // Test column hasn't analyzed for longer than time interval, but version and row count doesn't change
            Mockito.doAnswer(inv -> {
                ColStatsMeta ret = new ColStatsMeta(System.currentTimeMillis(), null, null, null, 0, 100, 20, 10, null);
                try {
                    Thread.sleep(1500);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
                return ret;
            }).when(tableMeta).findColumnStatsMeta(Mockito.anyString(), Mockito.anyString());
            Mockito.doReturn(100L).when(table).getRowCount();
            Config.auto_analyze_interval_seconds = 1;
            Assertions.assertFalse(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 10));

            // Test column hasn't analyzed for longer than time interval, and version change
            Assertions.assertTrue(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 11));

            // Test column hasn't analyzed for longer than time interval, and row count change
            Mockito.doReturn(101L).when(table).getRowCount();
            Assertions.assertTrue(StatisticsUtil.isLongTimeColumn(table, Pair.of("index", column.getName()), 10));
        }
    }

    @Test
    void testCanCollectColumn() {
        Column column = new Column("testColumn", Type.INT, true, null, null, "");
        List<Column> schema = new ArrayList<>();
        schema.add(column);
        OlapTable table = Mockito.spy(new OlapTable(200, "testTable", schema, KeysType.AGG_KEYS, null, null));

        // Test full analyze always return true;
        Assertions.assertTrue(StatisticsUtil.canCollectColumn(column, table, false, 1));

        // Test null table return true;
        Assertions.assertTrue(StatisticsUtil.canCollectColumn(column, null, true, 1));

        // Test external table always return true;
        PluginDrivenExternalCatalog externalCatalog = new PluginDrivenExternalCatalog(1, "name", "resource",
                new HashMap<>(), "", null);
        PluginDrivenExternalDatabase externalDatabase = new PluginDrivenExternalDatabase(externalCatalog, 1L,
                "dbName", "dbName");
        PluginDrivenExternalTable hmsTable = new PluginDrivenExternalTable(1, "name", "name", externalCatalog,
                externalDatabase);
        Assertions.assertTrue(StatisticsUtil.canCollectColumn(column, hmsTable, true, 1));

        // Test agg key return true;
        MaterializedIndexMeta meta = new MaterializedIndexMeta(1L, schema, 1, 1, (short) 1, TStorageType.COLUMN, KeysType.AGG_KEYS, null);
        Mockito.doReturn(meta).when(table).getIndexMetaByIndexId(Mockito.anyLong());
        Assertions.assertTrue(StatisticsUtil.canCollectColumn(column, table, true, 1));

        // Test agg value return false
        column = new Column("testColumn", Type.INT, false, null, null, "");
        Assertions.assertFalse(StatisticsUtil.canCollectColumn(column, table, true, 1));

        // Test unique mor value column return false
        MaterializedIndexMeta meta1 = new MaterializedIndexMeta(1L, schema, 1, 1, (short) 1, TStorageType.COLUMN, KeysType.UNIQUE_KEYS, null);
        Mockito.doReturn(meta1).when(table).getIndexMetaByIndexId(Mockito.anyLong());
        Mockito.doReturn(false).when(table).isUniqKeyMergeOnWrite();
        Assertions.assertFalse(StatisticsUtil.canCollectColumn(column, table, true, 1));

        // Test unique mor key column return true
        column = new Column("testColumn", Type.INT, true, null, null, "");
        Assertions.assertTrue(StatisticsUtil.canCollectColumn(column, table, true, 1));

    }

    @Test
    void testGetHotValues() {
        Assertions.assertNull(StatisticsUtil.getHotValues(null, Type.INT));
        Assertions.assertNull(StatisticsUtil.getHotValues("null", Type.INT));
        Assertions.assertTrue(StatisticsUtil.getHotValues("", Type.INT).isEmpty());

        String value1 = "1234 :0.35 ;222 :0.34";
        Map<Literal, Float> hotValues = StatisticsUtil.getHotValues(value1, Type.INT);
        Map<Literal, Float> hotValuesAfterFilter = StatisticsUtil.getHotValuesWithOriginalThreshold(hotValues, 100);
        Assertions.assertEquals(2, hotValuesAfterFilter.size());

        int i = 0;
        for (Map.Entry<Literal, Float> entry : hotValues.entrySet()) {
            if (i == 0) {
                Assertions.assertEquals("1234", entry.getKey().getStringValue());
                Assertions.assertEquals("0.35", entry.getValue().toString());
                i++;
            } else {
                Assertions.assertEquals("222", entry.getKey().getStringValue());
                Assertions.assertEquals("0.34", entry.getValue().toString());
            }
        }

        String value2 = "1234 :0.34";
        hotValues = StatisticsUtil.getHotValues(value2, Type.INT);
        hotValuesAfterFilter = StatisticsUtil.getHotValuesWithOriginalThreshold(hotValues, 100);
        Assertions.assertEquals(1, hotValues.size());

        for (Map.Entry<Literal, Float> entry : hotValues.entrySet()) {
            Assertions.assertEquals("1234", entry.getKey().getStringValue());
            Assertions.assertEquals("0.34", entry.getValue().toString());
        }
    }

    @Test
    public void testGetOlapTableVersion() throws RpcException {
        Assertions.assertEquals(0, StatisticsUtil.getOlapTableVersion(null));
        OlapTable ot = Mockito.mock(OlapTable.class);
        Mockito.when(ot.getVisibleVersion()).thenReturn(100L);
        Assertions.assertEquals(100, StatisticsUtil.getOlapTableVersion(ot));
        Mockito.when(ot.getVisibleVersion()).thenThrow(new RpcException("", ""));
        Assertions.assertEquals(0, StatisticsUtil.getOlapTableVersion(ot));
    }
}
