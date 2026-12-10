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

package org.apache.doris.mtmv;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.sqltest.SqlTestBase;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.SimpleColumnDefinition;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;

public class MTMVPlanUtilTest extends SqlTestBase {
    @Override
    protected void runBeforeAll() throws Exception {
        super.runBeforeAll();
        Config.enable_table_stream = true;
    }

    @Test
    public void testUnsupportedPlanSessionFenceRejectsRefresh() {
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getName()).thenReturn("future_mv");
        ConnectContext previous = ConnectContext.get();
        for (String stamp : Lists.newArrayList(
                Integer.toString(SessionVariable.CURRENT_PLAN_SESSION_VAR_FENCE_VERSION + 1), "malformed", "-1")) {
            Mockito.when(mtmv.getSessionVariables()).thenReturn(Map.of(
                    SessionVariable.TIME_ZONE, "UTC", SessionVariable.PLAN_SESSION_VAR_FENCE_VERSION, stamp));
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> MTMVPlanUtil.createMTMVContext(mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK));
            Assertions.assertTrue(exception.getMessage().contains("newer Doris version"), exception.getMessage());
            Assertions.assertThrows(AnalysisException.class, () -> new MTMVTask(mtmv, null, null).run());
            Assertions.assertSame(previous, ConnectContext.get());
        }
    }

    @Test
    public void testGenerateColumnsBySql() throws Exception {
        createTables(
                "CREATE TABLE IF NOT EXISTS MTMVPlanUtilTestT1 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "AUTO PARTITION BY LIST(`id`)\n"
                        + "(\n"
                        + ")\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\n"
                        + "  \"replication_num\" = \"1\"\n"
                        + ")\n"
        );

        String querySql = "select * from test.T1";
        List<ColumnDefinition> actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(),
                Maps.newHashMap());
        List<ColumnDefinition> expect = Lists.newArrayList(new ColumnDefinition("id", BigIntType.INSTANCE, true),
                new ColumnDefinition("score", BigIntType.INSTANCE, true));
        checkRes(expect, actual);

        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_STORE_ROW_COLUMN, "true");
        actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(), properties);
        expect = Lists.newArrayList(new ColumnDefinition("id", BigIntType.INSTANCE, true),
                new ColumnDefinition("score", BigIntType.INSTANCE, true),
                new ColumnDefinition(Column.ROW_STORE_COL, StringType.INSTANCE, false));
        checkRes(expect, actual);

        querySql = "select T1.id from test.T1 inner join test.T2 on T1.id = T2.id";
        actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(),
                Maps.newHashMap());
        expect = Lists.newArrayList(new ColumnDefinition("id", BigIntType.INSTANCE, true));
        checkRes(expect, actual);

        querySql = "select id,sum(score) from test.T1 group by id";
        actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(),
                Maps.newHashMap());
        expect = Lists.newArrayList(new ColumnDefinition("id", BigIntType.INSTANCE, true),
                new ColumnDefinition("__sum_1", BigIntType.INSTANCE, true));
        checkRes(expect, actual);

        querySql = "select id,sum(score) from test.T1 group by id";
        actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(new SimpleColumnDefinition("id", null),
                        new SimpleColumnDefinition("sum_score", null)),
                Maps.newHashMap());
        expect = Lists.newArrayList(new ColumnDefinition("id", BigIntType.INSTANCE, true),
                new ColumnDefinition("sum_score", BigIntType.INSTANCE, true));
        checkRes(expect, actual);

        querySql = "select * from test.MTMVPlanUtilTestT1";
        actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(),
                Maps.newHashMap());
        expect = Lists.newArrayList(new ColumnDefinition("id", new VarcharType(10), true),
                new ColumnDefinition("score", StringType.INSTANCE, true));
        checkRes(expect, actual);

        querySql = "select score from test.MTMVPlanUtilTestT1";
        actual = MTMVPlanUtil.generateColumnsBySql(querySql, connectContext, null,
                Sets.newHashSet(), Lists.newArrayList(),
                Maps.newHashMap());
        expect = Lists.newArrayList(
                new ColumnDefinition("score", VarcharType.MAX_VARCHAR_TYPE, true));
        checkRes(expect, actual);
    }

    private void checkRes(List<ColumnDefinition> expect, List<ColumnDefinition> actual) {
        Assertions.assertEquals(expect.size(), actual.size());
        for (int i = 0; i < expect.size(); i++) {
            Assertions.assertEquals(expect.get(i).getName(), actual.get(i).getName());
            Assertions.assertEquals(expect.get(i).getType(), actual.get(i).getType());
        }
    }

    @Test
    public void testGetDataType() {
        SlotReference slot = Mockito.mock(SlotReference.class);
        TableIf slotTable = Mockito.mock(TableIf.class);
        Mockito.when(slot.getDataType()).thenReturn(StringType.INSTANCE);
        Mockito.when(slot.isColumnFromTable()).thenReturn(true);
        Mockito.when(slot.getOriginalTable()).thenReturn(Optional.empty());
        Mockito.when(slot.getName()).thenReturn("slot_name");
        // test i=0
        DataType dataType = MTMVPlanUtil.getDataType(slot, 0, connectContext, "pcol", Sets.newHashSet("dcol"));
        Assertions.assertEquals(VarcharType.MAX_VARCHAR_TYPE, dataType);

        // test isColumnFromTable and is not managed table
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("dcol"));
        Assertions.assertEquals(StringType.INSTANCE, dataType);

        // test is partitionCol
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "slot_name", Sets.newHashSet("dcol"));
        Assertions.assertEquals(VarcharType.MAX_VARCHAR_TYPE, dataType);

        // test is partitdistribution Col
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("slot_name"));
        Assertions.assertEquals(VarcharType.MAX_VARCHAR_TYPE, dataType);
        // test managed table
        Mockito.when(slot.getOriginalTable()).thenReturn(Optional.of(slotTable));
        Mockito.when(slotTable.isManagedTable()).thenReturn(true);

        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("slot_name"));
        Assertions.assertEquals(StringType.INSTANCE, dataType);

        // test is not column table
        boolean originalUseMaxLengthOfVarcharInCtas = connectContext.getSessionVariable().useMaxLengthOfVarcharInCtas;
        Mockito.when(slot.getDataType()).thenReturn(new VarcharType(10));
        Mockito.when(slot.isColumnFromTable()).thenReturn(false);
        connectContext.getSessionVariable().useMaxLengthOfVarcharInCtas = true;
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("slot_name"));
        Assertions.assertEquals(VarcharType.MAX_VARCHAR_TYPE, dataType);

        connectContext.getSessionVariable().useMaxLengthOfVarcharInCtas = false;
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("slot_name"));
        Assertions.assertEquals(new VarcharType(10), dataType);

        connectContext.getSessionVariable().useMaxLengthOfVarcharInCtas = originalUseMaxLengthOfVarcharInCtas;

        // test null type
        Mockito.when(slot.getDataType()).thenReturn(NullType.INSTANCE);
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("slot_name"));
        Assertions.assertEquals(TinyIntType.INSTANCE, dataType);

        // test decimal type
        Mockito.when(slot.getDataType()).thenReturn(DecimalV2Type.createDecimalV2Type(1, 1));
        boolean originalEnableDecimalConversion = Config.enable_decimal_conversion;
        Config.enable_decimal_conversion = false;
        dataType = MTMVPlanUtil.getDataType(slot, 1, connectContext, "pcol", Sets.newHashSet("slot_name"));
        Assertions.assertEquals(DecimalV2Type.SYSTEM_DEFAULT, dataType);

        Config.enable_decimal_conversion = originalEnableDecimalConversion;

    }

    @Test
    public void testGenerateColumns() {
        SlotReference slot = Mockito.mock(SlotReference.class);
        Plan plan = Mockito.mock(Plan.class);
        Mockito.when(plan.getOutput()).thenReturn(Lists.newArrayList());
        // test slots is empty
        Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class, () ->
                MTMVPlanUtil.generateColumns(plan, connectContext, null, null, null, null));

        Mockito.when(plan.getOutput()).thenReturn(Lists.newArrayList(slot));

        // test size of slots and SimpleColumnDefinitions is different
        Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class, () ->
                MTMVPlanUtil.generateColumns(plan, connectContext, null, null,
                        Lists.newArrayList(new SimpleColumnDefinition("col1", "c1"),
                                new SimpleColumnDefinition("col2", "c2")), null));

        // test name format
        Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class, () ->
                MTMVPlanUtil.generateColumns(plan, connectContext, null, null,
                        Lists.newArrayList(new SimpleColumnDefinition("", "c1")), null));

        Mockito.when(slot.getDataType()).thenReturn(BigIntType.INSTANCE);
        Mockito.when(slot.nullable()).thenReturn(true);
        Mockito.when(plan.getOutput()).thenReturn(Lists.newArrayList(slot, slot));
        // test repeat col name
        Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class, () ->
                MTMVPlanUtil.generateColumns(plan, connectContext, null, null,
                        Lists.newArrayList(new SimpleColumnDefinition("col1", "c1"),
                                new SimpleColumnDefinition("col1", "c2")), null));
    }

    @Test
    public void testAnalyzeQuerynNonDeterministic() throws Exception {
        String querySql = "select *,now() from test.T1";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.SELF_MANAGE);
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        AnalysisException exception = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class, () -> {
                    MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), mtmvPartitionDefinition,
                            distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                            Optional.empty());
                });
        Assertions.assertTrue(exception.getMessage().contains("nonDeterministic"));
    }

    @Test
    public void testAnalyzeQueryFromTablet() throws Exception {
        String querySql = "select * from test.T1 tablet (20001)";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.SELF_MANAGE);
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        AnalysisException exception = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class, () -> {
                    MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), mtmvPartitionDefinition,
                            distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                            Optional.empty());
                });
        Assertions.assertTrue(exception.getMessage().contains("invalid expression"));
    }

    @Test
    public void testAnalyzeQueryFromTempTable() throws Exception {
        createTables(
                "CREATE TEMPORARY TABLE IF NOT EXISTS temp_t1 (\n"
                        + "    id varchar(10),\n"
                        + "    score String\n"
                        + ")\n"
                        + "DUPLICATE KEY(id)\n"
                        + "AUTO PARTITION BY LIST(`id`)\n"
                        + "(\n"
                        + ")\n"
                        + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                        + "PROPERTIES (\n"
                        + "  \"replication_num\" = \"1\"\n"
                        + ")\n"
        );
        String querySql = "select * from test.temp_t1";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.SELF_MANAGE);
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        AnalysisException exception = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class, () -> {
                    MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), mtmvPartitionDefinition,
                            distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                            Optional.empty());
                });
        Assertions.assertTrue(exception.getMessage().contains("temporary"));
    }

    @Test
    public void testAnalyzeQueryFollowBaseTableFailed() throws Exception {
        String querySql = "select * from test.T4";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.FOLLOW_BASE_TABLE);
        mtmvPartitionDefinition.setPartitionCol("score");
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        AnalysisException exception = Assertions.assertThrows(
                org.apache.doris.nereids.exceptions.AnalysisException.class, () -> {
                    MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), mtmvPartitionDefinition,
                            distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                            Optional.empty());
                });
        Assertions.assertTrue(exception.getMessage().contains("suitable"));
    }

    @Test
    public void testAnalyzeQueryNormal() throws Exception {
        String querySql = "select * from test.T4";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.FOLLOW_BASE_TABLE);
        mtmvPartitionDefinition.setPartitionCol("id");
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        MTMVAnalyzeQueryInfo mtmvAnalyzeQueryInfo = MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(),
                mtmvPartitionDefinition,
                distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan, Optional.empty());
        Assertions.assertTrue(mtmvAnalyzeQueryInfo.getRelation().getBaseTables().size() == 1);
        Assertions.assertTrue(mtmvAnalyzeQueryInfo.getMvPartitionInfo().getRelatedCol().equals("id"));
        Assertions.assertTrue(mtmvAnalyzeQueryInfo.getColumnDefinitions().size() == 2);
    }

    @Test
    public void testCreateMTMVWithAggStateColumn() throws Exception {
        boolean originalEnableAggState = connectContext.getSessionVariable().enableAggState;
        connectContext.getSessionVariable().enableAggState = true;
        connectContext.setThreadLocalInfo();
        try {
            Assertions.assertDoesNotThrow(() -> createMvByNereids(
                    "create materialized view mv_with_agg_state BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                            + "DISTRIBUTED BY RANDOM BUCKETS 1\n"
                            + "PROPERTIES ('replication_num' = '1')\n"
                            + "as select id, sum_union(sum_state(score)) from test.T1 group by id"));
        } finally {
            connectContext.getSessionVariable().enableAggState = originalEnableAggState;
        }
    }

    @Test
    public void testEnsureMTMVQueryUsable() throws Exception {
        createMvByNereids("create materialized view mv1 BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.T4;");
        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv1");
        Assertions.assertDoesNotThrow(
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mtmv,
                        MTMVPlanUtil.createMTMVContext(mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
    }

    /**
     * The effective creation zone of an EXPR-partitioned MTMV must be derived from the analyzed base
     * partition column, not from the MTMV output columns: an aliased definition projects only
     * date_trunc(ts, 'day') AS day_ts, so the source column name (ts) is not among the outputs and its
     * TIMESTAMPTZ type would never be seen there. A raw TIMESTAMPTZ slot partition (FOLLOW_BASE_TABLE) and
     * a DATETIME base partition column keep the creation zone.
     */
    @Test
    public void testUsesUtcTimeStampTzPartitionFromBaseColumn() {
        BaseTableInfo tableInfo = Mockito.mock(BaseTableInfo.class);
        MTMVRelatedTableIf relatedTable = Mockito.mock(MTMVRelatedTableIf.class);
        MTMVPartitionInfo partitionInfo = Mockito.mock(MTMVPartitionInfo.class);
        Mockito.when(partitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.EXPR);
        Mockito.when(partitionInfo.getPctInfos())
                .thenReturn(Lists.newArrayList(new BaseColInfo("ts", tableInfo)));

        try (MockedStatic<MTMVUtil> mtmvUtil = Mockito.mockStatic(MTMVUtil.class);
                MockedStatic<MvccUtil> mvccUtil = Mockito.mockStatic(MvccUtil.class)) {
            mtmvUtil.when(() -> MTMVUtil.getRelatedTable(tableInfo)).thenReturn(relatedTable);
            mvccUtil.when(() -> MvccUtil.getSnapshotFromContext(relatedTable)).thenReturn(Optional.empty());

            // a TIMESTAMPTZ base partition column makes the UTC-aligned boundaries effective for the MV
            Mockito.when(relatedTable.getPartitionColumns(Optional.empty())).thenReturn(
                    Lists.newArrayList(new Column("ts", ScalarType.createTimeStampTzType(6))));
            Assertions.assertTrue(MTMVPlanUtil.usesUtcTimeStampTzPartition(partitionInfo));

            // a DATETIME base partition column does not need the UTC normalization
            Mockito.when(relatedTable.getPartitionColumns(Optional.empty())).thenReturn(
                    Lists.newArrayList(new Column("ts", ScalarType.createDatetimeV2Type(6))));
            Assertions.assertFalse(MTMVPlanUtil.usesUtcTimeStampTzPartition(partitionInfo));

            // a raw TIMESTAMPTZ slot partition is not an EXPR partition: the stored instant is zone
            // independent, so the creation zone must be preserved
            Mockito.when(partitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);
            Assertions.assertFalse(MTMVPlanUtil.usesUtcTimeStampTzPartition(partitionInfo));
            Assertions.assertFalse(MTMVPlanUtil.usesUtcTimeStampTzPartition(null));
        }
    }

    @Test
    public void testEnsureMTMVQueryUsableRejectsChangedViewEncoding() throws Exception {
        for (String policy : new String[] {"false", "true"}) {
            createTables("CREATE TABLE refresh_encoding_" + policy
                    + "(k INT,v VARIANT<PROPERTIES('variant_enable_nested_group'='false')>) "
                    + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 "
                    + "PROPERTIES('replication_num'='1','variant_escape_dots_in_keys'='" + policy + "')");
        }
        createView("CREATE VIEW refresh_encoding_view AS SELECT k,v FROM refresh_encoding_false");
        createMvByNereids("CREATE MATERIALIZED VIEW refresh_encoding_mv "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL DISTRIBUTED BY HASH(k) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1') AS SELECT k,v FROM refresh_encoding_view");
        MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog().getDbOrAnalysisException("test")
                .getTableOrAnalysisException("refresh_encoding_mv");
        Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mtmv,
                MTMVPlanUtil.createMTMVContext(mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        executeSql("ALTER VIEW refresh_encoding_view AS SELECT k,v FROM refresh_encoding_true");
        JobException error = Assertions.assertThrows(JobException.class,
                () -> MTMVPlanUtil.ensureMTMVQueryUsable(mtmv,
                        MTMVPlanUtil.createMTMVContext(mtmv,
                                MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE)));
        Assertions.assertTrue(error.getMessage().contains(
                "async MV must use the same value of variant_escape_dots_in_keys"), error.getMessage());
    }

    @Test
    public void testAnalyzeQueryIvmAnalyzeModeSetsRewriteContext() throws Exception {
        String querySql = "select * from test.T4";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.FOLLOW_BASE_TABLE);
        mtmvPartitionDefinition.setPartitionCol("id");
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        StatementContext statementContext = new StatementContext(connectContext, null);
        connectContext.setStatementContext(statementContext);

        MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), mtmvPartitionDefinition,
                distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                Optional.empty());
        Assertions.assertTrue(statementContext.getIvmRewriteContext().isEmpty());

        MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), mtmvPartitionDefinition,
                distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                Optional.of(IvmRewriteContext.create("test_mtmv")));
        Assertions.assertTrue(statementContext.getIvmRewriteContext().orElseThrow().isCreate());
    }

    @Test
    public void testAnalyzeQuerySetsExcludedTriggerTablesForNonIvm() throws Exception {
        String querySql = "select * from test.T4";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.FOLLOW_BASE_TABLE);
        mtmvPartitionDefinition.setPartitionCol("id");
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        StatementContext statementContext = new StatementContext(connectContext, null);
        connectContext.setStatementContext(statementContext);
        Map<String, String> mvProperties = Maps.newHashMap();
        mvProperties.put(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES, "test.T4");

        MTMVPlanUtil.analyzeQuery(connectContext, mvProperties, mtmvPartitionDefinition,
                distributionDescriptor, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan,
                Optional.empty());

        Assertions.assertTrue(statementContext.getIvmRewriteContext().isEmpty());
        Assertions.assertEquals(Sets.newHashSet(new TableNameInfo("test.T4")),
                statementContext.getExcludedTriggerTables());
    }

    @Test
    public void testAnalyzeQueryIvmAddsMowHiddenColumns() throws Exception {
        String querySql = "select id from test.T4";
        MTMVPartitionDefinition mtmvPartitionDefinition = new MTMVPartitionDefinition();
        mtmvPartitionDefinition.setPartitionType(MTMVPartitionType.SELF_MANAGE);
        DistributionDescriptor distributionDescriptor = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        StatementBase parsedStmt = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        // The property CREATE reads to build an MV on the unique-key model; this test describes that
        // model's hidden columns.
        Map<String, String> mvProperties = Maps.newHashMap();
        mvProperties.put(PropertyAnalyzer.PROPERTIES_IVM_FORCE_MOW, "true");
        MTMVAnalyzeQueryInfo queryInfo = MTMVPlanUtil.analyzeQuery(connectContext, mvProperties,
                mtmvPartitionDefinition, distributionDescriptor, null, Maps.newHashMap(),
                Lists.newArrayList(), logicalPlan, Optional.of(IvmRewriteContext.create("test_mtmv")));
        List<String> columnNames = queryInfo.getColumnDefinitions().stream()
                .map(ColumnDefinition::getName)
                .collect(java.util.stream.Collectors.toList());

        Assertions.assertTrue(columnNames.contains(Column.IVM_ROW_ID_COL));
        Assertions.assertTrue(columnNames.contains(Column.DELETE_SIGN));
        if (Config.enable_hidden_version_column_by_default) {
            Assertions.assertTrue(columnNames.contains(Column.VERSION_COL));
        }
        Assertions.assertEquals(Boolean.toString(Config.enable_skip_bitmap_column_by_default),
                queryInfo.getProperties().get(PropertyAnalyzer.ENABLE_UNIQUE_KEY_SKIP_BITMAP_COLUMN));
    }

    @Test
    public void testAnalyzeQueryWithSqlDoesNotMutateMtmvProperties() throws Exception {
        createMvByNereids("create materialized view mv_ivm_analyze_query_props "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1') \n"
                + "as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_ivm_analyze_query_props");
        Assertions.assertNull(
                mtmv.getTableProperty().getProperties().get(PropertyAnalyzer.ENABLE_UNIQUE_KEY_SKIP_BITMAP_COLUMN));

        MTMVPlanUtil.analyzeQueryWithSql(mtmv,
                MTMVPlanUtil.createMTMVContext(mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE),
                Optional.of(IvmRewriteContext.normalize(mtmv)));

        Assertions.assertNull(
                mtmv.getTableProperty().getProperties().get(PropertyAnalyzer.ENABLE_UNIQUE_KEY_SKIP_BITMAP_COLUMN));
    }

    @Test
    public void testEnsureMTMVQueryUsableEnableIvmRewriteByRefreshMethod() throws Exception {
        createMvByNereids("create materialized view mv_auto_refresh BUILD DEFERRED REFRESH AUTO ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.T4;");
        createMvByNereids("create materialized view mv_incremental_refresh "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV autoMtmv = (MTMV) db.getTableOrAnalysisException("mv_auto_refresh");
        MTMV incrementalMtmv = (MTMV) db.getTableOrAnalysisException("mv_incremental_refresh");

        ConnectContext autoCtx = MTMVPlanUtil.createMTMVContext(autoMtmv,
                MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE);
        Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(autoMtmv, autoCtx));
        Assertions.assertTrue(autoCtx.getStatementContext().getIvmRewriteContext().orElseThrow().isNormalize());

        ConnectContext incrementalCtx = MTMVPlanUtil.createMTMVContext(incrementalMtmv,
                MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE);
        Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(incrementalMtmv, incrementalCtx));
        Assertions.assertTrue(incrementalCtx.getStatementContext().getIvmRewriteContext().orElseThrow().isNormalize());
    }

    @Test
    public void testEnsureMTMVQueryUsableWithChangelogHiddenColumns() throws Exception {
        // A table created with changelog carries hidden columns its query never produces:
        // __DORIS_COMMIT_TSO_COL__ for merge-on-write unique keys, plus __DORIS_ROW_LSN_COL__ for
        // duplicate keys. InternalCatalog#createOlapTable adds them while the table is built, so an
        // MV that enables changelog itself ends up with them in its physical schema.
        // ensureMTMVQueryUsable re-derives the schema from the query and compares the two
        // (checkColumnIfChange), so the analyzed column list has to carry them too -- otherwise
        // every refresh of such an MV fails with a spurious "column length not equals".
        createTableWithChangelog("CREATE TABLE IF NOT EXISTS changelog_schema_base (\n"
                + "    k1 int,\n"
                + "    v1 int\n"
                + ")\n"
                + "DUPLICATE KEY(k1)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true')\n");

        boolean originalEnableFeatureChangelog = Config.enable_feature_changelog;
        try {
            Config.enable_feature_changelog = true;
            createMvByNereids("create materialized view changelog_schema_ivm "
                    + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                    + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                    + "        PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1', 'changelog.enable' = 'true') \n"
                    + "        as select k1, v1 from test.changelog_schema_base;");
            createMvByNereids("create materialized view changelog_schema_dup "
                    + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                    + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                    + "        PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true') \n"
                    + "        as select k1, v1 from test.changelog_schema_base;");
            // The same incremental MV without the property, over the same append-only base table: the detail
            // model, which is a DUP table, so it carries the row lsns its own changelog writes as well.
            createMvByNereids("create materialized view changelog_schema_detail "
                    + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                    + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                    + "        PROPERTIES ('replication_num' = '1', 'changelog.enable' = 'true') \n"
                    + "        as select k1, v1 from test.changelog_schema_base;");
        } finally {
            Config.enable_feature_changelog = originalEnableFeatureChangelog;
        }
        createMvByNereids("create materialized view changelog_schema_plain "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select k1, v1 from test.changelog_schema_base;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV ivmMv = (MTMV) db.getTableOrAnalysisException("changelog_schema_ivm");
        MTMV dupMv = (MTMV) db.getTableOrAnalysisException("changelog_schema_dup");
        MTMV detailMv = (MTMV) db.getTableOrAnalysisException("changelog_schema_detail");
        MTMV plainMv = (MTMV) db.getTableOrAnalysisException("changelog_schema_plain");

        Assertions.assertTrue(ivmMv.isIvmUniqueKeysTable());
        Assertions.assertEquals(Lists.newArrayList(Column.COMMIT_TSO_COL), changelogHiddenColumns(ivmMv));
        Assertions.assertEquals(Lists.newArrayList(Column.COMMIT_TSO_COL, Column.ROW_LSN_COL),
                changelogHiddenColumns(dupMv));
        Assertions.assertTrue(detailMv.isIvmAppendOnlyDupTable());
        Assertions.assertEquals(Lists.newArrayList(Column.COMMIT_TSO_COL, Column.ROW_LSN_COL),
                changelogHiddenColumns(detailMv));
        Assertions.assertTrue(changelogHiddenColumns(plainMv).isEmpty());

        for (MTMV mtmv : Lists.newArrayList(ivmMv, dupMv, detailMv, plainMv)) {
            ConnectContext ctx = MTMVPlanUtil.createMTMVContext(mtmv,
                    MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE);
            Assertions.assertDoesNotThrow(() -> MTMVPlanUtil.ensureMTMVQueryUsable(mtmv, ctx),
                    "analyzed schema must match the physical schema of " + mtmv.getName());
        }
    }

    private static List<String> changelogHiddenColumns(MTMV mtmv) {
        List<String> hidden = Lists.newArrayList();
        for (Column column : mtmv.getBaseSchema(true)) {
            if (column.getName().equalsIgnoreCase(Column.COMMIT_TSO_COL)
                    || column.getName().equalsIgnoreCase(Column.ROW_LSN_COL)) {
                hidden.add(column.getName().toUpperCase());
            }
        }
        return hidden;
    }

    @Test
    public void testEnsureMTMVQueryAnalyzeFailed() throws Exception {
        createTable("CREATE TABLE IF NOT EXISTS analyze_faild_t_partition (\n"
                + "    id bigint not null,\n"
                + "    score bigint\n"
                + ")\n"
                + "DUPLICATE KEY(id)\n"
                + "AUTO PARTITION BY LIST(`score`)\n"
                + "(\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\"\n"
                + ")\n");
        createTable("CREATE TABLE IF NOT EXISTS analyze_faild_t_not_partition (\n"
                + "    id bigint not null,\n"
                + "    score bigint\n"
                + ")\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\"\n"
                + ")\n");
        createView("create view analyze_faild_v1 as select * from test.analyze_faild_t_partition");

        createMvByNereids("create materialized view analyze_faild_mv1 BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        PARTITION BY (score)\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.analyze_faild_v1;");
        dropView("drop view analyze_faild_v1");
        createView("create view analyze_faild_v1 as select * from test.analyze_faild_t_not_partition");
        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("analyze_faild_mv1");
        JobException exception = Assertions.assertThrows(
                org.apache.doris.job.exception.JobException.class, () -> {
                    MTMVPlanUtil.ensureMTMVQueryUsable(mtmv,
                            MTMVPlanUtil.createMTMVContext(mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE));
                });
        Assertions.assertTrue(exception.getMessage().contains("suitable"));
    }

    @Test
    public void testEnsureMTMVQueryNotEqual() throws Exception {
        createTable("CREATE TABLE IF NOT EXISTS t_partition1 (\n"
                + "    id bigint not null,\n"
                + "    score bigint\n"
                + ")\n"
                + "DUPLICATE KEY(id)\n"
                + "AUTO PARTITION BY LIST(`score`)\n"
                + "(\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\"\n"
                + ")\n");
        createTable("CREATE TABLE IF NOT EXISTS t_partition2 (\n"
                + "    id bigint not null,\n"
                + "    score bigint\n"
                + ")\n"
                + "DUPLICATE KEY(id)\n"
                + "AUTO PARTITION BY LIST(`score`)\n"
                + "(\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\"\n"
                + ")\n");
        createView("create view t_partition1_v1 as select * from test.t_partition1");

        createMvByNereids("create materialized view t_partition1_mv1 BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        PARTITION BY (score)\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.t_partition1_v1;");
        dropView("drop view t_partition1_v1");
        createView("create view t_partition1_v1 as select * from test.t_partition2");
        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("t_partition1_mv1");
        JobException exception = Assertions.assertThrows(
                org.apache.doris.job.exception.JobException.class, () -> {
                    MTMVPlanUtil.ensureMTMVQueryUsable(mtmv,
                            MTMVPlanUtil.createMTMVContext(mtmv, MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE));
                });
        Assertions.assertTrue(exception.getMessage().contains("changed"));
    }

    // Background:
    // IVM (INCREMENTAL) materialized views are internally stored as UNIQUE_KEYS + Merge-On-Write (MOW)
    // tables, while normal (COMPLETE) MVs use DUP_KEYS. The original validateColumns() hardcoded
    // KeysType.DUP_KEYS for all MVs, which caused ColumnDefinition.validate() to set incorrect
    // aggTypeImplicit values for IVM MV columns.
    //
    // What is aggTypeImplicit?
    //   aggTypeImplicit is a boolean field on Column that indicates whether the column's aggregation
    //   type (e.g. NONE, REPLACE) was implicitly assigned by the system rather than explicitly
    //   specified by the user. When aggTypeImplicit=true, the aggregation type is considered an
    //   internal implementation detail and is hidden from user-facing outputs.
    //
    // How aggTypeImplicit is set (in ColumnDefinition.validate()):
    //   - DUP_KEYS value columns           -> aggTypeImplicit = true  (agg type is system-assigned)
    //   - UNIQUE_KEYS + MOW value columns  -> aggTypeImplicit = false (agg type is meaningful)
    //   - UNIQUE_KEYS non-MOW value columns -> aggTypeImplicit = true
    //
    // Where aggTypeImplicit is used downstream:
    //   - Column.toSql() (SHOW CREATE TABLE): when true, the aggregation type is hidden from DDL output
    //   - Column.equals() / equalsForDistribution(): schema comparison includes this field, so a
    //     mismatch causes schema inequality even if the actual aggregation type is the same
    //
    // The fix: derive KeysType from finalEnableMergeOnWrite (true -> UNIQUE_KEYS, false -> DUP_KEYS)
    // so validate() produces the correct aggTypeImplicit for each MV type.

    // IVM MV must be created as UNIQUE_KEYS + MOW internally, regardless of user input
    @Test
    public void testIncrementalMvIsUniqueKeyWithMow() throws Exception {
        createMvByNereids("create materialized view mv_ivm_unique_key "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_ivm_unique_key");

        Assertions.assertEquals(org.apache.doris.catalog.KeysType.UNIQUE_KEYS, mtmv.getKeysType());
        Assertions.assertTrue(mtmv.getEnableUniqueKeyMergeOnWrite());
    }

    // Non-IVM (COMPLETE) MV must use DUP_KEYS — the original default behavior
    @Test
    public void testNonIncrementalMvIsDuplicateKey() throws Exception {
        createMvByNereids("create materialized view mv_non_ivm_dup_key "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_non_ivm_dup_key");

        Assertions.assertEquals(org.apache.doris.catalog.KeysType.DUP_KEYS, mtmv.getKeysType());
    }

    // User key syntax is allowed on IVM MV, but the physical model remains UNIQUE_KEYS + MOW.
    @Test
    public void testIncrementalMvWithUserSpecifiedKeySucceeds() throws Exception {
        createMvByNereids("create materialized view mv_ivm_user_key "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "KEY(id)\n"
                + "        DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "        PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_ivm_user_key");

        Assertions.assertEquals(org.apache.doris.catalog.KeysType.UNIQUE_KEYS, mtmv.getKeysType());
        Assertions.assertTrue(mtmv.getEnableUniqueKeyMergeOnWrite());
        Assertions.assertEquals(Lists.newArrayList("id", Column.IVM_ROW_ID_COL),
                mtmv.getBaseSchema(true).stream()
                        .filter(Column::isKey)
                        .map(Column::getName)
                        .collect(java.util.stream.Collectors.toList()));
    }

    // Async MV grammar keeps DUPLICATE KEY as legacy key-column syntax; IVM still creates UNIQUE_KEYS + MOW.
    @Test
    public void testIncrementalMvWithLegacyDuplicateKeySyntaxUsesIvmUniqueKeys() throws Exception {
        createMvByNereids("create materialized view mv_ivm_user_dup_key "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "DUPLICATE KEY(id)\n"
                + "        DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "        PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_ivm_user_dup_key");

        Assertions.assertEquals(org.apache.doris.catalog.KeysType.UNIQUE_KEYS, mtmv.getKeysType());
        Assertions.assertTrue(mtmv.getEnableUniqueKeyMergeOnWrite());
    }

    // IVM value columns must have aggTypeImplicit=false (UNIQUE_KEYS+MOW behavior)
    // Before the fix, validateColumns() used DUP_KEYS which incorrectly set aggTypeImplicit=true
    @Test
    public void testIncrementalMvColumnAggTypeNotImplicit() throws Exception {
        createMvByNereids("create materialized view mv_ivm_agg_type "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_ivm_agg_type");

        // UNIQUE_KEYS + MOW columns should have aggTypeImplicit = false
        for (Column col : mtmv.getBaseSchema()) {
            if (!col.isKey() && !col.getName().startsWith("__")) {
                Assertions.assertFalse(col.isAggregationTypeImplicit(),
                        "IVM non-key column '" + col.getName() + "' should have aggTypeImplicit=false");
            }
        }
    }

    // Counterpart: non-IVM MV value columns must have aggTypeImplicit=true (DUP_KEYS behavior)
    @Test
    public void testNonIncrementalMvColumnAggTypeImplicit() throws Exception {
        createMvByNereids("create materialized view mv_non_ivm_agg_type "
                + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_non_ivm_agg_type");

        // DUP_KEYS columns should have aggTypeImplicit = true
        for (Column col : mtmv.getBaseSchema()) {
            if (!col.isKey()) {
                Assertions.assertTrue(col.isAggregationTypeImplicit(),
                        "Non-IVM non-key column '" + col.getName() + "' should have aggTypeImplicit=true");
            }
        }
    }

    // IVM adds a hidden __ivm_row_id column for row-level tracking. Verify it exists in full schema
    // but is invisible to users via getBaseSchema(false)
    @Test
    public void testIncrementalMvRowIdHiddenFromUserSchema() throws Exception {
        createMvByNereids("create materialized view mv_ivm_rowid_check "
                + "BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL\n"
                + "        DISTRIBUTED BY RANDOM BUCKETS 1\n"
                + "        PROPERTIES ('ivm_force_mow' = 'true', 'replication_num' = '1') \n"
                + "        as select * from test.T4;");

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        MTMV mtmv = (MTMV) db.getTableOrAnalysisException("mv_ivm_rowid_check");

        // Full schema (including hidden columns) should contain the IVM row-id column
        List<Column> fullSchema = mtmv.getBaseSchema(true);
        boolean hasRowId = fullSchema.stream()
                .anyMatch(c -> Column.IVM_ROW_ID_COL.equals(c.getName()));
        Assertions.assertTrue(hasRowId,
                "Full schema should contain hidden IVM row-id column");

        // Visible (user) schema should NOT contain the IVM row-id column
        List<Column> visibleSchema = mtmv.getBaseSchema(false);
        boolean visibleHasRowId = visibleSchema.stream()
                .anyMatch(c -> Column.IVM_ROW_ID_COL.equals(c.getName()));
        Assertions.assertFalse(visibleHasRowId,
                "Visible schema should not expose IVM row-id column to user");
    }
}
