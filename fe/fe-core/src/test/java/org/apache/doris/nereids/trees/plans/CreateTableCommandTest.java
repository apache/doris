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

package org.apache.doris.nereids.trees.plans;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToExprNameVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.PartitionDesc;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.stream.BaseTableStream;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;
import org.apache.doris.common.ConfigException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CreateMaterializedViewCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.FileType;
import org.apache.doris.nereids.types.GeometryType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class CreateTableCommandTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        connectContext.setDatabase("test");
    }

    @Override
    public void createTable(String sql) throws Exception {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(plan instanceof CreateTableCommand);
        ((CreateTableCommand) plan).run(connectContext, null);
    }

    private <T extends Throwable> void checkThrow(Class<T> exception, String msg, Executable executable) {
        Assertions.assertThrows(exception, executable, msg);
    }

    private <T extends Throwable> void checkThrow(Class<T> exception, Executable executable) {
        Assertions.assertThrows(exception, executable);
    }

    private static String getShowCreateTableDdl(OlapTable table) {
        List<String> createTableStmt = new ArrayList<>();
        Env.getDdlStmt(table, createTableStmt, null, null, false, true, -1L);
        return createTableStmt.get(0);
    }

    @Test
    public void testDuplicateCreateTable() throws Exception {
        // test
        Env env = Env.getCurrentEnv();
        String sql = "create table if not exists test.tbl1_colocate\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                + "distributed by hash(k2) buckets 1\n"
                + "properties('replication_num' = '1','colocate_with'='test'); ";
        createTable(sql);
        Set<Long> tabletIdSetAfterCreateFirstTable = env.getTabletInvertedIndex().getReplicaMetaTable().rowKeySet();
        Set<Long> colocateTableIdBeforeCreateFirstTable = env.getColocateTableIndex().getTable2Group().keySet();
        Assertions.assertTrue(colocateTableIdBeforeCreateFirstTable.size() > 0);
        Assertions.assertTrue(tabletIdSetAfterCreateFirstTable.size() > 0);

        createTable(sql);
        // check whether tablet is cleared after duplicate create table
        Set<Long> tabletIdSetAfterDuplicateCreateTable1 = env.getTabletInvertedIndex().getReplicaMetaTable()
                .rowKeySet();
        Set<Long> tabletIdSetAfterDuplicateCreateTable2 = env.getTabletInvertedIndex().getBackingReplicaMetaTable()
                .columnKeySet();
        Set<Long> tabletIdSetAfterDuplicateCreateTable3 = env.getTabletInvertedIndex().getTabletMetaMap().keySet();

        Assertions.assertEquals(tabletIdSetAfterCreateFirstTable, tabletIdSetAfterDuplicateCreateTable1);
        Assertions.assertEquals(tabletIdSetAfterCreateFirstTable, tabletIdSetAfterDuplicateCreateTable2);
        Assertions.assertEquals(tabletIdSetAfterCreateFirstTable, tabletIdSetAfterDuplicateCreateTable3);

        // check whether table id is cleared from colocate group after duplicate create table
        Set<Long> colocateTableIdAfterCreateFirstTable = env.getColocateTableIndex().getTable2Group().keySet();
        Assertions.assertEquals(colocateTableIdBeforeCreateFirstTable, colocateTableIdAfterCreateFirstTable);
    }

    @Test
    public void testNormal() throws DdlException, ConfigException {
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.tbl1\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); "));

        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl2\n" + "(k1 int, k2 int)\n"
                + "duplicate key(k1)\n" + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); "));

        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.tbl3\n" + "(k1 varchar(40), k2 int)\n" + "duplicate key(k1)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1');"));

        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.tbl4\n" + "(k1 varchar(40), k2 int, v1 int sum)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1');"));

        Assertions.assertDoesNotThrow(() -> createTable(
                "create table test.tbl5\n" + "(k1 varchar(40), k2 int, v1 int sum)\n" + "aggregate key(k1,k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1');"));

        Assertions.assertDoesNotThrow(() -> createTable(
                "create table test.tbl6\n" + "(k1 varchar(40), k2 int, k3 int)\n" + "duplicate key(k1, k2, k3)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1');"));

        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl7\n" + "(k1 varchar(40), k2 int)\n"
                + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1');"));

        ConfigBase.setMutableConfig("disable_storage_medium_check", "true");
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tb7(key1 int, key2 varchar(10)) \n"
                + "distributed by hash(key1) buckets 1 properties('replication_num' = '1', 'storage_medium' = 'ssd');"));

        Assertions.assertDoesNotThrow(() -> createTable("create table test.compression1(key1 int, key2 varchar(10)) \n"
                + "distributed by hash(key1) buckets 1 \n"
                + "properties('replication_num' = '1', 'compression' = 'lz4f');"));

        Assertions.assertDoesNotThrow(() -> createTable("create table test.compression2(key1 int, key2 varchar(10)) \n"
                + "distributed by hash(key1) buckets 1 \n"
                + "properties('replication_num' = '1', 'compression' = 'snappy');"));

        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.tbl8\n" + "(k1 varchar(40), k2 int, v1 int)\n"
                        + "unique key(k1, k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                        + "'function_column.sequence_type' = 'int');"));

        /*
         * create table with list partition
         */
        // single partition column with single key
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl9\n"
                + "(k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int)\n"
                + "partition by list(k1)\n"
                + "(\n"
                + "partition p1 values in (\"1\"),\n"
                + "partition p2 values in (\"2\")\n"
                + ")\n"
                + "distributed by hash(k2) buckets 1\n"
                + "properties('replication_num' = '1');"));

        // single partition column with multi keys
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl10\n"
                + "(k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int)\n"
                + "partition by list(k1)\n"
                + "(\n"
                + "partition p1 values in (\"1\", \"3\", \"5\"),\n"
                + "partition p2 values in (\"2\", \"4\", \"6\"),\n"
                + "partition p3 values in (\"7\", \"8\")\n"
                + ")\n"
                + "distributed by hash(k2) buckets 1\n"
                + "properties('replication_num' = '1');"));

        // multi partition columns with single key
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl11\n"
                + "(k1 int not null, k2 varchar(128) not null, k3 int, v1 int, v2 int)\n"
                + "partition by list(k1, k2)\n"
                + "(\n"
                + "partition p1 values in ((\"1\", \"beijing\")),\n"
                + "partition p2 values in ((\"2\", \"beijing\"))\n"
                + ")\n"
                + "distributed by hash(k2) buckets 1\n"
                + "properties('replication_num' = '1');"));

        // multi partition columns with multi keys
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl12\n"
                + "(k1 int not null, k2 varchar(128) not null, k3 int, v1 int, v2 int)\n"
                + "partition by list(k1, k2)\n"
                + "(\n"
                + "partition p1 values in ((\"1\", \"beijing\"), (\"1\", \"shanghai\")),\n"
                + "partition p2 values in ((\"2\", \"beijing\"), (\"2\", \"shanghai\")),\n"
                + "partition p3 values in ((\"3\", \"tianjin\"))\n"
                + ")\n"
                + "distributed by hash(k2) buckets 1\n"
                + "properties('replication_num' = '1');"));

        // table with sequence col
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl13\n"
                + "(k1 varchar(40), k2 int, v1 int)\n"
                + "unique key(k1, k2)\n"
                + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                + "'function_column.sequence_col' = 'v1');"));

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
        OlapTable tbl6 = (OlapTable) db.getTableOrDdlException("tbl6");
        Assertions.assertTrue(tbl6.getColumn("k1").isKey());
        Assertions.assertTrue(tbl6.getColumn("k2").isKey());
        Assertions.assertTrue(tbl6.getColumn("k3").isKey());

        OlapTable tbl7 = (OlapTable) db.getTableOrDdlException("tbl7");
        Assertions.assertTrue(tbl7.getColumn("k1").isKey());
        Assertions.assertFalse(tbl7.getColumn("k2").isKey());
        Assertions.assertSame(tbl7.getColumn("k2").getAggregationType(), AggregateType.NONE);

        OlapTable tbl8 = (OlapTable) db.getTableOrDdlException("tbl8");
        Assertions.assertTrue(tbl8.getColumn("k1").isKey());
        Assertions.assertTrue(tbl8.getColumn("k2").isKey());
        Assertions.assertFalse(tbl8.getColumn("v1").isKey());
        Assertions.assertSame(tbl8.getColumn(Column.SEQUENCE_COL).getAggregationType(), AggregateType.NONE);

        OlapTable tbl13 = (OlapTable) db.getTableOrDdlException("tbl13");
        Assertions.assertSame(tbl13.getColumn(Column.SEQUENCE_COL).getAggregationType(), AggregateType.NONE);
        Assertions.assertSame(tbl13.getColumn(Column.SEQUENCE_COL).getType(), Type.INT);
        Assertions.assertEquals(tbl13.getSequenceMapCol(), "v1");
    }

    @Test
    public void testPartitionInvertedIndexStorageFormatRejectedInLocalMode() {
        String originDeployMode = Config.deploy_mode;
        String originCloudUniqueId = Config.cloud_unique_id;
        try {
            Config.deploy_mode = "local";
            Config.cloud_unique_id = "";
            AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                    () -> createTable("create table test.partition_inverted_index_storage_format_local\n"
                            + "(k1 int, v1 varchar(10))\n"
                            + "duplicate key(k1)\n"
                            + "distributed by hash(k1) buckets 1\n"
                            + "properties('replication_num' = '1', "
                            + "'partition.inverted_index_storage_format' = 'SNII')"));
            Assertions.assertTrue(exception.getMessage().contains("only supported in cloud mode"));
        } finally {
            Config.deploy_mode = originDeployMode;
            Config.cloud_unique_id = originCloudUniqueId;
        }
    }

    @Test
    public void testValuesIndexUsesEffectivePartitionFormat() {
        String previousDeployMode = Config.deploy_mode;
        String previousCloudUniqueId = Config.cloud_unique_id;
        boolean previousRollout = Config.enable_partition_inverted_index_storage_format_rollout;
        try {
            Config.deploy_mode = "cloud";
            Config.cloud_unique_id = "values-format-test";
            Config.enable_partition_inverted_index_storage_format_rollout = true;
            for (String format : List.of("V2", "V3")) {
                CreateTableCommand command = (CreateTableCommand) new NereidsParser().parseSingle(
                        "CREATE TABLE test.values_partition_format (id INT, v VARIANT, "
                                + "INDEX values_idx(v) USING INVERTED PROPERTIES "
                                + "('variant_index_scope'='values','parser'='english')) "
                                + "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES "
                                + "('replication_num'='1','inverted_index_storage_format'='SNII',"
                                + "'partition.inverted_index_storage_format'='" + format + "')");
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> command.getCreateTableInfo().validate(connectContext));
                Assertions.assertTrue(error.getMessage().contains(
                        "VARIANT values index requires inverted_index_storage_format=SNII"));
            }
        } finally {
            Config.deploy_mode = previousDeployMode;
            Config.cloud_unique_id = previousCloudUniqueId;
            Config.enable_partition_inverted_index_storage_format_rollout = previousRollout;
        }
    }

    @Test
    public void testCreateRowTtlTables() throws Exception {
        createTable("create table test.row_ttl_dup (k int, event_time datetimev2(6), v int) "
                + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event_time', "
                + "'function_column.ttl'='1 day', 'function_column.ttl_time_zone'='UTC')");
        createTable("create table test.row_ttl_mow (k int, event_time datetimev2(6), v int) "
                + "unique key(k) distributed by hash(k) buckets 1 properties("
                + "'replication_num'='1', 'enable_unique_key_merge_on_write'='true', "
                + "'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event_time', 'function_column.ttl'='2h', "
                + "'function_column.ttl_time_zone'='+08:00')");
        createTable("create table test.row_ttl_mor (k int, event_time datetimev2(6), v int) "
                + "unique key(k) distributed by hash(k) buckets 1 properties("
                + "'replication_num'='1', 'enable_unique_key_merge_on_write'='false', "
                + "'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event_time', 'function_column.ttl'='30', "
                + "'function_column.ttl_time_zone'='-05:30')");
        createTable("create table test.row_ttl_timestamptz (k int, event_time timestamptz(6), v int) "
                + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')");
        createTable("create table test.row_ttl_date (k int, event_date date, v int) "
                + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event_date', 'function_column.ttl'='1 day', "
                + "'function_column.ttl_time_zone'='Z')");
        createTable("create table test.row_ttl_quoted_col (k int, `event\"time` datetimev2(6), v int) "
                + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                + "'function_column.ttl_col'='event\"time', 'function_column.ttl'='1 day', "
                + "'function_column.ttl_time_zone'='+08:00')");
        createTable("create table test.row_ttl_plain (k int, v int) "
                + "duplicate key(k) distributed by hash(k) buckets 1 "
                + "properties('replication_num'='1', 'function_column.enable_row_ttl'='false')");

        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
        OlapTable dup = (OlapTable) db.getTableOrDdlException("row_ttl_dup");
        Assertions.assertTrue(dup.hasRowTtl());
        Assertions.assertFalse(dup.getTtlColumn().isVisible());
        Assertions.assertTrue(dup.getTtlColumn().isAllowNull());
        Assertions.assertEquals(dup.getColumn("event_time").getType(), dup.getTtlColumn().getType());
        Assertions.assertEquals(ScalarType.createDatetimeV2Type(6), dup.getTtlColumn().getType());
        Assertions.assertEquals(AggregateType.NONE, dup.getTtlColumn().getAggregationType());
        Assertions.assertEquals("event_time", dup.getRowTtlCol());
        Assertions.assertEquals(86_400_000_000L, dup.getRowTtlDurationMicros());
        Assertions.assertEquals("86400", dup.getTableProperty().getProperties()
                .get("function_column.ttl"));
        Assertions.assertEquals("+00:00", dup.getTableProperty().getProperties()
                .get("function_column.ttl_time_zone"));
        Assertions.assertEquals(0, dup.getRowTtlTimeZoneOffsetSeconds());
        String dupShowCreate = getShowCreateTableDdl(dup);
        Assertions.assertTrue(dupShowCreate.contains(
                "\"function_column.enable_row_ttl\" = \"true\""));
        Assertions.assertTrue(dupShowCreate.contains(
                "\"function_column.ttl_col\" = \"event_time\""));
        Assertions.assertTrue(dupShowCreate.contains(
                "\"function_column.ttl\" = \"86400\""));
        Assertions.assertTrue(dupShowCreate.contains(
                "\"function_column.ttl_time_zone\" = \"+00:00\""));
        Assertions.assertTrue(dupShowCreate.indexOf("\"function_column.enable_row_ttl\"")
                < dupShowCreate.indexOf("\"function_column.ttl_col\""));
        Assertions.assertTrue(dupShowCreate.indexOf("\"function_column.ttl_col\"")
                < dupShowCreate.indexOf("\"function_column.ttl\""));
        Assertions.assertTrue(dupShowCreate.indexOf("\"function_column.ttl\"")
                < dupShowCreate.indexOf("\"function_column.ttl_time_zone\""));
        // SHOW CREATE must recreate the hidden column from properties without exposing it.
        Assertions.assertFalse(dupShowCreate.contains(Column.TTL_COL));

        String rebuiltCreateTable = dupShowCreate.replace(
                "CREATE TABLE `row_ttl_dup`", "CREATE TABLE `row_ttl_dup_rebuilt`");
        Assertions.assertNotEquals(dupShowCreate, rebuiltCreateTable);
        createTable(rebuiltCreateTable);
        OlapTable rebuilt = (OlapTable) db.getTableOrDdlException("row_ttl_dup_rebuilt");
        Assertions.assertTrue(rebuilt.hasRowTtl());
        Assertions.assertFalse(rebuilt.getTtlColumn().isVisible());
        Assertions.assertEquals(dup.getTtlColumn().getType(), rebuilt.getTtlColumn().getType());
        Assertions.assertEquals(dup.getTtlColumn().getAggregationType(),
                rebuilt.getTtlColumn().getAggregationType());
        Assertions.assertEquals(dup.getRowTtlCol(), rebuilt.getRowTtlCol());
        Assertions.assertEquals(dup.getRowTtlDurationMicros(), rebuilt.getRowTtlDurationMicros());
        Assertions.assertEquals(dup.getRowTtlTimeZoneOffsetSeconds(),
                rebuilt.getRowTtlTimeZoneOffsetSeconds());
        Assertions.assertEquals(rebuiltCreateTable, getShowCreateTableDdl(rebuilt));

        String dupTimeZone = dup.getTableProperty().getProperties().put(
                "function_column.ttl_time_zone", "+15:00");
        try {
            Assertions.assertThrows(IllegalStateException.class, dup::getRowTtlTimeZoneOffsetSeconds);
        } finally {
            dup.getTableProperty().getProperties().put("function_column.ttl_time_zone", dupTimeZone);
        }
        String dupDuration = dup.getTableProperty().getProperties().remove("function_column.ttl");
        try {
            Assertions.assertThrows(IllegalStateException.class, () -> getShowCreateTableDdl(dup));
        } finally {
            dup.getTableProperty().getProperties().put("function_column.ttl", dupDuration);
        }
        DdlException streamException = Assertions.assertThrows(DdlException.class,
                () -> dup.checkAsTableStreamBaseTable(BaseTableStream.StreamScanType.APPEND_ONLY));
        Assertions.assertEquals("CREATE STREAM is not supported on tables with row TTL. Table "
                + dup.getQualifiedName() + ".", streamException.getDetailMessage());
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(dup), OlapTable.class);
        Assertions.assertEquals(dup.getRowTtlDurationMicros(), restored.getRowTtlDurationMicros());
        Assertions.assertEquals(dup.getRowTtlTimeZoneOffsetSeconds(), restored.getRowTtlTimeZoneOffsetSeconds());

        OlapTable mow = (OlapTable) db.getTableOrDdlException("row_ttl_mow");
        Assertions.assertTrue(mow.getEnableUniqueKeyMergeOnWrite());
        Assertions.assertEquals(AggregateType.REPLACE, mow.getTtlColumn().getAggregationType());
        OlapTable mor = (OlapTable) db.getTableOrDdlException("row_ttl_mor");
        Assertions.assertFalse(mor.getEnableUniqueKeyMergeOnWrite());
        Assertions.assertEquals(AggregateType.REPLACE, mor.getTtlColumn().getAggregationType());
        Assertions.assertEquals(-19_800, mor.getRowTtlTimeZoneOffsetSeconds());
        OlapTable timestamptz = (OlapTable) db.getTableOrDdlException("row_ttl_timestamptz");
        Assertions.assertEquals(ScalarType.createTimeStampTzType(6),
                timestamptz.getTtlColumn().getType());
        Assertions.assertEquals("+00:00", timestamptz.getTableProperty().getProperties()
                .get("function_column.ttl_time_zone"));
        Assertions.assertEquals(0, timestamptz.getRowTtlTimeZoneOffsetSeconds());
        String timestamptzShowCreate = getShowCreateTableDdl(timestamptz);
        Assertions.assertTrue(timestamptzShowCreate.contains(
                "\"function_column.ttl_time_zone\" = \"+00:00\""));
        Assertions.assertFalse(timestamptzShowCreate.contains(Column.TTL_COL));
        OlapTable restoredTimestamp = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(timestamptz), OlapTable.class);
        Assertions.assertEquals(0, restoredTimestamp.getRowTtlTimeZoneOffsetSeconds());
        OlapTable date = (OlapTable) db.getTableOrDdlException("row_ttl_date");
        Assertions.assertEquals(date.getColumn("event_date").getType(), date.getTtlColumn().getType());
        OlapTable quotedCol = (OlapTable) db.getTableOrDdlException("row_ttl_quoted_col");
        String quotedColShowCreate = getShowCreateTableDdl(quotedCol);
        Assertions.assertTrue(quotedColShowCreate.contains(
                "\"function_column.ttl_col\" = \"event\"\"time\""));
        String quotedColRebuiltDdl = quotedColShowCreate.replace(
                "CREATE TABLE `row_ttl_quoted_col`", "CREATE TABLE `row_ttl_quoted_col_rebuilt`");
        Assertions.assertNotEquals(quotedColShowCreate, quotedColRebuiltDdl);
        createTable(quotedColRebuiltDdl);
        OlapTable quotedColRebuilt = (OlapTable) db.getTableOrDdlException("row_ttl_quoted_col_rebuilt");
        Assertions.assertEquals(quotedCol.getRowTtlCol(), quotedColRebuilt.getRowTtlCol());
        Assertions.assertEquals(quotedCol.getRowTtlDurationMicros(), quotedColRebuilt.getRowTtlDurationMicros());
        Assertions.assertEquals(quotedCol.getRowTtlTimeZoneOffsetSeconds(),
                quotedColRebuilt.getRowTtlTimeZoneOffsetSeconds());
        Assertions.assertEquals(quotedColRebuiltDdl, getShowCreateTableDdl(quotedColRebuilt));
        OlapTable plain = (OlapTable) db.getTableOrDdlException("row_ttl_plain");
        Assertions.assertFalse(plain.hasRowTtl());
        String plainShowCreate = getShowCreateTableDdl(plain);
        Assertions.assertFalse(plainShowCreate.contains("\"function_column.enable_row_ttl\""));
        Assertions.assertFalse(plainShowCreate.contains("\"function_column.ttl_col\""));
        Assertions.assertFalse(plainShowCreate.contains("\"function_column.ttl\""));
        Assertions.assertFalse(plainShowCreate.contains("\"function_column.ttl_time_zone\""));

        createTable("create table test.row_ttl_direct (k int, v int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                + "'function_column.enable_row_ttl'='true')");
        OlapTable direct = (OlapTable) db.getTableOrDdlException("row_ttl_direct");
        Assertions.assertTrue(direct.isDirectRowTtl());
        Assertions.assertTrue(direct.getTtlColumn().getType().isBigIntType());
        Assertions.assertTrue(direct.getTtlColumn().isAllowNull());
        Assertions.assertEquals(-1, direct.getRowTtlDurationMicros());
        Assertions.assertEquals(0, direct.getRowTtlTimeZoneOffsetSeconds());
        String directDdl = getShowCreateTableDdl(direct);
        createTable(directDdl.replace("`row_ttl_direct`", "`row_ttl_direct_rebuilt`"));
        OlapTable directRebuilt = (OlapTable) db.getTableOrDdlException("row_ttl_direct_rebuilt");
        Assertions.assertTrue(directRebuilt.isDirectRowTtl());
        Assertions.assertTrue(directRebuilt.getTtlColumn().getType().isBigIntType());

        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_agg (k int, event_time datetimev2(6), v int sum) "
                        + "aggregate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', "
                        + "'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_without_switch (k int, event_time datetimev2(6)) "
                        + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.ttl_col'='event_time', "
                        + "'function_column.ttl'='1 day')"));
        checkThrow(Exception.class,
                "function_column.enable_row_ttl must be true when row ttl properties are specified",
                () -> createTable("create table test.row_ttl_legacy_switch "
                        + "(k int, event_time datetimev2(6)) duplicate key(k) "
                        + "distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_missing_col (k int, event_time datetimev2(6)) "
                        + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_missing_ttl (k int, event_time datetimev2(6)) "
                        + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_source_not_exist (k int, v int) "
                        + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_source_key (k int, event_time datetimev2(6), v int) "
                        + "duplicate key(k, event_time) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_source_bad_type (k int, event_time int, v int) "
                        + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, "row ttl column only supports DATE/DATETIME types: event_time",
                () -> createTable("create table test.row_ttl_timestamp_ns_source "
                        + "(k int, event_time timestamp_ns, v int) duplicate key(k) "
                        + "distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day', "
                        + "'function_column.ttl_time_zone'='+00:00')"));
        checkThrow(Exception.class, "row ttl column does not support generated columns: event_time",
                () -> createTable("create table test.row_ttl_generated_source "
                        + "(k int, base_time datetimev2(6), "
                        + "event_time datetimev2(6) generated always as (base_time), v int) "
                        + "duplicate key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day', "
                        + "'function_column.ttl_time_zone'='+08:00')"));
        checkThrow(Exception.class, "function_column.ttl_time_zone is required",
                () -> createTable("create table test.row_ttl_missing_time_zone "
                        + "(k int, event_time datetimev2(6), v int) duplicate key(k) "
                        + "distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')"));
        checkThrow(Exception.class, "must be UTC, Z, or a fixed UTC offset",
                () -> createTable("create table test.row_ttl_invalid_time_zone "
                        + "(k int, event_time datetimev2(6), v int) duplicate key(k) "
                        + "distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day', "
                        + "'function_column.ttl_time_zone'='Asia/Shanghai')"));
        checkThrow(Exception.class, "TIMESTAMPTZ row ttl column only supports +00:00 time zone",
                () -> createTable("create table test.row_ttl_timestamptz_non_utc "
                        + "(k int, event_time timestamptz(6), v int) duplicate key(k) "
                        + "distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day', "
                        + "'function_column.ttl_time_zone'='+08:00')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_sequence_col (k int, event_time datetimev2(6), v int) "
                        + "unique key(k) distributed by hash(k) buckets 1 properties("
                        + "'replication_num'='1', 'function_column.enable_row_ttl'='true', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day', "
                        + "'function_column.sequence_col'='event_time')"));
        checkThrow(Exception.class, () -> createTable(
                "create table test.row_ttl_sequence_mapping (k int, event_time datetimev2(6), "
                        + "sequence_time datetimev2(6), v int) unique key(k) "
                        + "distributed by hash(k) buckets 1 properties('replication_num'='1', "
                        + "'enable_unique_key_merge_on_write'='false', 'function_column.enable_row_ttl'='true', "
                        + "'sequence_mapping.sequence_time'='event_time,v', "
                        + "'function_column.ttl_col'='event_time', 'function_column.ttl'='1 day')"));
    }

    @Test
    public void testAbnormal() throws ConfigException {
        checkThrow(org.apache.doris.common.DdlException.class,
                "Unknown properties: {aa=bb}",
                () -> createTable("create table test.atbl1\n" + "(k1 int, k2 float)\n" + "duplicate key(k1)\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1','aa'='bb'); "));

        checkThrow(org.apache.doris.common.DdlException.class,
                "Floating point type should not be used in distribution column",
                () -> createTable("create table test.atbl1\n" + "(k1 int, k2 float)\n" + "duplicate key(k1)\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); "));

        checkThrow(AnalysisException.class,
                "Floating point type column can not be partition column",
                () -> createTable("create table test.atbl3\n" + "(k1 int, k2 int, k3 float)\n" + "duplicate key(k1)\n"
                        + "partition by range(k3)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); "));

        checkThrow(org.apache.doris.common.DdlException.class,
                "Varchar should not in the middle of short keys",
                () -> createTable("create table test.atbl3\n" + "(k1 varchar(40), k2 int, k3 int)\n"
                        + "duplicate key(k1, k2, k3)\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '1', 'short_key' = '3');"));

        checkThrow(org.apache.doris.common.DdlException.class, "Short key is too large. should less than: 3",
                () -> createTable("create table test.atbl4\n" + "(k1 int, k2 int, k3 int)\n"
                        + "duplicate key(k1, k2, k3)\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '1', 'short_key' = '4');"));

        checkThrow(org.apache.doris.common.DdlException.class,
                "replication num should be less than the number of available backends. replication num is 3, available backend num is 1",
                () -> createTable("create table test.atbl5\n" + "(k1 int, k2 int, k3 int)\n"
                        + "duplicate key(k1, k2, k3)\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '3');"));

        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.atbl6\n" + "(k1 int, k2 int)\n" + "duplicate key(k1)\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1'); "));

        checkThrow(org.apache.doris.common.DdlException.class, "Table 'atbl6' already exists",
                () -> createTable("create table test.atbl6\n" + "(k1 int, k2 int, k3 int)\n"
                        + "duplicate key(k1, k2, k3)\n" + "distributed by hash(k1) buckets 1\n"
                        + "properties('replication_num' = '1');"));

        ConfigBase.setMutableConfig("disable_storage_medium_check", "false");
        checkThrow(org.apache.doris.common.DdlException.class,
                "Failed to find enough backend, please check the replication num,replication tag and storage medium and avail capacity of backends "
                        + "or maybe all be on same host."
                        + Env.getCurrentSystemInfo().getDetailsForCreateReplica(new ReplicaAllocation((short) 1)) + "\n"
                        + "Create failed replications:\n"
                        + "replication tag: {\"location\" : \"default\"}, replication num: 1, storage medium: SSD",
                () -> createTable("create table test.tb7(key1 int, key2 varchar(10)) distributed by hash(key1) \n"
                        + "buckets 1 properties('replication_num' = '1', 'storage_medium' = 'ssd');"));

        checkThrow(org.apache.doris.common.DdlException.class, "sequence column only support UNIQUE_KEYS",
                () -> createTable("create table test.atbl8\n" + "(k1 varchar(40), k2 int, v1 int sum)\n"
                        + "aggregate key(k1, k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                        + "'function_column.sequence_type' = 'int');"));

        checkThrow(org.apache.doris.common.DdlException.class,
                "sequence type only support integer types and date types",
                () -> createTable("create table test.atbl8\n" + "(k1 varchar(40), k2 int, v1 int)\n"
                        + "unique key(k1, k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                        + "'function_column.sequence_type' = 'double');"));

        checkThrow(org.apache.doris.common.DdlException.class, "The sequence_col and sequence_type cannot be set at the same time",
                () -> createTable("create table test.atbl8\n" + "(k1 varchar(40), k2 int, v1 int)\n"
                        + "unique key(k1, k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                        + "'function_column.sequence_type' = 'int', 'function_column.sequence_col' = 'v1');"));

        checkThrow(org.apache.doris.common.DdlException.class, "The specified sequence column[v3] not exists",
                () -> createTable("create table test.atbl8\n" + "(k1 varchar(40), k2 int, v1 int)\n"
                        + "unique key(k1, k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                        + "'function_column.sequence_col' = 'v3');"));

        checkThrow(org.apache.doris.common.DdlException.class, "Sequence type only support integer types and date types",
                () -> createTable("create table test.atbl8\n" + "(k1 varchar(40), k2 int, v1 int)\n"
                        + "unique key(k1, k2)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k2) buckets 1\n" + "properties('replication_num' = '1',\n"
                        + "'function_column.sequence_col' = 'k1');"));

        /*
         * create table with list partition
         */
        // single partition column with single key
        checkThrow(ParseException.class, () -> createTable("create table test.tbl9\n"
                + "(k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int)\n"
                + "partition by list(k1)\n"
                + "(\n"
                + "partition p1 values in (\"1\"),\n"
                + "partition p2 values in ()\n"
                + ")\n"
                + "distributed by hash(k2) buckets 1\n"
                + "properties('replication_num' = '1');"));

        // single partition column with multi keys
        checkThrow(AnalysisException.class,
                "partition key desc list size[2] is not equal to partition column size[1]",
                () -> createTable("create table test.tbl10\n"
                        + "(k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int)\n"
                        + "partition by list(k1)\n"
                        + "(\n"
                        + "partition p1 values in (\"1\", \"3\", \"5\"),\n"
                        + "partition p2 values in (\"2\", \"4\", \"6\"),\n"
                        + "partition p3 values in ((\"7\", \"8\"))\n"
                        + ")\n"
                        + "distributed by hash(k2) buckets 1\n"
                        + "properties('replication_num' = '1');"));

        // multi partition columns with single key
        checkThrow(IllegalArgumentException.class,
                "partition key desc list size[1] is not equal to partition column size[2]",
                () -> createTable("create table test.tbl11\n"
                        + "(k1 int not null, k2 varchar(128) not null, k3 int, v1 int, v2 int)\n"
                        + "partition by list(k1, k2)\n"
                        + "(\n"
                        + "partition p1 values in ((\"1\", \"beijing\")),\n"
                        + "partition p2 values in (\"2\", \"beijing\")\n"
                        + ")\n"
                        + "distributed by hash(k2) buckets 1\n"
                        + "properties('replication_num' = '1');"));

        // multi partition columns with multi keys
        checkThrow(AnalysisException.class,
                "partition key desc list size[3] is not equal to partition column size[2]",
                () -> createTable("create table test.tbl12\n"
                        + "(k1 int not null, k2 varchar(128) not null, k3 int, v1 int, v2 int)\n"
                        + "partition by list(k1, k2)\n"
                        + "(\n"
                        + "partition p1 values in ((\"1\", \"beijing\"), (\"1\", \"shanghai\")),\n"
                        + "partition p2 values in ((\"2\", \"beijing\"), (\"2\", \"shanghai\")),\n"
                        + "partition p3 values in ((\"3\", \"tianjin\", \"3\"))\n"
                        + ")\n"
                        + "distributed by hash(k2) buckets 1\n"
                        + "properties('replication_num' = '1');"));

        // multi partition columns with multi keys
        checkThrow(ParseException.class, () -> createTable("create table test.tbl13\n"
                        + "(k1 int not null, k2 varchar(128) not null, k3 int, v1 int, v2 int)\n"
                        + "partition by list(k1, k2)\n"
                        + "(\n"
                        + "partition p1 values in ((\"1\", \"beijing\"), (\"1\", \"shanghai\")),\n"
                        + "partition p2 values in ((\"2\", \"beijing\"), (\"2\", \"shanghai\")),\n"
                        + "partition p3 values in ()\n"
                        + ")\n"
                        + "distributed by hash(k2) buckets 1\n"
                        + "properties('replication_num' = '1');"));

        /*
         * create table with both list and range partition
         */
        // list contain less than
        checkThrow(AnalysisException.class,
                "partitions types is invalid, expected FIXED or LESS in range partitions and IN in list partitions",
                () -> createTable("CREATE TABLE test.tbl14 (\n"
                        + "    k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int\n"
                        + ")\n"
                        + "PARTITION BY LIST(k1)\n"
                        + "(\n"
                        + "    PARTITION p1 VALUES less than (\"1\"),\n"
                        + "    PARTITION p2 VALUES less than (\"2\"),\n"
                        + "    partition p3 values less than (\"5\")\n"
                        + ")DISTRIBUTED BY HASH(k2) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");"));

        // range contain in
        checkThrow(AnalysisException.class,
                "partitions types is invalid, expected FIXED or LESS in range partitions and IN in list partitions",
                () -> createTable("CREATE TABLE test.tbl15 (\n"
                        + "    k1 int, k2 varchar(128), k3 int, v1 int, v2 int\n"
                        + ")\n"
                        + "PARTITION BY range(k1)\n"
                        + "(\n"
                        + "    PARTITION p1 VALUES in (\"1\"),\n"
                        + "    PARTITION p2 VALUES in (\"2\"),\n"
                        + "    partition p3 values in (\"5\")\n"
                        + ")DISTRIBUTED BY HASH(k2) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");"));

        // list contain both
        checkThrow(AnalysisException.class,
                "partitions types is invalid, expected FIXED or LESS in range partitions and IN in list partitions",
                () -> createTable("CREATE TABLE test.tbl15 (\n"
                        + "    k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int\n"
                        + ")\n"
                        + "PARTITION BY LIST(k1)\n"
                        + "(\n"
                        + "    PARTITION p1 VALUES in (\"1\"),\n"
                        + "    PARTITION p2 VALUES in (\"2\"),\n"
                        + "    partition p3 values less than (\"5\")\n"
                        + ")DISTRIBUTED BY HASH(k2) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");"));

        // range contain both
        checkThrow(AnalysisException.class,
                "partitions types is invalid, expected FIXED or LESS in range partitions and IN in list partitions",
                () -> createTable("CREATE TABLE test.tbl16 (\n"
                        + "    k1 int, k2 varchar(128), k3 int, v1 int, v2 int\n"
                        + ")\n"
                        + "PARTITION BY RANGE(k1)\n"
                        + "(\n"
                        + "    PARTITION p1 VALUES less than (\"1\"),\n"
                        + "    PARTITION p2 VALUES less than (\"2\"),\n"
                        + "    partition p3 values in (\"5\")\n"
                        + ")DISTRIBUTED BY HASH(k2) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");"));

        // range: partition content != partition key type
        checkThrow(org.apache.doris.common.DdlException.class, "Invalid number format: beijing",
                () -> createTable("CREATE TABLE test.tbl17 (\n"
                        + "    k1 int, k2 varchar(128), k3 int, v1 int, v2 int\n"
                        + ")\n"
                        + "PARTITION BY range(k1)\n"
                        + "(\n"
                        + "    PARTITION p1 VALUES less than (\"beijing\"),\n"
                        + "    PARTITION p2 VALUES less than (\"shanghai\"),\n"
                        + "    partition p3 values less than (\"tianjin\")\n"
                        + ")DISTRIBUTED BY HASH(k2) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");"));

        // list: partition content != partition key type
        checkThrow(org.apache.doris.common.DdlException.class, "Invalid number format: beijing",
                () -> createTable("CREATE TABLE test.tbl18 (\n"
                        + "    k1 int not null, k2 varchar(128), k3 int, v1 int, v2 int\n"
                        + ")\n"
                        + "PARTITION BY list(k1)\n"
                        + "(\n"
                        + "    PARTITION p1 VALUES in (\"beijing\"),\n"
                        + "    PARTITION p2 VALUES in (\"shanghai\"),\n"
                        + "    partition p3 values in (\"tianjin\")\n"
                        + ")DISTRIBUTED BY HASH(k2) BUCKETS 10\n"
                        + "PROPERTIES(\"replication_num\" = \"1\");"));

        /*
         * dynamic partition table
         */
        // list partition with dynamic properties
        checkThrow(org.apache.doris.common.DdlException.class, "Only support dynamic partition properties on range partition table",
                () -> createTable("CREATE TABLE test.tbl19\n"
                        + "(\n"
                        + "    k1 DATE not null\n"
                        + ")\n"
                        + "PARTITION BY LIST(k1) ()\n"
                        + "DISTRIBUTED BY HASH(k1)\n"
                        + "PROPERTIES\n"
                        + "(\n"
                        + "    \"dynamic_partition.enable\" = \"true\",\n"
                        + "    \"dynamic_partition.time_unit\" = \"MONTH\",\n"
                        + "    \"dynamic_partition.end\" = \"2\",\n"
                        + "    \"dynamic_partition.prefix\" = \"p\",\n"
                        + "    \"dynamic_partition.buckets\" = \"8\",\n"
                        + "    \"dynamic_partition.start_day_of_month\" = \"3\"\n"
                        + ");\n"));

        // no partition table with dynamic properties
        checkThrow(org.apache.doris.common.DdlException.class, "Only support dynamic partition properties on range partition table",
                () -> createTable("CREATE TABLE test.tbl20\n"
                        + "(\n"
                        + "    k1 DATE\n"
                        + ")\n"
                        + "DISTRIBUTED BY HASH(k1)\n"
                        + "PROPERTIES\n"
                        + "(\n"
                        + "    \"dynamic_partition.enable\" = \"true\",\n"
                        + "    \"dynamic_partition.time_unit\" = \"MONTH\",\n"
                        + "    \"dynamic_partition.end\" = \"2\",\n"
                        + "    \"dynamic_partition.prefix\" = \"p\",\n"
                        + "    \"dynamic_partition.buckets\" = \"8\",\n"
                        + "    \"dynamic_partition.start_day_of_month\" = \"3\"\n"
                        + ");"));

        checkThrow(AnalysisException.class,
                "Create unique keys table should not contain random distribution desc",
                () -> createTable("CREATE TABLE test.tbl21\n"
                        + "(\n"
                        + "  `k1` bigint(20) NULL COMMENT \"\",\n"
                        + "  `k2` largeint(40) NULL COMMENT \"\",\n"
                        + "  `v1` varchar(204) NULL COMMENT \"\",\n"
                        + "  `v2` smallint(6) NULL DEFAULT \"10\" COMMENT \"\"\n"
                        + ") ENGINE=OLAP\n"
                        + "UNIQUE KEY(`k1`, `k2`)\n"
                        + "DISTRIBUTED BY RANDOM BUCKETS 32\n"
                        + "PROPERTIES (\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\"\n"
                        + ");"));

        checkThrow(AnalysisException.class,
                "Create aggregate keys table with value columns of which aggregate type"
                        + " is REPLACE or REPLACE_IF_NOT_NULL should not contain random distribution desc",
                () -> createTable("CREATE TABLE test.tbl22\n"
                        + "(\n"
                        + "  `k1` bigint(20) NULL COMMENT \"\",\n"
                        + "  `k2` largeint(40) NULL COMMENT \"\",\n"
                        + "  `v1` bigint(20) REPLACE NULL COMMENT \"\",\n"
                        + "  `v2` smallint(6) REPLACE_IF_NOT_NULL NULL DEFAULT \"10\" COMMENT \"\"\n"
                        + ") ENGINE=OLAP\n"
                        + "AGGREGATE KEY(`k1`, `k2`)\n"
                        + "DISTRIBUTED BY RANDOM BUCKETS 32\n"
                        + "PROPERTIES (\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\"\n"
                        + ");"));
    }

    @Test
    public void testZOrderTable() {
        // create lexically sort table
        Assertions.assertDoesNotThrow(() -> createTable(
                "create table test.zorder_tbl1\n" + "(k1 varchar(40), k2 int, k3 int)\n" + "duplicate key(k1, k2, k3)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1',"
                        + " 'data_sort.sort_type' = 'lexical');"));

        // create z-order sort table, default col_num
        checkThrow(org.apache.doris.common.AnalysisException.class, "only support lexical method now!",
                () -> createTable(
                        "create table test.zorder_tbl2\n" + "(k1 varchar(40), k2 int, k3 int)\n"
                                + "duplicate key(k1, k2, k3)\n"
                                + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                                + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1',"
                                + " 'data_sort.sort_type' = 'zorder');"));

        // create z-order sort table, define sort_col_num
        checkThrow(org.apache.doris.common.AnalysisException.class, "only support lexical method now!",
                () -> createTable(
                        "create table test.zorder_tbl3\n" + "(k1 varchar(40), k2 int, k3 int)\n"
                                + "duplicate key(k1, k2, k3)\n"
                                + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                                + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1',"
                                + " 'data_sort.sort_type' = 'zorder',"
                                + " 'data_sort.col_num' = '2');"));
        // create z-order sort table, only 1 sort column
        checkThrow(org.apache.doris.common.AnalysisException.class, "only support lexical method now!",
                () -> createTable("create table test.zorder_tbl4\n" + "(k1 varchar(40), k2 int, k3 int)\n"
                        + "duplicate key(k1, k2, k3)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1',"
                        + " 'data_sort.sort_type' = 'zorder',"
                        + " 'data_sort.col_num' = '1');"));
        // create z-order sort table, sort column is empty
        checkThrow(org.apache.doris.common.AnalysisException.class, "only support lexical method now!",
                () -> createTable("create table test.zorder_tbl4\n" + "(k1 varchar(40), k2 int, k3 int)\n"
                        + "duplicate key(k1, k2, k3)\n"
                        + "partition by range(k2)\n" + "(partition p1 values less than(\"10\"))\n"
                        + "distributed by hash(k1) buckets 1\n" + "properties('replication_num' = '1',"
                        + " 'data_sort.sort_type' = 'zorder',"
                        + " 'data_sort.col_num' = '');"));
    }

    @Test
    public void testCreateTableWithArrayType() {
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.table1(k1 INT, k2 Array<int>) duplicate key (k1) "
                        + "distributed by hash(k1) buckets 1 properties('replication_num' = '1');"));
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.table2(k1 INT, k2 Array<Array<int>>) duplicate key (k1) "
                        + "distributed by hash(k1) buckets 1 properties('replication_num' = '1');"));
        Assertions.assertDoesNotThrow(
                () -> createTable("CREATE TABLE test.table3 (\n"
                        + "  `k1` INT(11) NULL COMMENT \"\",\n"
                        + "  `k2` ARRAY<ARRAY<SMALLINT>> NULL COMMENT \"\",\n"
                        + "  `k3` ARRAY<ARRAY<ARRAY<INT(11)>>> NULL COMMENT \"\",\n"
                        + "  `k4` ARRAY<ARRAY<ARRAY<ARRAY<BIGINT>>>> NULL COMMENT \"\",\n"
                        + "  `k5` ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<CHAR>>>>> NULL COMMENT \"\",\n"
                        + "  `k6` ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<VARCHAR(20)>>>>>> NULL COMMENT \"\",\n"
                        + "  `k7` ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<DATE>>>>>>> NULL COMMENT \"\",\n"
                        + "  `k8` ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<DATETIME>>>>>>>> NULL COMMENT \"\",\n"
                        + "  `k11` ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<DECIMAL(20, 6)>>>>>>>>> NULL COMMENT \"\"\n"
                        + ") ENGINE=OLAP\n"
                        + "DUPLICATE KEY(`k1`)\n"
                        + "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n"
                        + "PROPERTIES (\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\"\n"
                        + ");"));
        checkThrow(AnalysisException.class, "Type exceeds the maximum nesting depth of 9",
                () -> createTable("CREATE TABLE test.table4 (\n"
                        + "  `k1` INT(11) NULL COMMENT \"\",\n"
                        + "  `k2` ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<ARRAY<DECIMAL(20, 6)>>>>>>>>>> NULL COMMENT \"\"\n"
                        + ") ENGINE=OLAP\n"
                        + "DUPLICATE KEY(`k1`)\n"
                        + "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n"
                        + "PROPERTIES (\n"
                        + "\"replication_allocation\" = \"tag.location.default: 1\"\n"
                        + ");"));

        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.table5(\n"
                        + "\tk1 int,\n"
                        + "\tv1 array<int>\n"
                        + ") distributed by hash(k1) buckets 1\n"
                        + "properties(\"replication_num\" = \"1\");"));

        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.test_array( \n"
                        + "task_insert_time BIGINT NOT NULL DEFAULT \"0\" COMMENT \"\" , \n"
                        + "task_project ARRAY<VARCHAR(64)>  DEFAULT NULL COMMENT \"\" ,\n"
                        + "route_key DATEV2 NOT NULL COMMENT \"range分区键\"\n"
                        + ") \n"
                        + "DUPLICATE KEY(`task_insert_time`)  \n"
                        + " COMMENT \"\"\n"
                        + "PARTITION BY RANGE(route_key) \n"
                        + "(PARTITION `p202209` VALUES LESS THAN (\"2022-10-01\"),\n"
                        + "PARTITION `p202210` VALUES LESS THAN (\"2022-11-01\"),\n"
                        + "PARTITION `p202211` VALUES LESS THAN (\"2022-12-01\")) \n"
                        + "DISTRIBUTED BY HASH(`task_insert_time` ) BUCKETS 32 \n"
                        + "PROPERTIES\n"
                        + "(\n"
                        + "    \"replication_num\" = \"1\",    \n"
                        + "    \"light_schema_change\" = \"true\"    \n"
                        + ");"));

        checkThrow(AnalysisException.class, "Complex type column can't be partition column: ARRAY<VARCHAR(64)>",
                () -> createTable("create table test.test_array2( \n"
                        + "task_insert_time BIGINT NOT NULL DEFAULT \"0\" COMMENT \"\" , \n"
                        + "task_project ARRAY<VARCHAR(64)>  DEFAULT NULL COMMENT \"\" ,\n"
                        + "route_key DATEV2 NOT NULL COMMENT \"range分区键\"\n"
                        + ") \n"
                        + "DUPLICATE KEY(`task_insert_time`)  \n"
                        + " COMMENT \"\"\n"
                        + "PARTITION BY RANGE(task_project) \n"
                        + "(PARTITION `p202209` VALUES LESS THAN (\"2022-10-01\"),\n"
                        + "PARTITION `p202210` VALUES LESS THAN (\"2022-11-01\"),\n"
                        + "PARTITION `p202211` VALUES LESS THAN (\"2022-12-01\")) \n"
                        + "DISTRIBUTED BY HASH(`task_insert_time` ) BUCKETS 32 \n"
                        + "PROPERTIES\n"
                        + "(\n"
                        + "    \"replication_num\" = \"1\",    \n"
                        + "    \"light_schema_change\" = \"true\"    \n"
                        + ");"));
    }

    @Test
    public void testCreateTableWithMapType() {
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.test_map(k1 INT, k2 Map<int, VARCHAR(20)>) duplicate key (k1) "
                        + "distributed by hash(k1) buckets 1 properties('replication_num' = '1');"));
    }

    @Test
    public void testCreateTableWithComplexMapKey() {
        // MAP<ARRAY<INT>, INT> should be rejected - array key
        checkThrow(AnalysisException.class, "MAP key type must be a primitive type",
                () -> createTable("create table test.test_map_array_key(k1 INT, k2 Map<Array<int>, int>) "
                        + "duplicate key (k1) distributed by hash(k1) buckets 1 "
                        + "properties('replication_num' = '1');"));
        // MAP<MAP<INT, INT>, INT> should be rejected - map key
        checkThrow(AnalysisException.class, "MAP key type must be a primitive type",
                () -> createTable("create table test.test_map_map_key(k1 INT, k2 Map<Map<int,int>, int>) "
                        + "duplicate key (k1) distributed by hash(k1) buckets 1 "
                        + "properties('replication_num' = '1');"));
        // MAP<STRUCT<f1:INT>, INT> should be rejected - struct key
        checkThrow(AnalysisException.class, "MAP key type must be a primitive type",
                () -> createTable("create table test.test_map_struct_key(k1 INT, k2 Map<Struct<f1:int>, int>) "
                        + "duplicate key (k1) distributed by hash(k1) buckets 1 "
                        + "properties('replication_num' = '1');"));
        // MAP<STRING, ARRAY<INT>> should still be accepted - complex value type is OK
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.test_map_complex_value(k1 INT, k2 Map<String, Array<int>>) "
                        + "duplicate key (k1) distributed by hash(k1) buckets 1 "
                        + "properties('replication_num' = '1');"));
    }

    @Test
    public void testCreateTableWithStructType() {
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.test_struct(k1 INT, k2 Struct<f1:int, f2:VARCHAR(20)>) duplicate key (k1) "
                        + "distributed by hash(k1) buckets 1 properties('replication_num' = '1');"));
    }

    @Test
    public void testCreateTableWithInMemory() {
        checkThrow(org.apache.doris.common.AnalysisException.class, "Not support set 'in_memory'='true' now!",
                () -> createTable("create table test.test_inmemory(k1 INT, k2 INT) duplicate key (k1) "
                        + "distributed by hash(k1) buckets 1 properties('replication_num' = '1','in_memory'='true');"));
    }

    @Test
    public void testCreateTableWithStringLen() throws DdlException {
        Assertions.assertDoesNotThrow(
                () -> createTable("create table test.test_strLen(k1 CHAR, k2 CHAR(10), k3 VARCHAR, k4 VARCHAR(10))"
                        + " duplicate key (k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1');"));
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
        OlapTable tb = (OlapTable) db.getTableOrDdlException("test_strLen");
        Assertions.assertEquals(1, tb.getColumn("k1").getStrLen());
        Assertions.assertEquals(10, tb.getColumn("k2").getStrLen());
        Assertions.assertEquals(ScalarType.MAX_VARCHAR_LENGTH, tb.getColumn("k3").getStrLen());
        Assertions.assertEquals(10, tb.getColumn("k4").getStrLen());
    }

    @Test
    public void testCreateTablePartitionForExternalCatalog() {

        PartitionDesc par = null;

        par = getCreateTableStmt("create table tb1 (id int not null, id2 int not null, id3 int not null)"
                + "partition by (id, id3) () distributed by hash (id) properties (\"a\"=\"b\")");
        Assertions.assertEquals("PARTITION BY LIST(`id`, `id3`)\n(\n\n)", par.toSql());

        try {
            getCreateTableStmt("create table tb1 (id int not null, id2 int not null, id3 int not null)"
                    + "partition by (id, func1(id2, 1), func(3,id1), id3) () "
                    + "distributed by hash (id) properties (\"a\"=\"b\")");
        } catch (Exception e) {
            Assertions.assertEquals(
                    "errCode = 2, detailMessage = auto create partition only support slotRef in list partitions. func1(`id2`, '1')",
                    e.getMessage());
        }

        // NOTE: the iceberg DISTRIBUTE BY rejection moved off fe-core into IcebergConnectorMetadata.createTable
        // (SPI cutover); it is covered by fe-connector-iceberg IcebergCreateTableValidationTest.

        // Writing ENGINE=iceberg while sitting in the internal catalog used to be how a test reached the
        // external analysis arm: the nine-name whitelist accepted the name wherever it was written, and the
        // statement only failed at execution. The target catalog now judges the name, so that shortcut is a
        // rejection -- assert it, and exercise the external partition conversion where it actually lives.
        AnalysisException wrongTarget = Assertions.assertThrows(AnalysisException.class,
                () -> getCreateTableStmt("create table tb1 (id int) ENGINE=iceberg properties (\"a\"=\"b\")"));
        Assertions.assertEquals("Engine 'iceberg' does not match catalog 'internal'.", wrongTarget.getMessage());

        par = externalPartitionDesc("create table tb1 (id int not null, id2 int not null, id3 int not null) "
                + "partition by (id, func1(id2, 1), func(3,id1), id3) () properties (\"a\"=\"b\")");
        Assertions.assertEquals(
                "PARTITION BY LIST(`id`, func1(`id2`, '1'), func('3', `id1`), `id3`)\n" + "(\n" + "\n" + ")",
                par.toSql());

        // test with empty partitions
        Assertions.assertNull(
                externalPartitionDesc("create table tb1 (id int) properties (\"a\"=\"b\")"),
                "no partition clause must convert to no partition descriptor");

        // test with multi partitions
        PartitionDesc partitionDesc2 = externalPartitionDesc("create table tb1 (id int) "
                    + "partition by (val, bucket(2, id), par, day(ts), efg(a,b,c)) () properties (\"a\"=\"b\")");
        List<Expr> partitionFields2 = partitionDesc2.getPartitionExprs();
        Assertions.assertEquals(5, partitionFields2.size());

        Expr expr0 = partitionFields2.get(0);
        Assertions.assertInstanceOf(SlotRef.class, expr0);
        Assertions.assertEquals("val", expr0.accept(ExprToExprNameVisitor.INSTANCE, null));

        Expr expr1 = partitionFields2.get(1);
        Assertions.assertInstanceOf(FunctionCallExpr.class, expr1);
        List<Expr> params1 = ((FunctionCallExpr) expr1).getParams().exprs();
        Assertions.assertEquals("bucket", expr1.accept(ExprToExprNameVisitor.INSTANCE, null));
        Assertions.assertEquals(2, params1.size());
        Assertions.assertInstanceOf(StringLiteral.class, params1.get(0));
        Assertions.assertEquals("2", params1.get(0).getStringValue());
        Assertions.assertInstanceOf(SlotRef.class, params1.get(1));
        Assertions.assertEquals("id", params1.get(1).accept(ExprToExprNameVisitor.INSTANCE, null));

        Expr expr2 = partitionFields2.get(2);
        Assertions.assertInstanceOf(SlotRef.class, expr2);
        Assertions.assertEquals("par", expr2.accept(ExprToExprNameVisitor.INSTANCE, null));

        Expr expr3 = partitionFields2.get(3);
        Assertions.assertInstanceOf(FunctionCallExpr.class, expr3);
        List<Expr> params3 = ((FunctionCallExpr) expr3).getParams().exprs();
        Assertions.assertEquals("day", expr3.accept(ExprToExprNameVisitor.INSTANCE, null));
        Assertions.assertEquals(1, params3.size());
        Assertions.assertInstanceOf(SlotRef.class, params3.get(0));
        Assertions.assertEquals("ts", params3.get(0).accept(ExprToExprNameVisitor.INSTANCE, null));

        Expr expr4 = partitionFields2.get(4);
        Assertions.assertInstanceOf(FunctionCallExpr.class, expr4);
        List<Expr> params4 = ((FunctionCallExpr) expr4).getParams().exprs();
        Assertions.assertEquals("efg", expr4.accept(ExprToExprNameVisitor.INSTANCE, null));
        Assertions.assertEquals(3, params4.size());
        Assertions.assertInstanceOf(SlotRef.class, params4.get(0));
        Assertions.assertEquals("a", params4.get(0).accept(ExprToExprNameVisitor.INSTANCE, null));
        Assertions.assertInstanceOf(SlotRef.class, params4.get(1));
        Assertions.assertEquals("b", params4.get(1).accept(ExprToExprNameVisitor.INSTANCE, null));
        Assertions.assertInstanceOf(SlotRef.class, params4.get(2));
        Assertions.assertEquals("c", params4.get(2).accept(ExprToExprNameVisitor.INSTANCE, null));

        Assertions.assertEquals(
                "PARTITION BY LIST(`val`, bucket('2', `id`), `par`, day(`ts`), efg(`a`, `b`, `c`))\n(\n\n)",
                partitionDesc2.toSql());
    }

    /**
     * The partition descriptor an EXTERNAL target produces. Exercised directly rather than through a
     * CREATE TABLE aimed at the internal catalog: {@code isExternal} is now derived from the target catalog,
     * so an engine name can no longer stand in for one.
     */
    private PartitionDesc externalPartitionDesc(String sql) {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(plan instanceof CreateTableCommand);
        CreateTableInfo info = ((CreateTableCommand) plan).getCreateTableInfo();
        return info.getPartitionTableInfo().convertToPartitionDesc(true);
    }

    private PartitionDesc getCreateTableStmt(String sql) {
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertTrue(plan instanceof CreateTableCommand);
        CreateTableInfo createTableInfo = ((CreateTableCommand) plan).getCreateTableInfo();
        createTableInfo.validate(connectContext);
        return createTableInfo.getPartitionDesc();
    }

    // NOTE: testPartitionCheckForHive removed. The hive external partition-column rules (not-all-columns,
    // partition-fields-at-end, order-consistent, partition-key-exists, float/complex/nullable) moved off fe-core
    // PartitionTableInfo.validatePartitionInfo into HiveConnectorMetadata.createTable (SPI cutover), and are now
    // covered by fe-connector-hive HiveCreateTableValidationTest.

    @Test
    public void testRejectMaxValueInListPartition() {
        // MAXVALUE can only be used in RANGE partition's VALUES LESS THAN, it is not a
        // concrete LIST partition value, so creating a LIST partition with it must fail.
        String invalidSql = "create table test.tbl_list_maxvalue ("
                + "k int not null, v int) "
                + "duplicate key(k) "
                + "partition by list(k) ("
                + "  partition p1 values in (('1')),"
                + "  partition p2 values in ((MAXVALUE))"
                + ") "
                + "distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')";
        AnalysisException ex = Assertions.assertThrows(
                AnalysisException.class, () -> getCreateTableStmt(invalidSql));
        Assertions.assertTrue(ex.getMessage().contains("MAXVALUE is not allowed in LIST partition"));
        Assertions.assertTrue(ex.getMessage().contains("p2"));

        // RANGE partition's VALUES LESS THAN (MAXVALUE) stays allowed.
        String validSql = "create table test.tbl_range_maxvalue ("
                + "k int not null, v int) "
                + "duplicate key(k) "
                + "partition by range(k) ("
                + "  partition p1 values less than ('10'),"
                + "  partition p2 values less than (MAXVALUE)"
                + ") "
                + "distributed by hash(k) buckets 1 "
                + "properties('replication_num' = '1')";
        Assertions.assertDoesNotThrow(() -> getCreateTableStmt(validSql));
    }

    @Test
    public void testVariantFieldPatternDictCompressionValidation() {
        String invalidSql = "create table test.tbl_variant_dict_invalid\n"
                + "(k1 int, v variant<\n"
                + "    MATCH_NAME 'metrics.score' : int\n"
                + "> null,\n"
                + "INDEX idx_v (v) USING INVERTED PROPERTIES(\n"
                + "    \"field_pattern\" = \"metrics.score\",\n"
                + "    \"dict_compression\" = \"true\"\n"
                + "))\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties('replication_num' = '1', 'inverted_index_storage_format' = 'V3');";

        AnalysisException ex = Assertions.assertThrows(AnalysisException.class, () -> createTable(invalidSql));
        Assertions.assertTrue(ex.getMessage().contains("invalid INVERTED index: field pattern: metrics.score"));
        Assertions.assertTrue(ex.getMessage().contains("dict_compression can only be set for StringType columns"));

        String validSql = "create table test.tbl_variant_dict_valid\n"
                + "(k1 int, v variant<\n"
                + "    MATCH_NAME 'metrics.score' : string\n"
                + "> null,\n"
                + "INDEX idx_v (v) USING INVERTED PROPERTIES(\n"
                + "    \"field_pattern\" = \"metrics.score\",\n"
                + "    \"dict_compression\" = \"true\"\n"
                + "))\n"
                + "duplicate key(k1)\n"
                + "distributed by hash(k1) buckets 1\n"
                + "properties('replication_num' = '1', 'inverted_index_storage_format' = 'V3');";

        Assertions.assertDoesNotThrow(() -> createTable(validSql));
    }

    @Test
    public void testTimeTypeNotSupportedInOlapTable() throws Exception {
        boolean prevEnableAggState = connectContext.getSessionVariable().enableAggState;
        connectContext.getSessionVariable().enableAggState = true;
        try {
            runTimeTypeNotSupportedAssertions();
        } finally {
            connectContext.getSessionVariable().enableAggState = prevEnableAggState;
        }
    }

    private void runTimeTypeNotSupportedAssertions() throws Exception {
        createTable("create table test.tbl_time_base ("
                + "k1 int not null, v_arr array<varchar(10)>, v_struct struct<a:int>, v_str string) "
                + "duplicate key(k1) distributed by hash(k1) buckets 1 "
                + "properties('replication_num' = '1')");

        String[] invalidCreateSqls = new String[] {
            "create table test.tbl_time_scalar (k1 int, v time) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_array (k1 int, v array<time>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_array_scale (k1 int, v array<array<time(6)>>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_map_val (k1 int, v map<string, time>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_map_key (k1 int, v map<time, int>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_struct (k1 int, v struct<a:int, t:time>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_deep (k1 int, v array<struct<m:map<string, time(3)>>>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_time_agg_state (k1 int, v agg_state<max_by(int, time)> generic) "
                    + "aggregate key(k1) distributed by hash(k1) buckets 1 "
                    + "properties('replication_num' = '1')",
            "create table test.tbl_time_ctas properties('replication_num' = '1') "
                    + "as select k1, cast(v_str as array<time>) as times from test.tbl_time_base"
        };
        for (String sql : invalidCreateSqls) {
            AnalysisException ex = Assertions.assertThrows(
                    AnalysisException.class, () -> createTable(sql), "Expected failure for SQL: " + sql);
            Assertions.assertTrue(ex.getMessage().contains("Time type is not supported for olap table"),
                    "Unexpected message for SQL [" + sql + "]: " + ex.getMessage());
        }

        String[] invalidAlterSqls = new String[] {
            "alter table test.tbl_time_base add column c_arr array<time>",
            "alter table test.tbl_time_base add column c_map map<int, time>",
            "alter table test.tbl_time_base add column c_struct struct<a:int, t:time>",
            "alter table test.tbl_time_base add column (c1 array<time>, c2 int)",
            "alter table test.tbl_time_base modify column v_arr array<time>",
            "alter table test.tbl_time_base modify column v_struct struct<a:int, t:time>"
        };
        for (String sql : invalidAlterSqls) {
            Exception ex = Assertions.assertThrows(
                    Exception.class, () -> alterTableSync(sql), "Expected failure for SQL: " + sql);
            Assertions.assertTrue(ex instanceof AnalysisException || ex instanceof UserException,
                    "Unexpected exception type: " + ex.getClass().getName());
            Assertions.assertTrue(ex.getMessage().contains("Time type is not supported for olap table"),
                    "Unexpected message for SQL [" + sql + "]: " + ex.getMessage());
        }

        Exception syncMvEx = Assertions.assertThrows(
                Exception.class,
                () -> createMv("create materialized view mv_time as "
                        + "select k1 as k, cast(v_str as time) as t from test.tbl_time_base order by k1"));
        Assertions.assertTrue(syncMvEx.getMessage().contains("Time type is not supported for olap table"),
                "Unexpected sync MV message: " + syncMvEx.getMessage());

        Exception syncMvAggTimeEx = Assertions.assertThrows(
                Exception.class,
                () -> createMv("create materialized view mv_agg_time as "
                        + "select k1 as k, max_by(k1, sec_to_time(k1)) as m "
                        + "from test.tbl_time_base group by k1"));
        Assertions.assertTrue(syncMvAggTimeEx.getMessage().contains("Time type is not supported for olap table"),
                "Unexpected sync MV agg_state message: " + syncMvAggTimeEx.getMessage());

        Exception syncMvVariantCastEx = Assertions.assertThrows(
                Exception.class,
                () -> createMv("create materialized view mv_time_var as "
                        + "select k1 as k, cast(sec_to_time(k1) as variant) as v "
                        + "from test.tbl_time_base order by k1"));
        Assertions.assertTrue(syncMvVariantCastEx.getMessage().contains("cannot cast"),
                "Unexpected sync MV variant cast message: " + syncMvVariantCastEx.getMessage());

        Exception mtmvEx = Assertions.assertThrows(
                Exception.class,
                () -> createMvByNereids("create materialized view mtmv_time build deferred refresh complete on manual "
                        + "distributed by random buckets 1 properties('replication_num' = '1') as "
                        + "select k1, cast(v_str as array<time>) as times from test.tbl_time_base"));
        Assertions.assertTrue(mtmvEx.getMessage().contains("Time type is not supported for olap table"),
                "Unexpected MTMV message: " + mtmvEx.getMessage());

        // VARIANT schema templates cannot declare non-whitelisted types in DDL or explicit CAST/TRY_CAST.
        String[] invalidVariantTemplateSqls = new String[] {
            "create table test.tbl_var_tpl_time (k1 int, v variant<'a' : time>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_var_tpl_time_arr (k1 int, v variant<'a' : array<time>>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_var_tpl_file (k1 int, v variant<'a' : file>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_var_tpl_file_arr (k1 int, v variant<'a' : array<file>>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_var_tpl_vb (k1 int, v variant<'a' : varbinary>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_var_tpl_geo (k1 int, v variant<'a' : geometry>) duplicate key(k1) "
                    + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "create table test.tbl_var_tpl_agg (k1 int, v agg_state<any_value(variant<'a' : time>)> generic) "
                    + "aggregate key(k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1')",
            "select cast('{\"a\":\"12:34:56\"}' as variant<'a' : time>)",
            "select try_cast('{\"a\":\"12:34:56\"}' as variant<'a' : array<time>>)",
            "select cast('{\"a\":\"x\"}' as variant<'a' : file>)",
            "select cast(null as array<variant<'a' : time>>)",
            "select cast(null as struct<v : variant<'a' : file>>)",
            "select cast(null as agg_state<any_value(variant<'a' : time>)>)"
        };
        for (String sql : invalidVariantTemplateSqls) {
            AnalysisException ex = Assertions.assertThrows(
                    AnalysisException.class,
                    () -> {
                        if (sql.startsWith("create")) {
                            createTable(sql);
                        } else {
                            PlanChecker.from(connectContext).analyze(sql);
                        }
                    },
                    "Expected failure for SQL: " + sql);
            Assertions.assertTrue(ex.getMessage().contains("VARIANT unsupported sub-type"),
                    "Unexpected message for SQL [" + sql + "]: " + ex.getMessage());
        }

        // VARBINARY and nested VARBINARY must also be rejected across ALTER TABLE, AGG_STATE, and sync MV.
        String[] invalidVarbinaryOlapSqls = new String[] {
            "create table test.tbl_vb_agg (k1 int, v agg_state<max_by(int, varbinary)> generic) "
                    + "aggregate key(k1) distributed by hash(k1) buckets 1 "
                    + "properties('replication_num' = '1')",
            "alter table test.tbl_time_base add column c_vb varbinary",
            "alter table test.tbl_time_base modify column v_str varbinary"
        };
        for (String sql : invalidVarbinaryOlapSqls) {
            Exception ex = Assertions.assertThrows(
                    Exception.class,
                    () -> {
                        if (sql.startsWith("create")) {
                            createTable(sql);
                        } else {
                            alterTableSync(sql);
                        }
                    },
                    "Expected failure for SQL: " + sql);
            Assertions.assertTrue(ex.getMessage().contains("doris do not support varbinary"),
                    "Unexpected message for SQL [" + sql + "]: " + ex.getMessage());
        }
        Exception alterNestedVbEx = Assertions.assertThrows(
                Exception.class,
                () -> alterTableSync("alter table test.tbl_time_base add column c_vb_arr array<varbinary>"));
        Assertions.assertTrue(alterNestedVbEx.getMessage().contains("unsupported sub-type"),
                "Unexpected nested varbinary alter message: " + alterNestedVbEx.getMessage());

        Exception syncMvVbEx = Assertions.assertThrows(
                Exception.class,
                () -> createMv("create materialized view mv_vb as "
                        + "select k1 as k, cast(v_str as varbinary) as vb from test.tbl_time_base order by k1"));
        Assertions.assertTrue(syncMvVbEx.getMessage().contains("doris do not support varbinary"),
                "Unexpected sync MV varbinary message: " + syncMvVbEx.getMessage());

        // Runtime CAST between TIME / VARBINARY / MAP / STRUCT and VARIANT, as well as writing unsupported
        // values into a VARIANT column, must be rejected during FE analysis while non-VARIANT TIME expressions work.
        createTable("create table test.tbl_variant_sink (k1 int, v variant) duplicate key(k1) "
                + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')");
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "select k1, cast(v_str as time), cast(v_str as array<time>), "
                        + "cast(v_str as map<string, time>), cast(v_str as struct<t:time>) "
                        + "from test.tbl_time_base").rewrite());

        String[] invalidVariantCastsAndInserts = new String[] {
            "select cast(cast('12:34:56' as time) as variant)",
            "select cast(cast(v_str as array<time>) as variant) from test.tbl_time_base",
            "select cast(map('t', cast('12:34:56' as time)) as variant)",
            "select cast(named_struct('t', cast('12:34:56' as time)) as variant)",
            "select cast(map(1, 2) as variant)",
            "select cast(named_struct('a', 1) as variant)",
            "select cast(X'ABCD' as variant)",
            "select cast(array(X'ABCD') as variant)",
            "select cast(v as time) from test.tbl_variant_sink",
            "select cast(v as array<time>) from test.tbl_variant_sink",
            "insert into test.tbl_variant_sink select k1, cast('12:34:56' as time) from test.tbl_time_base",
            "insert into test.tbl_variant_sink select k1, cast(v_str as array<time>) from test.tbl_time_base"
        };
        for (String sql : invalidVariantCastsAndInserts) {
            Exception ex = Assertions.assertThrows(
                    Exception.class,
                    () -> {
                        if (sql.startsWith("insert")) {
                            PlanChecker.from(connectContext).getInsertExecutor(sql);
                        } else {
                            PlanChecker.from(connectContext).analyze(sql).rewrite();
                        }
                    },
                    "Expected failure for SQL: " + sql);
            Assertions.assertTrue(ex.getMessage().contains("cannot cast") || ex.getMessage().contains("can not cast"),
                    "Unexpected message for SQL [" + sql + "]: " + ex.getMessage());
        }

        // Generated column with illegal VARIANT cast must fail at CREATE TABLE rather than deferring to INSERT.
        AnalysisException genColEx = Assertions.assertThrows(
                AnalysisException.class,
                () -> createTable("create table test.tbl_gen_var ("
                        + "k1 int, v variant generated always as (cast(sec_to_time(k1) as variant))) "
                        + "duplicate key(k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1')"));
        Assertions.assertTrue(genColEx.getMessage().contains("cannot cast"), genColEx.getMessage());

        // Decimal256 VARIANT templates must be rejected across ALTER TABLE and explicit CAST when enabled.
        boolean prevDecimal256 = connectContext.getSessionVariable().enableDecimal256;
        connectContext.getSessionVariable().enableDecimal256 = true;
        try {
            Exception decAlterEx = Assertions.assertThrows(
                    Exception.class,
                    () -> alterTableSync(
                            "alter table test.tbl_time_base add column v_dec variant<'a' : decimal(50, 2)>"));
            Assertions.assertTrue(decAlterEx.getMessage().contains("Decimal256 is not supported in VARIANT templates"),
                    decAlterEx.getMessage());
            AnalysisException decCastEx = Assertions.assertThrows(
                    AnalysisException.class,
                    () -> PlanChecker.from(connectContext).analyze(
                            "select cast('{\"a\":1}' as variant<'a' : decimal(50, 2)>)"));
            Assertions.assertTrue(decCastEx.getMessage().contains("Decimal256 is not supported in VARIANT templates"),
                    decCastEx.getMessage());
        } finally {
            connectContext.getSessionVariable().enableDecimal256 = prevDecimal256;
        }

        // Variant MATCH with NULL pattern must still analyze and fold without CheckCast NULL_TYPE errors.
        Assertions.assertDoesNotThrow(() -> PlanChecker.from(connectContext).analyze(
                "select v['s'] match_any null, v match_any null from test.tbl_variant_sink").rewrite());

        // DataTypeString-serialized AGG_STATE columns whose logical return type is ARRAY<JSON/VARIANT> stay valid.
        Assertions.assertDoesNotThrow(() -> createTable("create table test.tbl_collect_var_json ("
                + "k1 int, s1 agg_state<collect_list(json)> generic, "
                + "s2 agg_state<collect_list(variant)> generic, "
                + "s3 agg_state<topn_array(json, int)> generic) "
                + "aggregate key(k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1')"));

        // ColumnDefinition AGG_STATE non-nullability and GENERIC/NONE-only aggregation rules.
        AnalysisException nullableAggDdlEx = Assertions.assertThrows(AnalysisException.class,
                () -> createTable("create table test.tbl_nullable_agg ("
                        + "k1 int, s agg_state<sum(int)> generic null) "
                        + "aggregate key(k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1')"));
        Assertions.assertTrue(nullableAggDdlEx.getMessage().contains("AGG_STATE column must be not nullable"),
                nullableAggDdlEx.getMessage());
        AnalysisException replaceAggDdlEx = Assertions.assertThrows(AnalysisException.class,
                () -> createTable("create table test.tbl_replace_agg ("
                        + "k1 int, s agg_state<sum(int)> replace) "
                        + "aggregate key(k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1')"));
        Assertions.assertTrue(replaceAggDdlEx.getMessage().contains("is not compatible with primitive type"),
                replaceAggDdlEx.getMessage());
        Exception nullableAggMtmvEx = Assertions.assertThrows(Exception.class,
                () -> createMvByNereids("create materialized view mtmv_nullable_agg build deferred refresh complete "
                        + "on manual distributed by random buckets 1 properties('replication_num' = '1') as "
                        + "select k1, if(k1 > 0, sum_state(k1), null) as s from test.tbl_time_base"));
        Assertions.assertTrue(nullableAggMtmvEx.getMessage().contains("AGG_STATE column must be not nullable"),
                nullableAggMtmvEx.getMessage());

        // Sync MV and MTMV storage invariants with exact gate assertions.
        Exception mvNullTopEx = Assertions.assertThrows(Exception.class,
                () -> createMv("create materialized view mv_null_top as select k1 as k, if(k1 > 0, null, null) as n "
                        + "from test.tbl_time_base order by k1"));
        Assertions.assertTrue(mvNullTopEx.getMessage().contains("Unsupported data type"), mvNullTopEx.getMessage());
        Exception mvNullAggEx = Assertions.assertThrows(Exception.class,
                () -> createMv("create materialized view mv_null_agg as select k1 as k, max_by(k1, null) as m "
                        + "from test.tbl_time_base group by k1"));
        Assertions.assertTrue(mvNullAggEx.getMessage().contains("Unsupported data type"), mvNullAggEx.getMessage());
        Exception mvNonAggStateEx = Assertions.assertThrows(Exception.class,
                () -> createMv("create materialized view mv_non_agg_state as select k1 as k, sum_state(k1) as s "
                        + "from test.tbl_time_base order by k1"));
        Assertions.assertTrue(mvNonAggStateEx.getMessage().contains("type is only supported in aggregate key tables"),
                mvNonAggStateEx.getMessage());
        Exception mtmvNullAggEx = Assertions.assertThrows(Exception.class,
                () -> createMvByNereids("create materialized view mtmv_null_agg build deferred refresh complete "
                        + "on manual distributed by random buckets 1 properties('replication_num' = '1') as "
                        + "select k1, max_by_state(k1, null) as m from test.tbl_time_base"));
        Assertions.assertTrue(mtmvNullAggEx.getMessage().contains("Unsupported data type"),
                mtmvNullAggEx.getMessage());

        // Pre-#67675 persisted TIMESTAMPTZ and 1-D ARRAY<TIMESTAMPTZ> Variant template paths stay projectable
        // into synchronous MVs on upgraded tables.
        createTable("create table test.tbl_legacy_var (k1 int not null, k2 int, v variant) duplicate key(k1) "
                + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')");
        Database db = Env.getCurrentInternalCatalog().getDbOrDdlException("test");
        OlapTable legacyVarTbl = (OlapTable) db.getTableOrDdlException("tbl_legacy_var");
        ArrayList<org.apache.doris.catalog.VariantField> legacyFields = new ArrayList<>();
        legacyFields.add(new org.apache.doris.catalog.VariantField("ts", ScalarType.createTimeStampTzType(6), ""));
        legacyFields.add(new org.apache.doris.catalog.VariantField(
                "ts_arr", new org.apache.doris.catalog.ArrayType(ScalarType.createTimeStampTzType(6)), ""));
        legacyVarTbl.getColumn("v").setType(new org.apache.doris.catalog.VariantType(legacyFields));
        Assertions.assertFalse(
                legacyVarTbl.getColumn("v").getType().getUnsupportedOlapStorageReason("v").isPresent());
        Assertions.assertDoesNotThrow(() -> createMv(
                "create materialized view mv_legacy_ts_var as select k1 as k, v as mv_v "
                        + "from test.tbl_legacy_var order by k1"));

        // Verify ConvertAggStateCast rewrite persists into CreateMaterializedViewCommand's MVColumnItem,
        // replay validate(ctx) skips session-sensitive CheckCast, and statement-time validate(ctx, true)
        // cannot be bypassed via disable_nereids_rules.
        CreateMaterializedViewCommand validDupAggCastMv =
                (CreateMaterializedViewCommand) new NereidsParser().parseSingle(
                        "create materialized view mv_agg_widen_dup as select k1 as k, "
                                + "cast(max_by_state(k1, k1) as agg_state<max_by(bigint not null, bigint not null)>) "
                                + "as s from test.tbl_time_base order by k1");
        validDupAggCastMv.validate(connectContext);
        Expr rewrittenStateExpr = validDupAggCastMv.getMVColumnItemList().get(1).getDefineExpr().getChild(0);
        Assertions.assertEquals(Type.BIGINT, rewrittenStateExpr.getChild(0).getType());
        Assertions.assertEquals(Type.BIGINT, rewrittenStateExpr.getChild(1).getType());

        CreateMaterializedViewCommand legacyUpgradeMv =
                (CreateMaterializedViewCommand) new NereidsParser().parseSingle(
                        "create materialized view mv_legacy_cast_replay as select k1 as k, v as mv_v "
                                + "from test.tbl_variant_sink where cast(v as time) is null order by k1");
        Assertions.assertDoesNotThrow(() -> legacyUpgradeMv.validate(connectContext));
        Assertions.assertThrows(AnalysisException.class, () -> legacyUpgradeMv.validate(connectContext, true));

        createTable("create table test.tbl_nested_state ("
                + "k1 int not null, s agg_state<max_by(int not null, string null)> generic) "
                + "aggregate key(k1) distributed by hash(k1) buckets 1 properties('replication_num' = '1')");
        CreateMaterializedViewCommand invalidNestedAggCastMv =
                (CreateMaterializedViewCommand) new NereidsParser().parseSingle(
                        "create materialized view mv_bad_nested_agg as select k1 as k, "
                                + "cast(any_value_state(s) as agg_state<any_value("
                                + "agg_state<max_by(int not null, bitmap not null)> not null)>) as bad_s "
                                + "from test.tbl_nested_state order by k1");
        String prevDisableRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().setDisableNereidsRules("REWRITE_PROJECT_EXPRESSION");
        try {
            Assertions.assertThrows(AnalysisException.class,
                    () -> invalidNestedAggCastMv.validate(connectContext, true));
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(prevDisableRules);
        }

        // Key eligibility, UNIQUE_KEYS sync MV key gates, implicit generated-column AGG_STATE casts,
        // and external connector TIMEV2 precision preservation.
        Assertions.assertFalse(ColumnDefinition.isEligibleKeyType(TimeV2Type.SYSTEM_DEFAULT));
        Assertions.assertFalse(ColumnDefinition.isEligibleKeyType(VarBinaryType.INSTANCE));
        Assertions.assertFalse(ColumnDefinition.isEligibleKeyType(new GeometryType("OGC:CRS84")));
        Assertions.assertFalse(ColumnDefinition.isEligibleKeyType(FileType.INSTANCE));
        Assertions.assertFalse(ColumnDefinition.isEligibleKeyType(NullType.INSTANCE));
        createTable("create table test.tbl_uniq_mv_base (k1 int not null, v1 int) unique key(k1) "
                + "distributed by hash(k1) buckets 1 properties('replication_num' = '1')");
        Exception uniqVariantKeyMvEx = Assertions.assertThrows(Exception.class,
                () -> createMv("create materialized view mv_uniq_var_key as "
                        + "select k1 as k, cast(k1 as variant) as v from test.tbl_uniq_mv_base"));
        Assertions.assertTrue(uniqVariantKeyMvEx.getMessage().contains("Key column can not set complex type"),
                uniqVariantKeyMvEx.getMessage());

        boolean prevNonAggState = Config.enable_non_aggregate_table_state_types;
        Config.enable_non_aggregate_table_state_types = true;
        try {
            Exception mvNullableStateEx = Assertions.assertThrows(Exception.class,
                    () -> createMv("create materialized view mv_nullable_state as "
                            + "select k1 as k, if(k1 > 0, sum_state(k1), null) as s "
                            + "from test.tbl_time_base order by k1"));
            Assertions.assertTrue(mvNullableStateEx.getMessage().contains("AGG_STATE column must be not nullable"),
                    mvNullableStateEx.getMessage());
            Exception mvKeyStateEx = Assertions.assertThrows(Exception.class,
                    () -> createMv("create materialized view mv_key_state as "
                            + "select k1 as k, sum_state(k1) as s from test.tbl_uniq_mv_base"));
            Assertions.assertTrue(mvKeyStateEx.getMessage().contains("Key column can not set complex type"),
                    mvKeyStateEx.getMessage());
            AnalysisException morUniqAggEx = Assertions.assertThrows(AnalysisException.class,
                    () -> createTable("create table test.tbl_mor_uniq_agg ("
                            + "k1 int not null, s agg_state<sum(int)>) "
                            + "unique key(k1) distributed by hash(k1) buckets 1 "
                            + "properties('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'false')"));
            Assertions.assertTrue(
                    morUniqAggEx.getMessage().contains("is not compatible with primitive type"),
                    morUniqAggEx.getMessage());
            createTable("create table test.tbl_mor_uniq_base (k1 int not null, v1 int) "
                    + "unique key(k1) distributed by hash(k1) buckets 1 "
                    + "properties('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'false')");
            Exception morAlterAggEx = Assertions.assertThrows(Exception.class,
                    () -> alterTableSync("alter table test.tbl_mor_uniq_base add column s agg_state<sum(int)>"));
            Assertions.assertTrue(
                    morAlterAggEx.getMessage().contains("AGG_STATE column can't support aggregation REPLACE"),
                    morAlterAggEx.getMessage());
            Assertions.assertThrows(AnalysisException.class,
                    () -> createTable("create table test.tbl_mow_cluster_agg ("
                            + "k1 int not null, s agg_state<sum(int)>) "
                            + "unique key(k1) cluster by(s) distributed by hash(k1) buckets 1 "
                            + "properties('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true')"));
            AnalysisException implicitGenVarEx = Assertions.assertThrows(AnalysisException.class,
                    () -> createTable("create table test.tbl_gen_implicit_var ("
                            + "k1 int not null, "
                            + "v variant generated always as (sec_to_time(k1))) "
                            + "duplicate key(k1) distributed by hash(k1) buckets 1 "
                            + "properties('replication_num' = '1')"));
            Assertions.assertTrue(implicitGenVarEx.getMessage().contains("cannot cast")
                    || implicitGenVarEx.getMessage().contains("can not cast"),
                    implicitGenVarEx.getMessage());
            boolean prevStrictCast = connectContext.getSessionVariable().enableStrictCast;
            connectContext.getSessionVariable().enableStrictCast = true;
            try {
                AnalysisException strictImplicitGenEx = Assertions.assertThrows(AnalysisException.class,
                        () -> createTable("create table test.tbl_gen_strict_implicit ("
                                + "k1 int not null, dt datev2, "
                                + "d double generated always as (dt)) "
                                + "duplicate key(k1) distributed by hash(k1) buckets 1 "
                                + "properties('replication_num' = '1')"));
                Assertions.assertTrue(strictImplicitGenEx.getMessage().contains("cannot cast")
                        || strictImplicitGenEx.getMessage().contains("can not cast"),
                        strictImplicitGenEx.getMessage());
            } finally {
                connectContext.getSessionVariable().enableStrictCast = prevStrictCast;
            }
        } finally {
            Config.enable_non_aggregate_table_state_types = prevNonAggState;
        }
        Assertions.assertTrue(ColumnDefinition.isEligibleKeyType(IntegerType.INSTANCE));
        Assertions.assertEquals(3,
                ConnectorColumnConverter.toConnectorType(ScalarType.createTimeV2Type(3)).getPrecision());
        Assertions.assertEquals(6,
                ConnectorColumnConverter.toConnectorType(ScalarType.createTimeV2Type(6)).getPrecision());
    }
}
