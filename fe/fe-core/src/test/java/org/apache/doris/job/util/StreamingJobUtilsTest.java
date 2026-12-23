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

package org.apache.doris.job.util;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.SmallFileMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.AlterTableRequest;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.nereids.trees.plans.commands.info.AddColumnOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropColumnOp;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.statistics.repository.ResultRow;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class StreamingJobUtilsTest {
    private MockedStatic<Env> mockedEnv;
    private Database database;

    @BeforeEach
    public void setUp() {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        database = new Database(1L, "target_db");
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable("target_db")).thenReturn(database);
        mockedEnv = Mockito.mockStatic(Env.class);
        mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
    }

    @AfterEach
    public void tearDown() {
        mockedEnv.close();
    }

    @Test
    public void testUpsertChunkListEscapesSqlAndChecksExecutionState() throws Exception {
        String table = "t'\\name";
        SnapshotSplit split = new SnapshotSplit("db.t:0", "db.t", List.of("pk"), null,
                new Object[] {"k'\\_${job_id}"}, null);
        InternalCatalog catalog = Env.getCurrentEnv().getInternalCatalog();
        Database db = Mockito.mock(Database.class);
        Mockito.when(catalog.getDb(FeConstants.INTERNAL_DB_NAME)).thenReturn(Optional.of(db));
        Mockito.when(db.getTableNullable(StreamingJobUtils.INTERNAL_STREAMING_JOB_META_TABLE_NAME))
                .thenReturn(Mockito.mock(OlapTable.class));

        List<String> statements = new ArrayList<>();
        try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class,
                (executor, context) -> {
                    ConnectContext ctx = (ConnectContext) context.arguments().get(0);
                    statements.add((String) context.arguments().get(1));
                    Mockito.when(executor.executeInternalQuery())
                            .thenReturn(List.of(new ResultRow(List.of("1"))));
                    Mockito.doAnswer(invocation -> {
                        ctx.getState().setError("metadata write rejected");
                        return null;
                    }).when(executor).execute();
                })) {
            JobException error = Assertions.assertThrows(JobException.class,
                    () -> StreamingJobUtils.upsertChunkList(42L, table, List.of(split)));
            Assertions.assertTrue(error.getMessage().contains("metadata write rejected"));
            Assertions.assertEquals(2, executors.constructed().size());
            Assertions.assertTrue(statements.get(0).contains("'t''\\\\name'"));
            Assertions.assertTrue(statements.get(1).contains("'t''\\\\name'"));
            Assertions.assertTrue(statements.get(1).contains("k''\\\\\\\\_${job_id}"));
        }
    }

    @Test
    public void testInternalContextRestoresCaller() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext caller = new ConnectContext();
        long callerMode = SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES | SqlModeHelper.MODE_PIPES_AS_CONCAT;
        caller.getSessionVariable().setSqlMode(callerMode);
        SessionVariable inherited = VariableMgr.cloneSessionVariable(caller.getSessionVariable());
        caller.setThreadLocalInfo();
        try (MockedStatic<VariableMgr> variables = Mockito.mockStatic(VariableMgr.class)) {
            variables.when(VariableMgr::newSessionVariable).thenReturn(inherited);
            try (AutoCloseConnectContext internal = new AutoCloseConnectContext(
                    Deencapsulation.invoke(StreamingJobUtils.class, "buildConnectContext"))) {
                Assertions.assertSame(internal.connectContext, ConnectContext.get());
                Assertions.assertNotSame(caller, ConnectContext.get());
                Assertions.assertEquals(SqlModeHelper.MODE_PIPES_AS_CONCAT,
                        internal.connectContext.getSessionVariable().getSqlMode());
            }
            Assertions.assertSame(caller, ConnectContext.get());
            Assertions.assertEquals(callerMode, caller.getSessionVariable().getSqlMode());
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testSourceTableNamesAreNormalizedForSchemaRequest() throws Exception {
        Map<String, String> properties = Map.of(
                DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/db",
                DataSourceConfigKeys.TABLE, " Orders ",
                DataSourceConfigKeys.INCLUDE_TABLES, " Orders , Order Items, ,a_% ",
                DataSourceConfigKeys.EXCLUDE_TABLES, " old , archived ",
                DataSourceConfigKeys.PASSWORD, " password ");
        try (MockedStatic<CdcSchemaClient> client = Mockito.mockStatic(CdcSchemaClient.class)) {
            client.when(() -> CdcSchemaClient.getTableSchemas(Mockito.any(), Mockito.eq("group")))
                    .thenAnswer(invocation -> {
                        GetTableSchemasRequest request = invocation.getArgument(0);
                        Map<String, String> config = request.getConfig();
                        Assertions.assertEquals("Orders", config.get(DataSourceConfigKeys.TABLE));
                        Assertions.assertEquals("Orders,Order Items,a_%", config.get(DataSourceConfigKeys.INCLUDE_TABLES));
                        Assertions.assertEquals("old,archived", config.get(DataSourceConfigKeys.EXCLUDE_TABLES));
                        Assertions.assertEquals(" password ", config.get(DataSourceConfigKeys.PASSWORD));
                        return List.of();
                    });
            StreamingJobUtils.getTableSchemas(DataSourceType.MYSQL, properties, "1", true, "group");
        }
        Assertions.assertEquals(" Orders ", properties.get(DataSourceConfigKeys.TABLE));
        Assertions.assertEquals(" Orders , Order Items, ,a_% ", properties.get(DataSourceConfigKeys.INCLUDE_TABLES));
        Assertions.assertTrue(StreamingJobUtils.normalizeSourceTableProperties(Map.of()).isEmpty());
    }

    @Test
    public void testEmptyIncludeTablesRejectedBeforeSchemaDiscovery() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/db");
        try (MockedStatic<CdcSchemaClient> client = Mockito.mockStatic(CdcSchemaClient.class)) {
            for (String value : List.of("", "   ", ",,", " , , ")) {
                properties.put(DataSourceConfigKeys.INCLUDE_TABLES, value);
                var error = Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.MYSQL, properties, "1", true, "group"));
                Assertions.assertTrue(error.getMessage().contains("include_tables cannot be empty"));
            }
            client.verifyNoInteractions();
            properties.remove(DataSourceConfigKeys.INCLUDE_TABLES);
            StreamingJobUtils.getTableSchemas(DataSourceType.MYSQL, properties, "1", true, "group");
            client.verify(() -> CdcSchemaClient.getTableSchemas(Mockito.any(), Mockito.eq("group")));
        }
    }

    @Test
    public void testPostgresDatabaseLengthUsesDynamicByteLimit() {
        int originalLimit = Config.streaming_pg_max_identifier_length;
        try (MockedStatic<CdcSchemaClient> client = Mockito.mockStatic(CdcSchemaClient.class)) {
            client.when(() -> CdcSchemaClient.getTableSchemas(Mockito.any(), Mockito.anyString()))
                    .thenReturn(List.of());
            Map<String, String> properties = new HashMap<>();
            properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/source_db");
            for (boolean createJob : List.of(true, false)) {
                Config.streaming_pg_max_identifier_length = 63;
                properties.put(DataSourceConfigKeys.DATABASE, "a".repeat(63));
                Assertions.assertDoesNotThrow(() -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
                properties.put(DataSourceConfigKeys.DATABASE, "a".repeat(64));
                Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
                properties.put(DataSourceConfigKeys.DATABASE, "库".repeat(21));
                Assertions.assertDoesNotThrow(() -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
                properties.put(DataSourceConfigKeys.DATABASE, "库".repeat(22));
                var error = Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
                Assertions.assertTrue(error.getMessage().contains("66 bytes, exceeding 63"));
                Config.streaming_pg_max_identifier_length = 80;
                Assertions.assertDoesNotThrow(() -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
                Config.streaming_pg_max_identifier_length = 10;
                properties.put(DataSourceConfigKeys.DATABASE, "a".repeat(11));
                Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
                properties.remove(DataSourceConfigKeys.DATABASE);
                Assertions.assertDoesNotThrow(() -> StreamingJobUtils.getTableSchemas(
                        DataSourceType.POSTGRES, properties, "1", createJob, "group"));
            }
            Assertions.assertDoesNotThrow(() -> StreamingJobUtils.getTableSchemas(DataSourceType.MYSQL,
                    Map.of(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/source_db",
                            DataSourceConfigKeys.DATABASE, "a".repeat(64)), "1", true, "group"));
        } finally {
            Config.streaming_pg_max_identifier_length = originalLimit;
        }
    }

    @Test
    public void testCdcMapperSharedFixture() throws Exception {
        java.nio.file.Path fixture = java.nio.file.Path.of(System.getenv("DORIS_HOME"),
                "fs_brokers/cdc_client/src/test/resources/source-type-contract/doris-columns.json");
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var table = mapper.readValue(java.nio.file.Files.readString(fixture),
                org.apache.doris.job.cdc.CdcTableSchema.class);
        var columns = table.getColumns();
        var decimal = (org.apache.doris.nereids.types.DecimalV3Type)
                StreamingJobUtils.toCdcColumnDefinition(columns.get(0)).getType();
        Assertions.assertEquals(20, decimal.getPrecision());
        Assertions.assertEquals(6, decimal.getScale());
        Assertions.assertEquals(org.apache.doris.nereids.types.DateTimeV2Type.of(6),
                StreamingJobUtils.toCdcColumnDefinition(columns.get(1)).getType());
        Assertions.assertEquals(org.apache.doris.nereids.types.CharType.createCharType(255),
                StreamingJobUtils.toCdcColumnDefinition(columns.get(2)).getType());
        Assertions.assertEquals(org.apache.doris.nereids.types.StringType.INSTANCE,
                StreamingJobUtils.toCdcColumnDefinition(columns.get(3)).getType());
        var array = (org.apache.doris.nereids.types.ArrayType)
                StreamingJobUtils.toCdcColumnDefinition(columns.get(4)).getType();
        Assertions.assertEquals(org.apache.doris.nereids.types.IntegerType.INSTANCE, array.getItemType());
        Assertions.assertEquals(org.apache.doris.nereids.types.JsonType.INSTANCE,
                StreamingJobUtils.toCdcColumnDefinition(columns.get(5)).getType());
        for (int i : List.of(6, 7)) {
            var jsonArray = (org.apache.doris.nereids.types.ArrayType)
                    StreamingJobUtils.toCdcColumnDefinition(columns.get(i)).getType();
            Assertions.assertEquals(org.apache.doris.nereids.types.StringType.INSTANCE, jsonArray.getItemType());
        }
    }

    @Test
    public void testInvalidCdcTypesAreRejected() {
        var column = new CdcColumn("n", "numeric", null, true, "comment");
        for (String invalid : java.util.List.of("not_a_type", "DECIMAL(100,4)", "DECIMAL(2,4)",
                "VARCHAR(-1)", "ARRAY<not_a_type>", "ARRAY<JSON>")) {
            column.setDorisType(invalid);
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> StreamingJobUtils.toCdcColumnDefinition(column), invalid);
        }
    }


    @Test
    public void testCdcTypeAliasesFollowFeConversionSettings() {
        boolean decimalConversion = Config.enable_decimal_conversion;
        boolean dateConversion = Config.enable_date_conversion;
        try {
            Config.enable_decimal_conversion = true;
            Config.enable_date_conversion = true;
            var column = new CdcColumn("value", "numeric", "DECIMAL(38,38)", true, null);
            Assertions.assertEquals(org.apache.doris.nereids.types.DecimalV3Type.createDecimalV3Type(38, 38),
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("ARRAY<DECIMAL(38,38)>");
            Assertions.assertEquals(org.apache.doris.nereids.types.ArrayType.of(
                            org.apache.doris.nereids.types.DecimalV3Type.createDecimalV3Type(38, 38)),
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("DATE");
            Assertions.assertEquals(org.apache.doris.nereids.types.DateV2Type.INSTANCE,
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("ARRAY<DATE>");
            Assertions.assertEquals(org.apache.doris.nereids.types.ArrayType.of(
                            org.apache.doris.nereids.types.DateV2Type.INSTANCE),
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("DATETIME(6)");
            Assertions.assertEquals(org.apache.doris.nereids.types.DateTimeV2Type.of(6),
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());

            Config.enable_decimal_conversion = false;
            Config.enable_date_conversion = false;
            column.setDorisType("DECIMAL(20,6)");
            Assertions.assertInstanceOf(org.apache.doris.nereids.types.DecimalV2Type.class,
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("DATE");
            Assertions.assertEquals(org.apache.doris.nereids.types.DateType.INSTANCE,
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("DATETIME");
            Assertions.assertEquals(org.apache.doris.nereids.types.DateTimeType.INSTANCE,
                    StreamingJobUtils.toCdcColumnDefinition(column).getType());
            column.setDorisType("DECIMAL(38,38)");
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> StreamingJobUtils.toCdcColumnDefinition(column));
        } finally {
            Config.enable_decimal_conversion = decimalConversion;
            Config.enable_date_conversion = dateConversion;
        }
    }

    @Test
    public void testCreateUsesCdcTypesAndOrdersSourcePrimaryKeys() throws Exception {
        CdcTableSchema schema = table();
        schema.getColumns().add(new CdcColumn("id2", "bigint", "BIGINT", false, ""));
        schema.setPrimaryKeys(List.of("id2", "id"));
        var command = StreamingJobUtils.generateCreateTableCmds("target_db", List.of(schema),
                Map.of("table.source_table.target_table", "target_table"),
                Map.of(DataSourceConfigKeys.TABLE_PROPS_PREFIX + "replication_num", "1")).get("source_table").get();
        var info = command.getCreateTableInfo();
        Assertions.assertEquals("target_table", info.getTableName());
        var columns = info.getColumnDefinitions();
        Assertions.assertEquals(List.of("id2", "id", "name", "document"), columns.stream().map(c -> c.getName()).collect(java.util.stream.Collectors.toList()));
        Assertions.assertEquals(org.apache.doris.nereids.types.VarcharType.createVarcharType(30), columns.get(2).getType());
        Assertions.assertEquals(org.apache.doris.nereids.types.JsonType.INSTANCE, columns.get(3).getType());
        Assertions.assertEquals("1", info.getProperties().get("replication_num"));
        for (CdcColumn source : schema.getColumns()) {
            var createColumn = columns.stream().filter(c -> c.getName().equals(source.getName())).findFirst().get();
            var alter = StreamingJobUtils.toCdcAlterTableCommand("target_db",
                    AlterTableRequest.addColumn("target_table", source));
            var addColumn = ((AddColumnOp) alter.getOps().get(0)).getColumnDef();
            Assertions.assertEquals(createColumn.getType(), addColumn.getType());
        }
    }

    @Test
    public void testSourceTableMappingsKeepExactCase() throws Exception {
        CdcTableSchema upper = table();
        upper.setTableName("Orders");
        CdcTableSchema lower = table();
        lower.setTableName("orders");
        Map<String, String> properties = Map.of("table.Orders.exclude_columns", "document",
                "table.Orders.target_table", "upper_target", "table.orders.target_table", "lower_target");
        var commands = StreamingJobUtils.generateCreateTableCmds(
                "target_db", List.of(upper, lower), properties, Map.of());
        Assertions.assertEquals(List.of("Orders", "orders"), new ArrayList<>(commands.keySet()));
        var upperColumns = commands.get("Orders").get().getCreateTableInfo().getColumnDefinitions();
        var lowerColumns = commands.get("orders").get().getCreateTableInfo().getColumnDefinitions();
        Assertions.assertFalse(upperColumns.stream().anyMatch(c -> c.getName().equals("document")));
        Assertions.assertTrue(lowerColumns.stream().anyMatch(c -> c.getName().equals("document")));
        Assertions.assertEquals("document", properties.get("table.Orders.exclude_columns"));
        Assertions.assertFalse(properties.containsKey("table.orders.exclude_columns"));
    }

    @Test
    public void testMultipleSourcesCanShareOneTarget() throws Exception {
        CdcTableSchema first = table();
        CdcTableSchema second = table();
        second.setTableName("other_source");
        var commands = StreamingJobUtils.generateCreateTableCmds("target_db", List.of(first, second),
                Map.of("table.source_table.target_table", "merged",
                        "table.other_source.target_table", "merged"), Map.of());
        Assertions.assertEquals(List.of("source_table", "other_source"), new ArrayList<>(commands.keySet()));
        Assertions.assertTrue(commands.get("source_table").isPresent());
        Assertions.assertTrue(commands.get("other_source").isEmpty());
    }

    @Test
    public void testAlterTablesUsesCdcSchemas() throws Exception {
        try (MockedStatic<CdcSchemaClient> client = Mockito.mockStatic(CdcSchemaClient.class)) {
            client.when(() -> CdcSchemaClient.getTableSchemas(Mockito.any(), Mockito.eq("group")))
                    .thenAnswer(invocation -> {
                        GetTableSchemasRequest request = invocation.getArgument(0);
                        Assertions.assertTrue(request.isAlterTables());
                        Assertions.assertFalse(request.isCreateJob());
                        Assertions.assertEquals("1", request.getJobId());
                        Assertions.assertEquals("source_table", request.getConfig().get(DataSourceConfigKeys.INCLUDE_TABLES));
                        return List.of(table());
                    });
            Map<String, String> properties = Map.of(DataSourceConfigKeys.JDBC_URL,
                    "jdbc:mysql://localhost:3306/source_db", DataSourceConfigKeys.DATABASE, "source_db",
                    DataSourceConfigKeys.INCLUDE_TABLES, " source_table ");
            StreamingJobUtils.validateAndCreateTables("target_db", DataSourceType.MYSQL, properties,
                    Map.of(), List.of("source_table"), List.of(), "1", "group");
            Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.validateAndCreateTables(
                    "target_db", DataSourceType.MYSQL, properties, Map.of(), List.of("missing"), List.of(), "1", "group"));
        }
    }

    @Test
    public void testExcludedUnknownColumnDoesNotBlockCreate() throws Exception {
        CdcTableSchema schema = table();
        schema.getColumns().add(new CdcColumn("unknown", "custom", null, true, "source"));
        schema.getMappingErrors().put("unknown", "unsupported custom");
        Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.generateCreateTableCmds(
                "target_db", List.of(schema), Map.of(), Map.of()));
        var commands = StreamingJobUtils.generateCreateTableCmds("target_db", List.of(schema),
                Map.of("table.source_table.exclude_columns", "unknown"), Map.of());
        Assertions.assertEquals(3, commands.get("source_table").get().getCreateTableInfo().getColumnDefinitions().size());
        Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.generateCreateTableCmds("target_db",
                List.of(schema), Map.of("table.source_table.exclude_columns", "id"), Map.of()));
    }

    @Test
    public void testPrecreatedTargetSkipsMappingButStillRequiresSourcePrimaryKey() throws Exception {
        database.registerTable(new OlapTable(2L, "source_table", new ArrayList<>(), KeysType.UNIQUE_KEYS, null, null));
        CdcTableSchema schema = table();
        schema.getColumns().get(1).setDorisType(null);
        schema.getMappingErrors().put("document", "unsupported");
        Assertions.assertTrue(StreamingJobUtils.generateCreateTableCmds("target_db", List.of(schema), Map.of(), Map.of())
                .get("source_table").isEmpty());
        schema.setPrimaryKeys(List.of());
        Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.generateCreateTableCmds("target_db",
                List.of(schema), Map.of(), Map.of()));
    }

    @Test
    public void testMixedCasePrecreatedTargetUsesExistingNameRules() throws Exception {
        database.registerTable(new OlapTable(2L, "mixedtarget", new ArrayList<>(), KeysType.UNIQUE_KEYS, null, null));
        int previous = GlobalVariable.lowerCaseTableNames;
        GlobalVariable.lowerCaseTableNames = 1;
        try {
            Assertions.assertTrue(StreamingJobUtils.generateCreateTableCmds("target_db", List.of(table()),
                    Map.of("table.source_table.target_table", "MixedTarget"), Map.of()).get("source_table").isEmpty());
        } finally {
            GlobalVariable.lowerCaseTableNames = previous;
        }
    }

    @Test
    public void testAllCommandsArePreparedBeforeAnyCreateExecutes() {
        CdcTableSchema invalid = table();
        invalid.setTableName("second_table");
        invalid.setPrimaryKeys(List.of());
        Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.generateCreateTableCmds("target_db",
                List.of(table(), invalid), Map.of(), Map.of()));
        Assertions.assertFalse(database.isTableExist("source_table"));
    }

    @Test
    public void testCertificateConversionDoesNotChangeInput() throws Exception {
        SmallFileMgr files = Mockito.mock(SmallFileMgr.class);
        Mockito.when(Env.getCurrentEnv().getSmallFileMgr()).thenReturn(files);
        SmallFileMgr.SmallFile file = new SmallFileMgr.SmallFile(1L, StreamingInsertJob.JOB_FILE_CATALOG,
                "ca.pem", 7L, "", 0L, "abc", true);
        Mockito.when(files.getSmallFile(1L, StreamingInsertJob.JOB_FILE_CATALOG, "ca.pem", true)).thenReturn(file);
        Map<String, String> properties = Map.of(DataSourceConfigKeys.SSL_ROOTCERT, "FILE:ca.pem");
        Map<String, String> effective = StreamingJobUtils.convertCertFile(1L, properties);
        Assertions.assertEquals("FILE:7:abc", effective.get(DataSourceConfigKeys.SSL_ROOTCERT));
        Assertions.assertEquals("FILE:ca.pem", properties.get(DataSourceConfigKeys.SSL_ROOTCERT));
        Mockito.verify(files, Mockito.times(1))
                .getSmallFile(1L, StreamingInsertJob.JOB_FILE_CATALOG, "ca.pem", true);
    }

    @Test
    public void testCertificateFileNameMayResembleResolvedReference() throws Exception {
        SmallFileMgr files = Mockito.mock(SmallFileMgr.class);
        Mockito.when(Env.getCurrentEnv().getSmallFileMgr()).thenReturn(files);
        SmallFileMgr.SmallFile file = new SmallFileMgr.SmallFile(1L, StreamingInsertJob.JOB_FILE_CATALOG,
                "7:abc", 8L, "", 0L, "def", true);
        Mockito.when(files.getSmallFile(1L, StreamingInsertJob.JOB_FILE_CATALOG, "7:abc", true)).thenReturn(file);
        Map<String, String> properties = Map.of(DataSourceConfigKeys.SSL_ROOTCERT, "FILE:7:abc");
        Assertions.assertEquals("FILE:8:def",
                StreamingJobUtils.convertCertFile(1L, properties).get(DataSourceConfigKeys.SSL_ROOTCERT));
        Assertions.assertEquals("FILE:7:abc", properties.get(DataSourceConfigKeys.SSL_ROOTCERT));
    }

    @Test
    public void testAlterRequestUsesOnlyFieldsForItsOperation() {
        CdcColumn column = new CdcColumn("added", "int", "INT", false, "comment");
        AlterTableRequest add = AlterTableRequest.addColumn("target", column);
        add.setColumnName("ignored");
        var addCommand = StreamingJobUtils.toCdcAlterTableCommand("target_db", add);
        var addOp = (AddColumnOp) addCommand.getOps().get(0);
        Assertions.assertEquals("added", addOp.getColumnDef().getName());
        Assertions.assertFalse(addOp.getColumnDef().isNullable());
        Assertions.assertEquals("target_db", addCommand.getTbl().getDb());

        AlterTableRequest drop = AlterTableRequest.dropColumn("target", "removed");
        drop.setColumn(new CdcColumn());
        var dropCommand = StreamingJobUtils.toCdcAlterTableCommand("target_db", drop);
        Assertions.assertEquals("removed", ((DropColumnOp) dropCommand.getOps().get(0)).getColName());
    }

    @Test
    public void testAlterRequestRequiresOperationFields() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> StreamingJobUtils.toCdcAlterTableCommand("target_db", null));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> StreamingJobUtils.toCdcAlterTableCommand("target_db", new AlterTableRequest()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> StreamingJobUtils.toCdcAlterTableCommand(
                "target_db", AlterTableRequest.addColumn("target", null)));
        Assertions.assertThrows(IllegalArgumentException.class, () -> StreamingJobUtils.toCdcAlterTableCommand(
                "target_db", AlterTableRequest.dropColumn("target", "")));
    }

    @Test
    public void testTargetTableMappingPreservesNameRules() {
        int previous = GlobalVariable.lowerCaseTableNames;
        try {
            GlobalVariable.lowerCaseTableNames = 0;
            Assertions.assertEquals("Source", StreamingJobUtils.resolveTargetTableName(
                    "target_db", Map.of(), "Source"));
            Assertions.assertEquals("Target", StreamingJobUtils.resolveTargetTableName(
                    "target_db", Map.of("table.Source.target_table", " Target "), "Source"));
            GlobalVariable.lowerCaseTableNames = 1;
            Assertions.assertEquals("target", StreamingJobUtils.resolveTargetTableName(
                    "target_db", Map.of("table.Source.target_table", " Target "), "Source"));
        } finally {
            GlobalVariable.lowerCaseTableNames = previous;
        }
    }

    static CdcTableSchema table() {
        CdcTableSchema schema = new CdcTableSchema();
        schema.setDatabaseName("source_db");
        schema.setTableName("source_table");
        schema.setColumns(new ArrayList<>(List.of(new CdcColumn("name", "varchar(10)", "VARCHAR(30)", true, "comment"),
                new CdcColumn("document", "json", "JSON", true, ""), new CdcColumn("id", "int", "INT", false, ""))));
        schema.setPrimaryKeys(List.of("id"));
        schema.setMappingErrors(new HashMap<>());
        return schema;
    }
}
