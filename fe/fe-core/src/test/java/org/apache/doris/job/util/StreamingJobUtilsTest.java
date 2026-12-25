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

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.datasource.jdbc.client.JdbcClientConfig;
import org.apache.doris.datasource.jdbc.client.JdbcMySQLClient;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.split.SnapshotSplit;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.statistics.repository.ResultRow;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class StreamingJobUtilsTest {

    @Mock
    private JdbcClient jdbcClient;

    @BeforeEach
    public void setUp() {
        MockitoAnnotations.initMocks(this);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "MYSQL | jdbc:mysql://localhost/test | jdbc:mysql://localhost/test?useInformationSchema=true",
            "MYSQL | jdbc:mysql://localhost/test? | jdbc:mysql://localhost/test?useInformationSchema=true",
            "MYSQL | jdbc:mysql://localhost/test?useSSL=false"
                    + " | jdbc:mysql://localhost/test?useSSL=false&useInformationSchema=true",
            "MYSQL | jdbc:mysql://localhost/test?useSSL=false&"
                    + " | jdbc:mysql://localhost/test?useSSL=false&useInformationSchema=true",
            "MYSQL | jdbc:mysql://localhost/test?useInformationSchema=true"
                    + " | jdbc:mysql://localhost/test?useInformationSchema=true",
            "MYSQL | jdbc:mysql://localhost/test?useInformationSchema=false"
                    + " | jdbc:mysql://localhost/test?useInformationSchema=false",
            "MYSQL | jdbc:mysql://localhost/test?custom=useInformationSchema=false"
                    + " | jdbc:mysql://localhost/test?custom=useInformationSchema=false&useInformationSchema=true",
            "OCEANBASE | jdbc:mysql://localhost/test | jdbc:mysql://localhost/test",
            "POSTGRES | jdbc:postgresql://localhost/test | jdbc:postgresql://localhost/test"
    })
    public void testMetadataJdbcUrlDoesNotChangeSourceProperties(
            DataSourceType sourceType, String sourceUrl, String metadataUrl) {
        Map<String, String> properties = Map.of(DataSourceConfigKeys.JDBC_URL, sourceUrl);
        JdbcClient expectedClient = sourceType == DataSourceType.MYSQL
                ? Mockito.mock(JdbcMySQLClient.class) : jdbcClient;
        try (MockedStatic<JdbcClient> factory = Mockito.mockStatic(JdbcClient.class)) {
            factory.when(() -> JdbcClient.createJdbcClient(ArgumentMatchers.any(JdbcClientConfig.class)))
                    .thenAnswer(invocation -> {
                        JdbcClientConfig config = invocation.getArgument(0);
                        Assertions.assertEquals(metadataUrl, config.getJdbcUrl());
                        return expectedClient;
                    });

            Assertions.assertSame(expectedClient, StreamingJobUtils.getJdbcClient(sourceType, properties));
            Assertions.assertEquals(sourceUrl, properties.get(DataSourceConfigKeys.JDBC_URL));
            if (sourceType == DataSourceType.MYSQL) {
                Mockito.verify((JdbcMySQLClient) expectedClient).enableVectorMapping();
            }
        }
    }

    @Test
    public void testUpsertChunkListEscapesSqlAndChecksExecutionState() throws Exception {
        String table = "t'\\name";
        SnapshotSplit split = new SnapshotSplit("db.t:0", "db.t", List.of("pk"), null,
                new Object[] {"k'\\_${job_id}"}, null);
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDb(FeConstants.INTERNAL_DB_NAME)).thenReturn(Optional.of(db));
        Mockito.when(db.getTableNullable(StreamingJobUtils.INTERNAL_STREAMING_JOB_META_TABLE_NAME))
                .thenReturn(Mockito.mock(OlapTable.class));

        List<String> statements = new ArrayList<>();
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class,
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
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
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
    public void testCdcDriverPrivilege() {
        Env env = Mockito.mock(Env.class);
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getAccessManager()).thenReturn(accessManager);
            List<String> remoteDrivers = List.of("http://example.invalid/driver.jar",
                    "https://example.invalid/driver.jar");
            for (String driver : remoteDrivers) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> StreamingJobUtils.checkCdcDriverPrivilege(ctx, driver));
                Assertions.assertTrue(error.getMessage().contains("ADMIN"));
            }
            Mockito.when(accessManager.checkGlobalPriv(ctx, PrivPredicate.ADMIN)).thenReturn(true);
            for (String driver : remoteDrivers) {
                Assertions.assertDoesNotThrow(() -> StreamingJobUtils.checkCdcDriverPrivilege(ctx, driver));
            }
            Mockito.when(accessManager.checkGlobalPriv(ctx, PrivPredicate.ADMIN)).thenReturn(false);
            for (String driver : Arrays.asList(null, "driver.jar", "file:///opt/doris/driver.jar")) {
                Assertions.assertDoesNotThrow(() -> StreamingJobUtils.checkCdcDriverPrivilege(ctx, driver));
            }
        }
    }

    @Test
    public void testBinarySourceColumnsUseSupportedOlapTypes() {
        List<Column> columns = new ArrayList<>();
        columns.add(new Column("payload", ScalarType.createType(PrimitiveType.VARBINARY)));
        columns.add(new Column("id", ScalarType.createType(PrimitiveType.VARBINARY)));
        Mockito.when(jdbcClient.getColumnsFromJdbc("source_db", "source_table")).thenReturn(columns);

        List<Column> result = StreamingJobUtils.getColumns(
                jdbcClient, "source_db", "source_table", Arrays.asList("id"));

        Assertions.assertEquals("id", result.get(0).getName());
        Assertions.assertEquals(PrimitiveType.VARCHAR, result.get(0).getDataType());
        Assertions.assertEquals(ScalarType.MAX_VARCHAR_LENGTH, result.get(0).getType().getLength());
        Assertions.assertEquals(PrimitiveType.STRING, result.get(1).getDataType());
    }

    @Test
    public void testNestedBinaryColumnsMatchCdcJsonCarrier() {
        List<Column> columns = new ArrayList<>();
        columns.add(new Column("payloads", new ArrayType(ScalarType.createVarbinaryType(16))));
        columns.add(new Column("nested", new ArrayType(new ArrayType(ScalarType.createVarbinaryType(16)))));
        Mockito.when(jdbcClient.getColumnsFromJdbc("source_db", "source_table")).thenReturn(columns);

        List<Column> result = StreamingJobUtils.getColumns(
                jdbcClient, "source_db", "source_table", new ArrayList<>());

        Assertions.assertEquals(new ArrayType(ScalarType.createStringType()), result.get(0).getType());
        Assertions.assertEquals(new ArrayType(new ArrayType(ScalarType.createStringType())), result.get(1).getType());
    }

    @Test
    public void testCdcRetainsTimestampCarrierIndependentlyOfJdbcCatalogMapping() {
        List<Column> columns = new ArrayList<>();
        columns.add(new Column("event_time", ScalarType.createTimeStampTzType(6)));
        columns.add(new Column("millis", ScalarType.createTimeStampTzType(3)));
        columns.add(new Column("seconds", ScalarType.createTimeStampTzType(0)));
        columns.add(new Column("local_time", ScalarType.createDatetimeV2Type(6)));
        columns.add(new Column("events", new ArrayType(new ArrayType(ScalarType.createTimeStampTzType(6)))));
        Mockito.when(jdbcClient.getColumnsFromJdbc("source_db", "source_table")).thenReturn(columns);

        List<Column> result = StreamingJobUtils.getColumns(
                jdbcClient, "source_db", "source_table", Arrays.asList("event_time"));

        // CDC emits wall-clock carriers for both snapshots and binlog records, including keys.
        Assertions.assertEquals(ScalarType.createDatetimeV2Type(6), result.get(0).getType());
        Assertions.assertEquals(ScalarType.createDatetimeV2Type(3), result.get(1).getType());
        Assertions.assertEquals(ScalarType.createDatetimeV2Type(0), result.get(2).getType());
        Assertions.assertEquals(ScalarType.createDatetimeV2Type(6), result.get(3).getType());
        Assertions.assertEquals(new ArrayType(new ArrayType(ScalarType.createDatetimeV2Type(6))),
                result.get(4).getType());
    }

    @Test
    public void testGetColumnsWithPrimaryKeySorting() throws Exception {
        // Prepare test data
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = Arrays.asList("id", "name");

        // Create mock columns in random order
        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("age", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("id", ScalarType.createType(PrimitiveType.BIGINT)));
        mockColumns.add(new Column("email", ScalarType.createVarcharType(100)));
        mockColumns.add(new Column("name", ScalarType.createVarcharType(50)));
        mockColumns.add(new Column("address", ScalarType.createVarcharType(200)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        List<Column> result = StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);

        // Verify primary keys are at the front in correct order
        Assertions.assertEquals(5, result.size());
        Assertions.assertEquals("id", result.get(0).getName());
        Assertions.assertEquals("name", result.get(1).getName());
        // Verify varchar primary key columns have their length multiplied by 3
        Column nameColumn = result.get(1);
        Assertions.assertEquals(150, nameColumn.getType().getLength()); // 50 * 3
        // Verify non-primary key columns follow
        Assertions.assertEquals("age", result.get(2).getName());
        Assertions.assertEquals("email", result.get(3).getName());
        Assertions.assertEquals("address", result.get(4).getName());
        // Verify non-primary key varchar columns also have their length multiplied by 3
        Column emailColumn = result.get(3);
        Assertions.assertEquals(300, emailColumn.getType().getLength()); // 100 * 3
        Column addressColumn = result.get(4);
        Assertions.assertEquals(600, addressColumn.getType().getLength()); // 200 * 3
    }

    @Test
    public void testGetColumnsWithVarcharTypeConversion() throws Exception {
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = Arrays.asList("id");

        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("id", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("short_name", ScalarType.createVarcharType(50)));
        mockColumns.add(new Column("long_name", ScalarType.createVarcharType(20000)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        List<Column> result = StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);

        // Verify varchar length multiplication by 3
        Column shortName = result.stream()
                .filter(col -> col.getName().equals("short_name"))
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(shortName);
        Assertions.assertEquals(150, shortName.getType().getLength()); // 50 * 3

        // Verify long varchar becomes STRING type
        Column longName = result.stream()
                .filter(col -> col.getName().equals("long_name"))
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(longName);
        Assertions.assertTrue(longName.getType().isStringType());
    }

    @Test
    public void testGetColumnsWithStringTypeAsPrimaryKey() throws Exception {
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = Arrays.asList("id");

        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("id", ScalarType.createStringType()));
        mockColumns.add(new Column("name", ScalarType.createVarcharType(50)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        List<Column> result = StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);

        // Verify string type primary key is converted to varchar
        Column idColumn = result.stream()
                .filter(col -> col.getName().equals("id"))
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(idColumn);
        Assertions.assertTrue(idColumn.getType().isVarchar());
        Assertions.assertEquals(ScalarType.MAX_VARCHAR_LENGTH, idColumn.getType().getLength());
    }

    @Test
    public void testGetColumnsWithEmptyPrimaryKeys() throws Exception {
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = new ArrayList<>();

        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("col1", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("col2", ScalarType.createVarcharType(100)));
        mockColumns.add(new Column("col3", ScalarType.createType(PrimitiveType.BIGINT)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        List<Column> result = StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);

        // Verify columns maintain original order when no primary keys
        Assertions.assertEquals(3, result.size());
        Assertions.assertEquals("col1", result.get(0).getName());
        Assertions.assertEquals("col2", result.get(1).getName());
        Assertions.assertEquals("col3", result.get(2).getName());
    }

    @Test
    public void testGetColumnsWithMultiplePrimaryKeys() throws Exception {
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = Arrays.asList("pk3", "pk1", "pk2");

        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("data1", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("pk1", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("data2", ScalarType.createVarcharType(100)));
        mockColumns.add(new Column("pk2", ScalarType.createType(PrimitiveType.BIGINT)));
        mockColumns.add(new Column("pk3", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("data3", ScalarType.createVarcharType(50)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        List<Column> result = StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);

        // Verify primary keys are sorted in the order defined in primaryKeys list
        Assertions.assertEquals(6, result.size());
        Assertions.assertEquals("pk3", result.get(0).getName());
        Assertions.assertEquals("pk1", result.get(1).getName());
        Assertions.assertEquals("pk2", result.get(2).getName());
        // Verify non-primary keys follow
        Assertions.assertEquals("data1", result.get(3).getName());
        Assertions.assertEquals("data2", result.get(4).getName());
        Assertions.assertEquals("data3", result.get(5).getName());
    }

    @Test
    public void testGetColumnsWithUnsupportedColumnType() throws Exception {
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = Arrays.asList("id");

        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("id", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("unsupported_col", new ScalarType(PrimitiveType.UNSUPPORTED)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        // This should throw IllegalArgumentException due to unsupported column type
        try {
            StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);
            Assertions.fail("Expected IllegalArgumentException to be thrown");
        } catch (IllegalArgumentException e) {
            // Verify the exception message contains expected information
            String message = e.getMessage();
            Assertions.assertTrue(message.contains("Unsupported column type"));
            Assertions.assertTrue(message.contains("test_table"));
            Assertions.assertTrue(message.contains("unsupported_col"));
        }
    }

    @Test
    public void testGetColumnsWithVarcharPrimaryKeyLengthMultiplication() throws Exception {
        String database = "test_db";
        String table = "test_table";
        List<String> primaryKeys = Arrays.asList("pk_varchar", "pk_int");

        List<Column> mockColumns = new ArrayList<>();
        mockColumns.add(new Column("pk_int", ScalarType.createType(PrimitiveType.INT)));
        mockColumns.add(new Column("pk_varchar", ScalarType.createVarcharType(100)));
        mockColumns.add(new Column("normal_varchar", ScalarType.createVarcharType(50)));

        Mockito.when(jdbcClient.getColumnsFromJdbc(ArgumentMatchers.anyString(), ArgumentMatchers.anyString())).thenReturn(mockColumns);
        List<Column> result = StreamingJobUtils.getColumns(jdbcClient, database, table, primaryKeys);

        // Verify varchar primary key column has length multiplied by 3
        Column pkVarcharColumn = result.stream()
                .filter(col -> col.getName().equals("pk_varchar"))
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(pkVarcharColumn);
        Assertions.assertEquals(300, pkVarcharColumn.getType().getLength()); // 100 * 3

        // Verify normal varchar column also has length multiplied by 3
        Column normalVarcharColumn = result.stream()
                .filter(col -> col.getName().equals("normal_varchar"))
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(normalVarcharColumn);
        Assertions.assertEquals(150, normalVarcharColumn.getType().getLength()); // 50 * 3
    }

    @Test
    public void testGetOceanBaseRemoteDbName() {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.DATABASE, "test_db");

        Assertions.assertEquals("test_db",
                StreamingJobUtils.getRemoteDbName(DataSourceType.OCEANBASE, properties));
    }

    @Test
    public void testGenerateCreateTableCmdsClosesJdbcClientOnFailure() {
        Map<String, String> properties = new HashMap<>();
        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class,
                Mockito.CALLS_REAL_METHODS)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(DataSourceType.OCEANBASE, properties))
                    .thenReturn(jdbcClient);
            utils.when(() -> StreamingJobUtils.getRemoteDbName(DataSourceType.OCEANBASE, properties))
                    .thenReturn("test_db");
            Mockito.when(jdbcClient.getTablesNameList("test_db")).thenReturn(new ArrayList<>());

            Assertions.assertThrows(JobException.class, () -> StreamingJobUtils.generateCreateTableCmds(
                    "target_db", DataSourceType.OCEANBASE, properties, new HashMap<>()));

            Mockito.verify(jdbcClient).closeClient();
        }
    }

    @Test
    public void testGenerateCreateTableCmdsFindsMixedCasePrecreatedTargetWhenStoredLowerCase() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.SCHEMA, "source_db");
        properties.put(DataSourceConfigKeys.TABLE + ".source_table."
                + DataSourceConfigKeys.TABLE_TARGET_TABLE_SUFFIX, "MixedTarget");

        Database targetDatabase = new Database(1L, "target_db");
        targetDatabase.registerTable(new OlapTable(2L, "mixedtarget", new ArrayList<>(), KeysType.UNIQUE_KEYS,
                null, null));
        Env env = Mockito.mock(Env.class);
        InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
        Mockito.when(internalCatalog.getDbNullable("target_db")).thenReturn(targetDatabase);
        Mockito.when(jdbcClient.getTablesNameList("source_db"))
                .thenReturn(Arrays.asList("source_table"));
        Mockito.when(jdbcClient.getPrimaryKeys("source_db", "source_table"))
                .thenReturn(Arrays.asList("id"));
        Mockito.when(jdbcClient.getColumnsFromJdbc("source_db", "source_table"))
                .thenReturn(Arrays.asList(
                        new Column("id", ScalarType.createType(PrimitiveType.INT)),
                        new Column("unsupported_col", new ScalarType(PrimitiveType.UNSUPPORTED))));

        int originalLowerCaseTableNames = GlobalVariable.lowerCaseTableNames;
        GlobalVariable.lowerCaseTableNames = 1;
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class,
                        Mockito.CALLS_REAL_METHODS)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            utils.when(() -> StreamingJobUtils.getJdbcClient(DataSourceType.POSTGRES, properties))
                    .thenReturn(jdbcClient);

            Assertions.assertFalse(StreamingJobUtils.generateCreateTableCmds(
                    "target_db", DataSourceType.POSTGRES, properties, new HashMap<>())
                    .get("source_table").isPresent());
        } finally {
            GlobalVariable.lowerCaseTableNames = originalLowerCaseTableNames;
        }
    }

    @Test
    public void testGenerateCreateTableCmdsWithRegexIncludeTables() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.SCHEMA, "source_db");
        properties.put(DataSourceConfigKeys.INCLUDE_TABLES, "sys_config_bak_.*, user_[0-9]+");

        Database targetDatabase = new Database(1L, "target_db");
        targetDatabase.registerTable(new OlapTable(2L, "sys_config_bak_20260730", new ArrayList<>(),
                KeysType.UNIQUE_KEYS, null, null));
        targetDatabase.registerTable(new OlapTable(3L, "user_123", new ArrayList<>(),
                KeysType.UNIQUE_KEYS, null, null));
        Env env = Mockito.mock(Env.class);
        InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
        Mockito.when(internalCatalog.getDbNullable("target_db")).thenReturn(targetDatabase);
        Mockito.when(jdbcClient.getTablesNameList("source_db"))
                .thenReturn(Arrays.asList("sys_config_bak_20260730", "sys_config", "user_123", "user_abc"));
        Mockito.when(jdbcClient.getPrimaryKeys(ArgumentMatchers.anyString(), ArgumentMatchers.anyString()))
                .thenReturn(Arrays.asList("id"));

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class,
                        Mockito.CALLS_REAL_METHODS)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            utils.when(() -> StreamingJobUtils.getJdbcClient(DataSourceType.POSTGRES, properties))
                    .thenReturn(jdbcClient);

            Map<String, ?> cmds = StreamingJobUtils.generateCreateTableCmds(
                    "target_db", DataSourceType.POSTGRES, properties, new HashMap<>());
            // Only tables matching the regex patterns are kept
            Assertions.assertEquals(2, cmds.size());
            Assertions.assertTrue(cmds.containsKey("sys_config_bak_20260730"));
            Assertions.assertTrue(cmds.containsKey("user_123"));
        }
    }

    @Test
    public void testGenerateCreateTableCmdsWithExcludeTablesAndTrim() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.SCHEMA, "source_db");
        properties.put(DataSourceConfigKeys.EXCLUDE_TABLES, " sys_config_bak_.* , user_123 ");

        Database targetDatabase = new Database(1L, "target_db");
        targetDatabase.registerTable(new OlapTable(2L, "sys_config", new ArrayList<>(),
                KeysType.UNIQUE_KEYS, null, null));
        targetDatabase.registerTable(new OlapTable(3L, "user_456", new ArrayList<>(),
                KeysType.UNIQUE_KEYS, null, null));
        Env env = Mockito.mock(Env.class);
        InternalCatalog internalCatalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(internalCatalog);
        Mockito.when(internalCatalog.getDbNullable("target_db")).thenReturn(targetDatabase);
        Mockito.when(jdbcClient.getTablesNameList("source_db"))
                .thenReturn(Arrays.asList("sys_config_bak_20260730", "sys_config", "user_123", "user_456"));
        Mockito.when(jdbcClient.getPrimaryKeys(ArgumentMatchers.anyString(), ArgumentMatchers.anyString()))
                .thenReturn(Arrays.asList("id"));

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class,
                        Mockito.CALLS_REAL_METHODS)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            utils.when(() -> StreamingJobUtils.getJdbcClient(DataSourceType.POSTGRES, properties))
                    .thenReturn(jdbcClient);

            Map<String, ?> cmds = StreamingJobUtils.generateCreateTableCmds(
                    "target_db", DataSourceType.POSTGRES, properties, new HashMap<>());
            // Patterns are trimmed, then matched: backup tables and user_123 are excluded
            Assertions.assertEquals(2, cmds.size());
            Assertions.assertTrue(cmds.containsKey("sys_config"));
            Assertions.assertTrue(cmds.containsKey("user_456"));
        }
    }

    @Test
    public void testGenerateCreateTableCmdsWithInvalidRegexFailsFast() {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.SCHEMA, "source_db");
        properties.put(DataSourceConfigKeys.INCLUDE_TABLES, "sys_[0-9");

        JobException exception = Assertions.assertThrows(JobException.class,
                () -> StreamingJobUtils.generateCreateTableCmds(
                        "target_db", DataSourceType.POSTGRES, properties, new HashMap<>()));
        Assertions.assertTrue(exception.getMessage().contains("Invalid regular expression"));
        Assertions.assertTrue(exception.getMessage().contains("sys_[0-9"));
    }
}
