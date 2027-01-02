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

package org.apache.doris.tablefunction;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.SmallFileMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.CdcTableSchema;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.FetchRecordRequest;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.extensions.insert.streaming.StreamingInsertJob;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.functions.table.CdcStream;
import org.apache.doris.qe.ConnectContext;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CdcStreamTableValuedFunctionTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    public void testPaddedTableNameMatchesSchemaAndReaderPayload() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.TABLE, " test_table ");
        Assertions.assertEquals("id", getTableColumns(properties).get(0).getName());
        for (boolean job : List.of(false, true)) {
            if (job) {
                properties.put(CdcStreamTableValuedFunction.TASK_ID_KEY, "task");
                properties.put(CdcStreamTableValuedFunction.META_KEY, "{}");
            }
            CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(properties);
            FetchRecordRequest request = OBJECT_MAPPER.readValue(
                    function.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
            Assertions.assertEquals("test_table", request.getConfig().get(DataSourceConfigKeys.TABLE));
        }
        Assertions.assertEquals(" test_table ", properties.get(DataSourceConfigKeys.TABLE));
    }

    @Test
    public void testWhitespaceOnlyTableIsRejected() {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.TABLE, "   ");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> new CdcStreamTableValuedFunction(properties));
        Assertions.assertEquals("table is required", error.getDetailMessage());
    }

    @Test
    public void testCdcStreamErrorOmitsCredentials() {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.PASSWORD, "db_secret");
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://host/db?socketFactory=url_secret");
        CdcStream stream = new CdcStream(new Properties(properties));
        Throwable error = Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                stream::getCatalogFunction);
        Assertions.assertTrue(error.getMessage().contains("socketFactory"));
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            Assertions.assertFalse(cause.getMessage().contains("jdbc:"));
            Assertions.assertFalse(cause.getMessage().contains("secret"));
        }
    }

    @Test
    public void testUrlValidationAppliesToStandaloneTvfButNotRecoveredJob() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost/db?allowLoadLocalInfile=false");
        // SQL properties cannot opt a standalone request out of validation.
        properties.put(CdcStreamTableValuedFunction.JOB_ID_KEY, "123");
        ConnectContext context = new ConnectContext();
        try (MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            contexts.when(ConnectContext::get).thenReturn(context);
            Assertions.assertThrows(AnalysisException.class,
                    () -> new CdcStreamTableValuedFunction(properties));
            Assertions.assertDoesNotThrow(() -> new CdcStreamTableValuedFunction(properties, false, null));
            context.getState().setInternal(true);
            Assertions.assertDoesNotThrow(() -> new CdcStreamTableValuedFunction(properties));
        }
    }

    @Test
    public void testIncludeTablesCannotOverrideSingleTable() {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.INCLUDE_TABLES, "another_table");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> new CdcStreamTableValuedFunction(properties));
        Assertions.assertEquals("cdc_stream uses table; include_tables is not supported", error.getDetailMessage());
    }

    @Test
    public void testMysqlAcceptsLowercaseSchemaTableWithoutChangingReaderConfig() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.TABLE, "TEST_TABLE");
        for (boolean job : List.of(false, true)) {
            if (job) {
                properties.put(CdcStreamTableValuedFunction.TASK_ID_KEY, "task");
                properties.put(CdcStreamTableValuedFunction.META_KEY, "{}");
            }
            Assertions.assertEquals("id", getTableColumns(properties).get(0).getName());
            CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(properties);
            FetchRecordRequest request = OBJECT_MAPPER.readValue(
                    function.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
            Assertions.assertEquals("TEST_TABLE", request.getConfig().get(DataSourceConfigKeys.TABLE));
        }
        Assertions.assertEquals("TEST_TABLE", properties.get(DataSourceConfigKeys.TABLE));
    }

    @Test
    public void testDeleteSignIsExcludedByDefault() throws Exception {
        List<Column> columns = getTableColumns(baseProperties());

        Assertions.assertEquals(1, columns.size());
        Assertions.assertEquals("id", columns.get(0).getName());
    }

    @Test
    public void testDeleteSignIsIncludedWhenEnabled() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(CdcStreamTableValuedFunction.INCLUDE_DELETE_SIGN, "true");

        List<Column> columns = getTableColumns(properties);

        Assertions.assertEquals(2, columns.size());
        Column deleteSign = columns.get(1);
        Assertions.assertEquals(Column.DELETE_SIGN, deleteSign.getName());
        Assertions.assertEquals(PrimitiveType.TINYINT, deleteSign.getType().getPrimitiveType());
        Assertions.assertFalse(deleteSign.isAllowNull());
    }

    @Test
    public void testTimestampColumnsMatchCdcJsonCarrier() throws Exception {
        List<Column> sourceColumns = new ArrayList<>();
        sourceColumns.add(new Column("event_time", ScalarType.createDatetimeV2Type(6)));
        sourceColumns.add(new Column("events", new ArrayType(ScalarType.createDatetimeV2Type(3))));
        List<Column> columns = getTableColumns(baseProperties(), sourceColumns);

        // The CDC HTTP stream contains unzoned text, not JDBC's UTC instant carrier.
        Assertions.assertEquals(ScalarType.createDatetimeV2Type(6), columns.get(0).getType());
        Assertions.assertEquals(new ArrayType(ScalarType.createDatetimeV2Type(3)), columns.get(1).getType());
    }

    @Test
    public void testBinaryColumnsMatchCdcJsonCarrier() throws Exception {
        List<Column> sourceColumns = new ArrayList<>();
        sourceColumns.add(new Column("payload", ScalarType.createStringType()));
        sourceColumns.add(new Column("payloads", new ArrayType(ScalarType.createStringType())));
        sourceColumns.add(new Column("nested", new ArrayType(new ArrayType(ScalarType.createStringType()))));
        List<Column> columns = getTableColumns(baseProperties(), sourceColumns);

        // JSON transports bytes as Base64 text; the TVF must not label that text as raw binary.
        Assertions.assertEquals("\"AQI=\"", OBJECT_MAPPER.writeValueAsString(new byte[] {1, 2}));
        Assertions.assertEquals(ScalarType.createStringType(), columns.get(0).getType());
        Assertions.assertEquals(new ArrayType(ScalarType.createStringType()), columns.get(1).getType());
        Assertions.assertEquals(new ArrayType(new ArrayType(ScalarType.createStringType())), columns.get(2).getType());
    }

    @Test
    public void testInvalidIncludeDeleteSignIsRejected() {
        Map<String, String> properties = baseProperties();
        properties.put(CdcStreamTableValuedFunction.INCLUDE_DELETE_SIGN, "invalid");

        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> new CdcStreamTableValuedFunction(properties));

        Assertions.assertTrue(exception.getMessage().contains("include_delete_sign"));
    }

    @Test
    public void testInvalidSnapshotPropertiesAreRejected() {
        for (String key : List.of(DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE,
                DataSourceConfigKeys.SNAPSHOT_PARALLELISM)) {
            for (String value : List.of("oops", "0", "-1", "2147483648")) {
                Map<String, String> properties = baseProperties();
                properties.put(key, value);
                AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                        () -> CdcStreamTableValuedFunction.validateProperties(properties));
                Assertions.assertTrue(exception.getMessage().contains(key));
            }
        }
    }

    @Test
    public void testSnapshotParallelismRequiresEnoughServerIds() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.SERVER_ID, "5400-5401");
        properties.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "3");
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> CdcStreamTableValuedFunction.validateProperties(properties));
        Assertions.assertTrue(exception.getMessage().contains("server_id range size 2"));

        properties.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "2");
        CdcStreamTableValuedFunction.validateProperties(properties);
    }

    @Test
    public void testPostgresRequiresDatabaseEvenWhenPresentInJdbcUrl() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.TYPE, "postgres");
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5432/test_db");
        properties.put(DataSourceConfigKeys.SCHEMA, "public");
        properties.remove(DataSourceConfigKeys.DATABASE);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> CdcStreamTableValuedFunction.validateProperties(properties));
        Assertions.assertEquals("database is required for PostgreSQL", error.getDetailMessage());
        properties.put(DataSourceConfigKeys.DATABASE, "");
        Assertions.assertThrows(AnalysisException.class,
                () -> CdcStreamTableValuedFunction.validateProperties(properties));
        properties.put(DataSourceConfigKeys.DATABASE, "other_db");
        CdcStreamTableValuedFunction.validateProperties(properties);
    }

    @Test
    public void testMysqlJdbcUrlIsNormalizedInPayload() throws Exception {
        CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(baseProperties());

        FetchRecordRequest request = OBJECT_MAPPER.readValue(
                function.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
        Assertions.assertEquals("jdbc:mysql://localhost:3306/test_db?yearIsDateType=false"
                        + "&tinyInt1isBit=false&useUnicode=true&characterEncoding=utf-8",
                request.getConfig().get(DataSourceConfigKeys.JDBC_URL));
    }

    @Test
    public void testUnsafeMysqlUrlIsRejectedAtTvfEntry() {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost/test_db?socketFactory=custom");
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> new CdcStreamTableValuedFunction(properties));
        Assertions.assertTrue(failure.getMessage().contains("socketFactory"));
    }

    @Test
    public void testCertificateUsesSessionOrJobDatabaseWithoutChangingOriginalReference() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        SmallFileMgr files = Mockito.mock(SmallFileMgr.class);
        ConnectContext context = new ConnectContext();
        context.setDatabase("certificate_db");
        ConnectContext alterContext = new ConnectContext();
        alterContext.setDatabase("other_db");
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getSmallFileMgr()).thenReturn(files);
        Mockito.when(env.getMasterHost()).thenReturn("master.example");
        Mockito.when(env.getMasterHttpPort()).thenReturn(18030);
        Mockito.when(catalog.getDbNullable("certificate_db")).thenReturn(new Database(42L, "certificate_db"));
        SmallFileMgr.SmallFile file = new SmallFileMgr.SmallFile(42L, StreamingInsertJob.JOB_FILE_CATALOG,
                "ca.pem", 7L, "", 0L, "abc", true);
        Mockito.when(files.getSmallFile(42L, StreamingInsertJob.JOB_FILE_CATALOG, "ca.pem", true)).thenReturn(file);
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.SSL_ROOTCERT, "FILE:ca.pem");
        try (MockedStatic<Env> environment = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            environment.when(Env::getCurrentEnv).thenReturn(env);
            contexts.when(ConnectContext::get).thenReturn(context);
            for (boolean job : List.of(false, true)) {
                if (job) {
                    properties.put(CdcStreamTableValuedFunction.TASK_ID_KEY, "task");
                    properties.put(CdcStreamTableValuedFunction.META_KEY, "{}");
                }
                CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(properties);
                FetchRecordRequest request = OBJECT_MAPPER.readValue(
                        function.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
                Assertions.assertEquals("FILE:7:abc", request.getConfig().get(DataSourceConfigKeys.SSL_ROOTCERT));
                Assertions.assertEquals("master.example:18030", request.getFrontendAddress());
                Assertions.assertEquals("FILE:ca.pem", properties.get(DataSourceConfigKeys.SSL_ROOTCERT));
            }
            contexts.when(ConnectContext::get).thenReturn(alterContext);
            CdcStreamTableValuedFunction altered = new CdcStreamTableValuedFunction(properties, false, 42L);
            FetchRecordRequest request = OBJECT_MAPPER.readValue(
                    altered.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
            Assertions.assertEquals("FILE:7:abc", request.getConfig().get(DataSourceConfigKeys.SSL_ROOTCERT));
            Assertions.assertEquals("FILE:ca.pem", properties.get(DataSourceConfigKeys.SSL_ROOTCERT));
            Assertions.assertSame(alterContext, ConnectContext.get());
            Assertions.assertEquals("other_db", alterContext.getDatabase());
            Mockito.verify(catalog, Mockito.never()).getDbNullable("other_db");
        }
        Mockito.verify(files, Mockito.times(3))
                .getSmallFile(42L, StreamingInsertJob.JOB_FILE_CATALOG, "ca.pem", true);
    }

    @Test
    public void testNewAndLegacyTasksAcceptUnusedDriverProperties() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.DRIVER_CLASS, "custom.Driver");
        properties.put(DataSourceConfigKeys.DRIVER_URL, "https://ignored.invalid/driver.jar");
        CdcStreamTableValuedFunction newFunction = new CdcStreamTableValuedFunction(properties);
        FetchRecordRequest newRequest = OBJECT_MAPPER.readValue(
                newFunction.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
        Assertions.assertEquals("custom.Driver", newRequest.getConfig().get(DataSourceConfigKeys.DRIVER_CLASS));
        Assertions.assertEquals("https://ignored.invalid/driver.jar", newRequest.getConfig().get(DataSourceConfigKeys.DRIVER_URL));
        properties.put(CdcStreamTableValuedFunction.TASK_ID_KEY, "legacy-task");
        properties.put(CdcStreamTableValuedFunction.META_KEY, "{}");
        CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(properties);
        FetchRecordRequest request = OBJECT_MAPPER.readValue(
                function.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
        Assertions.assertEquals("custom.Driver", request.getConfig().get(DataSourceConfigKeys.DRIVER_CLASS));
        Assertions.assertEquals("https://ignored.invalid/driver.jar", request.getConfig().get(DataSourceConfigKeys.DRIVER_URL));
    }

    private List<Column> getTableColumns(Map<String, String> properties) throws Exception {
        List<Column> sourceColumns = new ArrayList<>();
        sourceColumns.add(new Column("id", PrimitiveType.INT));
        return getTableColumns(properties, sourceColumns);
    }

    private List<Column> getTableColumns(Map<String, String> properties, List<Column> sourceColumns) throws Exception {
        CdcTableSchema table = new CdcTableSchema();
        table.setDatabaseName("test_db");
        table.setTableName("test_table");
        table.setPrimaryKeys(List.of());
        table.setMappingErrors(Map.of());
        List<CdcColumn> columns = new ArrayList<>();
        for (Column column : sourceColumns) {
            columns.add(new CdcColumn(column.getName(), "source type", org.apache.doris.nereids.types.DataType.fromCatalogType(column.getType()).toSql(),
                    column.isAllowNull(), column.getComment()));
        }
        table.setColumns(columns);
        try (MockedStatic<StreamingJobUtils> utils = Mockito.mockStatic(StreamingJobUtils.class, Mockito.CALLS_REAL_METHODS)) {
            utils.when(() -> StreamingJobUtils.getTableSchemas(Mockito.eq(DataSourceType.MYSQL), Mockito.anyMap(),
                    Mockito.anyString(), Mockito.eq(false), Mockito.isNull())).thenReturn(List.of(table));
            return new CdcStreamTableValuedFunction(properties).getTableColumns();
        }
    }

    private Map<String, String> baseProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put(DataSourceConfigKeys.TYPE, "mysql");
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/test_db");
        properties.put(DataSourceConfigKeys.DATABASE, "test_db");
        properties.put(DataSourceConfigKeys.TABLE, "test_table");
        properties.put(DataSourceConfigKeys.OFFSET, "initial");
        return properties;
    }
}
