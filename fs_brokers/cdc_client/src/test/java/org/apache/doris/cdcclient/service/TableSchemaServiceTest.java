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

package org.apache.doris.cdcclient.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.doris.cdcclient.controller.ClientController;
import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;
import org.apache.doris.job.cdc.response.GetTableSchemasResult;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

class TableSchemaServiceTest {
    @BeforeAll
    static void loadDriversBeforeMockingDriverManager() throws Exception {
        // Driver static registration must not be intercepted by the connection mock.
        Class.forName("com.mysql.cj.jdbc.Driver");
        Class.forName("org.postgresql.Driver");
    }

    @Test
    void controllerSerializesSuccessAndDoesNotWrapInspectionFailuresAsSuccess() throws Exception {
        TableSchemaService service = Mockito.mock(TableSchemaService.class);
        ClientController controller = new ClientController();
        var field = ClientController.class.getDeclaredField("tableSchemaService");
        field.setAccessible(true);
        field.set(controller, service);
        GetTableSchemasRequest request = new GetTableSchemasRequest();
        GetTableSchemasResult result = new GetTableSchemasResult();
        result.setTables(List.of());
        Mockito.when(service.getTableSchemas(request)).thenReturn(result);
        ObjectMapper mapper = new ObjectMapper();
        var success = mapper.valueToTree(controller.getTableSchemas(request));
        assertEquals(0, success.get("code").asInt());
        assertTrue(success.get("data").get("tables").isArray());
        Mockito.when(service.getTableSchemas(request))
                .thenThrow(new SQLException("inspection failed"));
        var failure = mapper.valueToTree(controller.getTableSchemas(request));
        assertEquals(1, failure.get("code").asInt());
        assertEquals("inspection failed", failure.get("data").asText());
    }

    @Test
    void inspectionConnectionUsesOneMinuteDefaultsAndPreservesExplicitTimeouts() throws Exception {
        for (DataSource source : DataSource.values()) {
            for (boolean explicit : List.of(false, true)) {
                boolean postgres = source == DataSource.POSTGRES;
                String baseUrl =
                        postgres
                                ? "jdbc:postgresql://localhost:5433/source_db"
                                : "jdbc:mysql://localhost:3307/source_db";
                String url = baseUrl + (explicit ? "?connectTimeout=7&socketTimeout=0" : "");
                Map<String, String> config =
                        new HashMap<>(
                                Map.of(
                                        DataSourceConfigKeys.JDBC_URL, url,
                                        DataSourceConfigKeys.USER, "source_user",
                                        DataSourceConfigKeys.PASSWORD, "secret",
                                        DataSourceConfigKeys.SCHEMA, "public"));
                if (!postgres) {
                    config.put(DataSourceConfigKeys.DATABASE, "source_db");
                }
                GetTableSchemasRequest request = new GetTableSchemasRequest();
                request.setDataSource(source.name());
                request.setConfig(config);
                SQLException failure = new SQLException("driver connection failed", "08001");
                try (var driver = Mockito.mockStatic(DriverManager.class)) {
                    driver.when(
                                    () ->
                                            DriverManager.getConnection(
                                                    Mockito.eq(baseUrl),
                                                    Mockito.any(Properties.class)))
                            .thenAnswer(
                                    invocation -> {
                                        Properties properties = invocation.getArgument(1);
                                        String timeout = postgres ? "60" : "60000";
                                        assertEquals(
                                                explicit ? "7" : timeout,
                                                properties.getProperty("connectTimeout"));
                                        assertEquals(
                                                explicit ? "0" : timeout,
                                                properties.getProperty("socketTimeout"));
                                        assertEquals("source_user", properties.getProperty("user"));
                                        assertEquals("secret", properties.getProperty("password"));
                                        throw failure;
                                    });
                    SQLException result =
                            assertThrows(
                                    SQLException.class,
                                    () -> new TableSchemaService().getTableSchemas(request));
                    assertEquals("08001", result.getSQLState());
                    assertSame(failure, result.getCause());
                    driver.verify(
                            () ->
                                    DriverManager.getConnection(
                                            Mockito.eq(baseUrl), Mockito.any(Properties.class)));
                }
            }
        }
    }

    @Test
    void postgresEmptyDatabaseFallsBackToUrlAndExplicitDatabaseTakesPrecedence() throws Exception {
        for (String database : List.of("", "configured_db")) {
            GetTableSchemasRequest request = new GetTableSchemasRequest();
            request.setDataSource("POSTGRES");
            request.setConfig(
                    Map.of(
                            DataSourceConfigKeys.JDBC_URL, "jdbc:postgresql://localhost:5433/url_db",
                            DataSourceConfigKeys.DATABASE, database,
                            DataSourceConfigKeys.SCHEMA, "public",
                            DataSourceConfigKeys.USER, "source_user",
                            DataSourceConfigKeys.PASSWORD, "secret"));
            SQLException failure = new SQLException("stop before metadata discovery", "08001");
            try (var driver = Mockito.mockStatic(DriverManager.class)) {
                driver.when(
                                () ->
                                        DriverManager.getConnection(
                                                Mockito.anyString(), Mockito.any(Properties.class)))
                        .thenThrow(failure);
                SQLException result =
                        assertThrows(
                                SQLException.class,
                                () -> new TableSchemaService().getTableSchemas(request));
                assertSame(failure, result.getCause());
                String expectedDatabase = database.isEmpty() ? "url_db" : database;
                driver.verify(
                        () ->
                                DriverManager.getConnection(
                                        Mockito.eq("jdbc:postgresql://localhost:5433/" + expectedDatabase),
                                        Mockito.any(Properties.class)));
            }
        }
    }

    @Test
    void inspectionClosesConnectionOnSuccessAndMetadataFailure() throws Exception {
        for (boolean fail : List.of(false, true)) {
            Connection connection = Mockito.mock(Connection.class);
            DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
            Mockito.when(connection.getMetaData()).thenReturn(metadata);
            SQLException failure = new SQLException("metadata denied", "42000");
            if (fail) {
                Mockito.when(
                                metadata.getTables(
                                        Mockito.anyString(),
                                        Mockito.anyString(),
                                        Mockito.isNull(),
                                        Mockito.any(String[].class)))
                        .thenThrow(failure);
            } else {
                ResultSet tables = Mockito.mock(ResultSet.class);
                Mockito.when(metadata.getTables("db", "db", null, new String[] {"TABLE"}))
                        .thenReturn(tables);
                Mockito.when(tables.next()).thenReturn(true, false);
                Mockito.when(tables.getString("TABLE_CAT")).thenReturn("db");
                Mockito.when(tables.getString("TABLE_NAME")).thenReturn("t");
                ResultSet keys = Mockito.mock(ResultSet.class);
                Mockito.when(metadata.getPrimaryKeys("db", "db", "t")).thenReturn(keys);
                ResultSet columns = Mockito.mock(ResultSet.class);
                Mockito.when(metadata.getColumns("db", "db", "t", null)).thenReturn(columns);
                Mockito.when(columns.next()).thenReturn(true, false);
                Mockito.when(columns.getString("TABLE_CAT")).thenReturn("db");
                Mockito.when(columns.getString("TABLE_NAME")).thenReturn("t");
                Mockito.when(columns.getString("COLUMN_NAME")).thenReturn("id");
                Mockito.when(columns.getString("TYPE_NAME")).thenReturn("INT");
            }
            GetTableSchemasRequest request = new GetTableSchemasRequest();
            request.setDataSource("MYSQL");
            request.setConfig(
                    Map.of(
                            DataSourceConfigKeys.JDBC_URL,
                            "jdbc:mysql://localhost:3306/db",
                            DataSourceConfigKeys.DATABASE,
                            "db",
                            DataSourceConfigKeys.USER,
                            "u",
                            DataSourceConfigKeys.PASSWORD,
                            "p"));
            try (var driver = Mockito.mockStatic(DriverManager.class)) {
                driver.when(
                                () ->
                                        DriverManager.getConnection(
                                                Mockito.anyString(), Mockito.any(Properties.class)))
                        .thenReturn(connection);
                if (fail) {
                    SQLException result =
                            assertThrows(
                                    SQLException.class,
                                    () -> new TableSchemaService().getTableSchemas(request));
                    assertSame(failure, result.getCause());
                } else {
                    var tables = new TableSchemaService().getTableSchemas(request).getTables();
                    assertEquals(1, tables.size());
                    assertEquals("INT", tables.get(0).getColumns().get(0).getDorisType());
                }
                Mockito.verify(connection).close();
            }
        }
    }

    @Test
    void mysqlMetadataFiltersDatabaseAndTablePatternsExactly() throws Exception {
        for (String databaseField : List.of("TABLE_CAT", "TABLE_SCHEM")) {
            Connection connection = Mockito.mock(Connection.class);
            DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
            Mockito.when(connection.getMetaData()).thenReturn(metadata);
            ResultSet tables = Mockito.mock(ResultSet.class);
            Mockito.when(metadata.getTables("db_%", "db_%", null, new String[] {"TABLE"}))
                    .thenReturn(tables);
            Mockito.when(tables.next()).thenReturn(true, true, false);
            Mockito.when(tables.getString(databaseField)).thenReturn("db_other", "db_%");
            Mockito.when(tables.getString("TABLE_NAME")).thenReturn(" real table ");
            assertEquals(
                    List.of(" real table "),
                    TableSchemaService.discoverTables(connection, DataSource.MYSQL, "db_%", null));
            Mockito.verify(tables).close();

            ResultSet columns = Mockito.mock(ResultSet.class);
            Mockito.when(metadata.getColumns("db_%", "db_%", "t_%", null)).thenReturn(columns);
            Mockito.when(columns.next()).thenReturn(true, true, true, false);
            Mockito.when(columns.getString("TABLE_NAME")).thenReturn("t_%", "t_other", "t_%");
            Mockito.when(columns.getString(databaseField)).thenReturn("db_other", "db_%");
            Mockito.when(columns.getString("COLUMN_NAME")).thenReturn("actual_column");
            Mockito.when(columns.getString("TYPE_NAME")).thenReturn("INT");
            Mockito.when(columns.getInt("COLUMN_SIZE")).thenReturn(10);
            var result = TableSchemaService.readMysqlColumns(connection, "db_%", "t_%");
            assertEquals(1, result.size());
            assertEquals("actual_column", result.get(0).getName());
            Mockito.verify(columns).close();
        }
    }

    @Test
    void singleTableDiscoveryEscapesPatternsAndFiltersExactNames() throws Exception {
        for (DataSource source : DataSource.values()) {
            boolean postgres = source == DataSource.POSTGRES;
            Connection connection = Mockito.mock(Connection.class);
            DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
            ResultSet rows = Mockito.mock(ResultSet.class);
            Mockito.when(connection.getMetaData()).thenReturn(metadata);
            Mockito.when(connection.getCatalog()).thenReturn("db");
            Mockito.when(metadata.getSearchStringEscape()).thenReturn("\\");
            String[] types =
                    postgres ? new String[] {"TABLE", "PARTITIONED TABLE"} : new String[] {"TABLE"};
            Mockito.when(metadata.getTables("db", "db", "t\\_\\%\\\\name", types))
                    .thenReturn(rows);
            Mockito.when(rows.next()).thenReturn(true, true, true, false);
            Mockito.when(rows.getString("TABLE_SCHEM")).thenReturn("other", "db");
            Mockito.when(rows.getString("TABLE_NAME")).thenReturn("t_other", "t_%\\name");
            assertEquals(
                    List.of("t_%\\name"),
                    TableSchemaService.discoverTables(connection, source, "db", "t_%\\name"));
            Mockito.verify(metadata).getTables("db", "db", "t\\_\\%\\\\name", types);
            Mockito.verify(rows).close();
        }
    }

    @Test
    void mysqlMetadataRetainsTypeParametersAndNullability() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
        ResultSet rows = Mockito.mock(ResultSet.class);
        Mockito.when(connection.getMetaData()).thenReturn(metadata);
        Mockito.when(metadata.getColumns("db", "db", "table", null)).thenReturn(rows);
        Mockito.when(rows.next())
                .thenReturn(true, true, true, true, true, true, true, true, true, false);
        Mockito.when(rows.getString("TABLE_CAT")).thenReturn("db");
        Mockito.when(rows.getString("TABLE_NAME")).thenReturn("table");
        Mockito.when(rows.getString("COLUMN_NAME"))
                .thenReturn("amount", "code", "flag", "bits", "vector", "dt", "ts", "time", "dt0");
        Mockito.when(rows.getString("TYPE_NAME"))
                .thenReturn(
                        "DECIMAL UNSIGNED",
                        "CHAR",
                        "BIT",
                        "BIT",
                        "VECTOR",
                        "DATETIME",
                        "TIMESTAMP",
                        "TIME",
                        "DATETIME");
        Mockito.when(rows.getInt("COLUMN_SIZE")).thenReturn(20, 32, 1, 8, 12, 26, 23, 15, 19);
        Mockito.when(rows.getInt("DECIMAL_DIGITS")).thenReturn(6, 0);
        Mockito.when(rows.wasNull())
                .thenReturn(
                        false, false, false, true, false, true, false, true, false, true, false,
                        true, false, true, false, true, false, true);
        Mockito.when(rows.getString("IS_NULLABLE")).thenReturn("NO", "YES", "NO");
        Mockito.when(rows.getString("REMARKS")).thenReturn("source comment");

        var sourceColumns = TableSchemaService.readMysqlColumns(connection, "db", "table");
        var table =
                TableSchemaService.mapTable(
                        DataSource.MYSQL, "db", null, "table", sourceColumns, List.of());
        assertTrue(table.getMappingErrors().isEmpty());
        assertEquals(
                List.of(
                        "DECIMAL(21,6)",
                        "CHAR(96)",
                        "BOOLEAN",
                        "STRING",
                        "ARRAY<FLOAT>",
                        "DATETIME(6)",
                        "DATETIME(3)",
                        "STRING",
                        "DATETIME(0)"),
                table.getColumns().stream()
                        .map(c -> c.getDorisType())
                        .collect(java.util.stream.Collectors.toList()));
        assertFalse(sourceColumns.get(0).isNullable());
        assertTrue(sourceColumns.get(1).isNullable());
        assertFalse(sourceColumns.get(5).isNullable());
        assertFalse(sourceColumns.get(6).isNullable());
        assertTrue(table.getColumns().get(5).isNullable());
        assertTrue(table.getColumns().get(6).isNullable());
        assertEquals("source comment", sourceColumns.get(0).getComment());
        Mockito.verify(rows).close();
    }

    @Test
    void mysqlPrimaryKeysUseDeclaredOrderAndBothDatabaseTerms() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
        ResultSet rows = Mockito.mock(ResultSet.class);
        Mockito.when(connection.getMetaData()).thenReturn(metadata);
        Mockito.when(metadata.getPrimaryKeys("db", "db", "table")).thenReturn(rows);
        Mockito.when(rows.next()).thenReturn(true, true, false);
        Mockito.when(rows.getInt("KEY_SEQ")).thenReturn(2, 1);
        Mockito.when(rows.getString("COLUMN_NAME"))
                .thenReturn("alphabetically_first", "declared_first");
        assertEquals(
                List.of("declared_first", "alphabetically_first"),
                TableSchemaService.primaryKeys(connection, DataSource.MYSQL, "db", "table"));
        Mockito.verify(rows).close();
    }

    @Test
    void preservesColumnsAndMappingFailuresWithoutRequiringPrimaryKey() {
        var columns =
                List.of(
                        CdcSourceColumn.builder()
                                .name("uuid")
                                .nativeType("uuid")
                                .nullable(false)
                                .comment("source comment")
                                .build(),
                        CdcSourceColumn.builder()
                                .name("document")
                                .nativeType("jsonb")
                                .nullable(true)
                                .build(),
                        CdcSourceColumn.builder()
                                .name("unknown")
                                .nativeType("custom_type")
                                .nullable(true)
                                .build(),
                        CdcSourceColumn.builder()
                                .name("json_values")
                                .nativeType("_json")
                                .arrayDimensions(1)
                                .build(),
                        CdcSourceColumn.builder()
                                .name("jsonb_values")
                                .nativeType("_jsonb")
                                .arrayDimensions(1)
                                .build());
        var table =
                TableSchemaService.mapTable(
                        DataSource.POSTGRES, "database", "a.b", "a_%", columns, List.of());
        assertEquals("database", table.getDatabaseName());
        assertEquals("a.b", table.getSchemaName());
        assertEquals("a_%", table.getTableName());
        assertEquals(
                List.of("uuid", "document", "unknown", "json_values", "jsonb_values"),
                table.getColumns().stream()
                        .map(c -> c.getName())
                        .collect(java.util.stream.Collectors.toList()));
        assertEquals("STRING", table.getColumns().get(0).getDorisType());
        assertEquals("source comment", table.getColumns().get(0).getComment());
        assertFalse(table.getColumns().get(0).isNullable());
        assertEquals("JSON", table.getColumns().get(1).getDorisType());
        assertNull(table.getColumns().get(2).getDorisType());
        assertTrue(table.getMappingErrors().get("unknown").contains("custom_type"));
        assertTrue(table.getPrimaryKeys().isEmpty());
        for (int i : List.of(3, 4)) {
            assertEquals(i == 3 ? "_json" : "_jsonb", table.getColumns().get(i).getSourceType());
            assertEquals("ARRAY<STRING>", table.getColumns().get(i).getDorisType());
            assertFalse(table.getMappingErrors().containsKey(table.getColumns().get(i).getName()));
        }
    }

    @Test
    void mysqlAndOceanBaseUseDatabaseWithoutSchema() {
        for (DataSource source : List.of(DataSource.MYSQL, DataSource.OCEANBASE)) {
            var table =
                    TableSchemaService.mapTable(
                            source,
                            "source.db",
                            null,
                            "source.table",
                            List.of(CdcSourceColumn.builder().name("id").nativeType("int").build()),
                            List.of("id"));
            assertEquals("source.db", table.getDatabaseName());
            assertNull(table.getSchemaName());
            assertEquals("source.table", table.getTableName());
        }
    }

    @Test
    void usesSameMapperForPrimaryKeyAndRejectsMultidimensionalArrays() {
        var table =
                TableSchemaService.mapTable(
                        DataSource.POSTGRES,
                        "db",
                        "schema",
                        "table",
                        List.of(
                                CdcSourceColumn.builder().name("id").nativeType("uuid").build(),
                                CdcSourceColumn.builder()
                                        .name("values")
                                        .nativeType("_int4")
                                        .arrayDimensions(2)
                                        .build()),
                        List.of("id"));
        assertEquals("VARCHAR(65533)", table.getColumns().get(0).getDorisType());
        assertNull(table.getColumns().get(1).getDorisType());
        assertTrue(table.getMappingErrors().containsKey("values"));
    }

    @Test
    void nonKeyPostgresNumericColumnsAcceptNullSpecialValues() {
        var columns = List.of(
                CdcSourceColumn.builder().name("id").nativeType("numeric").precision(10).scale(0).build(),
                CdcSourceColumn.builder().name("amount").nativeType("numeric").precision(20).scale(6).build(),
                CdcSourceColumn.builder().name("unbounded").nativeType("numeric").precision(0).build());
        var table = TableSchemaService.mapTable(DataSource.POSTGRES, "db", "public", "t", columns, List.of("id"));
        assertFalse(table.getColumns().get(0).isNullable());
        assertTrue(table.getColumns().get(1).isNullable());
        assertTrue(table.getColumns().get(2).isNullable());
    }

    @Test
    void includeListIsExactAndTakesPrecedence() {
        assertEquals(
                List.of("a_%"),
                TableSchemaService.selectTables(
                        List.of("abc", "a_%"),
                        Map.of(
                                DataSourceConfigKeys.INCLUDE_TABLES,
                                "a_%",
                                DataSourceConfigKeys.EXCLUDE_TABLES,
                                "a_%")));
        assertEquals(
                List.of("abc"),
                TableSchemaService.selectTables(
                        List.of("abc", "a_%"), Map.of(DataSourceConfigKeys.EXCLUDE_TABLES, "a_%")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        TableSchemaService.selectTables(
                                List.of("abc"), Map.of(DataSourceConfigKeys.TABLE, "a_%")));
        assertThrows(
                IllegalArgumentException.class,
                () -> TableSchemaService.selectTables(List.of(), Map.of()));
    }

    @Test
    void createJobUsesStandardBooleanJsonProperty() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        assertFalse(mapper.readValue("{}", GetTableSchemasRequest.class).isCreateJob());
        var request =
                mapper.readValue(
                        mapper.createObjectNode().put("createJob", true).toString(),
                        GetTableSchemasRequest.class);
        assertTrue(request.isCreateJob());
        assertTrue(mapper.writeValueAsString(request).contains("\"createJob\":true"));
        request.setCreateJob(false);
        assertFalse(
                mapper.readValue(mapper.writeValueAsString(request), GetTableSchemasRequest.class)
                        .isCreateJob());
    }

    @Test
    void postgresMetadataFiltersSchemaAndTablePatternsExactly() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        ResultSet columns = mockPostgresColumns(connection, "schema_%", "t_%");
        DatabaseMetaData metadata = connection.getMetaData();
        ResultSet tables = Mockito.mock(ResultSet.class);
        Mockito.when(
                        metadata.getTables(
                                "db",
                                "schema_%",
                                null,
                                new String[] {"TABLE", "PARTITIONED TABLE"}))
                .thenReturn(tables);
        Mockito.when(tables.next()).thenReturn(true, true, true, false);
        Mockito.when(tables.getString("TABLE_SCHEM")).thenReturn("schema_other", "schema_%");
        Mockito.when(tables.getString("TABLE_CAT")).thenReturn("schema_%");
        Mockito.when(tables.getString("TABLE_NAME")).thenReturn("z", "a");
        assertEquals(
                List.of("z", "a"),
                TableSchemaService.discoverTables(connection, DataSource.POSTGRES, "schema_%", null));
        Mockito.verify(tables).close();

        Mockito.when(columns.next()).thenReturn(true, true, true, false);
        Mockito.when(columns.getString("TABLE_SCHEM")).thenReturn("schema_other", "schema_%");
        Mockito.when(columns.getString("TABLE_NAME")).thenReturn("t_other", "t_%");
        Mockito.when(columns.getString("COLUMN_NAME")).thenReturn("actual_column");
        Mockito.when(columns.getString("TYPE_NAME")).thenReturn("int4");
        var result = TableSchemaService.readPostgresColumns(connection, "schema_%", "t_%");
        assertEquals(
                List.of("actual_column"),
                result.stream()
                        .map(CdcSourceColumn::getName)
                        .collect(java.util.stream.Collectors.toList()));
        Mockito.verify(columns).close();
        Mockito.verify(connection, Mockito.never()).prepareStatement(Mockito.anyString());
    }

    @Test
    void postgresMetadataEscapesBackslashesInPatterns() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        ResultSet columns = mockPostgresColumns(connection, "schema\\name", "table\\name");
        DatabaseMetaData metadata = connection.getMetaData();
        Mockito.when(metadata.getColumns("db", "schema\\\\name", "table\\\\name", null))
                .thenReturn(columns);
        Mockito.when(columns.next()).thenReturn(true, false);
        Mockito.when(columns.getString("COLUMN_NAME")).thenReturn("id");
        Mockito.when(columns.getString("TYPE_NAME")).thenReturn("int4");
        assertEquals(
                1,
                TableSchemaService.readPostgresColumns(connection, "schema\\name", "table\\name")
                        .size());

        ResultSet tables = Mockito.mock(ResultSet.class);
        Mockito.when(
                        metadata.getTables(
                                "db",
                                "schema\\\\name",
                                null,
                                new String[] {"TABLE", "PARTITIONED TABLE"}))
                .thenReturn(tables);
        Mockito.when(tables.next()).thenReturn(true, false);
        Mockito.when(tables.getString("TABLE_SCHEM")).thenReturn("schema\\name");
        Mockito.when(tables.getString("TABLE_NAME")).thenReturn("table\\name");
        assertEquals(
                List.of("table\\name"),
                TableSchemaService.discoverTables(connection, DataSource.POSTGRES, "schema\\name", null));
    }

    @Test
    void postgresMetadataRetainsParametersAndSeparatesTargetNullability() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        ResultSet rows = mockPostgresColumns(connection, "public", "t");
        Mockito.when(rows.next()).thenReturn(true, true, true, true, true, true, true, false);
        Mockito.when(rows.getString("COLUMN_NAME"))
                .thenReturn("unbounded", "negative", "items", "ts", "tz", "code", "flag");
        Mockito.when(rows.getString("TYPE_NAME"))
                .thenReturn(
                        "numeric",
                        "numeric",
                        "_numeric",
                        "timestamp",
                        "timestamptz",
                        "bpchar",
                        "bit");
        Mockito.when(rows.getInt("COLUMN_SIZE")).thenReturn(0, 8, 20, 29, 32, 4, 1);
        Mockito.when(rows.getInt("DECIMAL_DIGITS")).thenReturn(0, 2046, 6, 6, 3, 0);
        Mockito.when(rows.wasNull()).thenReturn(true, false);
        Mockito.when(rows.getInt("DATA_TYPE"))
                .thenReturn(
                        Types.NUMERIC,
                        Types.NUMERIC,
                        Types.ARRAY,
                        Types.TIMESTAMP,
                        Types.TIMESTAMP,
                        Types.CHAR,
                        Types.BIT);
        PreparedStatement statement = mockPostgresArrayDimensions(connection, 1);

        var columns = TableSchemaService.readPostgresColumns(connection, "public", "t");
        assertEquals(0, columns.get(0).getPrecision());
        assertNull(columns.get(0).getScale());
        assertEquals(-2, columns.get(1).getScale());
        assertEquals(20, columns.get(2).getPrecision());
        assertEquals(6, columns.get(2).getScale());
        assertEquals(1, columns.get(2).getArrayDimensions());
        assertFalse(columns.get(4).isNullable());
        var table =
                TableSchemaService.mapTable(
                        DataSource.POSTGRES, "db", "public", "t", columns, List.of());
        assertTrue(table.getMappingErrors().isEmpty());
        assertEquals(
                List.of(
                        "STRING",
                        "STRING",
                        "ARRAY<DECIMAL(20,6)>",
                        "DATETIME(6)",
                        "DATETIME(3)",
                        "CHAR(12)",
                        "BOOLEAN"),
                table.getColumns().stream()
                        .map(c -> c.getDorisType())
                        .collect(java.util.stream.Collectors.toList()));
        assertTrue(table.getColumns().get(0).isNullable());
        assertTrue(table.getColumns().get(4).isNullable());
        assertEquals("source comment", table.getColumns().get(4).getComment());
        Mockito.verify(statement).setString(1, "public");
        Mockito.verify(statement).setString(2, "t");
        Mockito.verify(statement).setString(3, "items");
        Mockito.verify(statement).close();
        Mockito.verify(rows).close();
    }

    @Test
    void metadataAndDebeziumUseSameArrayElementParameters() throws Exception {
        var mapper = org.apache.doris.cdcclient.utils.CdcTypeMapper.forSource(DataSource.POSTGRES);
        for (int scale : new int[] {-1000, -2, -1, 0, 6, 1000}) {
            int encoded = scale & 0x7ff;
            Connection connection = Mockito.mock(Connection.class);
            ResultSet rows = mockPostgresColumns(connection, "public", "t");
            Mockito.when(rows.next()).thenReturn(true, false);
            Mockito.when(rows.getString("COLUMN_NAME")).thenReturn("values");
            Mockito.when(rows.getString("TYPE_NAME")).thenReturn("_numeric");
            Mockito.when(rows.getInt("COLUMN_SIZE")).thenReturn(8);
            Mockito.when(rows.getInt("DECIMAL_DIGITS")).thenReturn(encoded);
            Mockito.when(rows.getInt("DATA_TYPE")).thenReturn(Types.ARRAY);
            mockPostgresArrayDimensions(connection, 1);
            var metadata = TableSchemaService.readPostgresColumns(connection, "public", "t").get(0);
            assertEquals(scale, metadata.getScale());
            for (int historyScale : new int[] {scale, encoded}) {
                var history =
                        org.apache.doris.cdcclient.utils.SchemaChangeHelper.sourceColumn(
                                DataSource.POSTGRES,
                                io.debezium.relational.Column.editor()
                                        .name("values")
                                        .type("_numeric")
                                        .length(8)
                                        .scale(historyScale)
                                        .create());
                assertEquals(metadata.getNativeType(), history.getNativeType());
                history.setArrayDimensions(metadata.getArrayDimensions());
                assertEquals(metadata.getPrecision(), history.getPrecision());
                assertEquals(metadata.getScale(), history.getScale());
                assertEquals(mapper.map(metadata, false), mapper.map(history, false));
            }
        }
    }

    @Test
    void postgresArrayDimensionFailureClosesMetadataAndStatement() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        ResultSet rows = mockPostgresColumns(connection, "public", "t");
        Mockito.when(rows.next()).thenReturn(true);
        Mockito.when(rows.getString("COLUMN_NAME")).thenReturn("items");
        Mockito.when(rows.getString("TYPE_NAME")).thenReturn("_int4");
        Mockito.when(rows.getInt("DATA_TYPE")).thenReturn(Types.ARRAY);
        PreparedStatement statement = mockPostgresArrayDimensions(connection, 1);
        SQLException failure = new SQLException("metadata query failed");
        Mockito.when(statement.executeQuery().next()).thenThrow(failure);
        SQLException error =
                assertThrows(
                        SQLException.class,
                        () -> TableSchemaService.readPostgresColumns(connection, "public", "t"));
        assertSame(failure, error);
        Mockito.verify(statement.executeQuery()).close();
        Mockito.verify(statement).close();
        Mockito.verify(rows).close();
    }

    private static ResultSet mockPostgresColumns(Connection connection, String schema, String table)
            throws Exception {
        DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
        ResultSet rows = Mockito.mock(ResultSet.class);
        Mockito.when(connection.getCatalog()).thenReturn("db");
        Mockito.when(connection.getMetaData()).thenReturn(metadata);
        Mockito.when(metadata.getSearchStringEscape()).thenReturn("\\");
        Mockito.when(metadata.getColumns("db", schema, table, null)).thenReturn(rows);
        Mockito.when(rows.getString("TABLE_SCHEM")).thenReturn(schema);
        Mockito.when(rows.getString("TABLE_NAME")).thenReturn(table);
        Mockito.when(rows.getString("IS_NULLABLE")).thenReturn("NO");
        Mockito.when(rows.getString("REMARKS")).thenReturn("source comment");
        return rows;
    }

    private static PreparedStatement mockPostgresArrayDimensions(
            Connection connection, int dimensions) throws Exception {
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ResultSet rows = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(Mockito.startsWith("SELECT a.attndims")))
                .thenReturn(statement);
        Mockito.when(statement.executeQuery()).thenReturn(rows);
        Mockito.when(rows.next()).thenReturn(true);
        Mockito.when(rows.getInt("attndims")).thenReturn(dimensions);
        return statement;
    }

    @Test
    void oceanBaseModeValidationRetainsFailureAndResourceCleanup() throws Exception {
        for (String mode : List.of("MYSQL", "mysql", "ORACLE", "UNKNOWN", "EMPTY")) {
            var next = new java.util.concurrent.atomic.AtomicBoolean(!mode.equals("EMPTY"));
            var closed = new java.util.concurrent.atomic.AtomicInteger();
            java.sql.ResultSet rows =
                    (java.sql.ResultSet)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {java.sql.ResultSet.class},
                                    (object, method, args) -> {
                                        switch (method.getName()) {
                                            case "next":
                                                return next.getAndSet(false);
                                            case "getString":
                                                return mode;
                                            case "close":
                                                closed.incrementAndGet();
                                                return null;
                                            default:
                                                return null;
                                        }
                                    });
            java.sql.Statement statement =
                    (java.sql.Statement)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {java.sql.Statement.class},
                                    (object, method, args) -> {
                                        switch (method.getName()) {
                                            case "executeQuery":
                                                return rows;
                                            case "close":
                                                closed.incrementAndGet();
                                                return null;
                                            default:
                                                return null;
                                        }
                                    });
            java.sql.Connection connection =
                    (java.sql.Connection)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {java.sql.Connection.class},
                                    (object, method, args) ->
                                            method.getName().equals("createStatement")
                                                    ? statement
                                                    : null);
            if (mode.equalsIgnoreCase("MYSQL")) {
                assertDoesNotThrow(() -> TableSchemaService.validateOceanBase(connection));
            } else {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> TableSchemaService.validateOceanBase(connection));
            }
            assertEquals(2, closed.get());
        }
    }

    @Test
    void metadataDefaultsPreserveExplicitDriverProperties() {
        var config =
                Map.of(
                        DataSourceConfigKeys.JDBC_URL,
                        "jdbc:mysql://localhost/db?tinyInt1isBit=false");
        assertEquals(
                "true",
                TableSchemaService.jdbcProperties(DataSource.MYSQL, config)
                        .getProperty("useInformationSchema"));
        assertNull(
                TableSchemaService.jdbcProperties(DataSource.OCEANBASE, config)
                        .getProperty("useInformationSchema"));
        assertEquals(
                "false",
                TableSchemaService.jdbcProperties(DataSource.MYSQL, config)
                        .getProperty("tinyInt1isBit"));
        assertEquals(
                "jdbc:mysql://localhost/db?tinyInt1isBit=false",
                config.get(DataSourceConfigKeys.JDBC_URL));
        var explicit =
                Map.of(
                        DataSourceConfigKeys.JDBC_URL,
                        "jdbc:mysql://localhost/db?useInformationSchema=false");
        assertEquals(
                "false",
                TableSchemaService.jdbcProperties(DataSource.MYSQL, explicit)
                        .getProperty("useInformationSchema"));
    }

    @Test
    void metadataPreservesUrlTimeoutsAndSslMode() {
        for (DataSource source : DataSource.values()) {
            String url =
                    source == DataSource.POSTGRES
                            ? "jdbc:postgresql://localhost/db?connectTimeout=7&socketTimeout=0&sslmode=require"
                            : "jdbc:mysql://localhost/db?connectTimeout=7000&socketTimeout=0&sslMode=REQUIRED";
            var config = Map.of(DataSourceConfigKeys.JDBC_URL, url);
            var props = TableSchemaService.jdbcProperties(source, config);
            assertEquals(
                    source == DataSource.POSTGRES ? "7" : "7000",
                    props.getProperty("connectTimeout"));
            assertEquals("0", props.getProperty("socketTimeout"));
            assertEquals(
                    source == DataSource.POSTGRES ? "require" : "REQUIRED",
                    props.getProperty(source == DataSource.POSTGRES ? "sslmode" : "sslMode"));
            assertEquals(url, config.get(DataSourceConfigKeys.JDBC_URL));
        }
    }

    @Test
    void metadataUsesExplicitSslSettings() {
        for (DataSource source : DataSource.values()) {
            var config =
                    Map.of(
                            DataSourceConfigKeys.JDBC_URL,
                            source == DataSource.POSTGRES
                                    ? "jdbc:postgresql://localhost/db?options=-c%20TimeZone%3DUTC"
                                    : "jdbc:mysql://localhost/db",
                            DataSourceConfigKeys.SSL_MODE,
                            "require");
            String key = source == DataSource.POSTGRES ? "sslmode" : "sslMode";
            String mode = source == DataSource.POSTGRES ? "require" : "required";
            assertEquals(mode, TableSchemaService.jdbcProperties(source, config).getProperty(key));
        }
    }
}
