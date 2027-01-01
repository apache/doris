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

package org.apache.doris.datasource.jdbc.client;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.jdbc.util.JdbcFieldSchema;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public class JdbcClientTest {

    @Test
    public void testBinaryMappingsKeepBytesAndDeclaredLength() throws Exception {
        assertBinaryMapping(JdbcMySQLClient.class, "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB");
        assertBinaryMapping(JdbcPostgreSQLClient.class, "bytea");
        assertBinaryMapping(JdbcOracleClient.class, "BLOB");
        assertBinaryMapping(JdbcSQLServerClient.class, "binary", "varbinary", "image");
        assertBinaryMapping(JdbcDB2Client.class, "BLOB");
        JdbcClientConfig config = new JdbcClientConfig().setEnableMappingVarbinary(false);
        Assert.assertTrue(config.isEnableMappingVarbinary());
    }

    private void assertBinaryMapping(Class<? extends JdbcClient> clientClass, String... names) throws Exception {
        JdbcClient client = Mockito.mock(clientClass, Mockito.CALLS_REAL_METHODS);
        for (String name : names) {
            JdbcFieldSchema field = new JdbcFieldSchema(Mockito.mock(ResultSet.class));
            field.setDataTypeName(Optional.of(name));
            field.setColumnSize(Optional.of(32));
            Assert.assertEquals(name, ScalarType.createVarbinaryType(32), client.jdbcTypeToDoris(field));
        }
    }

    @Test
    public void testTimestampMappingsIgnoreLegacyFlag() throws Exception {
        assertTimestampMapping(JdbcMySQLClient.class, "TIMESTAMP", true);
        assertTimestampMapping(JdbcMySQLClient.class, "DATETIME", false);
        assertTimestampMapping(JdbcPostgreSQLClient.class, "timestamptz", true);
        assertTimestampMapping(JdbcPostgreSQLClient.class, "timestamp", false);
        assertTimestampMapping(JdbcOracleClient.class, "TIMESTAMP(6) WITH LOCAL TIME ZONE", true);
        assertTimestampMapping(JdbcOracleClient.class, "TIMESTAMP(6)", false);
    }

    @Test
    public void testExplicitZonedJdbcTimestampMappings() throws Exception {
        assertTimestampMapping(JdbcTrinoClient.class, "timestamp(6) with time zone", true);
        assertTimestampMapping(JdbcTrinoClient.class, "timestamp(6)", false);
        assertTimestampMapping(JdbcSQLServerClient.class, "datetimeoffset", true);
        assertTimestampMapping(JdbcSQLServerClient.class, "datetime2", false);
        assertTimestampMapping(JdbcOracleClient.class, "TIMESTAMP(6) WITH TIME ZONE", true);
        assertTimestampMapping(JdbcClickHouseClient.class, "DateTime64(6, 'UTC')", true);
    }

    private void assertTimestampMapping(Class<? extends JdbcClient> clientClass, String typeName,
            boolean withZone) throws Exception {
        // Avoid opening remote connections; execute the real metadata conversion with a legacy false flag.
        JdbcClient client = Mockito.mock(clientClass, Mockito.CALLS_REAL_METHODS);
        JdbcFieldSchema field = new JdbcFieldSchema(Mockito.mock(ResultSet.class));
        field.setDataTypeName(Optional.of(typeName));
        field.setColumnSize(Optional.of(26));
        field.setDecimalDigits(Optional.of(6));
        for (boolean flag : new boolean[] {false, true}) {
            client.enableMappingTimestampTz = flag;
            Assert.assertEquals(typeName, withZone ? ScalarType.createTimeStampTzType(6)
                    : ScalarType.createDatetimeV2Type(6), client.jdbcTypeToDoris(field));
        }
    }

    @Test
    public void testOracleQueryNumberMapping() throws Exception {
        JdbcOracleClient client = Mockito.mock(JdbcOracleClient.class, Mockito.CALLS_REAL_METHODS);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ResultSetMetaData metadata = Mockito.mock(ResultSetMetaData.class);
        String query = "SELECT COUNT(*) AS CNT, CAST(99 AS NUMBER(2, 0)) AS SMALL_VALUE, "
                + "CAST(COUNT(*) AS NUMBER(38, 0)) AS WIDE_CNT FROM orders";
        Mockito.doReturn(connection).when(client).getConnection();
        Mockito.when(connection.prepareStatement(query)).thenReturn(statement);
        Mockito.when(statement.getMetaData()).thenReturn(metadata);
        Mockito.when(metadata.getColumnCount()).thenReturn(3);
        Mockito.when(metadata.getColumnType(Mockito.anyInt())).thenReturn(Types.NUMERIC);
        Mockito.when(metadata.getColumnTypeName(Mockito.anyInt())).thenReturn("NUMBER");
        Mockito.when(metadata.getColumnLabel(1)).thenReturn("CNT");
        Mockito.when(metadata.getColumnLabel(2)).thenReturn("SMALL_VALUE");
        Mockito.when(metadata.getColumnLabel(3)).thenReturn("WIDE_CNT");
        Mockito.when(metadata.getPrecision(1)).thenReturn(0);
        Mockito.when(metadata.getPrecision(2)).thenReturn(2);
        Mockito.when(metadata.getPrecision(3)).thenReturn(38);
        Mockito.when(metadata.getScale(Mockito.anyInt())).thenReturn(0);

        List<Column> columns = client.getColumnsFromQuery(query);

        Assert.assertEquals(3, columns.size());
        Assert.assertEquals(ScalarType.createStringType(), columns.get(0).getType());
        Assert.assertEquals(Type.TINYINT, columns.get(1).getType());
        Assert.assertEquals(Type.LARGEINT, columns.get(2).getType());
    }

    @Test
    public void testPostgresTimestampMappingAllowsDecoderCreatedNulls() throws Exception {
        JdbcPostgreSQLClient client = Mockito.mock(JdbcPostgreSQLClient.class, Mockito.CALLS_REAL_METHODS);
        JdbcFieldSchema instant = new JdbcFieldSchema(Mockito.mock(ResultSet.class));
        instant.setColumnName("event_time");
        instant.setDataTypeName(Optional.of("timestamptz"));
        instant.setDecimalDigits(Optional.of(6));
        instant.setAllowNull(false);
        JdbcFieldSchema local = new JdbcFieldSchema(instant);
        local.setColumnName("local_time");
        local.setDataTypeName(Optional.of("timestamp"));
        JdbcFieldSchema array = new JdbcFieldSchema(instant);
        array.setColumnName("events");
        array.setDataTypeName(Optional.of("_timestamptz"));
        array.setDataType(Types.ARRAY);
        array.setArrayDimensions(Optional.of(2));
        Mockito.doReturn(java.util.Arrays.asList(instant, local, array)).when(client)
                .getJdbcColumnsInfo("sample_schema", "sample_table");

        List<Column> columns = client.getColumnsFromJdbc("sample_schema", "sample_table");

        // Source NOT NULL cannot prevent the timestamp range conversion from creating NULL.
        Assert.assertTrue(columns.get(0).isAllowNull());
        Assert.assertTrue(columns.get(0).getType().isTimeStampTz());
        Assert.assertFalse(columns.get(1).isAllowNull());
        Assert.assertFalse(columns.get(2).isAllowNull());
        ArrayType arrayType = (ArrayType) columns.get(2).getType();
        Assert.assertTrue(arrayType.getContainsNull());
        Assert.assertTrue(((ArrayType) arrayType.getItemType()).getContainsNull());
    }

    @Test
    public void testFilterDatabaseNamesIncludesConfiguredInternalDatabase() {
        JdbcClient client = Mockito.mock(JdbcClient.class, Mockito.CALLS_REAL_METHODS);
        client.isOnlySpecifiedDatabase = false;
        client.includeDatabaseMap = Collections.emptyMap();
        client.excludeDatabaseMap = Collections.emptyMap();
        client.includeInternalDatabaseMap = Collections.singletonMap("performance_schema", true);

        Assert.assertEquals(Arrays.asList("PERFORMANCE_SCHEMA", "application"),
                client.filterDatabaseNames(
                        Arrays.asList("information_schema", "PERFORMANCE_SCHEMA", "application")));
    }

    @Test
    public void testFilterDatabaseNamesAllowsInternalOptInWithOrdinaryInclude() {
        JdbcClient client = Mockito.mock(JdbcClient.class, Mockito.CALLS_REAL_METHODS);
        client.isOnlySpecifiedDatabase = true;
        client.includeDatabaseMap = Collections.singletonMap("application", true);
        client.excludeDatabaseMap = Collections.emptyMap();
        client.includeInternalDatabaseMap = Collections.singletonMap("performance_schema", true);

        Assert.assertEquals(Arrays.asList("application", "performance_schema"),
                client.filterDatabaseNames(Arrays.asList("application", "performance_schema", "other")));
    }

    @Test
    public void testFilterDatabaseNamesExcludeTakesPrecedenceOverInternalOptIn() {
        JdbcClient client = Mockito.mock(JdbcClient.class, Mockito.CALLS_REAL_METHODS);
        client.isOnlySpecifiedDatabase = true;
        client.includeDatabaseMap = Collections.emptyMap();
        client.excludeDatabaseMap = Collections.singletonMap("performance_schema", true);
        client.includeInternalDatabaseMap = Collections.singletonMap("performance_schema", true);

        Assert.assertEquals(Collections.singletonList("application"),
                client.filterDatabaseNames(Arrays.asList("application", "performance_schema")));
    }

    @Test
    public void testGetJdbcColumnsInfoFiltersWildcardSiblingTable() throws Exception {
        JdbcClient client = Mockito.mock(JdbcClient.class, Mockito.CALLS_REAL_METHODS);
        ResultSet resultSet = mockColumns(
                new String[] {"remote_db", "remote_db"},
                new String[] {"localXtable", "local_table"},
                new String[] {"sibling_column", "target_column"});
        mockMetadata(client, resultSet, "catalog", "remote_db", "local_table");

        List<JdbcFieldSchema> columns = client.getJdbcColumnsInfo("remote_db", "local_table");

        Assert.assertEquals(1, columns.size());
        Assert.assertEquals("target_column", columns.get(0).getColumnName());
    }

    @Test
    public void testGetJdbcColumnsInfoFiltersWildcardSiblingSchema() throws Exception {
        JdbcClient client = Mockito.mock(JdbcClient.class, Mockito.CALLS_REAL_METHODS);
        ResultSet resultSet = mockColumns(
                new String[] {"salesX2024", "sales_2024"},
                new String[] {"orders", "orders"},
                new String[] {"sibling_column", "target_column"});
        mockMetadata(client, resultSet, "catalog", "sales_2024", "orders");

        List<JdbcFieldSchema> columns = client.getJdbcColumnsInfo("sales_2024", "orders");

        Assert.assertEquals(1, columns.size());
        Assert.assertEquals("target_column", columns.get(0).getColumnName());
    }

    @Test
    public void testMySqlColumnsAcceptCanonicalLowercaseTableName() throws Exception {
        JdbcMySQLClient client = Mockito.mock(JdbcMySQLClient.class, Mockito.CALLS_REAL_METHODS);
        ResultSet resultSet = mockColumns(
                new String[] {"remote_db"},
                new String[] {"tusers"},
                new String[] {"target_column"});
        DatabaseMetaData databaseMetaData = mockMetadata(client, resultSet, null, "Remote_DB", "TUsers");
        Mockito.when(databaseMetaData.supportsMixedCaseIdentifiers()).thenReturn(false);

        List<JdbcFieldSchema> columns = client.getJdbcColumnsInfo("Remote_DB", "TUsers");

        Assert.assertEquals(1, columns.size());
        Assert.assertEquals("target_column", columns.get(0).getColumnName());
    }

    private DatabaseMetaData mockMetadata(JdbcClient client, ResultSet resultSet,
            String catalogName, String remoteDbName, String remoteTableName) throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        DatabaseMetaData databaseMetaData = Mockito.mock(DatabaseMetaData.class);
        Mockito.doReturn(connection).when(client).getConnection();
        Mockito.when(connection.getMetaData()).thenReturn(databaseMetaData);
        Mockito.when(connection.getCatalog()).thenReturn(catalogName);
        if (client instanceof JdbcMySQLClient) {
            Mockito.when(databaseMetaData.getColumns(remoteDbName, null, remoteTableName, null))
                    .thenReturn(resultSet);
        } else {
            Mockito.when(databaseMetaData.getColumns(catalogName, remoteDbName, remoteTableName, null))
                    .thenReturn(resultSet);
        }
        return databaseMetaData;
    }

    private ResultSet mockColumns(String[] databaseNames, String[] tableNames, String[] columnNames)
            throws Exception {
        ResultSet resultSet = Mockito.mock(ResultSet.class);
        AtomicInteger row = new AtomicInteger(-1);
        Mockito.when(resultSet.next()).thenAnswer(invocation -> row.incrementAndGet() < tableNames.length);
        Mockito.when(resultSet.getString(Mockito.anyString())).thenAnswer(invocation -> {
            String columnLabel = invocation.getArgument(0);
            if ("TABLE_SCHEM".equals(columnLabel) || "TABLE_CAT".equals(columnLabel)) {
                return databaseNames[row.get()];
            }
            if ("TABLE_NAME".equals(columnLabel)) {
                return tableNames[row.get()];
            }
            if ("COLUMN_NAME".equals(columnLabel)) {
                return columnNames[row.get()];
            }
            if ("TYPE_NAME".equals(columnLabel)) {
                return "INT";
            }
            return null;
        });
        Mockito.when(resultSet.getInt(Mockito.anyString())).thenAnswer(invocation -> {
            String columnLabel = invocation.getArgument(0);
            if ("DATA_TYPE".equals(columnLabel)) {
                return Types.INTEGER;
            }
            if ("COLUMN_SIZE".equals(columnLabel)) {
                return 11;
            }
            if ("NUM_PREC_RADIX".equals(columnLabel)) {
                return 10;
            }
            if ("NULLABLE".equals(columnLabel)) {
                return DatabaseMetaData.columnNullable;
            }
            return 0;
        });
        Mockito.when(resultSet.wasNull()).thenReturn(false);
        return resultSet;
    }
}
