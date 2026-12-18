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
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.jdbc.client.JdbcClient;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.FetchRecordRequest;
import org.apache.doris.job.common.DataSourceType;
import org.apache.doris.job.util.StreamingJobUtils;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.trees.expressions.functions.table.CdcStream;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CdcStreamTableValuedFunctionTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    public void testDeleteSignIsExcludedByDefault() throws Exception {
        List<Column> columns = getTableColumns(baseProperties());

        Assert.assertEquals(1, columns.size());
        Assert.assertEquals("id", columns.get(0).getName());
    }

    @Test
    public void testDeleteSignIsIncludedWhenEnabled() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(CdcStreamTableValuedFunction.INCLUDE_DELETE_SIGN, "true");

        List<Column> columns = getTableColumns(properties);

        Assert.assertEquals(2, columns.size());
        Column deleteSign = columns.get(1);
        Assert.assertEquals(Column.DELETE_SIGN, deleteSign.getName());
        Assert.assertEquals(PrimitiveType.TINYINT, deleteSign.getType().getPrimitiveType());
        Assert.assertFalse(deleteSign.isAllowNull());
    }

    @Test
    public void testTimestampColumnsMatchCdcJsonCarrier() throws Exception {
        List<Column> sourceColumns = new ArrayList<>();
        sourceColumns.add(new Column("event_time", ScalarType.createTimeStampTzType(6)));
        sourceColumns.add(new Column("events", new ArrayType(ScalarType.createTimeStampTzType(3))));
        List<Column> columns = getTableColumns(baseProperties(), sourceColumns);

        // The CDC HTTP stream contains unzoned text, not JDBC's UTC instant carrier.
        Assert.assertEquals(ScalarType.createDatetimeV2Type(6), columns.get(0).getType());
        Assert.assertEquals(new ArrayType(ScalarType.createDatetimeV2Type(3)), columns.get(1).getType());
    }

    @Test
    public void testBinaryColumnsMatchCdcJsonCarrier() throws Exception {
        List<Column> sourceColumns = new ArrayList<>();
        sourceColumns.add(new Column("payload", ScalarType.createVarbinaryType(16)));
        sourceColumns.add(new Column("payloads", new ArrayType(ScalarType.createVarbinaryType(16))));
        sourceColumns.add(new Column("nested", new ArrayType(new ArrayType(ScalarType.createVarbinaryType(16)))));
        List<Column> columns = getTableColumns(baseProperties(), sourceColumns);

        // JSON transports bytes as Base64 text; the TVF must not label that text as raw binary.
        Assert.assertEquals("\"AQI=\"", OBJECT_MAPPER.writeValueAsString(new byte[] {1, 2}));
        Assert.assertEquals(ScalarType.createStringType(), columns.get(0).getType());
        Assert.assertEquals(new ArrayType(ScalarType.createStringType()), columns.get(1).getType());
        Assert.assertEquals(new ArrayType(new ArrayType(ScalarType.createStringType())), columns.get(2).getType());
    }

    @Test
    public void testInvalidIncludeDeleteSignIsRejected() {
        Map<String, String> properties = baseProperties();
        properties.put(CdcStreamTableValuedFunction.INCLUDE_DELETE_SIGN, "invalid");

        AnalysisException exception = Assert.assertThrows(AnalysisException.class,
                () -> new CdcStreamTableValuedFunction(properties));

        Assert.assertTrue(exception.getMessage().contains("include_delete_sign"));
    }

    @Test
    public void testInvalidSnapshotPropertiesAreRejected() {
        for (String key : Arrays.asList(DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE,
                DataSourceConfigKeys.SNAPSHOT_PARALLELISM)) {
            for (String value : Arrays.asList("oops", "0", "-1", "2147483648")) {
                Map<String, String> properties = baseProperties();
                properties.put(key, value);
                AnalysisException exception = Assert.assertThrows(AnalysisException.class,
                        () -> CdcStreamTableValuedFunction.validateProperties(properties));
                Assert.assertTrue(exception.getMessage().contains(key));
            }
        }
    }

    @Test
    public void testSnapshotParallelismRequiresEnoughServerIds() throws Exception {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.SERVER_ID, "5400-5401");
        properties.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "3");
        AnalysisException exception = Assert.assertThrows(AnalysisException.class,
                () -> CdcStreamTableValuedFunction.validateProperties(properties));
        Assert.assertTrue(exception.getMessage().contains("server_id range size 2"));

        properties.put(DataSourceConfigKeys.SNAPSHOT_PARALLELISM, "2");
        CdcStreamTableValuedFunction.validateProperties(properties);
    }

    @Test
    public void testRejectsMariaDbInitSqlBeforeSchemaDiscovery() {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mariadb://localhost/test_db?initSql=SELECT(1)");
        properties.put(DataSourceConfigKeys.DRIVER_CLASS, "org.mariadb.jdbc.Driver");

        AnalysisException error = Assert.assertThrows(AnalysisException.class,
                () -> new CdcStreamTableValuedFunction(properties));
        Assert.assertTrue(error.getMessage().contains("initSql"));
        Assert.assertFalse(error.getMessage().contains("SELECT"));
    }

    @Test
    public void testUnsafeUrlErrorDoesNotExposeTvfProperties() {
        Map<String, String> properties = baseProperties();
        properties.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost/test_db?initSql=SELECT(1)");
        properties.put(DataSourceConfigKeys.PASSWORD, "hidden-test-password");
        CdcStream tvf = new CdcStream(new Properties(properties));
        Exception error = Assert.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                tvf::getTableColumns);
        Assert.assertTrue(error.getMessage().contains("initSql"));
        Assert.assertFalse(error.getMessage().contains("hidden-test-password"));
        Assert.assertFalse(error.getMessage().contains("SELECT"));
    }

    @Test
    public void testMysqlJdbcUrlIsNormalizedInPayload() throws Exception {
        CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(baseProperties());

        FetchRecordRequest request = OBJECT_MAPPER.readValue(
                function.getBackendConnectProperties().get("http.payload"), FetchRecordRequest.class);
        Assert.assertEquals("jdbc:mysql://localhost:3306/test_db?yearIsDateType=false"
                        + "&tinyInt1isBit=false&useUnicode=true&characterEncoding=utf-8",
                request.getConfig().get(DataSourceConfigKeys.JDBC_URL));
    }

    private List<Column> getTableColumns(Map<String, String> properties) throws Exception {
        List<Column> sourceColumns = new ArrayList<>();
        sourceColumns.add(new Column("id", PrimitiveType.INT));
        return getTableColumns(properties, sourceColumns);
    }

    private List<Column> getTableColumns(Map<String, String> properties, List<Column> sourceColumns) throws Exception {
        JdbcClient jdbcClient = Mockito.mock(JdbcClient.class);
        Mockito.when(jdbcClient.isTableExist("test_db", "test_table")).thenReturn(true);
        Mockito.when(jdbcClient.getColumnsFromJdbc("test_db", "test_table")).thenReturn(sourceColumns);

        try (MockedStatic<StreamingJobUtils> utils =
                Mockito.mockStatic(StreamingJobUtils.class, Mockito.CALLS_REAL_METHODS)) {
            utils.when(() -> StreamingJobUtils.getJdbcClient(
                            Mockito.eq(DataSourceType.MYSQL), Mockito.anyMap()))
                    .thenReturn(jdbcClient);
            utils.when(() -> StreamingJobUtils.getRemoteDbName(
                            Mockito.eq(DataSourceType.MYSQL), Mockito.anyMap()))
                    .thenReturn("test_db");
            CdcStreamTableValuedFunction function = new CdcStreamTableValuedFunction(properties);
            return function.getTableColumns();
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
