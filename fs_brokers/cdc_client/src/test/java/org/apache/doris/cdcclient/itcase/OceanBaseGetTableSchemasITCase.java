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

package org.apache.doris.cdcclient.itcase;

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.service.TableSchemaService;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.GetTableSchemasRequest;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OceanBaseGetTableSchemasITCase extends OceanBaseTestBase {
    @Test
    void mysqlModeSupportsSchemaInspectionWithoutReaderRegistration() throws Exception {
        String database = "schema_inspection_" + System.currentTimeMillis();
        createDatabase(database, "CREATE TABLE t (a INT, z INT, d DECIMAL(20,6), PRIMARY KEY(z,a))");
        GetTableSchemasRequest request = new GetTableSchemasRequest();
        request.setDataSource("OCEANBASE");
        request.setJobId("ob_schema_" + System.currentTimeMillis());
        try (Connection connection = connection(database)) {
            request.setConfig(Map.of(DataSourceConfigKeys.JDBC_URL, connection.getMetaData().getURL(),
                    DataSourceConfigKeys.USER, USER, DataSourceConfigKeys.PASSWORD, PASSWORD,
                    DataSourceConfigKeys.DATABASE, database, DataSourceConfigKeys.TABLE, "t"));
        }
        var tables = new TableSchemaService().getTableSchemas(request).getTables();
        assertEquals(1, tables.size());
        assertEquals(database, tables.get(0).getDatabaseName());
        assertNull(tables.get(0).getSchemaName());
        assertEquals(java.util.List.of("z", "a"), tables.get(0).getPrimaryKeys());
        assertEquals("DECIMAL(20,6)", tables.get(0).getColumns().get(2).getDorisType());
        assertNull(Env.getCurrentEnv().getReaderIfPresent(request.getJobId()));
    }
}
