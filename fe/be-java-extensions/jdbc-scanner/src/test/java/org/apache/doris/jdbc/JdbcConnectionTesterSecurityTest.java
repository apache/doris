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

package org.apache.doris.jdbc;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

class JdbcConnectionTesterSecurityTest {
    @Test
    void connectionTestUsesDatabaseValidationQueryInsteadOfCallerSql() throws Exception {
        Map<String, String> queries = Map.of("MYSQL", "SELECT 1", "ORACLE", "SELECT 1 FROM dual",
                "OCEANBASE_ORACLE", "SELECT 1 FROM dual", "DB2", "select 1 from sysibm.sysdummy1",
                "SAP_HANA", "SELECT 1 FROM DUMMY");
        for (Map.Entry<String, String> testCase : queries.entrySet()) {
            String type = testCase.getKey();
            Map<String, String> params = new HashMap<>();
            params.put("table_type", type);
            params.put("jdbc_url", "jdbc:validation-probe:test");
            params.put("jdbc_driver_class", ValidationDriver.class.getName());
            params.put("jdbc_driver_url", getClass().getProtectionDomain().getCodeSource()
                    .getLocation().toURI().toString());
            params.put("query_sql", "SELECT 42");
            JdbcConnectionTester tester = new JdbcConnectionTester(1, params);
            Connection connection = Mockito.mock(Connection.class);
            PreparedStatement statement = Mockito.mock(PreparedStatement.class);
            ResultSet result = Mockito.mock(ResultSet.class);
            Mockito.when(connection.prepareStatement(Mockito.anyString())).thenReturn(statement);
            Mockito.when(statement.executeQuery()).thenReturn(result);
            Mockito.when(result.next()).thenReturn(true);
            Mockito.when(connection.getAutoCommit()).thenReturn(true);
            Mockito.when(connection.isValid(Mockito.anyInt())).thenReturn(true);
            Mockito.when(connection.createStatement()).thenReturn(Mockito.mock(Statement.class));
            // Exercise the real one-shot pool instead of publishing a stub in the removed shared cache.
            ValidationDriver.connection = connection;
            try {
                tester.openInternal();
                Mockito.verify(connection).prepareStatement(testCase.getValue());
                Mockito.verify(connection, Mockito.never()).prepareStatement(params.get("query_sql"));
                Mockito.verify(result).close();
                Mockito.verify(statement).close();
                Mockito.verify(connection, Mockito.atLeastOnce()).close();
            } finally {
                ValidationDriver.connection = null;
                tester.closeInternal();
            }
        }
    }

    public static class ValidationDriver implements Driver {
        private static Connection connection;

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            return acceptsURL(url) ? connection : null;
        }

        @Override
        public boolean acceptsURL(String url) {
            return url.startsWith("jdbc:validation-probe:");
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public java.util.logging.Logger getParentLogger() {
            return java.util.logging.Logger.getGlobal();
        }
    }
}
