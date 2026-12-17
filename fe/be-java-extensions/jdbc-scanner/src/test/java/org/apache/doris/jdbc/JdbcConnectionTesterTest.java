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

import org.apache.doris.thrift.TJdbcExecutorCtorParams;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Logger;

public class JdbcConnectionTesterTest {
    private static final CopyOnWriteArrayList<Connection> CONNECTIONS = new CopyOnWriteArrayList<>();
    private static String failureAt;
    private static SQLException operationFailure;
    private static SQLException closeFailure;

    @ParameterizedTest
    @ValueSource(strings = {"none", "prepare", "query", "next", "empty", "resultClose", "statementClose",
            "queryAndClose"})
    void openAlwaysClosesOneShotPoolWithoutNativeCleanup(String stage) throws Exception {
        failureAt = stage;
        operationFailure = new SQLException("operation failed", "HY000", 51);
        closeFailure = new SQLException("statement close failed", "HY000", 52);
        CONNECTIONS.clear();
        Map<String, HikariDataSource> cached = new HashMap<>(JdbcDataSource.getDataSource().getSourcesMap());
        TJdbcExecutorCtorParams request = JdbcCleanupTestSupport.request("POSTGRESQL", false, 1);
        request.setJdbcUrl("jdbc:tester:cleanup");
        byte[] bytes = JdbcCleanupTestSupport.serialize(request);
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        if ("none".equals(stage)) {
            JdbcConnectionTester tester = new JdbcConnectionTester(bytes);
            tester.testConnection();
            tester.close();
            tester.close();
        } else {
            JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class, () -> {
                JdbcConnectionTester tester = new JdbcConnectionTester(bytes);
                tester.testConnection();
            });
            if ("queryAndClose".equals(stage)) {
                Assertions.assertSame(operationFailure, error.getCause());
                Assertions.assertSame(closeFailure, error.getCause().getSuppressed()[0]);
            }
        }
        Assertions.assertSame(original, Thread.currentThread().getContextClassLoader());
        Assertions.assertEquals(cached, JdbcDataSource.getDataSource().getSourcesMap());
        // Hikari may create and retire an initialization probe before the actual borrow.
        Assertions.assertFalse(CONNECTIONS.isEmpty());
        // Check before Java close: legacy JNI will skip it after a failed open.
        for (Connection connection : CONNECTIONS) {
            Mockito.verify(connection, Mockito.atLeastOnce()).close();
        }
    }

    public static class TestDriver implements Driver {
        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!acceptsURL(url)) {
                return null;
            }
            Connection connection = Mockito.mock(Connection.class);
            Statement validation = Mockito.mock(Statement.class);
            PreparedStatement statement = Mockito.mock(PreparedStatement.class);
            ResultSet result = Mockito.mock(ResultSet.class);
            Mockito.when(connection.getAutoCommit()).thenReturn(true);
            Mockito.when(connection.isValid(Mockito.anyInt())).thenReturn(true);
            Mockito.when(connection.getTransactionIsolation()).thenReturn(Connection.TRANSACTION_READ_COMMITTED);
            Mockito.when(connection.createStatement()).thenReturn(validation);
            DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
            Mockito.when(metadata.supportsTransactions()).thenReturn(true);
            Mockito.when(metadata.getDriverVersion()).thenReturn("1.0");
            Mockito.when(connection.getMetaData()).thenReturn(metadata);
            Mockito.when(connection.prepareStatement(Mockito.anyString(), Mockito.anyInt(), Mockito.anyInt()))
                    .thenReturn(statement);
            Mockito.when(statement.executeQuery()).thenReturn(result);
            Mockito.when(result.next()).thenReturn(!"empty".equals(failureAt));
            switch (failureAt) {
                case "prepare":
                    Mockito.when(connection.prepareStatement(Mockito.anyString(), Mockito.anyInt(), Mockito.anyInt())).thenThrow(operationFailure);
                    break;
                case "query":
                case "queryAndClose":
                    Mockito.when(statement.executeQuery()).thenThrow(operationFailure);
                    if ("queryAndClose".equals(failureAt)) {
                        Mockito.doThrow(closeFailure).when(statement).close();
                    }
                    break;
                case "next":
                    Mockito.when(result.next()).thenThrow(operationFailure);
                    break;
                case "resultClose":
                    Mockito.doThrow(closeFailure).when(result).close();
                    break;
                case "statementClose":
                    Mockito.doThrow(closeFailure).when(statement).close();
                    break;
                default:
                    break;
            }
            CONNECTIONS.add(connection);
            return connection;
        }

        @Override
        public boolean acceptsURL(String url) {
            return url.startsWith("jdbc:tester:");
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
        public Logger getParentLogger() {
            return Logger.getGlobal();
        }
    }
}
