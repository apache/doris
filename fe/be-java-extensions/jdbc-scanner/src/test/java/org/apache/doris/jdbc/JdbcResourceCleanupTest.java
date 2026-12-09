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

import org.apache.doris.common.jni.utils.JniUtil;
import org.apache.doris.thrift.TJdbcOperation;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class JdbcResourceCleanupTest {
    @ParameterizedTest
    @ValueSource(strings = {"cancel", "resultSet.close", "statement.close", "connection.close"})
    void cleanupFailureDoesNotSkipLaterResources(String stage) throws Exception {
        Resources resources = new Resources();
        resources.failureAt = stage;
        BaseJdbcExecutor executor = executor(resources);
        JdbcExecutorException failure = Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertSame(resources.failure, failure.getCause());
        Assertions.assertEquals(1, resources.statementCloses);
        Assertions.assertEquals(1, resources.resultSetCloses);
        Assertions.assertEquals(1, resources.connectionCloses);
        Assertions.assertEquals(stage.equals("connection.close") ? 0 : 1, resources.evictions);
    }

    @Test
    void permanentConnectionCloseFailureNeverBecomesSuccess() throws Exception {
        Resources resources = new Resources();
        resources.failureAt = "connection.close";
        BaseJdbcExecutor executor = executor(resources);
        Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertEquals(2, resources.connectionCloses);
        resources.failureAt = "none";
        executor.close();
        executor.close();
        Assertions.assertEquals(3, resources.connectionCloses);
    }

    @Test
    void independentCleanupFailuresPreserveOrderAndSanitizedJniDiagnostics() throws Exception {
        Resources resources = new Resources();
        SQLException first = new SQLException("pwd=secret jdbc:fixture:hidden", "42000", 11);
        SQLException second = new SQLException("statement failed", "08006", 12);
        SQLException third = new SQLException("connection failed", "08006", 13);
        resources.extraFailures.put("resultSet.close", first);
        resources.extraFailures.put("statement.close", second);
        resources.extraFailures.put("connection.close", third);
        JdbcExecutorException failure = Assertions.assertThrows(JdbcExecutorException.class,
                executor(resources)::close);
        Assertions.assertSame(first, failure.getCause());
        Assertions.assertEquals(2, first.getSuppressed().length);
        Assertions.assertSame(second, first.getSuppressed()[0]);
        Assertions.assertSame(third, first.getSuppressed()[1].getCause());
        String diagnostic = JniUtil.throwableToString(failure);
        Assertions.assertTrue(diagnostic.contains("remote_vendor_error_code=11"));
        Assertions.assertTrue(diagnostic.contains("remote_vendor_error_code=12"));
        Assertions.assertTrue(diagnostic.contains("remote_vendor_error_code=13"));
        Assertions.assertFalse(diagnostic.contains("secret"));
        Assertions.assertFalse(JniUtil.throwableToStackTrace(failure).contains("jdbc:fixture:hidden"));
    }

    @Test
    void successfulCloseIsIdempotentAndDoesNotCommit() throws Exception {
        Resources resources = new Resources();
        BaseJdbcExecutor executor = executor(resources);
        executor.close();
        executor.close();
        Assertions.assertEquals(1, resources.connectionCloses);
        Assertions.assertEquals(1, resources.resultSetCloses);
        Assertions.assertEquals(1, resources.statementCloses);
        Assertions.assertEquals(0, resources.commits);
        Assertions.assertEquals(0, resources.evictions);
    }

    @Test
    void writerPreparedStatementIsClosedWithoutImplicitCommit() throws Exception {
        Resources resources = new Resources();
        resources.failureAt = "statement.close";
        BaseJdbcExecutor executor = executor(resources);
        executor.stmt = null;
        executor.resultSet = null;
        executor.preparedStatement = resources.statement;
        Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertEquals(1, resources.statementCloses);
        Assertions.assertEquals(1, resources.connectionCloses);
        Assertions.assertEquals(0, resources.commits);
    }

    @Test
    void failedEvictionMustNotReturnBorrowNormally() throws Exception {
        Resources resources = new Resources();
        resources.failureAt = "statement.close";
        BaseJdbcExecutor executor = executor(resources);
        field(executor, "hikariDataSource", new HikariDataSource() {
            @Override
            public void evictConnection(Connection connection) {
                throw new IllegalStateException("eviction failed");
            }
        });
        Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertEquals(0, resources.connectionCloses);
        Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertEquals(0, resources.connectionCloses);
    }

    @Test
    void defaultAndMysqlFetchConfigurationClosesBeforeOwnershipTransfer() throws Exception {
        for (boolean mysql : new boolean[] {false, true}) {
            Resources resources = new Resources();
            resources.failureAt = "fetchSize";
            resources.extraFailures.put("statement.close", resources.rollbackFailure);
            Class<? extends BaseJdbcExecutor> executorClass = mysql
                    ? MySQLJdbcExecutor.class : PostgreSQLJdbcExecutor.class;
            BaseJdbcExecutor executor = Mockito.mock(executorClass, Mockito.CALLS_REAL_METHODS);
            SQLException failure = Assertions.assertThrows(SQLException.class,
                    () -> executor.initializeStatement(resources.connection,
                            new JdbcDataSourceConfig().setOp(TJdbcOperation.READ).setBatchSize(23), "select 1"));
            Assertions.assertSame(resources.failure, failure);
            Assertions.assertEquals(1, resources.statementCloses);
            Assertions.assertArrayEquals(new Throwable[] {resources.rollbackFailure}, failure.getSuppressed());
            Assertions.assertNull(executor.stmt);
            Assertions.assertEquals(mysql ? Integer.MIN_VALUE : 23, resources.fetchSize);
        }
    }

    @Test
    void transactionSetupFailureReleasesResourcesWithoutCommitOrRollback() throws Exception {
        Resources resources = new Resources();
        resources.failureAt = "setAutoCommit";
        BaseJdbcExecutor executor = executor(resources);
        JdbcExecutorException failure = Assertions.assertThrows(JdbcExecutorException.class, executor::openTrans);
        Assertions.assertSame(resources.failure, failure.getCause());
        Assertions.assertEquals(1, resources.connectionCloses);
        Assertions.assertEquals(0, resources.commits);
        Assertions.assertEquals(0, resources.rollbacks);
        executor.close();
        Assertions.assertEquals(1, resources.connectionCloses);
    }

    @Test
    void failedOutputTableReleaseDoesNotSkipJdbcCleanup() throws Exception {
        Resources resources = new Resources();
        BaseJdbcExecutor executor = executor(resources);
        org.apache.doris.common.jni.vec.VectorTable table = Mockito.mock(
                org.apache.doris.common.jni.vec.VectorTable.class);
        RuntimeException failure = new IllegalStateException("output release failed");
        Mockito.doThrow(failure).when(table).close();
        executor.outputTable = table;
        Assertions.assertSame(failure, Assertions.assertThrows(JdbcExecutorException.class,
                executor::close).getCause());
        Assertions.assertEquals(1, resources.connectionCloses);
        Assertions.assertEquals(1, resources.resultSetCloses);
        Assertions.assertEquals(1, resources.statementCloses);
        executor.close();
        Mockito.verify(table, Mockito.times(1)).close();
    }

    private static BaseJdbcExecutor executor(Resources resources) throws Exception {
        BaseJdbcExecutor executor = Mockito.mock(PostgreSQLJdbcExecutor.class, Mockito.CALLS_REAL_METHODS);
        executor.config = new JdbcDataSourceConfig().setConnectionPoolMinSize(1)
                .setJdbcPassword("secret").setJdbcUrl("jdbc:fixture:hidden");
        executor.stmt = resources.statement;
        executor.resultSet = resources.resultSet;
        field(executor, "conn", resources.connection);
        field(executor, "hikariDataSource", new HikariDataSource() {
            @Override
            public void evictConnection(Connection connection) {
                resources.evictions++;
                try {
                    connection.close();
                } catch (SQLException failure) {
                    throw new IllegalStateException("physical eviction failed", failure);
                }
            }
        });
        return executor;
    }

    private static void field(Object target, String name, Object value) throws Exception {
        Field field = BaseJdbcExecutor.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (object, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        switch (method.getName()) {
                            case "toString": return "cleanup fixture " + type.getSimpleName();
                            case "hashCode": return System.identityHashCode(object);
                            case "equals": return object == args[0];
                            default: throw new UnsupportedOperationException(method.getName());
                        }
                    }
                    return handler.invoke(object, method, args);
                }));
    }

    private static class Resources {
        private final SQLException failure = new SQLException("injected cleanup failure", "HY000", 7001);
        private final SQLException rollbackFailure = new SQLException("injected rollback failure", "HY000", 7002);
        private String failureAt = "none";
        private final Map<String, Exception> extraFailures = new HashMap<>();
        private final List<String> events = new ArrayList<>();
        private int evictions;
        private int aborts;
        private int fetchSize;
        private boolean failRollback;
        private int resultSetCloses;
        private int statementCloses;
        private int connectionCloses;
        private int commits;
        private int rollbacks;
        private final ResultSetMetaData metadata = proxy(ResultSetMetaData.class,
                (object, method, args) -> 0);
        private final ResultSet resultSet = proxy(ResultSet.class, (object, method, args) -> {
            switch (method.getName()) {
                case "getMetaData":
                    fail("metadata");
                    return metadata;
                case "isAfterLast": return false;
                case "isClosed": return false;
                case "close":
                    resultSetCloses++;
                    fail("resultSet.close");
                    return null;
                default: throw new UnsupportedOperationException(method.getName());
            }
        });
        private final PreparedStatement statement = proxy(PreparedStatement.class, (object, method, args) -> {
            switch (method.getName()) {
                case "cancel":
                    fail("cancel");
                    return null;
                case "setFetchSize":
                    fetchSize = (int) args[0];
                    fail("fetchSize");
                    return null;
                case "executeQuery":
                    fail("query");
                    return resultSet;
                case "isClosed": return false;
                case "close":
                    statementCloses++;
                    fail("statement.close");
                    return null;
                default: throw new UnsupportedOperationException(method.getName());
            }
        });
        private final Connection connection = proxy(Connection.class, (object, method, args) -> {
            switch (method.getName()) {
                case "getMetaData":
                    return proxy(java.sql.DatabaseMetaData.class,
                            (metadataObject, operation, values) -> operation.getName().equals("supportsTransactions"));
                case "createStatement":
                    return proxy(Statement.class, (statementObject, operation, values) -> {
                        switch (operation.getName()) {
                            case "execute": return true;
                            case "close": return null;
                            default: throw new UnsupportedOperationException(operation.getName());
                        }
                    });
                case "prepareStatement":
                    fail("prepare");
                    return statement;
                case "abort":
                    aborts++;
                    fail("abort");
                    return null;
                case "getAutoCommit": return true;
                case "isReadOnly": return false;
                case "isValid": return true;
                case "getTransactionIsolation": return Connection.TRANSACTION_READ_COMMITTED;
                case "getNetworkTimeout": return 0;
                case "setNetworkTimeout":
                case "setReadOnly":
                case "clearWarnings":
                    return null;
                case "setAutoCommit":
                    fail("setAutoCommit");
                    return null;
                case "isClosed": return false;
                case "commit":
                    commits++;
                    fail("commit");
                    return null;
                case "rollback":
                    rollbacks++;
                    if (failRollback) {
                        throw rollbackFailure;
                    }
                    return null;
                case "close":
                    connectionCloses++;
                    fail("connection.close");
                    return null;
                default: throw new UnsupportedOperationException(method.getName());
            }
        });

        private void fail(String location) throws Exception {
            events.add(location);
            if (extraFailures.containsKey(location)) {
                throw extraFailures.get(location);
            }
            if (location.equals(failureAt)) {
                throw failure;
            }
        }

    }
}
