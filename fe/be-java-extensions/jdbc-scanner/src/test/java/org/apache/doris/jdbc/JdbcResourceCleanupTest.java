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
import org.apache.doris.thrift.TJdbcExecutorCtorParams;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

class JdbcResourceCleanupTest {
    @ParameterizedTest
    @ValueSource(strings = {"result", "statement", "connection", "cancel"})
    void eachCleanupFailureStillAttemptsLaterResources(String stage) throws Exception {
        BaseJdbcExecutor executor = executor(false);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ResultSet result = Mockito.mock(ResultSet.class);
        HikariDataSource pool = Mockito.mock(HikariDataSource.class);
        executor.stmt = statement;
        executor.resultSet = result;
        JdbcCleanupTestSupport.field(executor, "conn", connection);
        JdbcCleanupTestSupport.field(executor, "hikariDataSource", pool);
        SQLException failure = new SQLException("cleanup failed", "HY000", 7001);
        switch (stage) {
            case "result": Mockito.doThrow(failure).when(result).close();
                break;
            case "statement": Mockito.doThrow(failure).when(statement).close();
                break;
            case "connection": Mockito.doThrow(failure).when(connection).close();
                break;
            default: Mockito.doThrow(failure).when(statement).cancel();
        }
        JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertSame(failure, error.getCause());
        Mockito.verify(result).close();
        Mockito.verify(statement).close();
        if ("connection".equals(stage)) {
            Mockito.verify(connection).close();
        } else {
            Mockito.verify(pool).evictConnection(connection);
            Mockito.verify(connection, Mockito.never()).close();
        }
    }

    @Test
    void writerStatementIsClosedWithoutCommittingOrRollingBack() throws Exception {
        BaseJdbcExecutor executor = executor(true);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        executor.preparedStatement = statement;
        JdbcCleanupTestSupport.field(executor, "conn", connection);
        executor.close();
        executor.close();
        Mockito.verify(statement).close();
        Mockito.verify(connection).close();
        Mockito.verify(connection, Mockito.never()).commit();
        Mockito.verify(connection, Mockito.never()).rollback();
    }

    @Test
    void cleanupRetainsFirstFailureAndSuppressedDiagnostics() throws Exception {
        BaseJdbcExecutor executor = executor(false);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ResultSet result = Mockito.mock(ResultSet.class);
        HikariDataSource pool = Mockito.mock(HikariDataSource.class);
        executor.stmt = statement;
        executor.resultSet = result;
        JdbcCleanupTestSupport.field(executor, "conn", connection);
        JdbcCleanupTestSupport.field(executor, "hikariDataSource", pool);
        SQLException primary = new SQLException("primary", "HY000", 7001);
        SQLException later = new SQLException("pwd=cleanup-secret jdbc:cleanup:test", "08006", 7002);
        Mockito.doThrow(primary).when(result).close();
        Mockito.doThrow(later).when(statement).close();
        JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertSame(primary, error.getCause());
        Assertions.assertArrayEquals(new Throwable[] {later}, primary.getSuppressed());
        Assertions.assertTrue(error.getMessage().contains("remote_vendor_error_code=7002"));
        Assertions.assertFalse(error.getMessage().contains("cleanup-secret"));
        Assertions.assertFalse(error.getMessage().contains("jdbc:cleanup:test"));
        for (String diagnostic : new String[] {JniUtil.throwableToString(error),
                JniUtil.throwableToStackTrace(error)}) {
            Assertions.assertTrue(diagnostic.contains("remote_vendor_error_code=7002"));
            Assertions.assertFalse(diagnostic.contains("cleanup-secret"));
            Assertions.assertFalse(diagnostic.contains("jdbc:cleanup:test"));
        }
    }

    @Test
    void failedEvictionDoesNotFallThroughToNormalReturnAndRetryDoesNotCommit() throws Exception {
        BaseJdbcExecutor executor = executor(true);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        HikariDataSource pool = Mockito.mock(HikariDataSource.class);
        executor.preparedStatement = statement;
        JdbcCleanupTestSupport.field(executor, "conn", connection);
        JdbcCleanupTestSupport.field(executor, "hikariDataSource", pool);
        SQLException primary = new SQLException("statement close failed");
        IllegalStateException eviction = new IllegalStateException("eviction failed");
        Mockito.doThrow(primary).doNothing().when(statement).close();
        Mockito.doThrow(eviction).doNothing().when(pool).evictConnection(connection);
        JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class, executor::close);
        Assertions.assertSame(primary, error.getCause());
        Assertions.assertArrayEquals(new Throwable[] {eviction}, primary.getSuppressed());
        Mockito.verify(connection, Mockito.never()).close();
        executor.close();
        Mockito.verify(pool, Mockito.times(2)).evictConnection(connection);
        Mockito.verify(connection, Mockito.never()).close();
        Mockito.verify(connection, Mockito.never()).commit();
    }

    @Test
    void statementFetchSetupFailureClosesAcquisitionAndPreservesBothErrors() throws Exception {
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        SQLException primary = new SQLException("fetch size failed");
        SQLException cleanup = new SQLException("close failed");
        Mockito.doThrow(primary).when(statement).setFetchSize(32);
        Mockito.doThrow(cleanup).when(statement).close();
        Assertions.assertSame(primary, Assertions.assertThrows(SQLException.class,
                () -> JdbcCleanup.setFetchSizeOrClose(statement, 32)));
        Assertions.assertArrayEquals(new Throwable[] {cleanup}, primary.getSuppressed());
        InOrder order = Mockito.inOrder(statement);
        order.verify(statement).setFetchSize(32);
        order.verify(statement).close();
    }

    private static BaseJdbcExecutor executor(boolean write) throws Exception {
        BaseJdbcExecutor executor = Mockito.mock(PostgreSQLJdbcExecutor.class, Mockito.CALLS_REAL_METHODS);
        TJdbcExecutorCtorParams request = JdbcCleanupTestSupport.request("POSTGRESQL", write, 1);
        executor.config = new JdbcDataSourceConfig().setConnectionPoolMinSize(1)
                .setJdbcPassword(request.getJdbcPassword()).setJdbcUrl(request.getJdbcUrl());
        return executor;
    }
}
