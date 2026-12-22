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

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

class JdbcWriterTransactionTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void explicitFinalizationPrecedesCleanup(boolean succeeded) throws Exception {
        Fixture fixture = new Fixture();
        fixture.executor.openTrans();
        if (succeeded) {
            fixture.executor.commitTrans();
        } else {
            fixture.executor.rollbackTrans();
        }
        fixture.executor.close();
        fixture.executor.close();

        InOrder order = Mockito.inOrder(fixture.connection, fixture.statement);
        order.verify(fixture.connection).setAutoCommit(false);
        if (succeeded) {
            order.verify(fixture.connection).commit();
            Mockito.verify(fixture.connection, Mockito.never()).rollback();
        } else {
            order.verify(fixture.connection).rollback();
            Mockito.verify(fixture.connection, Mockito.never()).commit();
        }
        order.verify(fixture.statement).close();
        order.verify(fixture.connection).close();
        order.verifyNoMoreInteractions();
        Mockito.verifyNoInteractions(fixture.pool);
    }

    @Test
    void failedCommitAllowsBestEffortRollbackButRetiresBorrow() throws Exception {
        Fixture fixture = new Fixture();
        fixture.executor.openTrans();
        SQLException failure = new SQLException("commit failed pwd=txn-secret jdbc:fixture:write", "08007", 801);
        Mockito.doThrow(failure).when(fixture.connection).commit();
        assertSanitized(failure, Assertions.assertThrows(JdbcExecutorException.class, fixture.executor::commitTrans));
        fixture.executor.rollbackTrans();
        fixture.executor.close();

        InOrder order = Mockito.inOrder(fixture.connection, fixture.statement, fixture.pool);
        order.verify(fixture.connection).commit();
        order.verify(fixture.connection).rollback();
        order.verify(fixture.statement).close();
        order.verify(fixture.pool).evictConnection(fixture.connection);
        order.verifyNoMoreInteractions();
        Mockito.verify(fixture.connection, Mockito.never()).close();
        Mockito.verify(fixture.pool, Mockito.never()).close();
    }

    @Test
    void runtimeRollbackFailureIsDiagnosedAndDoesNotSkipCleanup() throws Exception {
        Fixture fixture = new Fixture();
        fixture.executor.openTrans();
        IllegalStateException failure = new IllegalStateException("rollback failed pwd=txn-secret jdbc:fixture:write");
        Mockito.doThrow(failure).when(fixture.connection).rollback();
        assertSanitized(failure, Assertions.assertThrows(JdbcExecutorException.class,
                fixture.executor::rollbackTrans));
        SQLException cleanup = new SQLException("statement close failed");
        Mockito.doThrow(cleanup).when(fixture.statement).close();
        Assertions.assertSame(cleanup,
                Assertions.assertThrows(JdbcExecutorException.class, fixture.executor::close).getCause());

        Mockito.verify(fixture.connection, Mockito.never()).commit();
        Mockito.verify(fixture.statement).close();
        Mockito.verify(fixture.pool).evictConnection(fixture.connection);
        Mockito.verify(fixture.pool, Mockito.never()).close();
        Mockito.verify(fixture.connection, Mockito.never()).close();
    }

    @Test
    void failedBeginLeavesNothingToFinalizeAndRetiresBorrow() throws Exception {
        Fixture fixture = new Fixture();
        SQLException failure = new SQLException("setup failed pwd=txn-secret jdbc:fixture:write");
        Mockito.doThrow(failure).when(fixture.connection).setAutoCommit(false);
        assertSanitized(failure, Assertions.assertThrows(JdbcExecutorException.class, fixture.executor::openTrans));
        fixture.executor.close();

        Mockito.verify(fixture.connection, Mockito.never()).commit();
        Mockito.verify(fixture.connection, Mockito.never()).rollback();
        Mockito.verify(fixture.statement).close();
        Mockito.verify(fixture.pool).evictConnection(fixture.connection);
        Mockito.verify(fixture.pool, Mockito.never()).close();
    }

    private static void assertSanitized(Exception cause, JdbcExecutorException failure) {
        Assertions.assertSame(cause, failure.getCause());
        for (String diagnostic : new String[] {JniUtil.throwableToString(failure),
                JniUtil.throwableToStackTrace(failure)}) {
            Assertions.assertFalse(diagnostic.contains("txn-secret"));
            Assertions.assertFalse(diagnostic.contains("jdbc:fixture:write"));
        }
    }

    private static final class Fixture {
        private final Connection connection = Mockito.mock(Connection.class);
        private final PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        private final HikariDataSource pool = Mockito.mock(HikariDataSource.class);
        private final BaseJdbcExecutor executor = Mockito.mock(PostgreSQLJdbcExecutor.class,
                Mockito.CALLS_REAL_METHODS);

        private Fixture() throws Exception {
            executor.config = new JdbcDataSourceConfig().setConnectionPoolMinSize(1)
                    .setJdbcPassword("txn-secret").setJdbcUrl("jdbc:fixture:write");
            executor.preparedStatement = statement;
            JdbcCleanupTestSupport.field(executor, "conn", connection);
            JdbcCleanupTestSupport.field(executor, "hikariDataSource", pool);
        }
    }
}
