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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import javax.sql.DataSource;

class JdbcPoolOwnershipTest {
    private static final AtomicLong NEXT_ID = new AtomicLong();

    @Test
    void concurrentPoolPublicationRetainsOneOwnerAndClosesOnlyUnpublishedCandidate() throws Exception {
        String key = "concurrent-pool-" + NEXT_ID.incrementAndGet();
        HikariDataSource first = new HikariDataSource();
        HikariDataSource second = new HikariDataSource();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch publish = new CountDownLatch(1);
        try {
            Future<HikariDataSource> firstResult = workers.submit(() -> {
                ready.countDown();
                publish.await();
                return JdbcDataSource.getDataSource().putSourceIfAbsent(key, first);
            });
            Future<HikariDataSource> secondResult = workers.submit(() -> {
                ready.countDown();
                publish.await();
                return JdbcDataSource.getDataSource().putSourceIfAbsent(key, second);
            });
            Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
            publish.countDown();
            HikariDataSource shared = firstResult.get(5, TimeUnit.SECONDS);
            Assertions.assertSame(shared, secondResult.get(5, TimeUnit.SECONDS));
            Assertions.assertSame(shared, JdbcDataSource.getDataSource().getSource(key));
            Assertions.assertFalse(shared.isClosed());
            Assertions.assertTrue(first.isClosed() ^ second.isClosed(), "only the unpublished pool is closed");
        } finally {
            publish.countDown();
            workers.shutdownNow();
            Assertions.assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            JdbcDataSource.getDataSource().getSourcesMap().remove(key);
            first.close();
            second.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"SQLSERVER,0", "SQLSERVER,1", "MYSQL,0", "MYSQL,1"})
    void eofReturnsCleanPhysicalConnectionNormally(String type, int rows) throws Exception {
        try (PoolFixture fixture = new PoolFixture(type, 1, 1, rows)) {
            BaseJdbcExecutor scanner = fixture.open(false);
            scanner.read();
            while (scanner.hasNext()) {
                // No row materialization is needed to exercise EOF ownership.
            }
            PhysicalConnection physical = fixture.connections.get(0);
            scanner.close();
            scanner.close();
            Assertions.assertEquals(0, physical.aborts);
            Assertions.assertFalse(physical.closed);
            Assertions.assertEquals(0, fixture.pool.getHikariPoolMXBean().getActiveConnections());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SQLSERVER", "MYSQL"})
    void earlyAbortEvictsOnlyItsBorrow(String type) throws Exception {
        try (PoolFixture fixture = new PoolFixture(type, 1, 2, 2)) {
            BaseJdbcExecutor scanner = fixture.open(false);
            BaseJdbcExecutor active = fixture.open(true);
            scanner.read();
            PhysicalConnection physical = fixture.connections.get(0);
            scanner.close();
            scanner.close();
            Assertions.assertEquals(1, physical.aborts);
            Assertions.assertEquals(0, physical.resultCloses, "physical abort already closed children");
            fixture.assertCleanReplacement(physical);
            fixture.assertActiveWriterUnaffected(active);
        }
    }

    @Test
    void realCleanupFailureAtEofIsStillReported() throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 1, 1, 0)) {
            BaseJdbcExecutor scanner = fixture.open(false);
            scanner.read();
            Assertions.assertFalse(scanner.hasNext());
            PhysicalConnection physical = fixture.connections.get(0);
            physical.resultCloseFailure = new SQLException("result close failed", "HY000", 42);
            JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class, scanner::close);
            Assertions.assertSame(physical.resultCloseFailure, error.getCause());
            Assertions.assertEquals(0, physical.aborts);
            Assertions.assertEquals(0, fixture.pool.getHikariPoolMXBean().getActiveConnections());
            scanner.close();
        }
    }

    @Test
    void abortFailureStillClosesBorrowedResourcesAndReportsOriginalError() throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 1, 1, 2)) {
            BaseJdbcExecutor scanner = fixture.open(false);
            scanner.read();
            PhysicalConnection physical = fixture.connections.get(0);
            physical.abortFailure = new SQLException("abort failed", "HY000", 43);
            JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class, scanner::close);
            Assertions.assertSame(physical.abortFailure, error.getCause());
            Assertions.assertEquals(1, physical.aborts);
            Assertions.assertEquals(1, physical.resultCloses);
            Assertions.assertEquals(1, physical.statementCloses);
            Assertions.assertEquals(0, fixture.pool.getHikariPoolMXBean().getActiveConnections());
            scanner.close();
            Assertions.assertEquals(1, physical.aborts);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void timedOutBorrowerCannotShutdownActiveWriterPool(boolean write) throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 0, 1, 1)) {
            BaseJdbcExecutor active = fixture.open(true);
            JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class,
                    () -> fixture.open(write));
            Assertions.assertInstanceOf(SQLException.class, error.getCause());
            fixture.assertActiveWriterUnaffected(active);
        }
    }

    @Test
    void failedWriterPrepareReleasesOnlyItsConnection() throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 0, 2, 1)) {
            BaseJdbcExecutor active = fixture.open(true);
            fixture.failPrepare = true;
            JdbcExecutorException error = Assertions.assertThrows(JdbcExecutorException.class,
                    () -> fixture.open(true));
            Assertions.assertSame(fixture.prepareFailure, error.getCause());
            Assertions.assertEquals(0, fixture.connections.get(1).commits);
            fixture.assertActiveWriterUnaffected(active);
        }
    }

    @Test
    void closingWriterCannotShutdownAnotherActiveWriter() throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 0, 2, 1)) {
            BaseJdbcExecutor active = fixture.open(true);
            BaseJdbcExecutor closing = fixture.open(true);
            closing.close();
            closing.close();
            fixture.assertActiveWriterUnaffected(active);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,autoCommit", "true,warnings", "false,warnings"})
    void zeroIdleWriterRetiresBorrowBeforeProxyCleanup(boolean transaction, String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 0, 1, 1)) {
            BaseJdbcExecutor writer = fixture.open(true);
            PhysicalConnection physical = fixture.connections.get(0);
            if (transaction) {
                writer.openTrans();
                writer.commitTrans();
            }
            physical.proxyCleanupFailureAt = stage;
            writer.close();
            writer.close();
            fixture.assertCleanReplacement(physical);
        }
    }

    @ParameterizedTest
    @CsvSource({"MYSQL,autoCommit", "MYSQL,warnings", "SQLSERVER,warnings"})
    void zeroIdleScannerRetiresBorrowBeforeProxyCleanup(String type, String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture(type, 0, 1, 0)) {
            BaseJdbcExecutor scanner = fixture.open(false);
            scanner.read();
            Assertions.assertFalse(scanner.hasNext());
            PhysicalConnection physical = fixture.connections.get(0);
            physical.proxyCleanupFailureAt = stage;
            scanner.close();
            scanner.close();
            fixture.assertCleanReplacement(physical);
        }
    }

    @ParameterizedTest
    @CsvSource({"POSTGRESQL,statement", "POSTGRESQL,fetch", "MYSQL,fetch",
            "SQLSERVER,query", "SQLSERVER,metadata"})
    void scannerStatementCloseFailureNeverRecyclesPhysicalConnection(String type, String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture(type, 1, 1, 1)) {
            fixture.failureAt = stage;
            BaseJdbcExecutor scanner = null;
            if ("fetch".equals(stage)) {
                Assertions.assertThrows(JdbcExecutorException.class, () -> fixture.open(false));
            } else {
                scanner = fixture.open(false);
                PhysicalConnection physical = fixture.connections.get(0);
                physical.statementCloseFailure = fixture.statementCloseFailure;
                if ("statement".equals(stage)) {
                    Assertions.assertThrows(JdbcExecutorException.class, scanner::close);
                } else {
                    Assertions.assertThrows(JdbcExecutorException.class, scanner::read);
                }
            }
            PhysicalConnection physical = fixture.connections.get(0);
            fixture.failureAt = "none";
            fixture.assertCleanReplacement(physical);
            if (scanner != null) {
                scanner.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"autoCommit", "commit", "rollback"})
    void failedTransactionNeverRecyclesPhysicalConnection(String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture("SQLSERVER", 1, 1, 1)) {
            BaseJdbcExecutor writer = fixture.open(true);
            PhysicalConnection physical = fixture.connections.get(0);
            if ("autoCommit".equals(stage)) {
                physical.autoCommitFailure = new SQLException("auto-commit setup failed");
                Assertions.assertThrows(JdbcExecutorException.class, writer::openTrans);
            } else {
                writer.openTrans();
                physical.dirty = true;
                if ("commit".equals(stage)) {
                    physical.commitFailure = new SQLException("commit failed");
                    Assertions.assertThrows(JdbcExecutorException.class, writer::commitTrans);
                } else {
                    fixture.failRollback = true;
                    Assertions.assertThrows(JdbcExecutorException.class, writer::rollbackTrans);
                }
            }
            writer.close();
            fixture.assertCleanReplacement(physical);
        }
    }

    private static class PoolFixture implements AutoCloseable {
        private final CopyOnWriteArrayList<PhysicalConnection> connections = new CopyOnWriteArrayList<>();
        private final SQLException prepareFailure = new SQLException("prepare failed", "HY000", 44);
        private final SQLException rollbackFailure = new SQLException("rollback failed", "HY000", 46);
        private final SQLException statementCloseFailure = new SQLException("statement close failed", "HY000", 47);
        private final SQLException operationFailure = new SQLException("operation failed", "HY000", 48);
        private final HikariDataSource pool;
        private final TJdbcExecutorCtorParams request;
        private final String cacheKey;
        private final int rows;
        private volatile boolean failPrepare;
        private volatile boolean failRollback;
        private String failureAt = "none";

        private PoolFixture(String type, int minimum, int maximum, int rows) throws Exception {
            this.rows = rows;
            request = JdbcCleanupTestSupport.request(type, false, minimum);
            cacheKey = JdbcCleanupTestSupport.cacheKey(request);
            HikariConfig config = new HikariConfig();
            config.setMinimumIdle(minimum);
            config.setMaximumPoolSize(maximum);
            config.setConnectionTimeout(1000);
            config.setInitializationFailTimeout(-1);
            config.setDataSource(proxy(DataSource.class, (object, method, args) -> {
                switch (method.getName()) {
                    case "getConnection":
                        PhysicalConnection connection = new PhysicalConnection(this);
                        connections.add(connection);
                        return connection.connection;
                    case "getLoginTimeout": return 0;
                    case "setLoginTimeout": return null;
                    default: throw new UnsupportedOperationException(method.getName());
                }
            }));
            pool = new HikariDataSource(config);
            JdbcDataSource.getDataSource().putSource(cacheKey, pool);
        }

        private BaseJdbcExecutor open(boolean write) throws Exception {
            request.setOp(write ? org.apache.doris.thrift.TJdbcOperation.WRITE
                    : org.apache.doris.thrift.TJdbcOperation.READ);
            return JdbcCleanupTestSupport.executor(request);
        }

        private void assertCleanReplacement(PhysicalConnection previous) throws Exception {
            Assertions.assertFalse(pool.isClosed());
            try (Connection next = pool.getConnection()) {
                Connection replacement = next.unwrap(Connection.class);
                Assertions.assertNotSame(previous.connection, replacement,
                        "failed cleanup must retire the physical connection, not just return its pool slot");
                Assertions.assertTrue(next.getAutoCommit());
                PhysicalConnection state = connections.stream()
                        .filter(candidate -> candidate.connection == replacement).findFirst()
                        .orElseThrow(AssertionError::new);
                Assertions.assertFalse(state.dirty, "uncommitted state must not reach another borrower");
            }
        }

        private void assertActiveWriterUnaffected(BaseJdbcExecutor active) throws Exception {
            Assertions.assertFalse(pool.isClosed(), "a borrower must not shut down the shared pool");
            Assertions.assertSame(pool, JdbcDataSource.getDataSource().getSource(cacheKey));
            Assertions.assertEquals(1, pool.getHikariPoolMXBean().getActiveConnections());
            active.openTrans();
            active.commitTrans();
            active.close();
            Assertions.assertEquals(0, pool.getHikariPoolMXBean().getActiveConnections());
        }

        @Override
        public void close() {
            JdbcDataSource.getDataSource().getSourcesMap().remove(cacheKey, pool);
            pool.close();
        }
    }

    // Model physical abort and first-failure proxy cleanup separately. An unrecognized reset
    // error can close the physical connection without Hikari marking its pool entry evicted.
    private static class PhysicalConnection {
        private PoolFixture fixture;
        private volatile boolean closed;
        private boolean autoCommit = true;
        private int cursor = -1;
        private int aborts;
        private int commits;
        private int rollbacks;
        private int resultCloses;
        private int statementCloses;
        private SQLException resultCloseFailure;
        private SQLException abortFailure;
        private SQLException commitFailure;
        private SQLException autoCommitFailure;
        private SQLException rollbackFailure;
        private SQLException statementCloseFailure;
        private String proxyCleanupFailureAt = "none";
        private boolean dirty;
        private final ResultSetMetaData metadata = proxy(ResultSetMetaData.class, (object, method, args) -> {
            switch (method.getName()) {
                case "getColumnCount": return 1;
                case "getColumnLabel": return "id";
                default: throw new UnsupportedOperationException(method.getName());
            }
        });
        private final ResultSet resultSet = proxy(ResultSet.class, (object, method, args) -> {
            switch (method.getName()) {
                case "getMetaData":
                    failOperation("metadata");
                    return metadata;
                case "next": return ++cursor < fixture.rows;
                case "getInt":
                case "getObject":
                    return 1;
                case "wasNull": return false;
                case "isAfterLast": return fixture.rows > 0 && cursor >= fixture.rows;
                case "close":
                    resultCloses++;
                    checkOpen();
                    if (resultCloseFailure != null) {
                        throw resultCloseFailure;
                    }
                    return null;
                default: throw new UnsupportedOperationException(method.getName());
            }
        });
        private final PreparedStatement statement = proxy(PreparedStatement.class, (object, method, args) -> {
            switch (method.getName()) {
                case "cancel": return null;
                case "setFetchSize":
                    failOperation("fetch");
                    return null;
                case "executeQuery":
                    failOperation("query");
                    return resultSet;
                case "executeBatch":
                    dirty = true;
                    return new int[] {1};
                case "close":
                    statementCloses++;
                    checkOpen();
                    if (statementCloseFailure != null) {
                        throw statementCloseFailure;
                    }
                    return null;
                default: throw new UnsupportedOperationException(method.getName());
            }
        });
        private final Connection connection = proxy(Connection.class, (object, method, args) -> {
            switch (method.getName()) {
                case "getMetaData":
                    return proxy(java.sql.DatabaseMetaData.class, (ignored, operation, values) -> {
                        switch (operation.getName()) {
                            case "supportsTransactions": return true;
                            case "getDriverVersion": return "1.0";
                            default: throw new UnsupportedOperationException(operation.getName());
                        }
                    });
                case "prepareStatement":
                    checkOpen();
                    if (fixture.failPrepare) {
                        throw fixture.prepareFailure;
                    }
                    return statement;
                case "createStatement":
                    return proxy(Statement.class, (statementObject, operation, values) -> {
                        switch (operation.getName()) {
                            case "execute": return true;
                            case "close": return null;
                            default: throw new UnsupportedOperationException(operation.getName());
                        }
                    });
                case "abort":
                    aborts++;
                    if (abortFailure != null) {
                        throw abortFailure;
                    }
                    closed = true;
                    return null;
                case "isClosed": return closed;
                case "isValid": return !closed;
                case "close":
                    closed = true;
                    return null;
                case "getAutoCommit": return autoCommit;
                case "setAutoCommit":
                    checkOpen();
                    if (!(boolean) args[0] && autoCommitFailure != null) {
                        throw autoCommitFailure;
                    }
                    if ((boolean) args[0]) {
                        failProxyCleanup("autoCommit");
                    }
                    autoCommit = (boolean) args[0];
                    return null;
                case "commit":
                    checkOpen();
                    commits++;
                    if (commitFailure != null) {
                        throw commitFailure;
                    }
                    dirty = false;
                    return null;
                case "rollback":
                    checkOpen();
                    rollbacks++;
                    if (rollbackFailure != null || fixture.failRollback) {
                        throw fixture.rollbackFailure;
                    }
                    dirty = false;
                    return null;
                case "clearWarnings":
                    checkOpen();
                    failProxyCleanup("warnings");
                    return null;
                case "isReadOnly": return false;
                case "getTransactionIsolation": return Connection.TRANSACTION_READ_COMMITTED;
                case "getNetworkTimeout": return 0;
                case "setNetworkTimeout":
                case "setReadOnly":
                    return null;
                default: throw new UnsupportedOperationException(method.getName());
            }
        });

        private PhysicalConnection(PoolFixture fixture) {
            this.fixture = fixture;
        }

        private void failOperation(String stage) throws SQLException {
            if (fixture.failureAt.equals(stage)) {
                statementCloseFailure = fixture.statementCloseFailure;
                throw fixture.operationFailure;
            }
        }

        private void failProxyCleanup(String stage) throws SQLException {
            if (proxyCleanupFailureAt.equals(stage)) {
                closed = true;
                throw new SQLException("physical connection lost during " + stage, "S0001", 40501);
            }
        }

        private void checkOpen() throws SQLException {
            if (closed) {
                throw new SQLException("physical connection is closed", "08006");
            }
        }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (object, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        switch (method.getName()) {
                            case "toString": return "pool ownership fixture " + type.getSimpleName();
                            case "hashCode": return System.identityHashCode(object);
                            case "equals": return object == args[0];
                            default: throw new UnsupportedOperationException(method.getName());
                        }
                    }
                    return handler.invoke(object, method, args);
                }));
    }
}
