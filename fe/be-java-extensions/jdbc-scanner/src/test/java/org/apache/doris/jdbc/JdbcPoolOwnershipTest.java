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
import org.apache.doris.thrift.TJdbcOperation;
import org.apache.doris.thrift.TOdbcTableType;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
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
    @CsvSource({"SQLSERVER,0", "SQLSERVER,1", "MYSQL,0", "MYSQL,1", "POSTGRESQL,1"})
    void eofDoesNotAbortEvenWhenEmptyResultIsNotAfterLast(String type, int rows) throws Exception {
        try (PoolFixture fixture = new PoolFixture(2)) {
            fixture.rows = rows;
            BaseJdbcExecutor scanner = fixture.scanner(type);
            while (scanner.hasNext()) {
                // Consume the result through the target branch cursor API.
            }
            PhysicalConnection physical = fixture.connections.get(0);
            scanner.close();
            scanner.close();
            Assertions.assertEquals(0, physical.aborts);
            Assertions.assertEquals(1, physical.resultCloses);
            Assertions.assertFalse(fixture.pool.isClosed());
            try (Connection next = fixture.pool.getConnection()) {
                Assertions.assertSame(physical.connection, next.unwrap(Connection.class));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SQLSERVER", "MYSQL"})
    void physicalAbortRetiresOnlyItsBorrowAndDoesNotCloseAlreadyAbortedChildren(String type) throws Exception {
        try (PoolFixture fixture = new PoolFixture(2)) {
            fixture.rows = 2;
            BaseJdbcExecutor scanner = fixture.scanner(type);
            BaseJdbcExecutor active = fixture.writer();
            PhysicalConnection physical = fixture.connections.get(0);
            scanner.close();
            scanner.close();
            Assertions.assertEquals(1, physical.aborts);
            Assertions.assertEquals(0, physical.resultCloses);
            Assertions.assertEquals(0, physical.statementCloses);
            Assertions.assertEquals(1, fixture.pool.getHikariPoolMXBean().getActiveConnections());
            Assertions.assertFalse(fixture.connections.get(1).closed);
            active.close();
            fixture.assertCleanReplacement(physical);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"prepare", "fetch", "query", "metadata"})
    void failedInitializationReleasesBorrowWithoutNativeCleanup(String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture(1)) {
            fixture.failPrepare = stage.equals("prepare");
            fixture.failureAt = stage;
            JdbcExecutorException failure = Assertions.assertThrows(JdbcExecutorException.class,
                    () -> fixture.scanner("POSTGRESQL"));
            Assertions.assertSame(stage.equals("prepare") ? fixture.prepareFailure : fixture.operationFailure,
                    failure.getCause());
            Assertions.assertEquals(0, fixture.pool.getHikariPoolMXBean().getActiveConnections());
            Assertions.assertFalse(fixture.pool.isClosed());
            PhysicalConnection physical = fixture.connections.get(0);
            Assertions.assertEquals(0, physical.commits);
            if (!stage.equals("prepare")) {
                Assertions.assertTrue(physical.statementCloses >= 1);
                Assertions.assertTrue(failure.getCause().getSuppressed().length >= 1);
            }
            fixture.failPrepare = false;
            fixture.failureAt = "none";
            fixture.assertCleanReplacement(physical);
        }
    }

    @ParameterizedTest
    @CsvSource({"SQLSERVER,0", "SQLSERVER,1", "MYSQL,0", "MYSQL,1"})
    void failedOrClosingBorrowCannotShutdownActiveWriter(String type, int minimum) throws Exception {
        try (PoolFixture fixture = new PoolFixture(2, minimum)) {
            BaseJdbcExecutor active = fixture.writer();
            PhysicalConnection first = fixture.connections.get(0);
            fixture.failPrepare = true;
            Assertions.assertThrows(JdbcExecutorException.class, () -> fixture.scanner(type));
            Assertions.assertFalse(fixture.pool.isClosed());
            Assertions.assertSame(fixture.pool, JdbcDataSource.getDataSource().getSource(fixture.cacheKey));
            Assertions.assertFalse(first.closed);
            Assertions.assertEquals(0, first.aborts);
            Assertions.assertEquals(1, fixture.pool.getHikariPoolMXBean().getActiveConnections());
            active.close();
            Assertions.assertEquals(0, first.commits, "close must not change explicit native transaction policy");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void timedOutBorrowDoesNotShutdownActivePool(boolean read) throws Exception {
        try (PoolFixture fixture = new PoolFixture(1, 0)) {
            BaseJdbcExecutor active = fixture.writer();
            Assertions.assertThrows(JdbcExecutorException.class, () -> {
                if (read) {
                    fixture.scanner("SQLSERVER");
                } else {
                    fixture.writer();
                }
            });
            Assertions.assertFalse(fixture.pool.isClosed());
            Assertions.assertFalse(fixture.connections.get(0).closed);
            active.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"POSTGRESQL,result", "POSTGRESQL,statement", "SQLSERVER,abort", "MYSQL,abort"})
    void cleanupFailurePreservesPrimaryAndRetiresDirtyBorrow(String type, String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture(1)) {
            BaseJdbcExecutor scanner = fixture.scanner(type);
            PhysicalConnection physical = fixture.connections.get(0);
            if (stage.equals("result")) {
                physical.resultCloseFailure = fixture.statementCloseFailure;
            } else if (stage.equals("statement")) {
                physical.statementCloseFailure = fixture.statementCloseFailure;
            } else {
                physical.abortFailure = fixture.statementCloseFailure;
            }
            JdbcExecutorException failure = Assertions.assertThrows(JdbcExecutorException.class, scanner::close);
            Assertions.assertSame(fixture.statementCloseFailure, failure.getCause());
            Assertions.assertTrue(physical.statementCloses >= 1);
            scanner.close();
            Assertions.assertTrue(physical.aborts <= 1);
            fixture.assertCleanReplacement(physical);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,autoCommit", "false,warnings", "true,autoCommit", "true,warnings"})
    void zeroIdleRetiresBorrowBeforeUnrecognizedProxyResetError(boolean writer, String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture(1, 0)) {
            BaseJdbcExecutor executor = writer ? fixture.writer() : fixture.scanner("POSTGRESQL");
            PhysicalConnection physical = fixture.connections.get(0);
            physical.proxyCleanupFailureAt = stage;
            executor.close();
            fixture.assertCleanReplacement(physical);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void connectionTestReleasesBorrowBeforeReturnAndCleanupNeverClosesSharedPool(boolean failQuery) throws Exception {
        try (PoolFixture fixture = new PoolFixture(2, 0)) {
            BaseJdbcExecutor active = fixture.writer();
            BaseJdbcExecutor tester = fixture.executor("POSTGRESQL", TJdbcOperation.READ);
            fixture.rows = 1;
            fixture.failureAt = failQuery ? "query" : "none";
            if (failQuery) {
                Assertions.assertThrows(JdbcExecutorException.class, tester::testConnection);
            } else {
                tester.testConnection();
            }
            tester.cleanDataSource();
            tester.close();
            Assertions.assertEquals(1, fixture.pool.getHikariPoolMXBean().getActiveConnections());
            Assertions.assertFalse(fixture.pool.isClosed());
            Assertions.assertFalse(fixture.connections.get(0).closed);
            active.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"commit", "rollback"})
    void explicitTransactionFailureNeverRecyclesItsBorrow(String stage) throws Exception {
        try (PoolFixture fixture = new PoolFixture(1)) {
            BaseJdbcExecutor writer = fixture.writer();
            writer.openTrans();
            writer.preparedStatement.executeBatch();
            PhysicalConnection physical = fixture.connections.get(0);
            physical.dirty = true;
            if (stage.equals("commit")) {
                physical.commitFailure = fixture.commitFailure;
                Assertions.assertThrows(JdbcExecutorException.class, writer::commitTrans);
            } else {
                physical.rollbackFailure = fixture.rollbackFailure;
                Assertions.assertThrows(JdbcExecutorException.class, writer::rollbackTrans);
            }
            writer.close();
            fixture.assertCleanReplacement(physical);
        }
    }

    private static class PoolFixture implements AutoCloseable {
        private final CopyOnWriteArrayList<PhysicalConnection> connections = new CopyOnWriteArrayList<>();
        private final SQLException prepareFailure = new SQLException("prepare failed", "HY000", 44);
        private final SQLException commitFailure = new SQLException("commit failed", "HY000", 45);
        private final SQLException rollbackFailure = new SQLException("rollback failed", "HY000", 46);
        private final SQLException statementCloseFailure = new SQLException("statement close failed", "HY000", 47);
        private final SQLException operationFailure = new SQLException("operation failed", "HY000", 48);
        private final Map<String, String> params = new HashMap<>();
        private final HikariDataSource pool;
        private String cacheKey;
        private volatile boolean failPrepare;
        private volatile boolean failRollback;
        private String failureAt = "none";
        private int rows;

        private PoolFixture(int maxSize) {
            this(maxSize, 1);
        }

        private PoolFixture(int maxSize, int minSize) {
            params.put("catalog_id", String.valueOf(-NEXT_ID.incrementAndGet()));
            params.put("jdbc_url", "jdbc:fixture:pool-ownership");
            params.put("jdbc_driver_url", "file:///nonexistent/pool-ownership-driver-" + NEXT_ID.incrementAndGet() + ".jar");
            params.put("connection_pool_min_size", String.valueOf(minSize));
            params.put("connection_pool_max_size", String.valueOf(maxSize));
            params.put("connection_pool_max_wait_time", "1000");
            params.put("query_sql", "select id from ownership_test");
            params.put("insert_sql", "insert into ownership_test values (?)");
            params.put("required_fields", "id");
            params.put("columns_types", "int");
            params.put("use_transaction", "true");
            HikariConfig config = new HikariConfig();
            config.setMinimumIdle(minSize);
            config.setMaximumPoolSize(maxSize);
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
        }

        private BaseJdbcExecutor executor(String type, TJdbcOperation operation) throws Exception {
            JdbcDataSourceConfig config = new JdbcDataSourceConfig()
                    .setCatalogId(Long.parseLong(params.get("catalog_id")))
                    .setJdbcUrl(params.get("jdbc_url")).setJdbcUser("").setJdbcPassword("")
                    .setJdbcDriverUrl(params.get("jdbc_driver_url")).setJdbcDriverClass("fixture.Driver")
                    .setConnectionPoolMinSize(Integer.parseInt(params.get("connection_pool_min_size")))
                    .setConnectionPoolMaxSize(Integer.parseInt(params.get("connection_pool_max_size")))
                    .setConnectionPoolMaxWaitTime(1000).setConnectionPoolMaxLifeTime(1800000);
            cacheKey = config.createCacheKey();
            JdbcDataSource.getDataSource().putSource(cacheKey, pool);
            // Use the existing loader cache without a driver download or filesystem fixture.
            Field loaders = BaseJdbcExecutor.class.getDeclaredField("classLoaderMap");
            loaders.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<URL, ClassLoader> cache = (Map<URL, ClassLoader>) loaders.get(null);
            cache.put(new URL(config.getJdbcDriverUrl()), getClass().getClassLoader());
            TJdbcExecutorCtorParams request = new TJdbcExecutorCtorParams();
            request.setCatalogId(config.getCatalogId());
            request.setJdbcUrl(config.getJdbcUrl());
            request.setJdbcUser("");
            request.setJdbcPassword("");
            request.setJdbcDriverClass("fixture.Driver");
            request.setJdbcDriverChecksum("");
            request.setDriverPath(config.getJdbcDriverUrl());
            request.setConnectionPoolMinSize(config.getConnectionPoolMinSize());
            request.setConnectionPoolMaxSize(config.getConnectionPoolMaxSize());
            request.setConnectionPoolMaxWaitTime(1000);
            request.setConnectionPoolMaxLifeTime(1800000);
            request.setConnectionPoolCacheClearTime(28800);
            request.setBatchSize(2);
            request.setOp(operation);
            request.setTableType(TOdbcTableType.valueOf(type));
            request.setStatement(operation == TJdbcOperation.READ ? "select id from t" : "insert into t values (?)");
            byte[] bytes = new TSerializer(new TBinaryProtocol.Factory()).serialize(request);
            if (type.equals("MYSQL")) {
                return new MySQLJdbcExecutor(bytes);
            }
            if (type.equals("SQLSERVER")) {
                return new SQLServerJdbcExecutor(bytes);
            }
            return new PostgreSQLJdbcExecutor(bytes);
        }

        private BaseJdbcExecutor scanner(String type) throws Exception {
            BaseJdbcExecutor scanner = executor(type, TJdbcOperation.READ);
            scanner.read();
            return scanner;
        }

        private BaseJdbcExecutor writer() throws Exception {
            return executor("SQLSERVER", TJdbcOperation.WRITE);
        }

        private void assertCleanReplacement(PhysicalConnection previous) throws Exception {
            Assertions.assertFalse(pool.isClosed());
            try (Connection next = pool.getConnection()) {
                Connection physical = next.unwrap(Connection.class);
                Assertions.assertNotSame(previous.connection, physical,
                        "failed cleanup must retire the physical connection, not just return the pool slot");
                Assertions.assertTrue(next.getAutoCommit());
                PhysicalConnection replacement = connections.stream()
                        .filter(candidate -> candidate.connection == physical).findFirst().orElseThrow();
                Assertions.assertFalse(replacement.dirty, "uncommitted writes must not reach another borrower");
            }
        }

        @Override
        public void close() {
            if (cacheKey != null) {
                JdbcDataSource.getDataSource().getSourcesMap().remove(cacheKey, pool);
            }
            pool.close();
            try {
                Field loaders = BaseJdbcExecutor.class.getDeclaredField("classLoaderMap");
                loaders.setAccessible(true);
                ((Map<?, ?>) loaders.get(null)).remove(new URL(params.get("jdbc_driver_url")));
            } catch (ReflectiveOperationException | java.net.MalformedURLException e) {
                throw new AssertionError(e);
            }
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
                    return proxy(java.sql.DatabaseMetaData.class, (metadataObject, operation, values) -> {
                        if (operation.getName().equals("getDriverVersion")) {
                            return "8.0.0";
                        }
                        if (operation.getName().equals("supportsTransactions")) {
                            return true;
                        }
                        throw new UnsupportedOperationException(operation.getName());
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
