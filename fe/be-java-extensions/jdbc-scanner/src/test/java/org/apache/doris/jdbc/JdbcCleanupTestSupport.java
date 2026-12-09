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

import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.lang.reflect.Field;
import java.net.URL;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

final class JdbcCleanupTestSupport {
    private static final AtomicLong NEXT_ID = new AtomicLong();

    private JdbcCleanupTestSupport() {
    }

    static TJdbcExecutorCtorParams request(String type, boolean write, int minimum) throws Exception {
        TJdbcExecutorCtorParams request = new TJdbcExecutorCtorParams();
        request.setCatalogId(NEXT_ID.incrementAndGet());
        request.setJdbcUrl("jdbc:cleanup:test");
        request.setJdbcUser("cleanup");
        request.setJdbcPassword("cleanup-secret");
        request.setJdbcDriverClass(JdbcConnectionTesterTest.TestDriver.class.getName());
        // Only bypass driver downloading; resource acquisition still executes the real constructor.
        request.setDriverPath("file:///cleanup-test-driver.jar");
        request.setJdbcDriverChecksum("");
        request.setStatement(write ? "insert into cleanup values (?)" : "select 1");
        request.setBatchSize(2);
        request.setOp(write ? TJdbcOperation.WRITE : TJdbcOperation.READ);
        request.setTableType(TOdbcTableType.valueOf(type));
        request.setConnectionPoolMinSize(minimum);
        request.setConnectionPoolMaxSize(2);
        request.setConnectionPoolMaxWaitTime(1000);
        request.setConnectionPoolMaxLifeTime(1800000);
        request.setConnectionPoolCacheClearTime(28800);
        request.setConnectionPoolKeepAlive(false);
        Field field = BaseJdbcExecutor.class.getDeclaredField("classLoaderMap");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<URL, ClassLoader> loaders = (Map<URL, ClassLoader>) field.get(null);
        loaders.put(new URL(request.getDriverPath()), JdbcCleanupTestSupport.class.getClassLoader());
        return request;
    }

    static byte[] serialize(TJdbcExecutorCtorParams request) throws Exception {
        return new TSerializer(new TBinaryProtocol.Factory()).serialize(request);
    }

    static String cacheKey(TJdbcExecutorCtorParams request) {
        return new JdbcDataSourceConfig().setCatalogId(request.getCatalogId())
                .setJdbcUrl(request.getJdbcUrl()).setJdbcUser(request.getJdbcUser())
                .setJdbcPassword(request.getJdbcPassword()).setJdbcDriverUrl(request.getDriverPath())
                .setConnectionPoolMinSize(request.getConnectionPoolMinSize())
                .setConnectionPoolMaxSize(request.getConnectionPoolMaxSize())
                .setConnectionPoolMaxWaitTime(request.getConnectionPoolMaxWaitTime())
                .setConnectionPoolMaxLifeTime(request.getConnectionPoolMaxLifeTime())
                .setConnectionPoolKeepAlive(request.isConnectionPoolKeepAlive())
                .setJdbcDriverClass(request.getJdbcDriverClass())
                .setJdbcDriverChecksum(request.getJdbcDriverChecksum()).createCacheKey();
    }

    static BaseJdbcExecutor executor(TJdbcExecutorCtorParams request) throws Exception {
        byte[] bytes = serialize(request);
        switch (request.getTableType()) {
            case MYSQL: return new MySQLJdbcExecutor(bytes);
            case SQLSERVER: return new SQLServerJdbcExecutor(bytes);
            case ORACLE: return new OracleJdbcExecutor(bytes);
            default: return new PostgreSQLJdbcExecutor(bytes);
        }
    }

    static void field(BaseJdbcExecutor target, String name, Object value) throws Exception {
        Field field = BaseJdbcExecutor.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
