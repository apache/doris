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

package org.apache.doris.regression

import org.junit.jupiter.api.Test

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.ResultSetMetaData
import java.sql.SQLException

import static org.junit.jupiter.api.Assertions.*

class ConfigRunModeTest {
    @Test
    void ordinaryUserUsesModeMetadataEvenWithoutVisibleClusters() {
        ['is_current': true, 'backend_num': false].each { column, cloud ->
            def config = new ProbeConfig(jdbcUser: 'test_user', column: column)
            assertEquals(cloud, config.isCloudMode())
            assertEquals(cloud, config.isCloudMode())
            assertEquals(['SHOW CLUSTERS'], config.queries)
            assertTrue(config.closed)
        }
    }

    @Test
    void explicitModeDoesNotProbeTheServer() {
        [RunMode.CLOUD, RunMode.NOT_CLOUD].each { mode ->
            def config = new ProbeConfig(jdbcUser: 'test_user', runMode: mode)
            assertEquals(mode == RunMode.CLOUD, config.isCloudMode())
            assertTrue(config.queries.isEmpty())
        }
    }

    @Test
    void unexpectedSchemaDoesNotCacheLocalMode() {
        def config = new ProbeConfig(jdbcUser: 'test_user', column: 'unexpected')
        def error = assertThrows(IllegalStateException) { config.isCloudMode() }
        assertTrue(error.cause.message.contains('unexpected'))
        assertEquals(RunMode.UNKNOWN, config.runMode)
        assertTrue(config.closed)
    }

    @Test
    void failedProbeDoesNotSwitchAccountsOrGuessMode() {
        def config = new ProbeConfig(jdbcUser: 'test_user', failure: new SQLException('unavailable'))
        def error = assertThrows(IllegalStateException) { config.isCloudMode() }
        assertSame(config.failure, error.cause)
        assertEquals(RunMode.UNKNOWN, config.runMode)
        assertTrue(config.closed)
    }

    private static class ProbeConfig extends Config {
        List<String> queries = []
        String column
        SQLException failure
        boolean closed

        @Override
        Connection getRootConnection() {
            throw new AssertionError('Unexpected root connection')
        }

        @Override
        Connection getConnection() {
            ResultSetMetaData meta = [getColumnCount: { 2 },
                    getColumnName: { int index -> index == 1 ? 'cluster' : column }] as ResultSetMetaData
            ResultSet rows = [getMetaData: { meta }, next: { false }, close: {}] as ResultSet
            return [prepareStatement: { String sql ->
                queries.add(sql)
                if (failure != null) {
                    throw failure
                }
                [execute: { true }, getResultSet: { rows }, close: {}] as PreparedStatement
            }, close: { closed = true }] as Connection
        }
    }
}
