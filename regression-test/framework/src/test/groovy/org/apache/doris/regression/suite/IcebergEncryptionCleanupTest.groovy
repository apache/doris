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
package org.apache.doris.regression.suite

import org.apache.doris.regression.Config
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test

import java.sql.Connection
import java.sql.SQLException

import static org.junit.jupiter.api.Assertions.*

class IcebergEncryptionCleanupTest {
    private Suite activeSuite

    private Suite suite(boolean closed) {
        def plugin = [new File("../plugins/plugin_iceberg_encryption_cluster.groovy"),
                      new File("regression-test/plugins/plugin_iceberg_encryption_cluster.groovy")].find { it.isFile() }
        assertNotNull(plugin)
        new GroovyShell(getClass().classLoader).evaluate(plugin)
        def config = new Config()
        config.suitePath = new File('regression-test/suites').absolutePath
        config.dataPath = new File('regression-test/data').absolutePath
        config.realDataPath = new File('regression-test/real-data').absolutePath
        config.defaultDb = 'regression_test'
        def file = new File(config.suitePath, 'iceberg_cleanup_test.groovy')
        def script = new ScriptContext(file, null, null, config, [], { true })
        def cluster = new SuiteCluster('iceberg_cleanup_test', config)
        def context = new SuiteContext(file, 'iceberg_cleanup_test', 'p0', script,
                cluster, null, null, config)
        Connection connection = [isClosed: { closed }] as Connection
        context.threadLocalConn.set(new ConnectionInfo(conn: connection))
        activeSuite = new Suite('iceberg_cleanup_test', 'p0', context, cluster)
        return activeSuite
    }

    @AfterEach
    void cleanup() {
        activeSuite?.context?.threadLocalConn?.remove()
        GroovySystem.metaClassRegistry.removeMetaClass(Suite)
    }

    @Test
    void failedRestartRetainsItsErrorAndSkipsClosedConnectionSql() {
        def suite = suite(true)
        def restored = []
        int sqlCalls = 0
        def primary = new AssertionError('frontend restart timed out')
        def actual = assertThrows(AssertionError) {
            suite.withIcebergEncryptionCleanup({ path, method -> restored.add(path) },
                    { sqlCalls++; throw new SQLException('closed connection') }, { throw primary })
        }
        assertSame(primary, actual)
        assertEquals(0, sqlCalls)
        assertEquals(['/kms/fault/clear', '/kms/access/allow'], restored)
    }

    @Test
    void sqlCleanupFailureIsSuppressedByOriginalRestartFailure() {
        def suite = suite(false)
        def primary = new SQLException('reconnect failed')
        def secondary = new SQLException('cleanup failed')
        def actual = assertThrows(SQLException) {
            suite.withIcebergEncryptionCleanup({ path, method -> }, { throw secondary }, { throw primary })
        }
        assertSame(primary, actual)
        assertEquals([secondary], actual.suppressed.toList())
    }

    @Test
    void bothFixtureStatesAreRestoredWhenFirstCleanupFails() {
        def suite = suite(true)
        def restored = []
        def primary = new AssertionError('restart failed')
        def secondary = new IOException('fixture clear failed')
        def actual = assertThrows(AssertionError) {
            suite.withIcebergEncryptionCleanup({ path, method ->
                restored.add(path)
                if (path.endsWith('clear')) throw secondary
            }, { fail('closed child must not run SQL') }, { throw primary })
        }
        assertSame(primary, actual)
        assertEquals([secondary], actual.suppressed.toList())
        assertEquals(['/kms/fault/clear', '/kms/access/allow'], restored)
    }

    @Test
    void cleanupFailureStillFailsAnOtherwiseSuccessfulSuite() {
        def suite = suite(false)
        def secondary = new SQLException('cleanup failed')
        def actual = assertThrows(SQLException) {
            suite.withIcebergEncryptionCleanup({ path, method -> }, { throw secondary }, { })
        }
        assertSame(secondary, actual)
    }
}
