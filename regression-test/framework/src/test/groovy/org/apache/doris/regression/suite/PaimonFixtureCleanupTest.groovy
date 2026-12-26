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
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.opentest4j.MultipleFailuresError

import java.sql.SQLException

import static org.junit.jupiter.api.Assertions.*

class PaimonFixtureCleanupTest {
    private Suite suite
    private final List<String> statements = []
    private final SQLException cleanupFailure = new SQLException("switch failed")

    @BeforeEach
    void loadPlugin() {
        def plugin = [new File("../plugins/plugin_paimon_hms_fixture.groovy"),
                      new File("regression-test/plugins/plugin_paimon_hms_fixture.groovy")].find { it.isFile() }
        assertNotNull(plugin)
        new GroovyShell(getClass().classLoader).evaluate(plugin)
        def config = new Config()
        config.suitePath = new File("regression-test/suites").absolutePath
        config.dataPath = new File("regression-test/data").absolutePath
        config.realDataPath = new File("regression-test/real-data").absolutePath
        config.defaultDb = "regression_test"
        def file = new File(config.suitePath, "paimon_cleanup.groovy")
        def script = new ScriptContext(file, null, null, config, [], { true })
        def cluster = new SuiteCluster("paimon_cleanup", config)
        def context = new SuiteContext(file, "paimon_cleanup", "p0", script, cluster, null, null, config)
        suite = new Suite("paimon_cleanup", "p0", context, cluster)
        suite.metaClass.sql = { String statement ->
            statements.add(statement)
            if (statement == "SWITCH internal") {
                throw cleanupFailure
            }
            return []
        }
    }

    @AfterEach
    void restoreSuite() {
        GroovySystem.metaClassRegistry.removeMetaClass(Suite)
    }

    @Test
    void queryFailureSurvivesFailedSwitchAndDropStillRuns() {
        def primary = new SQLException("query failed")
        def actual = assertThrows(SQLException) {
            suite.withPaimonFixtures { onCleanup ->
                onCleanup "DROP CATALOG reader"
                onCleanup "SWITCH internal"
                throw primary
            }
        }
        assertSame(primary, actual)
        assertEquals(["SWITCH internal", "DROP CATALOG reader"], statements)
        assertEquals(1, actual.suppressed.length)
        def aggregate = assertInstanceOf(MultipleFailuresError, actual.suppressed[0])
        assertEquals([cleanupFailure], aggregate.failures)
    }

    @Test
    void cleanupFailureFailsSuccessfulBody() {
        def actual = assertThrows(MultipleFailuresError) {
            suite.withPaimonFixtures { onCleanup ->
                onCleanup "SWITCH internal"
            }
        }
        assertEquals([cleanupFailure], actual.failures)
    }
}
