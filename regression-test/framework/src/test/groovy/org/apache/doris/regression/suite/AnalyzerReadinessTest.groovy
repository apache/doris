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

import static org.junit.jupiter.api.Assertions.*

class AnalyzerReadinessTest {
    private static final String CURRENT = '[{"token":"hello"},{"token":"world"}]'
    private List members = []
    private Map group
    private int polls = 0

    private static Map backend(int id, String name = "default", String status = "{}") {
        [BackendId: id.toString(), LastStartTime: "08:00", Alive: "true", Status: status,
         Tag: """{"compute_group_name":"${name}"}""".toString()]
    }

    private Suite newSuite() {
        def config = new Config()
        config.suitePath = new File('regression-test/suites').absolutePath
        config.dataPath = new File('regression-test/data').absolutePath
        config.realDataPath = new File('regression-test/real-data').absolutePath
        config.defaultDb = 'regression_test'
        def file = new File(config.suitePath, 'analyzer_readiness.groovy')
        def script = new ScriptContext(file, null, null, config, [], { true })
        def cluster = new SuiteCluster('analyzer_readiness', config)
        def context = new SuiteContext(file, 'analyzer_readiness', 'p0', script, cluster, null, null, config)
        return new Suite('analyzer_readiness', 'p0', context, cluster)
    }

    @BeforeEach
    void loadPlugin() {
        def plugin = [new File("../plugins/plugin_index_change.groovy"),
                      new File("regression-test/plugins/plugin_index_change.groovy")].find { it.isFile() }
        new GroovyShell(getClass().classLoader).evaluate(plugin)
        Suite.metaClass.isCloudMode = { -> group != null }
        Suite.metaClass.sql_return_maparray = { String sql ->
            if (sql == "SHOW BACKENDS") {
                return members
            }
            assertEquals("SHOW COMPUTE GROUPS", sql)
            return [group]
        }
        Suite.metaClass.awaitUntil = { int timeout, Closure poll ->
            while (++polls <= 5) {
                if (poll()) {
                    return
                }
            }
            fail("Analyzer never became ready")
        }
    }

    @AfterEach
    void removePluginMethods() {
        GroovySystem.metaClassRegistry.removeMetaClass(Suite)
    }

    @Test
    void retriesEqualCountStaleTokensOnOneBackend() {
        members = [backend(1), backend(2)]
        def checked = []
        Suite.metaClass.sql = { String sql ->
            long id = sql.endsWith("BE_ID = 1") ? 1L : 2L
            checked << id
            def stale = '[{"token":"Hello"},{"token":"World"}]'
            return [[id, id == 2 && polls == 1 ? stale : CURRENT]]
        }
        newSuite().waitAnalyzerReady("example", "Hello World", ["hello", "world"])
        assertEquals([1L, 2L, 1L, 2L], checked)
    }

    @Test
    void retriesMissingIdentityAndChangedStartTime() {
        members = [backend(1)]
        Suite.metaClass.sql = { String sql ->
            if (polls == 1) {
                return []
            }
            if (polls == 2) {
                return [[0L, CURRENT]]
            }
            members[0].LastStartTime = "08:01"
            return [[1L, CURRENT]]
        }
        newSuite().waitAnalyzerReady("example")
        assertEquals(4, polls)
    }

    @Test
    void checksOnlyQueryableMembersOfCurrentCloudGroup() {
        group = [Name: "a", IsCurrent: "TRUE", SubComputeGroups: ""]
        members = [backend(1, "a", '{"isLoadDisabled":true}'), backend(2, "b"),
                   backend(3, "a", '{"isShutdown":true}'), backend(4, "a", '{"isQueryDisabled":true}')]
        Suite.metaClass.sql = { String sql ->
            assertTrue(sql.endsWith("BE_ID = 1"), sql)
            return [[1L, CURRENT]]
        }
        newSuite().waitAnalyzerReady("example")
        assertEquals(1, polls)
    }

    @Test
    void checksFullServingGroupAfterVirtualGroupFailover() {
        group = [Name: "v", IsCurrent: "TRUE", SubComputeGroups: "a, b"]
        members = [backend(1, "a"), backend(2, "b"), backend(3, "b"), backend(4) + [Tag: "{}"]]
        def checked = []
        int lookups = 0
        Suite.metaClass.sql = { String sql ->
            if (sql.contains("BE_ID IN")) {
                if (++lookups == 1) {
                    return []
                }
                return [[lookups == 2 ? 1L : 2L]]
            }
            long id = sql.split("BE_ID = ").last().toLong()
            checked << id
            return [[id, CURRENT]]
        }
        newSuite().waitAnalyzerReady("example")
        assertEquals([1L, 2L, 3L], checked)
    }
}
