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
import org.junit.jupiter.api.Test

import java.sql.Connection

import static org.junit.jupiter.api.Assertions.*

class SuiteMultiDockerTest {
    @Test
    void dockersRejectsImplicitJdbcAndRestoresConnectionOnFailure() {
        def config = new Config(suitePath: new File('suites').absolutePath, dataPath: 'data',
                realDataPath: 'real-data', defaultDb: 'regression_test', jdbcUrl: 'jdbc:mysql://localhost:9030/',
                excludeDockerTest: false)
        def file = new File(config.suitePath, 'demo_p0/multi.groovy')
        def script = new ScriptContext(file, null, null, config, [], { true })
        def cluster = new SuiteCluster('multi', config)
        def context = new SuiteContext(file, 'multi', 'docker', script, cluster, null, null, config)
        def suite = new Suite('multi', 'docker', context, cluster)
        def original = new ConnectionInfo()
        context.threadLocalConn.set(original)
        assertEquals(config.jdbcUrl, context.jdbcUrl)

        // An empty map exercises the real dockers() callback without provisioning containers.
        boolean closed = false
        Connection temporary = [close: { closed = true }] as Connection
        def failure = new IllegalArgumentException('callback failed')
        def thrown = assertThrows(IllegalArgumentException) {
            suite.dockers([:]) { clusters ->
                assertNull(context.threadLocalConn.get())
                def error = assertThrows(IllegalStateException) { context.getJdbcUrl() }
                assertTrue(error.message.contains('connectWithDockerCluster'))
                context.threadLocalConn.set(new ConnectionInfo(conn: temporary))
                throw failure
            }
        }
        assertSame(failure, thrown)
        assertTrue(closed)
        assertSame(original, context.threadLocalConn.get())
        assertEquals(config.jdbcUrl, context.jdbcUrl)
    }
}
