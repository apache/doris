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

import groovy.json.JsonSlurper
import org.apache.doris.regression.suite.ClusterOptions

suite("test_credential_rotation_non_cloud_docker", "docker") {
    def jsonSlurper = new JsonSlurper()

    def updateConfKey = { String confPath, String key, String value ->
        def file = new File(confPath)
        def lines = file.exists() ? file.readLines('UTF-8') : []
        def replaced = false
        def pattern = ~/^\s*${java.util.regex.Pattern.quote(key)}\s*=.*$/
        def updated = lines.collect { line ->
            if (line ==~ pattern) {
                replaced = true
                return "${key} = ${value}"
            }
            return line
        }
        if (!replaced) {
            updated.add("${key} = ${value}")
        }
        file.setText(updated.join('\n') + '\n', 'UTF-8')
    }

    def removeConfKey = { String confPath, String key ->
        def file = new File(confPath)
        if (!file.exists()) {
            return
        }
        def pattern = ~/^\s*${java.util.regex.Pattern.quote(key)}\s*=.*$/
        def updated = file.readLines('UTF-8').findAll { !(it ==~ pattern) }
        file.setText(updated.join('\n') + '\n', 'UTF-8')
    }

    def options = new ClusterOptions()
    options.cloudMode = false
    options.setFeNum(1)
    options.setBeNum(1)
    options.feConfigs += ['http_token=fe_tok_v1']
    options.beConfigs += ['http_token=be_tok_v1']

    docker(options) {
        cluster.addRWPermToAllFiles()
        def fe = cluster.getFeByIndex(1)
        def be = cluster.getBeByIndex(1)
        def feEndpoint = "${fe.host}:${fe.httpPort}"
        def beEndpoint = "${be.host}:${be.httpPort}"

        // 1. Baseline SQL read/write works in non-cloud mode.
        sql """DROP TABLE IF EXISTS test_non_cloud_cred_rot"""
        sql """
            CREATE TABLE test_non_cloud_cred_rot (
                k INT,
                v VARCHAR(64)
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        sql """INSERT INTO test_non_cloud_cred_rot VALUES (1, 'before_rotate')"""
        qt_before_rotate """SELECT k, v FROM test_non_cloud_cred_rot ORDER BY k"""

        // 2. Method and auth checks on FE & BE rotation endpoints.
        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_http_token?token=fe_tok_v1"
            op "get"
            check { code, body ->
                def json = jsonSlurper.parseText(body)
                assertTrue(code == 405 || (code == 200 && json.code != 0))
                assertTrue(body.contains("GET"))
            }
        }
        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_http_token?token=wrong_token"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertEquals(401, json.code)
            }
        }
        httpTest {
            endpoint beEndpoint
            uri "/api/rotate_http_token?token=wrong_token"
            op "post"
            body ""
            check { code, body ->
                assertEquals(403, code)
            }
        }

        // 3. Rotate FE http_token: fe_tok_v1 -> fe_tok_v2.
        updateConfKey(fe.getConfFilePath(), "http_token", "fe_tok_v2")
        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_http_token?token=fe_tok_v1"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertEquals(0, json.code)
                assertFalse(body.contains("fe_tok_v1"))
                assertFalse(body.contains("fe_tok_v2"))
            }
        }
        // Both old (grace period) and new token succeed idempotently.
        for (def tok : ["fe_tok_v1", "fe_tok_v2"]) {
            httpTest {
                endpoint feEndpoint
                uri "/api/rotate_http_token?token=${tok}"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                    def json = jsonSlurper.parseText(body)
                    assertEquals(0, json.code)
                }
            }
        }
        // Verify FE config dump masks http_token.
        def feConfRows = sql """ADMIN SHOW FRONTEND CONFIG LIKE 'http_token'"""
        assertEquals(1, feConfRows.size())
        assertEquals("********", feConfRows[0][1])

        // 4. Rotate BE http_token: be_tok_v1 -> be_tok_v2.
        updateConfKey(be.getConfFilePath(), "http_token", "be_tok_v2")
        httpTest {
            endpoint beEndpoint
            uri "/api/rotate_http_token?token=be_tok_v1"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                assertFalse(body.contains("be_tok_v1"))
                assertFalse(body.contains("be_tok_v2"))
            }
        }
        for (def tok : ["be_tok_v1", "be_tok_v2"]) {
            httpTest {
                endpoint beEndpoint
                uri "/api/rotate_http_token?token=${tok}"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                }
            }
        }
        // Verify BE /api/show_config masks http_token.
        httpTest {
            endpoint beEndpoint
            uri "/api/show_config?conf_item=http_token"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                assertTrue(body.contains("******"))
                assertFalse(body.contains("be_tok_v1"))
                assertFalse(body.contains("be_tok_v2"))
            }
        }

        // 5. Non-cloud cluster must reject rotate_cloud_unique_id both when disk config is empty
        //    and when a non-empty cloud_unique_id is mistakenly written to fe.conf / be.conf,
        //    without flipping deployment mode or crashing BE / FE.
        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_cloud_unique_id?token=fe_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertTrue(json.code != 0)
                assertTrue(body.contains("cloud mode"))
            }
        }
        httpTest {
            endpoint beEndpoint
            uri "/api/rotate_cloud_unique_id?token=be_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(400, code)
                assertTrue(body.contains("cloud mode"))
            }
        }
        updateConfKey(fe.getConfFilePath(), "cloud_unique_id", "1:unexpected_inst:non_cloud_fe")
        updateConfKey(be.getConfFilePath(), "cloud_unique_id", "1:unexpected_inst:non_cloud_be")
        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_cloud_unique_id?token=fe_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertTrue(json.code != 0)
                assertTrue(body.contains("cloud mode"))
            }
        }
        httpTest {
            endpoint beEndpoint
            uri "/api/rotate_cloud_unique_id?token=be_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(400, code)
                assertTrue(body.contains("cloud mode"))
            }
        }
        // Clean up temporary non-empty cloud_unique_id before restart so restarted nodes stay non-cloud.
        removeConfKey(fe.getConfFilePath(), "cloud_unique_id")
        removeConfKey(be.getConfFilePath(), "cloud_unique_id")
        // Verify FE local SQL and BE /tablets_json still work in shared-nothing mode.
        httpTest {
            endpoint beEndpoint
            uri "/tablets_json?state=all"
            op "get"
            check { code, body ->
                assertEquals(200, code)
            }
        }
        qt_after_non_cloud_reject """SELECT k, v FROM test_non_cloud_cred_rot ORDER BY k"""

        // 6. Restart FE and BE: new http_token persists, previous in-memory grace token is dropped.
        cluster.restartFrontends(fe.index)
        cluster.restartBackends(be.index)
        for (int i = 0; i < 30; i++) {
            if (cluster.getFeByIndex(fe.index).alive && cluster.getBeByIndex(be.index).alive) {
                break
            }
            sleep(1000)
        }
        assertTrue(cluster.getFeByIndex(fe.index).alive)
        assertTrue(cluster.getBeByIndex(be.index).alive)
        context.reconnectFe()

        fe = cluster.getFeByIndex(1)
        be = cluster.getBeByIndex(1)
        feEndpoint = "${fe.host}:${fe.httpPort}"
        beEndpoint = "${be.host}:${be.httpPort}"

        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_http_token?token=fe_tok_v1"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertEquals(401, json.code)
            }
        }
        httpTest {
            endpoint feEndpoint
            uri "/api/rotate_http_token?token=fe_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertEquals(0, json.code)
            }
        }
        httpTest {
            endpoint beEndpoint
            uri "/api/rotate_http_token?token=be_tok_v1"
            op "post"
            body ""
            check { code, body ->
                assertEquals(403, code)
            }
        }
        httpTest {
            endpoint beEndpoint
            uri "/api/rotate_http_token?token=be_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
            }
        }

        // 7. SQL read/write remains healthy after rotation and restart.
        sql """INSERT INTO test_non_cloud_cred_rot VALUES (2, 'after_restart')"""
        qt_after_restart """SELECT k, v FROM test_non_cloud_cred_rot ORDER BY k"""
    }
}
