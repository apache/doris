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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import org.apache.doris.regression.suite.ClusterOptions

suite("test_credential_rotation_cloud_docker", "docker") {
    def jsonSlurper = new JsonSlurper()

    def readConfKey = { String confPath, String key ->
        def file = new File(confPath)
        if (!file.exists()) {
            return null
        }
        def pattern = ~/^\s*${java.util.regex.Pattern.quote(key)}\s*=(.*)$/
        String val = null
        file.readLines('UTF-8').each { line ->
            def m = (line =~ pattern)
            if (m.matches()) {
                val = m.group(1).trim()
            }
        }
        return val
    }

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

    def options = new ClusterOptions()
    options.cloudMode = true
    options.setFeNum(2)
    options.setBeNum(1)
    options.setMsNum(2)
    options.feConfigs += [
        'http_token=fe_tok_v1',
        'cloud_cluster_check_interval_second=1',
        'heartbeat_interval_second=1'
    ]
    options.beConfigs += ['http_token=be_tok_v1']

    docker(options) {
        cluster.addRWPermToAllFiles()
        def fes = cluster.getAllFrontends()
        def bes = cluster.getAllBackends()
        def mss = cluster.getAllMetaservices()
        assertEquals(2, fes.size())
        assertEquals(1, bes.size())
        assertEquals(2, mss.size())

        def ms1 = mss[0]
        def ms2 = mss[1]
        def ms1Endpoint = "${ms1.host}:${ms1.httpPort}"
        def ms2Endpoint = "${ms2.host}:${ms2.httpPort}"
        def defaultMsToken = "greedisgood9999"

        // 1. Baseline SQL read/write before any rotation.
        sql """DROP TABLE IF EXISTS test_cloud_cred_rot"""
        sql """
            CREATE TABLE test_cloud_cred_rot (
                k INT,
                v VARCHAR(64)
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
        """
        sql """INSERT INTO test_cloud_cred_rot VALUES (1, 'before_rotate')"""
        qt_before_rotate """SELECT k, v FROM test_cloud_cred_rot ORDER BY k"""

        // 2. Rotate MS http_token on both MS replicas: greedisgood9999 -> ms_tok_v2.
        for (def ms : mss) {
            def ep = "${ms.host}:${ms.httpPort}"
            updateConfKey(ms.getConfFilePath(), "http_token", "ms_tok_v2")
            httpTest {
                endpoint ep
                uri "/MetaService/http/rotate_http_token?token=wrong_token"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(403, code)
                }
            }
            httpTest {
                endpoint ep
                uri "/MetaService/http/rotate_http_token?token=${defaultMsToken}"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                    def json = jsonSlurper.parseText(body)
                    assertEquals("OK", json.code)
                    assertFalse(body.contains("ms_tok_v2"))
                }
            }
            // Dual-token grace period: both old and new tokens are accepted.
            for (def tok : [defaultMsToken, "ms_tok_v2"]) {
                httpTest {
                    endpoint ep
                    uri "/MetaService/http/rotate_http_token?token=${tok}"
                    op "post"
                    body ""
                    check { code, body ->
                        assertEquals(200, code)
                        def json = jsonSlurper.parseText(body)
                        assertEquals("OK", json.code)
                    }
                }
            }
            httpTest {
                endpoint ep
                uri "/MetaService/http/show_config?token=ms_tok_v2&conf_name=http_token"
                op "get"
                check { code, body ->
                    assertEquals(200, code)
                    assertTrue(body.contains("******"))
                    assertFalse(body.contains("ms_tok_v2"))
                }
            }
        }

        // 3. Rotate FE & BE http_token on every FE and BE node.
        for (def fe : fes) {
            def ep = "${fe.host}:${fe.httpPort}"
            updateConfKey(fe.getConfFilePath(), "http_token", "fe_tok_v2")
            httpTest {
                endpoint ep
                uri "/api/rotate_http_token?token=fe_tok_v1"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                    assertEquals(0, jsonSlurper.parseText(body).code)
                }
            }
            httpTest {
                endpoint ep
                uri "/api/rotate_http_token?token=fe_tok_v2"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                    assertEquals(0, jsonSlurper.parseText(body).code)
                }
            }
        }
        def feSensitiveConf = sql """ADMIN SHOW FRONTEND CONFIG LIKE 'http_token'"""
        assertEquals("********", feSensitiveConf[0][1])
        def feCloudIdConf = sql """ADMIN SHOW FRONTEND CONFIG LIKE 'cloud_unique_id'"""
        assertEquals("********", feCloudIdConf[0][1])

        for (def be : bes) {
            def ep = "${be.host}:${be.httpPort}"
            updateConfKey(be.getConfFilePath(), "http_token", "be_tok_v2")
            httpTest {
                endpoint ep
                uri "/api/rotate_http_token?token=be_tok_v1"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                }
            }
            httpTest {
                endpoint ep
                uri "/api/show_config?conf_item=http_token"
                op "get"
                check { code, body ->
                    assertEquals(200, code)
                    assertTrue(body.contains("******"))
                    assertFalse(body.contains("be_tok_v2"))
                }
            }
            httpTest {
                endpoint ep
                uri "/api/show_config?conf_item=cloud_unique_id"
                op "get"
                check { code, body ->
                    assertEquals(200, code)
                    assertTrue(body.contains("******"))
                }
            }
        }

        // 4. Full SOP cloud_unique_id rotation:
        //    Discover registered clusters/nodes from MS1 get_instance.
        def instanceId = "default_instance_id"
        def instanceJson = null
        httpTest {
            endpoint ms1Endpoint
            uri "/MetaService/http/get_instance?token=ms_tok_v2&instance_id=${instanceId}"
            op "get"
            check { code, body ->
                assertEquals(200, code)
                instanceJson = jsonSlurper.parseText(body)
                assertEquals("OK", instanceJson.code)
            }
        }

        def rotateNodes = []
        def feNewIdByHostPort = [:]
        def beNewIdByHostPort = [:]
        int feIdx = 0
        int beIdx = 0
        for (def c : instanceJson.result.clusters) {
            for (def n : c.nodes) {
                def hostVal = n.host ?: n.ip
                if (c.type == "SQL") {
                    feIdx++
                    def newId = "rot_opaque_fe_${feIdx}"
                    int port = n.edit_log_port as int
                    rotateNodes.add([
                        instance_id: instanceId,
                        cluster_id: c.cluster_id,
                        host: hostVal,
                        port: port,
                        new_cloud_unique_id: newId
                    ])
                    feNewIdByHostPort["${hostVal}:${port}"] = newId
                } else if (c.type == "COMPUTE") {
                    beIdx++
                    def newId = "rot_opaque_be_${beIdx}"
                    int port = n.heartbeat_port as int
                    rotateNodes.add([
                        instance_id: instanceId,
                        cluster_id: c.cluster_id,
                        host: hostVal,
                        port: port,
                        new_cloud_unique_id: newId
                    ])
                    beNewIdByHostPort["${hostVal}:${port}"] = newId
                }
            }
        }
        assertEquals(fes.size(), feIdx)
        assertEquals(bes.size(), beIdx)

        // Capture pre-rotation IDs before submitting rotation to MS so the 1s FE checker and
        // heartbeat cannot persist the replacement ID into be_custom.conf first.
        def oldFeIds = []
        for (def fe : fes) {
            def feCustomConf = new File(fe.getBasePath() + "/conf/fe_custom.conf")
            def oldId = (feCustomConf.exists() ? readConfKey(feCustomConf.getAbsolutePath(), "cloud_unique_id") : null)
                    ?: readConfKey(fe.getConfFilePath(), "cloud_unique_id")
            def newId = feNewIdByHostPort["${fe.host}:${fe.editLogPort}"]
            assertNotNull(oldId, "Expected pre-rotation cloud_unique_id for FE ${fe.host}:${fe.editLogPort}")
            assertNotNull(newId, "Expected rotated ID for FE ${fe.host}:${fe.editLogPort}")
            assertNotEquals(oldId, newId)
            oldFeIds.add(oldId)
        }
        def oldBeIds = []
        for (def be : bes) {
            def beCustomConf = new File(be.getBasePath() + "/conf/be_custom.conf")
            def oldId = (beCustomConf.exists() ? readConfKey(beCustomConf.getAbsolutePath(), "cloud_unique_id") : null)
                    ?: readConfKey(be.getConfFilePath(), "cloud_unique_id")
            def newId = beNewIdByHostPort["${be.host}:${be.heartbeatPort}"]
            assertNotNull(oldId, "Expected pre-rotation cloud_unique_id for BE ${be.host}:${be.heartbeatPort}")
            assertNotNull(newId, "Expected rotated ID for BE ${be.host}:${be.heartbeatPort}")
            assertNotEquals(oldId, newId)
            oldBeIds.add(oldId)
        }

        def rotatePayload = JsonOutput.toJson([nodes: rotateNodes])
        def firstMtimes = []
        httpTest {
            endpoint ms1Endpoint
            uri "/MetaService/http/rotate_cloud_unique_id?token=ms_tok_v2"
            op "post"
            body rotatePayload
            check { code, body ->
                assertEquals(200, code)
                assertFalse(body.contains("rot_opaque_fe_1"))
                assertFalse(body.contains("rot_opaque_be_1"))
                def json = jsonSlurper.parseText(body)
                assertEquals("OK", json.code)
                assertEquals(rotateNodes.size(), json.result.nodes.size())
                firstMtimes = json.result.nodes.collect { it.mtime }
                firstMtimes.each { assertTrue(it != null && it.toString().length() > 0) }
            }
        }

        // Idempotent retry returns identical mtimes.
        httpTest {
            endpoint ms1Endpoint
            uri "/MetaService/http/rotate_cloud_unique_id?token=ms_tok_v2"
            op "post"
            body rotatePayload
            check { code, body ->
                assertEquals(200, code)
                def json = jsonSlurper.parseText(body)
                assertEquals("OK", json.code)
                assertEquals(firstMtimes, json.result.nodes.collect { it.mtime })
            }
        }

        // Rotating to another target during active 3600s grace period must be rejected (400).
        def conflictNodes = [[
            instance_id: rotateNodes[0].instance_id,
            cluster_id: rotateNodes[0].cluster_id,
            host: rotateNodes[0].host,
            port: rotateNodes[0].port,
            new_cloud_unique_id: "rot_opaque_second_too_early"
        ]]
        httpTest {
            endpoint ms1Endpoint
            uri "/MetaService/http/rotate_cloud_unique_id?token=ms_tok_v2"
            op "post"
            body JsonOutput.toJson([nodes: conflictNodes])
            check { code, body ->
                assertEquals(400, code)
                def json = jsonSlurper.parseText(body)
                assertEquals("INVALID_ARGUMENT", json.code)
            }
        }

        // Verify MS2 replica's in-memory ResourceManager cache resolves the new opaque ID
        // without passing instance_id (synced via MetaServerInstanceWatcher / refresh notification).
        boolean ms2Synced = false
        def ms2GetClusterBody = JsonOutput.toJson([
            cloud_unique_id: "rot_opaque_fe_1",
            cluster_id: "RESERVED_CLUSTER_ID_FOR_SQL_SERVER"
        ])
        for (int attempt = 0; attempt < 15; attempt++) {
            httpTest {
                endpoint ms2Endpoint
                uri "/MetaService/http/get_cluster?token=ms_tok_v2"
                op "post"
                body ms2GetClusterBody
                check { code, body ->
                    if (code == 200 && jsonSlurper.parseText(body).code == "OK") {
                        ms2Synced = true
                    }
                }
            }
            if (ms2Synced) {
                break
            }
            sleep(1000)
        }
        assertTrue(ms2Synced, "Expected MS2 replica cache to resolve rotated opaque ID rot_opaque_fe_1")

        // 5. Update local config files and invoke node-local /api/rotate_cloud_unique_id.
        for (def fe : fes) {
            def newId = feNewIdByHostPort["${fe.host}:${fe.editLogPort}"]
            updateConfKey(fe.getConfFilePath(), "cloud_unique_id", newId)
            httpTest {
                endpoint "${fe.host}:${fe.httpPort}"
                uri "/api/rotate_cloud_unique_id?token=fe_tok_v2"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                    assertEquals(0, jsonSlurper.parseText(body).code)
                }
            }
        }

        for (def be : bes) {
            def beCustomConf = new File(be.getBasePath() + "/conf/be_custom.conf")
            def newId = beNewIdByHostPort["${be.host}:${be.heartbeatPort}"]
            updateConfKey(be.getConfFilePath(), "cloud_unique_id", newId)
            if (beCustomConf.exists()) {
                updateConfKey(beCustomConf.getAbsolutePath(), "cloud_unique_id", newId)
            }
            httpTest {
                endpoint "${be.host}:${be.httpPort}"
                uri "/api/rotate_cloud_unique_id?token=be_tok_v2"
                op "post"
                body ""
                check { code, body ->
                    assertEquals(200, code)
                }
            }
        }

        // Allow FE CloudClusterChecker and heartbeat (both 1s interval) to converge before expiring
        // old IDs on MetaService, without depending on plaintext credential display in SHOW BACKENDS.
        sleep(3000)

        // 6. Advance the test clock on all MetaService replicas past the 3600s grace window so old
        //    FE/BE cloud_unique_ids are actively rejected, then run zero-restart SQL read/write to
        //    prove live FE and BE processes actually send their rotated IDs on outgoing RPCs.
        long expiredNowMs = firstMtimes.collect { it as long }.max() + 3600000L + 60000L
        def encodedExpiredNow = URLEncoder.encode("[${expiredNowMs}]", "UTF-8")
        try {
            for (def ep : [ms1Endpoint, ms2Endpoint]) {
                httpTest {
                    endpoint ep
                    uri "/MetaService/http/v1/injection_point?token=ms_tok_v2&op=enable"
                    op "get"
                    check { code, body ->
                        assertEquals(200, code)
                    }
                }
                httpTest {
                    endpoint ep
                    uri "/MetaService/http/v1/injection_point?token=ms_tok_v2&op=set&name=ResourceManager::now_ms&behavior=change_args&value=${encodedExpiredNow}"
                    op "get"
                    check { code, body ->
                        assertEquals(200, code)
                    }
                }
                // Confirm both old FE and old BE IDs are rejected under the expired grace clock.
                for (def expiredId : [oldFeIds[0], oldBeIds[0]]) {
                    httpTest {
                        endpoint ep
                        uri "/MetaService/http/get_cluster?token=ms_tok_v2"
                        op "post"
                        body JsonOutput.toJson([
                            cloud_unique_id: expiredId,
                            instance_id: instanceId,
                            cluster_id: "RESERVED_CLUSTER_ID_FOR_SQL_SERVER"
                        ])
                        check { code, body ->
                            assertEquals(400, code)
                            assertEquals("INVALID_ARGUMENT", jsonSlurper.parseText(body).code)
                        }
                    }
                }
            }

            // Also verify get_cluster omits previous_cloud_unique_id from responses.
            httpTest {
                endpoint ms1Endpoint
                uri "/MetaService/http/get_cluster?token=ms_tok_v2"
                op "post"
                body ms2GetClusterBody
                check { code, body ->
                    assertEquals(200, code)
                    assertEquals("OK", jsonSlurper.parseText(body).code)
                    assertFalse(body.contains("previous_cloud_unique_id"))
                }
            }

            sql """INSERT INTO test_cloud_cred_rot VALUES (2, 'after_rotate_no_restart')"""
            qt_after_rotate_no_restart """SELECT k, v FROM test_cloud_cred_rot ORDER BY k"""
        } finally {
            for (def ep : [ms1Endpoint, ms2Endpoint]) {
                httpTest {
                    endpoint ep
                    uri "/MetaService/http/v1/injection_point?token=ms_tok_v2&op=clear"
                    op "get"
                    check { code, body ->
                        assertEquals(200, code)
                    }
                }
                httpTest {
                    endpoint ep
                    uri "/MetaService/http/v1/injection_point?token=ms_tok_v2&op=disable"
                    op "get"
                    check { code, body ->
                        assertEquals(200, code)
                    }
                }
            }
        }

        // 7. Restart MS, FE, and BE: rotated http_token & cloud_unique_id persist cleanly.
        cluster.restartMs()
        cluster.restartFrontends()
        cluster.restartBackends()
        for (int i = 0; i < 30; i++) {
            if (cluster.getAllMetaservices().every { it.alive }
                    && cluster.getAllFrontends().every { it.alive }
                    && cluster.getAllBackends().every { it.alive }) {
                break
            }
            sleep(1000)
        }
        context.reconnectFe()

        fes = cluster.getAllFrontends()
        bes = cluster.getAllBackends()
        mss = cluster.getAllMetaservices()

        // Old http_token rejected after restart; new http_token accepted.
        httpTest {
            endpoint "${mss[0].host}:${mss[0].httpPort}"
            uri "/MetaService/http/rotate_http_token?token=${defaultMsToken}"
            op "post"
            body ""
            check { code, body ->
                assertEquals(403, code)
            }
        }
        httpTest {
            endpoint "${mss[0].host}:${mss[0].httpPort}"
            uri "/MetaService/http/rotate_http_token?token=ms_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                assertEquals("OK", jsonSlurper.parseText(body).code)
            }
        }
        httpTest {
            endpoint "${fes[0].host}:${fes[0].httpPort}"
            uri "/api/rotate_http_token?token=fe_tok_v1"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                assertEquals(401, jsonSlurper.parseText(body).code)
            }
        }
        httpTest {
            endpoint "${fes[0].host}:${fes[0].httpPort}"
            uri "/api/rotate_http_token?token=fe_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
                assertEquals(0, jsonSlurper.parseText(body).code)
            }
        }
        httpTest {
            endpoint "${bes[0].host}:${bes[0].httpPort}"
            uri "/api/rotate_http_token?token=be_tok_v1"
            op "post"
            body ""
            check { code, body ->
                assertEquals(403, code)
            }
        }
        httpTest {
            endpoint "${bes[0].host}:${bes[0].httpPort}"
            uri "/api/rotate_http_token?token=be_tok_v2"
            op "post"
            body ""
            check { code, body ->
                assertEquals(200, code)
            }
        }

        // Wait for cluster readiness and verify SQL read/write works after full restart.
        boolean sqlOkAfterRestart = false
        for (int attempt = 0; attempt < 20; attempt++) {
            try {
                sql """INSERT INTO test_cloud_cred_rot VALUES (3, 'after_full_restart')"""
                sqlOkAfterRestart = true
                break
            } catch (Exception e) {
                log.info("Waiting for cluster after restart (attempt {}): {}", attempt, e.getMessage())
                sleep(2000)
            }
        }
        assertTrue(sqlOkAfterRestart, "Expected SQL write to succeed after full cluster restart")
        qt_after_full_restart """SELECT k, v FROM test_cloud_cred_rot ORDER BY k"""
    }
}
