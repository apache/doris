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
import org.apache.doris.regression.util.Http
import org.apache.doris.thrift.TQueryPlanInfo
import org.apache.thrift.TDeserializer

import java.nio.file.Files
import java.util.concurrent.TimeUnit

suite("test_internal_rpc_request_auth_fe_lifecycle", "p0,docker") {
    def options = new ClusterOptions()
    options.cloudMode = false
    options.feNum = 3
    options.beNum = 1
    options.waitTimeout = 240
    options.feConfigs += ["heartbeat_interval_second=10",
            'JAVA_OPTS_FOR_JDK_17="-Xms256m -Xmx1024m -XX:ActiveProcessorCount=2"']
    // The ASAN runtime can exceed 8G before this small workload; keep memory checks enabled.
    options.beConfigs += ["enable_internal_rpc_request_auth=true", "mem_limit=24G", "num_cores=2"]
    docker(options) {
        sql "CREATE DATABASE rpc_auth_ha"
        sql """CREATE TABLE rpc_auth_ha.rpc_auth_rows (id INT) DUPLICATE KEY(id)
               DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num"="1")"""
        sql "INSERT INTO rpc_auth_ha.rpc_auth_rows VALUES (1),(2)"
        def connect = { fe ->
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(120)
            while (true) {
                try {
                    context.connectTo("jdbc:mysql://${fe.host}:${fe.queryPort}/?useLocalSessionState=true&useSSL=false",
                            context.config.jdbcUser, context.config.jdbcPassword)
                    return
                } catch (java.sql.SQLException unavailable) {
                    // Backend/authentication errors must surface on the first connection attempt.
                    if (unavailable.getSQLState()?.startsWith("08") != true
                            || System.nanoTime() >= deadline) { throw unavailable }
                    Thread.sleep(100)
                }
            }
        }
        def assertRows = {
            assertEquals([[1], [2]], sql("SELECT id FROM rpc_auth_ha.rpc_auth_rows ORDER BY id"))
        }
        def publicKey = { fe ->
            def exported = Http.POST("http://${fe.host}:${fe.httpPort}/api/rpc_auth_ha/rpc_auth_rows/_query_plan",
                    [sql: "SELECT id FROM rpc_auth_ha.rpc_auth_rows"], true,
                    context.config.feHttpUser, context.config.feHttpPassword)
            assertEquals(0, exported.code, exported.toString())
            assertEquals(200, exported.data.status, exported.data.toString())
            byte[] bytes = Base64.decoder.decode(exported.data.opaqued_query_plan)
            def input = new org.apache.thrift.transport.TMemoryInputTransport(bytes)
            def plan = new TQueryPlanInfo()
            plan.read(new org.apache.thrift.protocol.TBinaryProtocol(input))
            assertFalse(plan.isSetAuthorization())
            def trailer = java.nio.ByteBuffer.wrap(bytes, input.getBufferPosition(),
                    bytes.length - input.getBufferPosition())
            byte[] domain = new byte[16]
            trailer.get(domain)
            assertEquals("DORIS-SCAN-AUTH\u0001", new String(domain, "US-ASCII"))
            byte[] key = new byte[Short.toUnsignedInt(trailer.getShort())]
            trailer.get(key)
            new String(key, "US-ASCII")
        }
        def backend = sql_return_maparray("SHOW BACKENDS").first()
        def registered = { String key ->
            def connection = new URL("http://${backend.Host}:${backend.BrpcPort}/doris.PBackendService/hand_shake")
                    .openConnection(Proxy.NO_PROXY)
            connection.requestMethod = "POST"
            connection.connectTimeout = 5000
            connection.readTimeout = 5000
            connection.doOutput = true
            connection.setRequestProperty("Content-Type", "application/json")
            try {
                connection.outputStream.withCloseable {
                    it.write(JsonOutput.toJson([frontend_public_key: key]).getBytes("UTF-8"))
                }
                assertEquals(200, connection.responseCode)
                connection.inputStream.withCloseable { new JsonSlurper().parse(it).frontend_key_registered }
            } finally { connection.disconnect() }
        }
        assertEquals(false, registered("unregistered authority"), "The worker must enforce authentication")
        def keys = [:]
        cluster.getAllFrontends(true).each { fe ->
            connect(fe)
            assertRows()
            keys[fe.index] = publicKey(fe)
            assertEquals(true, registered(keys[fe.index]))
        }
        assertEquals(3, keys.values().toSet().size())

        def awaitBackendState = { fe, boolean alive ->
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(90)
            while (true) {
                def state = Http.GET("http://${fe.host}:${fe.httpPort}/api/backends", true, false,
                        context.config.feHttpUser, context.config.feHttpPassword)
                assertEquals(0, state.code, state.toString())
                assertEquals(1, state.data.backends.size())
                if (state.data.backends.first().is_alive == alive) { return }
                assertTrue(System.nanoTime() < deadline, "Backend scheduling metadata did not converge")
                Thread.sleep(200)
            }
        }
        // Management starts with workers down; first execution must repair target authority after recovery.
        def controlFe = cluster.getMasterFe()
        cluster.stopBackends()
        awaitBackendState(controlFe, false)
        int joined = cluster.addFrontend(1).first()
        def newcomer = cluster.getFeByIndex(joined)
        awaitBackendState(newcomer, false)
        cluster.startBackends()
        // JDBC initialization itself queries server variables and needs a live BE.
        // Wait only for scheduling metadata; never wait for key registration or retry data queries.
        awaitBackendState(newcomer, true)
        connect(newcomer)
        assertRows()
        keys[joined] = publicKey(newcomer)
        assertEquals(4, keys.values().toSet().size())
        assertEquals(true, registered(keys[joined]))
        cluster.restartFrontends(joined)
        newcomer = cluster.getFeByIndex(joined)
        connect(newcomer)
        assertRows()
        assertEquals(keys[joined], publicKey(newcomer))

        def previousMaster = cluster.getMasterFe()
        cluster.stopFrontends(previousMaster.index)
        def promoted = null
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60)
        while (promoted == null || promoted.index == previousMaster.index || !promoted.alive) {
            assertTrue(System.nanoTime() < deadline, "No replacement master became ready")
            Thread.sleep(200)
            promoted = cluster.getMasterFe()
        }
        connect(promoted)
        assertRows()
        assertEquals(keys[promoted.index], publicKey(promoted))
        cluster.startFrontends(previousMaster.index)
        def restarted = cluster.getFeByIndex(previousMaster.index)
        connect(restarted)
        assertRows()
        assertEquals(keys[previousMaster.index], publicKey(restarted))

        // Replayed heartbeats still contain 9020 after every FE restarts with its new configured RPC port.
        def frontends = cluster.getAllFrontends(true)
        def logs = Files.createTempDirectory(new File(System.getProperty("DORIS_HOME"),
                "regression-test/log").toPath(), "rpc-port-restart-").toFile()
        def compose = { List<String> arguments ->
            def output = new File(logs, "compose-${System.nanoTime()}.json")
            def errors = new File(logs, "compose-${System.nanoTime()}.log")
            def process = new ProcessBuilder(["python", "-W", "ignore", context.config.dorisComposePath]
                    + arguments + ["-v", "--output-json"]).redirectOutput(output).redirectError(errors).start()
            try {
                assertTrue(process.waitFor(240, TimeUnit.SECONDS), "Port restart command timed out; see ${logs}")
                assertEquals(0, process.exitValue(), "Port restart command failed; see ${logs}")
                def response = new JsonSlurper().parse(output)
                assertEquals(0, response.code, response.toString())
            } finally {
                process.destroy()
                if (!process.waitFor(10, TimeUnit.SECONDS)) { process.destroyForcibly(); process.waitFor() }
            }
        }
        // No FE can answer metadata liveness checks once all FEs are stopped; Docker stop is synchronous.
        compose(["stop", cluster.name, "--fe-id", "--wait-timeout", "0"])
        frontends.each { fe -> new File(fe.getConfFilePath()).append("\nrpc_port=9021\n") }
        compose(["start", cluster.name, "--fe-id", "--wait-timeout", "180"])
        def recovered = cluster.getAllFrontends(true)
        assertEquals(frontends.size(), recovered.size())
        recovered.each { fe ->
            connect(fe)
            assertRows()
            assertEquals(keys[fe.index], publicKey(fe))
        }
        assertEquals(["9021"] as Set, sql_return_maparray("SHOW FRONTENDS")
                .collect { it.RpcPort.toString() }.toSet())
    }
}
