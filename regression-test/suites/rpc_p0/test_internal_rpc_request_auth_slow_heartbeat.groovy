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

import java.nio.file.Files
import java.util.concurrent.TimeUnit

suite("test_internal_rpc_request_auth_slow_heartbeat", "p0,docker") {
    if (context.config.excludeDockerTest) {
        logger.info("Docker regression is disabled; skipping slow heartbeat lifecycle")
        return
    }
    def logRoot = new File(System.getProperty("DORIS_HOME"), "regression-test/log").toPath()
    Files.createDirectories(logRoot)
    def logs = Files.createTempDirectory(logRoot, "slow-heartbeat-auth-").toFile()
    // Normal lifecycle helpers have 60-second waits, shorter than this intentional heartbeat cadence.
    def compose = { List<String> arguments ->
        def output = new File(logs, "compose-${System.nanoTime()}.json")
        def errors = new File(logs, "compose-${System.nanoTime()}.log")
        def process = new ProcessBuilder(["python", "-W", "ignore", context.config.dorisComposePath]
                + arguments + ["-v", "--output-json"]).redirectOutput(output).redirectError(errors).start()
        try {
            assertTrue(process.waitFor(540, TimeUnit.SECONDS), "Compose timed out; see ${logs}")
            assertEquals(0, process.exitValue(), "Compose failed; see ${logs}")
            def response = new JsonSlurper().parse(output)
            assertEquals(0, response.code, response.toString())
            return response.data
        } finally {
            process.destroy()
            if (!process.waitFor(10, TimeUnit.SECONDS)) { process.destroyForcibly(); process.waitFor() }
        }
    }
    def master = null
    boolean heartbeatPaused = false
    try {
        compose(["down", cluster.name, "--clean"])
        compose(["up", cluster.name, context.config.image, "--add-fe-num", "1", "--add-be-num", "0",
                "--fe-config", "heartbeat_interval_second=180",
                "enable_debug_points=true",
                'JAVA_OPTS_FOR_JDK_17="-Xms256m -Xmx1024m -XX:ActiveProcessorCount=2"',
                "--wait-timeout", "480"])
        master = cluster.getMasterFe()
        assertTrue(master.alive)
        // Hold publication independently of container/JVM boot time and heartbeat-round alignment.
        master.enableDebugPoint("HeartbeatMgr.pause")
        heartbeatPaused = true
        def added = compose(["up", cluster.name, "--add-fe-num", "1", "--wait-timeout", "0"])
        int observerIndex = added.fe.add_list.first() as int
        def observer = cluster.getFeByIndex(observerIndex)
        def log = new File(observer.getLogFilePath())
        long startedDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180)
        while (!log.exists() || !log.text.contains("Waiting for FE heartbeat publication")) {
            assertTrue(System.nanoTime() < startedDeadline, "Observer did not enter publication wait; see ${log}")
            Thread.sleep(200)
        }
        // The old 120-second timeout must fail while the actual publication phase is held here.
        long heldUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(130)
        while (System.nanoTime() < heldUntil) {
            String progress = log.text
            assertFalse(progress.contains("Timed out waiting for FE heartbeat publication"), progress)
            assertFalse(progress.contains("FE signing key publication completed"), progress)
            Thread.sleep(500)
        }
        master.disableDebugPoint("HeartbeatMgr.pause")
        heartbeatPaused = false
        // Observe the existing process; an idempotent compose up need not wait for an existing node.
        long readyDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(480)
        while (true) {
            observer = cluster.getFeByIndex(observerIndex)
            String progress = log.text
            assertFalse(progress.contains("Timed out waiting for FE heartbeat publication"), progress)
            if (observer.alive && progress.contains("FE signing key publication completed")) { break }
            assertTrue(System.nanoTime() < readyDeadline, "Observer publication did not finish; see ${log}")
            Thread.sleep(500)
        }
        def duration = log.text =~ /FE signing key publication completed after (\d+) ms/
        assertTrue(duration.find(), "Observer did not complete publication; see ${log}")
        assertTrue((duration.group(1) as long) >= 120_000, "The actual publication wait must exceed 120 seconds")
        assertEquals(2, cluster.getAllFrontends(true).size())
        assertEquals([], cluster.getAllBackends())
    } finally {
        try {
            if (heartbeatPaused) { master.disableDebugPoint("HeartbeatMgr.pause") }
        } finally {
            compose(["down", cluster.name] + (context.config.dockerEndDeleteFiles ? ["--clean"] : []))
        }
    }
}
