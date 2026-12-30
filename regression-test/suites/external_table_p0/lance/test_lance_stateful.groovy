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

import org.apache.doris.regression.stateful.LakeSuite

import java.util.concurrent.TimeUnit

suite("test_lance_stateful", "p0,external,lance,nonConcurrent") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableIcebergTest"))) {
        return
    }
    String python = config.get("lanceHistoryPython")
    if (!python) {
        logger.info("Set lanceHistoryPython to an interpreter with pylance and pyarrow for Lance histories")
        return
    }
    File writer = new File(context.file.parentFile, "stateful/write.py")
    def write = { table, action, journal ->
        // The filesystem catalog exposes DDL and reads. Use the Lance SDK for data changes.
        def builder = new ProcessBuilder(python, writer.absolutePath).redirectErrorStream(true)
        builder.environment().putAll([AWS_ENDPOINT: "http://${config.externalEnvIp}:${config.iceberg_minio_port}".toString(),
                AWS_ACCESS_KEY_ID: "admin", AWS_SECRET_ACCESS_KEY: "password", AWS_REGION: "us-east-1", AWS_ALLOW_HTTP: "true"])
        // Use files so a stalled child cannot block the caller on a full pipe before waitFor.
        // Reduction can call the writer again. Keep the original request and diagnostics intact.
        File input = File.createTempFile("lance-", ".json", journal.directory)
        File output = new File(journal.directory, input.name + ".log")
        journal.event([request: input.name, output: output.name])
        input.setText(JsonOutput.toJson([table: table, action: action]), "UTF-8")
        def process = builder.redirectInput(input).redirectOutput(output).start()
        try {
            assertTrue(process.waitFor(120, TimeUnit.SECONDS), "Lance write timed out")
            if (process.exitValue() != 0) {
                String error = output.withInputStream { new String(it.readNBytes(65536), "UTF-8") }
                assertEquals(0, process.exitValue(), error)
            }
        } finally {
            if (process.isAlive()) { process.destroyForcibly().waitFor(10, TimeUnit.SECONDS) }
        }
    }
    LakeSuite.run("lance", context, { sql(it) }, { logger.info(it.toString()) }, write)
}
