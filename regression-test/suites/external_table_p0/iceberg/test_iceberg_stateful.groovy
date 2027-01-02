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

import org.apache.doris.regression.stateful.LakeSuite

import java.util.concurrent.TimeUnit

suite("test_iceberg_stateful", "p0,external,iceberg,nonConcurrent") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.get("enableHiveTest"))) {
        return
    }
    def equalityWriter = { table, id, journal ->
        File helper = new File(context.file.parentFile, "stateful/WriteEqualityDelete.java")
        File output = File.createTempFile("equality-", ".log", journal.directory)
        journal.event([table:table, equalityKey:id, output:output.name])
        def process = new ProcessBuilder(new File(System.getProperty("java.home"), "bin/java").path,
                "-cp", config.icebergHistoryClasspath.toString(), helper.absolutePath,
                "thrift://${config.externalEnvIp}:${config.hive2HmsPort}".toString(),
                "hdfs://${config.externalEnvIp}:${config.hive2HdfsPort}".toString(), table, id.toString())
                .redirectErrorStream(true).redirectOutput(output).start()
        try {
            assertTrue(process.waitFor(120, TimeUnit.SECONDS), "Equality delete timed out")
            if (process.exitValue() != 0) {
                String error = output.withInputStream { new String(it.readNBytes(65536), "UTF-8") }
                assertEquals(0, process.exitValue(), error)
            }
        } finally {
            if (process.isAlive()) { process.destroyForcibly().waitFor(10, TimeUnit.SECONDS) }
        }
    }
    LakeSuite.run("iceberg", context, { sql(it) }, { logger.info(it.toString()) }, { spark_iceberg(it) }, equalityWriter)
}
