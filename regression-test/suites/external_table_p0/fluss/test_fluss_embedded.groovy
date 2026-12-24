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


import java.nio.file.Files
import java.util.concurrent.TimeUnit

suite("test_fluss_embedded", "p0") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableFlussEmbeddedTest"))) {
        return
    }

    def scripts = new File(System.getProperty("DORIS_HOME"), "regression-test/script/external_table_p0/fluss")
    File dir = Files.createTempDirectory("fluss-regression-").toFile()
    File output = new File(dir, "cluster.log")
    def launch = { List args ->
        new ProcessBuilder(args.collect { it.toString() }).directory(dir).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(output)).start()
    }
    def stop = { Process process ->
        if (process.isAlive()) {
            process.destroyForcibly()
            assertTrue(process.waitFor(20, TimeUnit.SECONDS), "Fluss fixture process did not exit")
        }
    }

    try {
        File cp = new File(dir, "classpath")
        def mvn = launch([System.getenv("MVN_CMD") ?: "mvn", "-B", "-ntp", "-f", new File(scripts, "pom.xml"),
                          "dependency:build-classpath", "-Dmdep.outputFile=${cp}"])
        try {
            assertTrue(mvn.waitFor(240, TimeUnit.SECONDS), "Fluss dependency resolution timed out")
            assertEquals(0, mvn.exitValue())
        } finally {
            stop(mvn)
        }

        // Advertise the interface that reaches FE, including when CI runs BE in a sibling container.
        def endpoint = new URI(flussJdbcUrl().substring("jdbc:".length()))
        String host = new Socket().withCloseable { socket ->
            socket.connect(new InetSocketAddress(endpoint.host, endpoint.port), 10000)
            socket.localAddress.hostAddress
        }
        def client = cp.text.trim().split(File.pathSeparator).collect { new File(it) }.find {
            it.name ==~ /fluss-client-[0-9].*\.jar/
        }
        def child = launch([new File(System.getProperty("java.home"), "bin/java"),
                            "-XX:ActiveProcessorCount=2", "-Xmx768m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                            "-Djava.io.tmpdir=${dir}", "-cp", cp.text.trim(), new File(scripts, "FlussCluster.java"), host])
        try {
            def waitFor = { String signal ->
                awaitUntil(150, 0.2) { !child.isAlive() || new File(dir, signal).exists() }
                assertTrue(child.isAlive(), "Fluss exited before ${signal}")
            }
            child.outputStream.withWriter("UTF-8") { input ->
                waitFor("ready")
                String servers = new File(dir, "bootstrap").text
                withFlussEndpoint("fluss_p0", servers, client) { writer, catalog ->
                    checkFlussReads(writer, catalog, false)
                    def path = writer.create("replicated", false, false, ["table.replication.factor": "2"])
                    String query = "select id, amount from ${catalog}.fluss.${catalog}_replicated order by id"
                    writer.write(path, [[1, 10], [2, 20]])
                    assertEquals([[1, 10], [2, 20]], sql(query))
                    input.write("${writer.admin.getTableInfo(path).get().tableId}\n")
                    input.flush()
                    waitFor("elected")
                    assertEquals([[1, 10], [2, 20]], sql(query))
                    input.write("restart\n")
                    input.flush()
                    waitFor("restarted")
                    writer.write(path, [[3, 30]])
                    sql "refresh catalog ${catalog}"
                    def recovered = [[1, 10], [2, 20], [3, 30]]
                    assertEquals(recovered, sql(query))

                    def broken = writer.create("missing", true)
                    writer.write(broken, recovered)
                    String read = "select id, amount from ${catalog}.fluss.${broken.tableName} order by id"
                    assertEquals(recovered, sql(read))
                    input.write("${writer.admin.getTableInfo(broken).get().tableId}\n")
                    input.flush()
                    waitFor("missing")
                    test {
                        sql read
                        exception "FileNotFoundException"
                    }
                    input.write("restore\n")
                    input.flush()
                    waitFor("restored")
                    // Snapshot paths need not be shared between the P0 runner and BE containers.
                    assertEquals(recovered, sql(query))
                }
            }
            assertTrue(child.waitFor(60, TimeUnit.SECONDS), "Fluss shutdown timed out")
            assertEquals(0, child.exitValue())
        } finally {
            stop(child)
        }
    } catch (Throwable failure) {
        if (output.exists()) {
            logger.error(output.text.takeRight(4096))
        }
        throw failure
    } finally {
        dir.deleteDir()
    }
}
