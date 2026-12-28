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


import org.apache.doris.regression.suite.Suite

import java.nio.file.Files
import java.util.concurrent.TimeUnit

suite("test_fluss_embedded", "p0") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableFlussEmbeddedTest"))) {
        return
    }

    File dir = Files.createTempDirectory("fluss-regression-").toFile()
    File output = new File(dir, "cluster.log")
    def stop = { Process process ->
        if (process.isAlive()) {
            process.destroyForcibly()
            assertTrue(process.waitFor(20, TimeUnit.SECONDS), "Fluss fixture process did not exit")
        }
    }

    try {
        // Resolve from the case artifact, even when the runner has no Maven or build workspace.
        def resource = { String name ->
            def stream = Suite.class.getResourceAsStream("/fluss-fixture/${name}")
            assertNotNull(stream, "Missing Fluss fixture ${name}. Rebuild with ./run-regression-test.sh --clean --compile")
            stream
        }
        def files = resource("files.txt").withCloseable { it.readLines("UTF-8") }
        files.each { name ->
            assertTrue(name ==~ /[\w.+$-]+\.(jar|class)/, "Invalid Fluss fixture entry ${name}")
            resource(name).withCloseable { Files.copy(it, new File(dir, name).toPath()) }
        }
        def clients = files.findAll { it ==~ /fluss-client-[0-9].*\.jar/ }
        assertEquals(1, clients.size(), "Expected one Fluss client in the regression JAR")
        def client = new File(dir, clients.first())
        // Preserve the packaged dependency order even on filesystems with different directory order.
        def classpath = (["."] + files.findAll { it.endsWith(".jar") }).join(File.pathSeparator)

        // Advertise the interface that reaches FE, including when CI runs BE in a sibling container.
        def endpoint = new URI(flussJdbcUrl().substring("jdbc:".length()))
        String host = new Socket().withCloseable { socket ->
            socket.connect(new InetSocketAddress(endpoint.host, endpoint.port), 10000)
            socket.localAddress.hostAddress
        }
        def child = new ProcessBuilder(new File(System.getProperty("java.home"), "bin/java").path,
                "-XX:ActiveProcessorCount=2", "-Xmx768m", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "-Djava.io.tmpdir=${dir}", "-cp", classpath, "FlussCluster", host)
                .directory(dir).redirectErrorStream(true).redirectOutput(output).start()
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
                        // A parallel download can report registry closure before the missing file.
                        // Both failures must abort snapshot initialization instead of returning rows.
                        exception "Failed to initialize snapshot files reader"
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
