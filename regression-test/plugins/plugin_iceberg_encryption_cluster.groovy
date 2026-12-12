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
import org.apache.doris.regression.suite.ConnectionInfo
import org.apache.doris.regression.suite.Suite

import java.nio.file.Files
import java.sql.DriverManager
import java.sql.SQLException
import java.util.concurrent.TimeUnit

def withCleanup = { List<Closure> cleanups, Closure action ->
    Throwable primary = null
    try {
        action.call()
    } catch (Throwable failure) {
        primary = failure
        throw failure
    } finally {
        Throwable cleanupFailure = null
        cleanups.each { Closure cleanup ->
            try {
                cleanup.call()
            } catch (Throwable failure) {
                // A failed restart must remain the primary error even if fixture/process cleanup also fails.
                if (primary != null) {
                    primary.addSuppressed(failure)
                } else if (cleanupFailure != null) {
                    cleanupFailure.addSuppressed(failure)
                } else {
                    cleanupFailure = failure
                }
            }
        }
        if (cleanupFailure != null) {
            throw cleanupFailure
        }
    }
}

Suite.metaClass.withIcebergEncryptionCleanup = { Closure fixture, Closure restoreSql, Closure action ->
    def suite = delegate as Suite
    withCleanup([
            { fixture.call("/kms/fault/clear", "POST") },
            { fixture.call("/kms/access/allow", "POST") },
            {
                // Failed restart/reconnect leaves the child JDBC connection closed.
                def active = suite.context.threadLocalConn.get()
                if (active != null && !active.conn.isClosed()) {
                    restoreSql.call()
                }
            }], action)
}

Suite.metaClass.withIcebergEncryptionConnection = { String user, String password, String url, Closure action ->
    def suite = delegate as Suite
    def previous = suite.context.threadLocalConn.get()
    try {
        // A child cluster has its own public-SQL settings, independently of parent TLS/cloud mode.
        DriverManager.getConnection(url, user, password).withCloseable { connection ->
            suite.context.threadLocalConn.set(new ConnectionInfo(conn: connection, username: user, password: password))
            withCleanup([{
                // A cold frontend restart replaces the active connection; close that replacement as well.
                def active = suite.context.threadLocalConn.get()
                if (active != null && active.conn != connection) {
                    active.conn.close()
                }
            }], action)
        }
    } finally {
        if (previous == null) {
            suite.context.threadLocalConn.remove()
        } else {
            suite.context.threadLocalConn.set(previous)
        }
    }
}

Suite.metaClass.withIcebergEncryptionCluster = { Closure action ->
    def suite = delegate as Suite
    suite.assertTrue(System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("linux"),
            "Enabled Iceberg encryption regression requires a Linux test host")
    def home = new File(System.getProperty("DORIS_HOME"))
    def logRoot = new File(home, "regression-test/log").toPath()
    Files.createDirectories(logRoot)
    def logs = Files.createTempDirectory(logRoot, "iceberg-pme-").toFile()
    def helper = new File(home, "regression-test/suites/rpc_p0/private_rpc_tls_fixture.py")
    def process = new ProcessBuilder("python3", helper.absolutePath, "--profile", "pme",
            "--package-home", (suite.getConf("icebergEncryptionPackageHome") ?: home.absolutePath),
            "--log-dir", logs.absolutePath).redirectError(new File(logs, "fixture.log")).start()
    def reader = process.inputStream.newReader("UTF-8")
    withCleanup([
            { reader.close() },
            { process.outputStream.close() },
            {
                if (!process.waitFor(60, TimeUnit.SECONDS)) {
                    process.destroy()
                    suite.assertTrue(process.waitFor(30, TimeUnit.SECONDS),
                            "Iceberg encryption cleanup timed out; see ${logs}")
                }
                suite.assertEquals(0, process.exitValue(), "Iceberg encryption fixture failed; see ${logs}")
            }]) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(300)
        while (!reader.ready() && process.isAlive() && System.nanoTime() < deadline) {
            Thread.sleep(100)
        }
        suite.assertTrue(reader.ready(), "Iceberg encryption cluster did not start; see ${logs}")
        def endpoint = new JsonSlurper().parseText(reader.readLine()).local
        String url = "jdbc:mysql://${endpoint.host}:${endpoint.ports.fe.query_port}/" +
                "?useLocalSessionState=true&useSSL=false&connectTimeout=3000&socketTimeout=180000"
        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
        while (true) {
            boolean ready = false
            try {
                suite.withIcebergEncryptionConnection("root", "", url) {
                    ready = suite.sql_return_maparray("SHOW BACKENDS").count {
                        it.Alive.toString().equalsIgnoreCase("true")
                    } == endpoint.backends.size()
                }
            } catch (SQLException unavailable) {
                if (System.nanoTime() >= deadline) {
                    throw unavailable
                }
            }
            if (ready) {
                break
            }
            suite.assertTrue(System.nanoTime() < deadline, "Iceberg encryption backends not ready; see ${logs}")
            Thread.sleep(500)
        }
        suite.withIcebergEncryptionConnection("root", "", url) {
            def restartFrontend = {
                suite.context.threadLocalConn.get().conn.close()
                process.outputStream.write("restart-fe\n".getBytes("UTF-8"))
                process.outputStream.flush()
                long restartDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180)
                while (!reader.ready() && process.isAlive() && System.nanoTime() < restartDeadline) {
                    Thread.sleep(100)
                }
                suite.assertTrue(reader.ready(), "PME frontend restart did not finish; see ${logs}")
                suite.assertTrue(new JsonSlurper().parseText(reader.readLine()).restarted)
                long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
                while (true) {
                    try {
                        def connection = DriverManager.getConnection(url, "root", "")
                        suite.context.threadLocalConn.set(
                                new ConnectionInfo(conn: connection, username: "root", password: ""))
                        break
                    } catch (SQLException unavailable) {
                        if (System.nanoTime() >= connectDeadline) {
                            throw unavailable
                        }
                        Thread.sleep(500)
                    }
                }
            }
            if (action.maximumNumberOfParameters > 1) {
                action.call(url, restartFrontend)
            } else {
                action.call(url)
            }
        }
        // Unlike suite selection/success counters, this proves every enabled assertion actually completed.
        suite.logger.info("ICEBERG_ENCRYPTION_COMPLETED suite=${suite.name}")
    }
}
