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

import org.apache.doris.regression.action.ProfileAction
import org.apache.doris.regression.suite.ClusterOptions
import org.apache.doris.regression.util.Http

import java.sql.SQLException
import java.util.concurrent.TimeUnit

suite("test_paimon_rust_writer_restart", "docker") {
    def options = new ClusterOptions()
    options.beNum = 1
    options.enableDebugPoints()
    options.beConfigs.remove("enable_java_support=false")
    options.beConfigs.add("enable_java_support=true")

    docker(options) {
        // Only stop nodes in the disposable cluster. The warehouse must survive both restarts.
        def warehouse = "s3://${getS3BucketName()}/regression/paimon_restart/${UUID.randomUUID()}"
        sql """CREATE CATALOG restart_catalog PROPERTIES (
                'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='${warehouse}',
                's3.endpoint'='${storageEndpoint("s3Endpoint")}', 's3.region'='${getS3Region()}',
                's3.access_key'='${getS3AK()}', 's3.secret_key'='${getS3SK()}')"""
        sql "CREATE DATABASE restart_catalog.restart_db"
        sql """CREATE TABLE restart_catalog.restart_db.events (id INT, payload STRING) ENGINE=paimon
                PROPERTIES ('bucket'='-1', 'file.format'='parquet', 'write-only'='true')"""
        def rows = {
            sql """SELECT /*+ SET_VAR(force_jni_scanner=true) */ id,payload
                   FROM restart_catalog.restart_db.events ORDER BY id"""
        }
        def snapshots = {
            sql "SELECT snapshot_id FROM restart_catalog.restart_db.events\$snapshots ORDER BY snapshot_id"
        }
        def insert = "INSERT INTO restart_catalog.restart_db.events SELECT 2,'retry'"
        sql "SET enable_profile=true"
        sql "SET enable_paimon_rust_writer=true"
        sql "INSERT INTO restart_catalog.restart_db.events SELECT 1,'baseline'"
        def initial = snapshots()
        assertEquals(1, initial.size())

        assertEquals([[1,"baseline"]], rows())
        def be = cluster.getBeByIndex(1)
        def activeWriters = {
            String metrics = Http.GET("http://${be.host}:${be.httpPort}/metrics", false, false).toString()
            def active = metrics =~ /(?m)^doris_be_paimon_rust_active_writers\s+([0-9.]+)/
            assertTrue(active.find(), "Expected the baseline to use the Rust writer")
            active.group(1).toDouble()
        }
        // The JDBC connection is thread-local. The same session that reconnects must
        // also install the settings used by the assertions after each FE restart.
        def reconnect = {
            awaitUntil(60) {
                try {
                    context.connectTo(context.jdbcUrl, context.config.jdbcUser, context.config.jdbcPassword)
                    return sql("SELECT 1")[0][0] == 1
                } catch (SQLException ignored) {
                    return false
                }
            }
            sql "SET enable_profile=true"
            sql "SET enable_paimon_rust_writer=true"
        }
        def checkSnapshot = { expectedIds, expectedRows ->
            sql "REFRESH TABLE restart_catalog.restart_db.events"
            assertEquals(expectedIds, snapshots())
            assertEquals(expectedRows, rows())
            sql "SET force_jni_scanner=false"
            sql "SET enable_paimon_rust_reader=true"
            assertEquals(expectedRows, sql("SELECT id,payload FROM restart_catalog.restart_db.events ORDER BY id"))
            String id = sql("SELECT last_query_id()")[0][0].toString()
            new ProfileAction(context).getProfile(id, ["PaimonRustReader", "Profile Completion State: COMPLETE"])
        }
        String block = "FfiPaimonWriteBackend.prepare.block"
        // Stop the worker during append, then the coordinator during overwrite.
        // In both cases the writer is still behind the prepare barrier and cannot publish.
        [false, true].each { coordinator ->
            awaitUntil(60) { activeWriters() == 0 }
            def statement = coordinator ? insert.replace("INSERT INTO", "INSERT OVERWRITE TABLE") : insert
            cluster.getBeByIndex(1).enableDebugPoint(block, [timeout:240])
            def write = extraThread("paimon-interrupted-writer") {
                sql "SET enable_paimon_rust_writer=true"
                try {
                    sql statement
                    return null
                } catch (SQLException e) {
                    return e
                }
            }
            try {
                awaitUntil(60) { activeWriters() > 0 }
                assertFalse(write.isDone())
                if (coordinator) {
                    cluster.restartFrontends()
                    reconnect()
                    assertNotNull(write.get(90, TimeUnit.SECONDS), "Interrupted overwrite unexpectedly succeeded")
                } else {
                    cluster.stopBackends(1)
                    try {
                        assertNotNull(write.get(90, TimeUnit.SECONDS), "Interrupted insert unexpectedly succeeded")
                    } finally {
                        cluster.startBackends(1)
                    }
                }
            } finally {
                write.cancel(true)
                cluster.getBeByIndex(1).disableDebugPoint(block)
            }
            checkSnapshot(initial, coordinator ? [[1,"baseline"],[3,"survivor"]] : [[1,"baseline"]])
            // A fresh BE registers the gauges on its first Rust write.
            if (!coordinator) {
                sql "INSERT INTO restart_catalog.restart_db.events SELECT 3,'survivor'"
                initial = snapshots()
                assertEquals(2, initial.size())
            }
        }

        // Lose the first commit response after publication, then discard all FE caches.
        // An append table exposes a duplicate retry even if both rows have the same id.
        def fe = cluster.getFeByIndex(1)
        String lostResponse = "PaimonTransaction.commit.after"
        def retries = {
            String metrics = Http.GET("http://${fe.host}:${fe.httpPort}/metrics", false, false).toString()
            def count = metrics =~ /(?m)^doris_fe_connector_write_events_total\{[^}]*event="paimon:commit_retry"[^}]*\}\s+([0-9.]+)/
            count.find() ? count.group(1).toDouble() as long : 0L
        }
        def previous = retries()
        GetDebugPoint().enableDebugPointForAllFEs(lostResponse, [timeout:120])
        try {
            sql insert
            String id = sql("SELECT last_query_id()")[0][0].toString()
            new ProfileAction(context).getProfile(id, ["PaimonWriteBackend: Rust FFI",
                    "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
        } finally {
            GetDebugPoint().disableDebugPointForAllFEs(lostResponse)
        }
        assertEquals(previous + 1, retries())
        def published = snapshots()
        assertEquals(3, published.size())
        cluster.restartFrontends()
        reconnect()
        checkSnapshot(published, [[1,"baseline"],[2,"retry"],[3,"survivor"]])
        awaitUntil(60) { activeWriters() == 0 }
        sql "DROP TABLE restart_catalog.restart_db.events"
        sql "DROP DATABASE restart_catalog.restart_db"
        sql "DROP CATALOG restart_catalog"
    }
}
