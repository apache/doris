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

import java.sql.DriverManager
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

suite("test_fluss_concurrent_reads", "p2,external") {
    def config = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(config.enableFlussStressTest)) {
        return
    }
    int rows = (config.flussStressRows ?: "100000").toInteger()
    int readers = (config.flussStressReaders ?: "4").toInteger()
    int rounds = (config.flussStressRounds ?: "5").toInteger()
    assertTrue(rows > rounds && readers > 0 && rounds > 0)
    String workerUrl = flussJdbcUrl()
    def active = ConcurrentHashMap.newKeySet()
    def connect = { Closure action ->
        DriverManager.getConnection(workerUrl, context.config.jdbcUser, context.config.jdbcPassword)
                .withCloseable { conn ->
                    active.add(conn)
                    try {
                        conn.createStatement().withCloseable(action)
                    } finally {
                        active.remove(conn)
                    }
                }
    }

    withFlussWriter("fluss_stress") { writer, catalog ->
        def path = writer.create("prefix", true)
        String table = "${catalog}.fluss.${catalog}_prefix"
        String query = """select count(*), count(distinct id), min(id), max(id), sum(amount)
                          from ${table}"""
        // One bucket and one sequential writer make every valid stopping offset a contiguous prefix.
        def checkPrefix = { statement, long lower, long upper ->
            statement.executeQuery(query).withCloseable { result ->
                assertTrue(result.next())
                long count = result.getLong(1)
                assertTrue(count >= lower && count <= upper)
                assertEquals(count, result.getLong(2))
                assertEquals(0L, result.getLong(3))
                assertEquals(count - 1L, result.getLong(4))
                assertEquals((count * (count - 1L)) >> 1, result.getLong(5))
                return count
            }
        }
        writer.writeRange(path, 0, 1)
        def pool = Executors.newFixedThreadPool(readers)
        Throwable failure = null
        try {
            def boundary = { int i -> (1L + ((rows - 1L) * i).intdiv(rounds)).toInteger() }
            rounds.times { i ->
                // Finish JDBC handshakes before releasing the readers and writer together.
                // Report a failed connection to the coordinator even if it never reached the start.
                def start = new CompletableFuture()
                def ready = (1..readers).collect { new CompletableFuture() }
                def tasks = ready.collect { signal ->
                    pool.submit({
                        try {
                            connect { statement ->
                                signal.complete(null)
                                start.get(90, TimeUnit.SECONDS)
                                checkPrefix(statement, boundary(i), boundary(i + 1))
                            }
                        } catch (Throwable t) {
                            signal.completeExceptionally(t)
                            throw t
                        }
                    } as Callable)
                }
                CompletableFuture.allOf(*ready).get(75, TimeUnit.SECONDS)
                start.complete(null)
                writer.writeRange(path, boundary(i), boundary(i + 1))
                tasks.each { it.get(90, TimeUnit.SECONDS) }
            }
            connect { statement -> checkPrefix(statement, rows, rows) }

            String connectionId = sql("select connection_id()")[0][0].toString()
            String marker = "fluss_cancel_" + UUID.randomUUID().toString().replace("-", "")
            def cancel = pool.submit({
                connect { statement ->
                    String queryId
                    awaitUntil(30, 0.1) {
                        statement.executeQuery("show full processlist").withCloseable { processes ->
                            while (processes.next()) {
                                if (processes.getString("Id") == connectionId &&
                                        processes.getString("Info")?.contains(marker) &&
                                        processes.getInt("Time") >= 1) {
                                    queryId = processes.getString("QueryId")
                                    return queryId != null && !queryId.isEmpty()
                                }
                            }
                            return false
                        }
                    }
                    // Connection IDs are FE-local. A second JDBC connection can land on a different FE.
                    assertTrue(queryId ==~ /[0-9a-fA-F]{1,16}-[0-9a-fA-F]{1,16}/)
                    statement.execute("kill query '${queryId}'")
                }
            } as Callable)
            // This checks SQL cancellation and connection reuse. Scanner teardown between
            // batches is tested independently in FlussJniScannerLogTest.
            test {
                sql "select /* ${marker} */ sleep(30 + id) from ${table} where id = 0"
                exception "cancel"
            }
            cancel.get(40, TimeUnit.SECONDS)
            assertEquals(connectionId, sql("select connection_id()")[0][0].toString())
            assertEquals(rows.toLong(), sql("select count(*) from ${table}")[0][0])
        } catch (Throwable t) {
            failure = t
            throw t
        } finally {
            pool.shutdownNow()
            active.each { conn ->
                try {
                    conn.abort({ task -> task.run() } as Executor)
                } catch (Exception e) {
                    if (failure != null) {
                        failure.addSuppressed(e)
                    } else {
                        logger.warn("Failed to abort a Fluss test connection", e)
                    }
                }
            }
            try {
                assertTrue(pool.awaitTermination(90, TimeUnit.SECONDS))
            } catch (Throwable cleanup) {
                if (failure == null) {
                    throw cleanup
                }
                failure.addSuppressed(cleanup)
            }
        }
    }
}
