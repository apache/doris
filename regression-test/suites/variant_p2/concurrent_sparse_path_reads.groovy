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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

[false, true].each { v2 ->
    suite("variant_concurrent_sparse_path_reads_v${v2 ? 2 : 1}", "p2,nonConcurrent") {
        int batchesPerWriter = 24
        int batchSize = 512
        int pathCount = 20000
        setFeConfigTemporary([enable_variant_v2: v2]) {
            String table = v2 ? "variant_soak_v2" : "variant_soak_v1"
            sql "drop table if exists ${table}"
            sql """create table ${table}(id bigint, v variant<properties("variant_max_subcolumns_count"="100")>)
                   duplicate key(id) distributed by hash(id) buckets 1 properties("replication_num"="1")"""
            def insertBatch = { long batch ->
                sql """insert into ${table} select id, cast(concat('{"hot":', id, ',"meta":{"id":', id,
                       '},"p', mod(id,${pathCount}), '":', id, '}') as json)
                       from (select number + ${batch * batchSize} as id from numbers("number"="${batchSize}")) t"""
            }
            sql "set group_commit=off_mode"
            insertBatch(0L)
            def nextBatch = new AtomicLong(1)
            def committed = new AtomicLong(0)
            def stop = new AtomicBoolean(false)
            def firstWrite = new CountDownLatch(1)
            def firstRead = new CountDownLatch(1)
            def writersDone = new CountDownLatch(2)
            def workers = (0..<2).collect { writer ->
                extraThread("variant-soak-writer-${writer}") {
                    sql "set group_commit=off_mode"
                    long completed = 0
                    try {
                        while (!stop.get() && completed < batchesPerWriter) {
                            long batch = nextBatch.getAndIncrement()
                            insertBatch(batch)
                            committed.set(batch)
                            ++completed
                            if (completed == 1) {
                                firstWrite.countDown()
                                assertTrue(firstRead.await(60, TimeUnit.SECONDS))
                            }
                            Thread.sleep(1000)
                        }
                    } catch (Throwable t) {
                        stop.set(true)
                        firstWrite.countDown()
                        throw t
                    } finally {
                        writersDone.countDown()
                    }
                    assertTrue(completed > 0)
                    return completed
                }
            }
            workers << extraThread("variant-soak-reader") {
                sql "set enable_sql_cache=false"
                sql "set enable_query_cache=false"
                long checks = 0
                try {
                    assertTrue(firstWrite.await(60, TimeUnit.SECONDS))
                    while (!stop.get()) {
                        long id = committed.get() * batchSize + checks % batchSize
                        String path = "p${id % pathCount}"
                        def result = sql """select cast(v as string), cast(v['${path}'] as bigint),
                                            cast(v['meta']['id'] as bigint) from ${table} where id=${id}"""
                        assertEquals(1, result.size())
                        def parser = new groovy.json.JsonSlurper()
                        def expected = parser.parseText("""{"hot":${id},"meta":{"id":${id}},"${path}":${id}}""")
                        assertEquals(expected, parser.parseText(result[0][0]))
                        assertEquals([id, id], result[0][1..2])
                        ++checks
                        firstRead.countDown()
                        if (writersDone.count == 0) { break }
                        Thread.sleep(1000)
                    }
                } finally {
                    firstRead.countDown()
                    stop.set(true)
                }
                assertTrue(checks > 0)
                return checks
            }
            // Join every session before restoring the FE switch, including when a worker fails.
            Throwable failure = null
            def counts = workers.collect { worker ->
                try {
                    return worker.get()
                } catch (Exception e) {
                    stop.set(true)
                    if (failure == null) { failure = e }
                    return 0L
                }
            }
            if (failure != null) { throw failure }
            assertEquals([batchesPerWriter as long, batchesPerWriter as long], counts[0..1])
            long rows = (1L + counts[0] + counts[1]) * batchSize
            long sumIds = rows * (rows - 1L) / 2L as long
            def totals = sql """select count(*),count(distinct id),sum(id),
                                sum(cast(v['hot'] as bigint)),sum(cast(v['meta']['id'] as bigint))
                                from ${table}"""
            assertEquals([rows, rows, sumIds, sumIds, sumIds], totals[0].collect { it.toString().toLong() })
            logger.info("VARIANT_CONCURRENT v2=${v2} rows=${rows} writers=${counts[0..1]} reads=${counts[2]}")
        }
    }
}
