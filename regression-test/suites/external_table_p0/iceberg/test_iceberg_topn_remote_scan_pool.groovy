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

import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit

suite("test_iceberg_topn_remote_scan_pool", "p0,external,iceberg,external_docker,external_docker_iceberg,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest")) || isCloudMode()) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    int restPort = context.config.otherConfigs.get("iceberg_rest_uri_port").toInteger()
    int minioPort = context.config.otherConfigs.get("iceberg_minio_port").toInteger()
    String restEndpoint = new URL("http", host, restPort, "").toExternalForm()
    String minioEndpoint = new URL("http", host, minioPort, "").toExternalForm()
    sql "drop catalog if exists iceberg_topn_remote_scan_pool"
    sql """
        create catalog iceberg_topn_remote_scan_pool properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "${restEndpoint}",
            "s3.endpoint" = "${minioEndpoint}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.region" = "us-east-1",
            "use_path_style" = "true"
        )
    """
    sql "create database if not exists iceberg_topn_remote_scan_pool.regression"
    sql "drop table if exists iceberg_topn_remote_scan_pool.regression.ranked_files"
    sql """
        create table iceberg_topn_remote_scan_pool.regression.ranked_files (id int, score int, payload string)
        properties ("write-format" = "parquet")
    """
    for (int offset in [0, 32, 64, 96]) {
        sql """
            insert into iceberg_topn_remote_scan_pool.regression.ranked_files
            select id, id * 37 % 101, concat('row-', id)
            from (select number + ${offset} as id from numbers("number" = "32")) batch
        """
    }

    sql "drop table if exists iceberg_topn_remote_scan_pool.regression.orc_ranked_files"
    sql """
        create table iceberg_topn_remote_scan_pool.regression.orc_ranked_files (id int, score int, payload string)
        properties ("write-format" = "orc")
    """
    sql """
        insert into iceberg_topn_remote_scan_pool.regression.orc_ranked_files
        select number, number * 37 % 101, concat('orc-', number) from numbers("number" = "32")
    """
    String orcTopn = """
        select id, payload from iceberg_topn_remote_scan_pool.regression.orc_ranked_files
        order by score desc, id limit 5
    """

    String group = "iceberg_topn_remote_pool_" + UUID.randomUUID().toString().replace("-", "")
    def backends = sql_return_maparray("show backends").findAll {
        "true".equalsIgnoreCase("${it.Alive}") && it.HttpPort.toString() != "-1"
    }
    assertFalse(backends.isEmpty())
    def poolMetrics = { be ->
        String metrics = new URL("http", be.Host.toString(), be.HttpPort.toString().toInteger(),
                "/metrics").getText(connectTimeout: 3000, readTimeout: 3000)
        metrics.readLines().findAll {
            it.contains("thread_pool_name=\"rs_${group}\"")
        }.collectEntries {
            [(it.substring(0, it.indexOf('{'))): it.split(/\s+/)[1].toDouble()]
        }
    }
    def executedTasks = {
        backends.sum { poolMetrics(it)["doris_be_thread_pool_task_execution_count_total"] ?: 0 }
    }
    def awaitRemotePool = { int limit, boolean drained = false ->
        awaitUntil(drained ? 20 : 90) {
            backends.every { be ->
                def metrics = poolMetrics(be)
                metrics["doris_be_thread_pool_max_threads"] == limit && (!drained ||
                        (metrics["doris_be_thread_pool_active_threads"] == 0 &&
                                metrics["doris_be_thread_pool_queue_size"] == 0))
            }
        }
    }

    String topn = """
        select id, payload from iceberg_topn_remote_scan_pool.regression.ranked_files
        order by score desc, id limit 32
    """
    sql "set enable_sql_cache = false"
    sql "set topn_lazy_materialization_threshold = 0"
    def eagerRows = sql topn
    assertEquals(32, eagerRows.size())
    def eagerOrcRows = sql orcTopn
    assertEquals(5, eagerOrcRows.size())
    sql "set topn_lazy_materialization_threshold = 1024"
    sql "set query_timeout = 20"

    sql """
        create workload group ${group} properties (
            "max_concurrency" = "2",
            "min_remote_scan_thread_num" = "1",
            "max_remote_scan_thread_num" = "1"
        )
    """
    boolean startedFetch = false
    Throwable queryFailure = null
    try {
        awaitRemotePool(1)
        sql "set workload_group = '${group}'"
        assertTrue((sql "explain shape plan ${topn}").toString().contains("PhysicalLazyMaterialize"))
        def beforeFetch = executedTasks()
        startedFetch = true
        assertEquals(eagerRows, sql(topn))
        // A published group can exist while the query still runs in the default group.
        // Only this suite sends scans to its uniquely named group.
        awaitUntil(10) { executedTasks() > beforeFetch }

        sql "alter workload group ${group} properties ('max_remote_scan_thread_num' = '2')"
        awaitRemotePool(2)
        def ready = new CyclicBarrier(2)
        def queries = (1..2).collect { idx ->
            extraThread("iceberg-topn-fetch-${idx}") {
                sql "set workload_group = '${group}'"
                sql "set enable_sql_cache = false"
                sql "set query_timeout = 20"
                sql "set topn_lazy_materialization_threshold = 1024"
                ready.await(20, TimeUnit.SECONDS)
                assertEquals(eagerRows, sql(topn))
            }
        }
        queries.each { it.get(45, TimeUnit.SECONDS) }

        sql "alter workload group ${group} properties ('max_remote_scan_thread_num' = '1')"
        awaitRemotePool(1)
        assertEquals(eagerRows, sql(topn))

        assertTrue((sql "explain shape plan ${orcTopn}").toString().contains("PhysicalLazyMaterialize"))
        def debugPoint = GetDebugPoint()
        try {
            debugPoint.enableDebugPointForAllBEs("OrcReader::rowid_seek.inject_error")
            test {
                sql orcTopn
                exception "injected ORC RowID seek failure"
            }
        } finally {
            debugPoint.disableDebugPointForAllBEs("OrcReader::rowid_seek.inject_error")
        }
        assertEquals(eagerOrcRows, sql(orcTopn))
        awaitRemotePool(1, true)
    } catch (Throwable failure) {
        queryFailure = failure
        throw failure
    } finally {
        Throwable cleanupFailure = null
        def clean = { Closure action ->
            try {
                action()
            } catch (Throwable failure) {
                if (cleanupFailure == null) {
                    cleanupFailure = failure
                } else {
                    cleanupFailure.addSuppressed(failure)
                }
            }
        }
        clean { sql "set workload_group = 'normal'" }
        if (startedFetch && queryFailure != null) {
            // An unfixed backend can still hold the scan workers after SQL timeout.
            clean {
                sql "alter workload group ${group} properties ('max_remote_scan_thread_num' = '3')"
                awaitRemotePool(3, true)
            }
        }
        clean { sql "drop workload group ${group}" }
        if (cleanupFailure != null) {
            if (queryFailure == null) {
                throw cleanupFailure
            }
            queryFailure.addSuppressed(cleanupFailure)
        }
    }
}
