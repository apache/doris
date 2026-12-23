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

suite("test_iceberg_topn_remote_scan_pool", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest")) || isCloudMode()) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    sql "drop catalog if exists iceberg_topn_remote_scan_pool"
    sql """
        create catalog iceberg_topn_remote_scan_pool properties (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${host}:${restPort}",
            "s3.endpoint" = "http://${host}:${minioPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.region" = "us-east-1"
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

    String group = "iceberg_topn_remote_pool_" + UUID.randomUUID().toString().replace("-", "")
    def backends = sql_return_maparray("show backends").findAll {
        "true".equalsIgnoreCase("${it.Alive}") && it.HttpPort.toString() != "-1"
    }
    assertFalse(backends.isEmpty())
    def awaitRemotePool = { int limit, boolean drained = false ->
        awaitUntil(90) {
            backends.every { be ->
                String metrics = new URL("http://${be.Host}:${be.HttpPort}/metrics").getText(
                        connectTimeout: 3000, readTimeout: 3000)
                def poolMetrics = metrics.readLines().findAll {
                    it.contains("thread_pool_name=\"rs_${group}\"")
                }
                def hasMetric = { String name, int value ->
                    poolMetrics.any {
                        it.startsWith("doris_be_thread_pool_${name}{") &&
                                it.split(/\s+/)[1].toDouble() == value
                    }
                }
                hasMetric("max_threads", limit) && (!drained ||
                        (hasMetric("active_threads", 0) && hasMetric("queue_size", 0)))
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
    sql "set topn_lazy_materialization_threshold = 1024"
    sql "set query_timeout = 20"

    sql """
        create workload group ${group} properties (
            "max_concurrency" = "2",
            "min_remote_scan_thread_num" = "1",
            "max_remote_scan_thread_num" = "1"
        )
    """
    boolean completed = false
    try {
        awaitRemotePool(1)
        sql "set workload_group = '${group}'"
        assertTrue((sql "explain shape plan ${topn}").toString().contains("PhysicalLazyMaterialize"))
        assertEquals(eagerRows, sql(topn))

        sql "alter workload group ${group} properties ('max_remote_scan_thread_num' = '2')"
        awaitRemotePool(2)
        def ready = new CyclicBarrier(2)
        def queries = (1..2).collect { idx ->
            thread("iceberg-topn-fetch-${idx}") {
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
        completed = true
    } finally {
        sql "set workload_group = 'normal'"
        // An unfixed BE can still have file tasks queued after the SQL timeout.
        // Let those tasks drain before dropping the group and stopping its pool.
        if (!completed) {
            sql "alter workload group ${group} properties ('max_remote_scan_thread_num' = '3')"
            awaitRemotePool(3, true)
        }
        sql "drop workload group ${group}"
    }
}
