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

suite("test_iceberg_block_aggregation_ndv", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def rest = context.config.otherConfigs.get("iceberg_rest_uri_port")
    def minio = context.config.otherConfigs.get("iceberg_minio_port")
    sql """CREATE CATALOG IF NOT EXISTS iceberg_block_aggregation_ndv PROPERTIES (
        "type"="iceberg", "iceberg.catalog.type"="rest", "uri"="http://$host:$rest",
        "s3.endpoint"="http://$host:$minio", "s3.access_key"="admin", "s3.secret_key"="password",
        "s3.region"="us-east-1", "use_path_style"="true"
    )"""
    sql "SWITCH iceberg_block_aggregation_ndv"
    sql "CREATE DATABASE IF NOT EXISTS block_aggregation_ndv_db"
    sql "USE block_aggregation_ndv_db"
    sql "DROP TABLE IF EXISTS inputs"
    sql "CREATE TABLE inputs (k1 STRING, k2 STRING, k3 STRING, k4 STRING, spread STRING)"
    sql "SET parallel_pipeline_task_num=1"
    // Short keys keep the fixture in one Parquet row group even with a fourth grouping column.
    sql """INSERT INTO inputs SELECT CAST(number % 3 AS STRING), CAST(number % 2 AS STRING),
           'F', 'X', SUBSTRING('0123456789abcdefghijklmnopqrstuv', CAST(number % 32 AS INT) + 1, 1)
           FROM numbers("number"="4400000")"""
    sql "ANALYZE TABLE inputs WITH SYNC"
    sql """SET enable_local_shuffle_planner=true, enable_local_shuffle=true, max_file_split_num=1,
         enable_external_table_batch_mode=false, disable_streaming_preaggregations=false,
         enable_bucketed_hash_agg=false, use_serial_exchange=false, enable_query_cache=false,
         enable_sql_cache=false"""
    def backends = sql_return_maparray("SHOW BACKENDS").collectEntries { [(it.BackendId.toString()): it] }
    def capacity = { String backendId ->
        def backend = backends[backendId]
        def (code, body, error) = show_be_config(backend.Host, backend.HttpPort.toString())
        assertEquals(0, code, error)
        def configs = new JsonSlurper().parseText(body)
        int explicit = configs.find { it[0] == "pipeline_executor_size" }[2].toInteger()
        return explicit > 0 ? explicit : backend.CpuCores.toInteger()
    }.memoize()
    def verifyRoute = { query, boolean eligible ->
        def plan = sql("EXPLAIN DISTRIBUTED PLAN " + query).collect { it[0] }.join("\n")
        def producer = plan.split(/PipelineDistributedPlan\(/).find { it.contains("VAGGREGATE (update serialize)") }
        assertNotNull(producer, plan)
        def assignments = producer =~ /worker: BackendWorker\(id: (\d+),/
        int tasks = assignments.count
        def workers = (plan =~ /worker: BackendWorker\(id: (\d+),/).collect { it[1] }.unique()
        assertTrue(tasks > 0, producer)
        assertFalse(workers.isEmpty(), plan)
        def exchange = producer =~ /(?m)^\s*\d+:VAGGREGATE \(update serialize\)[^\n]*\n(?:\s*\|[^\n]*\n)*\s*\d+:VLOCAL-EXCHANGE\s*\n\s*\|\s*type: (\w+)/
        if (tasks == 1) {
            assertFalse(exchange.find(), producer)
            return
        }
        assertTrue(exchange.find(), producer)
        boolean block = eligible && workers.size() == 1 && tasks <= capacity(workers[0])
        def expected = block ? "PASSTHROUGH" : "LOCAL_EXECUTION_HASH_SHUFFLE"
        assertEquals(expected, exchange.group(1), producer)
        logger.info("Partial aggregation $expected, $tasks tasks")
        def sink = producer =~ /STREAM DATA SINK\s+EXCHANGE ID: (\d+)\s+HASH_PARTITIONED/
        assertTrue(sink.find(), producer)
        def merge = plan =~ /(?m)^\s*\d+:VAGGREGATE \(merge finalize\)[^\n]*\n(?:\s*\|[^\n]*\n)*\s*(\d+):VEXCHANGE/
        assertTrue(merge.find(), plan)
        assertEquals(sink.group(1).toInteger(), merge.group(1).toInteger())
    }
    def one = "SELECT k1,COUNT(*) FROM inputs GROUP BY k1 ORDER BY k1"
    def two = "SELECT k1,k2,COUNT(*) FROM inputs GROUP BY k1,k2 ORDER BY k1,k2"
    def three = "SELECT k1,k2,k3,COUNT(*) FROM inputs GROUP BY k1,k2,k3 ORDER BY k1,k2,k3"
    def four = "SELECT k1,k2,k3,k4,COUNT(*) FROM inputs GROUP BY k1,k2,k3,k4 ORDER BY k1,k2,k3,k4"
    def many = "SELECT spread,COUNT(*) FROM inputs GROUP BY spread ORDER BY spread"
    def mixed = "SELECT k1,COUNT(*),SUM(CAST(k1 AS DECIMAL(10,2))),AVG(CAST(k1 AS DECIMAL(10,2)))" +
            " FROM inputs GROUP BY k1 ORDER BY k1"
    def floating = "SELECT k1,SUM(CAST(k1 AS DOUBLE)) FROM inputs GROUP BY k1 ORDER BY k1"
    sql "SET enable_local_exchange_before_streaming_agg=true, parallel_pipeline_task_num=4"
    def groupingQueries = [one, two, three, four]
    def expected = groupingQueries.collectEntries { [(it): sql(it)] }
    assertEquals([733334L, 733333L, 733333L, 733334L, 733333L, 733333L],
            expected[two].collect { it[2] as long })
    def mixedExpected = sql(mixed)
    assertEquals(expected[three], expected[four].collect { it[0..2] + [it[4]] })
    [2, 4, 8].each { tasks ->
        sql "SET parallel_pipeline_task_num=$tasks, enable_local_exchange_before_streaming_agg=false"
        groupingQueries.each { query ->
            verifyRoute(query, true)
            assertEquals(expected[query], sql(query))
        }
        verifyRoute(many, false)
        verifyRoute(mixed, true)
        assertEquals(mixedExpected, sql(mixed))
        verifyRoute(floating, false)
        sql "SET enable_local_exchange_before_streaming_agg=true"
        verifyRoute(three, false)
        assertEquals(expected[three], sql(three))
    }
}
