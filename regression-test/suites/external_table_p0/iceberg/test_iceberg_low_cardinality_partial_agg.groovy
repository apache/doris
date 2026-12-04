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

suite("test_iceberg_low_cardinality_partial_agg", "p0,external,doris,external_docker,external_docker_doris") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }

    // Only the master FE has a directly observed backend capability heartbeat.
    context.reconnectToMasterFe()
    def catalog = "iceberg_partial_agg_test"
    def db = "partial_agg_test"
    def host = context.config.otherConfigs.get("externalEnvIp")
    def restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    def s3Port = context.config.otherConfigs.get("iceberg_minio_port")
    sql "drop catalog if exists ${catalog}"
    sql """create catalog ${catalog} properties (
        'type'='iceberg', 'iceberg.catalog.type'='rest', 'uri'='http://${host}:${restPort}',
        's3.access_key'='admin', 's3.secret_key'='password', 's3.region'='us-east-1',
        's3.endpoint'='http://${host}:${s3Port}')"""
    sql "create database if not exists ${catalog}.${db}"
    sql "use ${catalog}.${db}"
    sql "drop table if exists partial_groups"
    sql "create table partial_groups (k1 string, k2 string, amount decimal(10,2), row_no int)"
    // Populate the same four groups at each scale. The row number supplies a selective scan predicate.
    def appendRows = { int rowsPerFile, int offset ->
        4.times { batch ->
            sql """insert into partial_groups
                select if(number % 2 = 0, 'A', 'B'), if(number % 4 < 2, 'X', 'Y'),
                       cast(number % 4 - 3 + ${batch} as decimal(10,2)), number + ${offset}
                from numbers("number" = "${rowsPerFile}")"""
        }
        sql "analyze table partial_groups with sync"
    }
    def query = { aggregates, forceHash, predicate = "" -> """select /*+ SET_VAR(enable_local_shuffle_planner=true,
            enable_local_shuffle=true, enable_decimal256=false, parallel_pipeline_task_num=4,
            enable_external_table_batch_mode=true, num_files_in_batch_mode=1,
            disable_streaming_preaggregations=false, enable_bucketed_hash_agg=false,
            use_serial_exchange=false, enable_local_exchange_before_streaming_agg=${forceHash}) */
            k1, k2, ${aggregates}, count(*) from partial_groups ${predicate}
            group by k1, k2 order by k1, k2""" }
    def executorCapacity = [:].withDefault { id ->
        def backend = sql_return_maparray("SHOW BACKENDS").find { it.BackendId.toString() == id }
        def setting = sql_return_maparray("SHOW BACKEND CONFIG LIKE 'pipeline_executor_size' FROM ${id}")[0]
        def configured = setting.Value.toInteger()
        configured > 0 ? configured : backend.CpuCores.toInteger()
    }
    def checkExchange = { statement, expected, decimalState = false ->
        def plan = sql("explain distributed plan ${statement}").collect { it[0] }.join("\n")
        // Only the immediate child of the partial aggregate determines its distribution.
        def exchange = plan =~ /(?m)^\s*\d+:VAGGREGATE \(update serialize\)[^\n]*\n(?:\s*\|[^\n]*\n)*\s*\d+:VLOCAL-EXCHANGE\s*\n\s*\|\s*type: (\w+)/
        assertTrue(exchange.find(), plan)
        if (expected == "PASSTHROUGH") {
            // The optimization is local to a single worker with four tasks in this scan fragment.
            def workerPattern = ~/worker: BackendWorker\(id: (\d+)/
            def allWorkers = (plan =~ workerPattern).collect { it[1] }.toSet()
            def scanJobs = plan.split(/PipelineDistributedPlan\(/).find {
                it.contains("fragmentJob: UnassignedScanSingleRemoteTableJob")
            }
            assertNotNull(scanJobs)
            def tasks = (scanJobs =~ workerPattern).size()
            if (allWorkers.size() != 1 || tasks != 4 || executorCapacity[allWorkers.first()] < 4) {
                expected = "LOCAL_EXECUTION_HASH_SHUFFLE"
            }
        }
        assertEquals(expected, exchange.group(1))
        // The partial and final aggregations must agree on the intermediate state.
        def selectedStates = plan.readLines().count { it.contains("adaptive decimal state:") }
        assertEquals(decimalState && expected == "PASSTHROUGH" ? 2 : 0, selectedStates)
    }

    def wholeDecimalSum = "sum(cast(amount as decimal(10,0)))"
    appendRows(8192, 0)
    def small = query(wholeDecimalSum, false)
    checkExchange(small, "LOCAL_EXECUTION_HASH_SHUFFLE")
    qt_small small

    appendRows(2097152 - 8192, 8192)
    def selective = query(wholeDecimalSum, false, "where row_no < 8")
    checkExchange(selective, "LOCAL_EXECUTION_HASH_SHUFFLE")
    qt_selective selective

    // A narrow decimal input also needs a safe Decimal128 subtotal when blocks fan out.
    def decimalSum = query("sum(amount)", false)
    checkExchange(decimalSum, "PASSTHROUGH", true)
    qt_decimal_sum decimalSum

    def decimalAvg = query("avg(amount)", false)
    checkExchange(decimalAvg, "PASSTHROUGH", true)
    qt_decimal_avg decimalAvg

    def forcedDecimal = query("sum(amount)", true)
    checkExchange(forcedDecimal, "LOCAL_EXECUTION_HASH_SHUFFLE")
    assertEquals(sql(decimalSum), sql(forcedDecimal))

    // One ordinary BIGINT SUM keeps the entire local aggregation, including its Decimal SUM, on hash.
    def mixedSums = "sum(cast(row_no as bigint)), sum(amount)"
    def integerFallback = query(mixedSums, false)
    checkExchange(integerFallback, "LOCAL_EXECUTION_HASH_SHUFFLE")
    assertEquals(sql(query(mixedSums, true)), sql(integerFallback))

    [false, true].each { forceHash ->
        def statement = query(wholeDecimalSum, forceHash)
        checkExchange(statement, forceHash ? "LOCAL_EXECUTION_HASH_SHUFFLE" : "PASSTHROUGH", !forceHash)
        if (forceHash) {
            qt_hash statement
        } else {
            qt_passthrough statement
        }
    }
}
