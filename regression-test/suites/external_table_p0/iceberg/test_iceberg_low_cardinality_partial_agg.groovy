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
    // One writer produces a single Parquet row group. Eager split planning assigns it to one worker,
    // including on multi-BE clusters. Batch planning uses all available scan workers.
    def populate = { int rowsPerGroup ->
        sql "drop table if exists partial_groups"
        sql "create table partial_groups (k1 string, k2 string, amount decimal(10,2), row_no int)"
        sql """insert into partial_groups
            select /*+ SET_VAR(parallel_pipeline_task_num=1) */
                   if(number % 2 = 0, 'A', 'B'), if(number % 4 < 2, 'X', 'Y'),
                   cast(number % 4 - 3 + (number div ${rowsPerGroup}) as decimal(10,2)),
                   number % ${rowsPerGroup}
            from numbers("number" = "${4L * rowsPerGroup}")"""
        sql "analyze table partial_groups with sync"
    }
    def query = { aggregates, forceHash, predicate = "", batch = false -> """select /*+ SET_VAR(enable_local_shuffle_planner=true,
            enable_local_shuffle=true, enable_decimal256=false, parallel_pipeline_task_num=4,
            enable_external_table_batch_mode=${batch}, num_files_in_batch_mode=1, file_split_size=268435456, max_file_split_num=1,
            disable_streaming_preaggregations=false, enable_bucketed_hash_agg=false,
            use_serial_exchange=false, enable_local_exchange_before_streaming_agg=${forceHash}) */
            k1, k2, ${aggregates}, count(*) from partial_groups ${predicate}
            group by k1, k2 order by k1, k2""" }

    def hash = "LOCAL_EXECUTION_HASH_SHUFFLE"
    def passthrough = "PASSTHROUGH"
    def inspectPlan = { statement ->
        def plan = sql("explain distributed plan ${statement}").collect { it[0] }.join("\n")
        // Only the immediate child of the partial aggregate determines its distribution.
        def exchange = plan =~ /(?m)^\s*\d+:VAGGREGATE \(update serialize\)[^\n]*\n(?:\s*\|[^\n]*\n)*\s*\d+:VLOCAL-EXCHANGE\s*\n\s*\|\s*type: (\w+)/
        assertTrue(exchange.find(), plan)
        def worker = ~/worker: BackendWorker\(id: (\d+)/
        def scanJobs = plan.split(/PipelineDistributedPlan\(/).find {
            it.contains("fragmentJob: UnassignedScanSingleRemoteTableJob")
        }
        assertNotNull(scanJobs, plan)
        def scanAssignments = (scanJobs =~ worker).collect { it[1] }
        [type: exchange.group(1), states: plan.readLines().count { it.contains("adaptive decimal state:") },
         workers: (plan =~ worker).collect { it[1] }.toSet(),
         scanWorkers: scanAssignments.toSet(), tasks: scanAssignments.size()]
    }
    def checkPlan = { observed, expected ->
        assertEquals(expected, observed.type, observed.toString())
        assertEquals(expected == passthrough ? 2 : 0, observed.states, observed.toString())
    }
    // The External CI fixture runs a matching FE/BE build. Upgrade fixtures can pin legacy
    // explicitly. An unspecified fixture checks compatibility without claiming positive coverage.
    def fixture = context.config.otherConfigs.get("icebergPartialAggBackend") ?: "unspecified"
    assertTrue(fixture in ["current", "legacy", "unspecified"])
    def checkDecimal = { statement ->
        def observed = inspectPlan(statement)
        if (fixture == "current") {
            // FE processes the disk report and the capability heartbeat independently.
            // A matching fixture must eventually select the dedicated states or fail the suite.
            if (observed.type == hash) {
                awaitUntil(90) {
                    checkPlan(observed, hash)
                    observed = inspectPlan(statement)
                    observed.type != hash
                }
            }
            checkPlan(observed, passthrough)
        } else if (fixture == "legacy" || observed.type == hash) {
            checkPlan(observed, hash)
        } else {
            checkPlan(observed, passthrough)
        }
        if (fixture != "unspecified" || observed.type == passthrough) {
            assertEquals(1, observed.workers.size(), observed.toString())
            assertEquals(4, observed.tasks, observed.toString())
        }
        logger.info("Iceberg Decimal fixture=${fixture}, plan=${observed}")
    }

    def wholeDecimalSum = "sum(cast(amount as decimal(10,0)))"
    populate(8192)
    def small = query(wholeDecimalSum, false)
    checkPlan(inspectPlan(small), hash)
    qt_small small

    populate(524288)
    def selective = query(wholeDecimalSum, false, "where row_no < 8")
    checkPlan(inspectPlan(selective), hash)
    qt_selective selective

    // A narrow decimal input also needs a safe Decimal128 subtotal when blocks fan out.
    def decimalSum = query("sum(amount)", false)
    checkDecimal(decimalSum)
    qt_decimal_sum decimalSum

    def decimalAvg = query("avg(amount)", false)
    checkDecimal(decimalAvg)
    qt_decimal_avg decimalAvg

    def batchSum = query("sum(amount)", false, "", true)
    // The fixture defines the expected topology independently of the plan being tested.
    // Dedicated multi-worker fixtures set 2; the homogeneous External pipeline uses all live BEs.
    def configuredBatchWorkers = context.config.otherConfigs.get("icebergPartialAggBatchWorkers")
    def expectedBatchWorkers = configuredBatchWorkers == "all-alive"
            ? sql_return_maparray("SHOW BACKENDS").count { it.Alive.toString().toBoolean() }
            : configuredBatchWorkers?.toString()?.toInteger()
    def batch = inspectPlan(batchSum)
    if (expectedBatchWorkers != null) {
        assertTrue(expectedBatchWorkers > 0, "The batch fixture requires at least one scan worker")
        assertEquals(expectedBatchWorkers, batch.scanWorkers.size(), "Batch scan worker assignment: ${batch}")
    }
    if ((expectedBatchWorkers ?: batch.scanWorkers.size()) > 1) {
        checkPlan(batch, hash)
        logger.info("Iceberg multi-worker Decimal fallback plan=${batch}")
    }
    assertEquals(sql(decimalSum), sql(batchSum))

    def forcedDecimal = query("sum(amount)", true)
    checkPlan(inspectPlan(forcedDecimal), hash)
    assertEquals(sql(decimalSum), sql(forcedDecimal))

    // One ordinary BIGINT SUM keeps the entire local aggregation, including its Decimal SUM, on hash.
    def mixedSums = "sum(cast(row_no as bigint)), sum(amount)"
    def integerFallback = query(mixedSums, false)
    checkPlan(inspectPlan(integerFallback), hash)
    assertEquals(sql(query(mixedSums, true)), sql(integerFallback))

    [false, true].each { forceHash ->
        def statement = query(wholeDecimalSum, forceHash)
        if (forceHash) {
            checkPlan(inspectPlan(statement), hash)
            qt_hash statement
        } else {
            checkDecimal(statement)
            qt_automatic statement
        }
    }
}
