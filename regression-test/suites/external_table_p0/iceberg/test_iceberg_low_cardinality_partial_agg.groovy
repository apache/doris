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
    sql "create table partial_groups (k1 string, k2 string, amount decimal(10,2))"
    // Each file spans multiple scan blocks and contains every grouping key.
    4.times { batch ->
        sql """insert into partial_groups
            select if(number % 2 = 0, 'A', 'B'), if(number % 4 < 2, 'X', 'Y'),
                   cast(number % 4 - 3 + ${batch} as decimal(10,2))
            from numbers("number" = "32768")"""
    }
    sql "analyze table partial_groups with sync"

    def query = { aggregates, forceHash -> """select /*+ SET_VAR(enable_local_shuffle_planner=true,
            enable_local_shuffle=true, enable_decimal256=false, parallel_pipeline_task_num=4,
            enable_external_table_batch_mode=true, num_files_in_batch_mode=1,
            disable_streaming_preaggregations=false, enable_bucketed_hash_agg=false,
            use_serial_exchange=false, enable_local_exchange_before_streaming_agg=${forceHash}) */
            k1, k2, ${aggregates}, count(*) from partial_groups
            group by k1, k2 order by k1, k2""" }
    def checkExchange = { statement, expected ->
        def plan = sql("explain distributed plan ${statement}").collect { it[0] }.join("\n")
        // Only the immediate child of the partial aggregate determines its distribution.
        def exchange = plan =~ /(?m)^\s*\d+:VAGGREGATE \(update serialize\)[^\n]*\n(?:\s*\|[^\n]*\n)*\s*\d+:VLOCAL-EXCHANGE\s*\n\s*\|\s*type: (\w+)/
        assertTrue(exchange.find(), plan)
        assertEquals(expected, exchange.group(1))
    }

    // Even a narrow decimal input uses a Decimal128 subtotal. COUNT in the same node must follow it.
    def decimalSum = query("sum(amount)", false)
    checkExchange(decimalSum, "LOCAL_EXECUTION_HASH_SHUFFLE")
    qt_decimal_sum decimalSum

    def decimalAvg = query("avg(amount)", false)
    checkExchange(decimalAvg, "LOCAL_EXECUTION_HASH_SHUFFLE")
    qt_decimal_avg decimalAvg

    [false, true].each { forceHash ->
        def statement = query("sum(cast(amount as int))", forceHash)
        checkExchange(statement, forceHash ? "LOCAL_EXECUTION_HASH_SHUFFLE" : "PASSTHROUGH")
        if (forceHash) {
            qt_hash statement
        } else {
            qt_passthrough statement
        }
    }
}
