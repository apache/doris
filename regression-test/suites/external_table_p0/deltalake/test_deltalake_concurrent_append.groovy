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

suite("test_deltalake_concurrent_append", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    String warehouse = context.config.otherConfigs.get("deltalakeWarehouse") ?: "s3a://delta/warehouse"
    String storage = ""
    if (warehouse.startsWith("s3:") || warehouse.startsWith("s3a:")) {
        String host = context.config.otherConfigs.get("externalEnvIp")
        String port = context.config.otherConfigs.get("deltalakeMinioPort")
        storage = """, 's3.endpoint'='http://${host}:${port}', 's3.region'='us-east-1',
                      's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true'"""
    }
    sql "drop catalog if exists delta_concurrent_append"
    sql """create catalog delta_concurrent_append properties ('type'='deltalake', 'warehouse'='${warehouse}',
           'enable.mapping.varbinary'='true', 'enable.mapping.timestamp_tz'='true' ${storage})"""
    sql "create database if not exists delta_concurrent_append.m32_concurrent_append"
    sql "use delta_concurrent_append.m32_concurrent_append"

    sql "drop table if exists appends"
    sql """create table appends (writer int, seq int)
           properties ('delta.checkpointInterval'='3', 'delta.checkpointPolicy'='v2')"""
    def start = new CyclicBarrier(3)
    def writers = (1..3).collect { writer ->
        thread("delta-append-${writer}") {
            start.await(60, TimeUnit.SECONDS)
            (1..4).each { seq ->
                sql "insert into delta_concurrent_append.m32_concurrent_append.appends values (${writer}, ${seq})"
            }
        }
    }
    writers.each { it.get(120, TimeUnit.SECONDS) }
    order_qt_contents "select writer, seq from appends"
    qt_totals "select count(*), count(distinct writer, seq) from appends"
}
