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

suite("test_non_nullable_maxcompute_mtmv", "p2,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableMaxComputeTest"))) {
        return
    }
    String project = requireConf("mcWriteProject")
    String endpoint = requireConf("mcEndpoint")
    String accessKey = requireConf("mcAccessKey")
    String secretKey = requireConf("mcSecretKey")
    String quota = requireConf("mcStorageQuota")
    String runId = UUID.randomUUID().toString().replace("-", "")
    String catalog = "non_nullable_mc_${runId}"
    String db = "mv_fixture_${runId}"
    String mv = "non_nullable_maxcompute_mv_${runId.take(16)}"

    sql "SET materialized_view_rewrite_enable_contain_external_table = true"
    sql """CREATE CATALOG ${catalog} PROPERTIES (
        "type" = "max_compute",
        "mc.default.project" = "${project}",
        "mc.access_key" = "${accessKey}",
        "mc.secret_key" = "${secretKey}",
        "mc.endpoint" = "${endpoint}",
        "mc.quota" = "${quota}",
        "mc.enable.namespace.schema" = "true"
    )"""
    try {
        sql "CREATE DATABASE ${catalog}.${db}"
        retry(10, 1000) { sql "SHOW TABLES FROM ${catalog}.${db}" }
        sql "CREATE TABLE ${catalog}.${db}.mv_source (id INT)"
        sql "INSERT INTO ${catalog}.${db}.mv_source VALUES (1), (2), (3)"
        checkNonNullableMvRewrite("${catalog}.${db}.mv_source", "id", mv)
    } finally {
        try {
            sql "DROP MATERIALIZED VIEW IF EXISTS ${mv}"
            sql "DROP DATABASE IF EXISTS ${catalog}.${db} FORCE"
        } finally {
            sql "DROP CATALOG IF EXISTS ${catalog}"
        }
    }
}
