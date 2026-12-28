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

import org.apache.doris.regression.action.ProfileAction

// The endpoint is an IP address and use_path_style keeps its default, false. Only path style works there,
// and the Rust SDK does not choose it by itself.
suite("test_paimon_rust_write_ip_endpoint", "p0,external,paimon,nonConcurrent") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable paimon test.")
        return
    }

    String endpointIp = InetAddress.getByName(context.config.otherConfigs.get("externalEnvIp")).hostAddress
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalogName = "test_paimon_rust_write_ip_endpoint_catalog"
    String dbName = "test_paimon_rust_write_ip_endpoint_db"

    sql "DROP CATALOG IF EXISTS ${catalogName}"
    sql """
        CREATE CATALOG ${catalogName} PROPERTIES (
            'type' = 'paimon',
            'paimon.catalog.type' = 'filesystem',
            'warehouse' = 's3://warehouse/wh',
            's3.endpoint' = 'http://${endpointIp}:${minioPort}',
            's3.region' = 'us-east-1',
            's3.access_key' = 'admin',
            's3.secret_key' = 'password'
        )
    """
    sql "SWITCH ${catalogName}"
    sql "DROP DATABASE IF EXISTS ${dbName} FORCE"
    sql "CREATE DATABASE ${dbName}"
    sql "USE ${dbName}"
    sql "CREATE TABLE t (id INT, name STRING) ENGINE=paimon"

    sql "SET enable_profile = true"
    sql "SET enable_paimon_rust_writer = true"
    sql "INSERT INTO t SELECT 1, 'a' UNION ALL SELECT 2, 'b'"
    String queryId = sql("SELECT last_query_id()")[0][0].toString()
    new ProfileAction(context).getProfile(queryId,
            ["PaimonWriteBackend: Rust FFI", "PaimonTransactionState: COMMITTED"])

    checkPaimonReaders { check ->
        check("SELECT id, name FROM t ORDER BY id", [[1, "a"], [2, "b"]], ["parquet"], ["rust"])
    }
}
