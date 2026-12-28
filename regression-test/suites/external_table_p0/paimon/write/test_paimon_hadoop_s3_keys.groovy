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

// The Hadoop keys of a catalog override its s3.* properties when FE opens a table. BE has to read and write the
// files with the same settings.
suite("test_paimon_hadoop_s3_keys", "p0,external,paimon") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable paimon test.")
        return
    }

    String minioIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String endpoint = "http://${minioIp}:${minioPort}"
    String catalogName = "test_paimon_hadoop_s3_keys_catalog"
    String dbName = "test_paimon_hadoop_s3_keys_db"
    def profiles = new ProfileAction(context)

    // The credentials in the s3.* properties are always wrong, the Hadoop keys are right.
    def createTable = { String prefix, String s3Endpoint, boolean pathStyle ->
        sql "DROP CATALOG IF EXISTS ${catalogName}"
        sql """
            CREATE CATALOG ${catalogName} PROPERTIES (
                'type' = 'paimon',
                'paimon.catalog.type' = 'filesystem',
                'warehouse' = 's3://warehouse/wh',
                's3.endpoint' = '${s3Endpoint}',
                's3.region' = 'us-east-1',
                's3.access_key' = 'wrong',
                's3.secret_key' = 'wrong',
                '${prefix}endpoint' = '${endpoint}',
                '${prefix}path.style.access' = '${pathStyle}',
                '${prefix}access.key' = 'admin',
                '${prefix}secret.key' = 'password'
            )
        """
        sql "SWITCH ${catalogName}"
        sql "DROP DATABASE IF EXISTS ${dbName} FORCE"
        sql "CREATE DATABASE ${dbName}"
        sql "USE ${dbName}"
        sql "CREATE TABLE t (id INT, name STRING) ENGINE=paimon"
    }
    def insert = { String row, String writer ->
        sql "INSERT INTO t SELECT ${row}"
        String queryId = sql("SELECT last_query_id()")[0][0].toString()
        profiles.getProfile(queryId,
                ["PaimonWriteBackend: ${writer}".toString(), "PaimonTransactionState: COMMITTED"])
    }

    sql "SET enable_profile = true"
    // Nothing listens here.
    String wrongEndpoint = "http://127.0.0.1:1"
    // Catalogs with two endpoints or with settings of a single bucket keep the Java writer.
    [["fs.s3a.", wrongEndpoint, "Java JNI"], ["paimon.s3.", wrongEndpoint, "Java JNI"],
            ["fs.s3a.bucket.warehouse.", wrongEndpoint, "Java JNI"],
            ["fs.s3a.", endpoint, "Rust FFI"]].each { prefix, s3Endpoint, writer ->
        createTable(prefix, s3Endpoint, true)
        sql "SET enable_paimon_rust_writer = true"
        insert("1, 'a'", writer)
        sql "SET enable_paimon_rust_writer = false"
        insert("2, 'b'", "Java JNI")
        checkPaimonReaders { check ->
            check("SELECT id, name FROM t ORDER BY id", [[1, "a"], [2, "b"]], ["parquet"], ["rust"])
        }
    }

    // The Java writer and the native reader use path style for an IP address by themselves, the Rust reader does not.
    createTable("fs.s3a.", wrongEndpoint, false)
    sql "SET enable_paimon_rust_writer = true"
    sql "SET enable_paimon_rust_reader = false"
    insert("1, 'a'", "Java JNI")
    assertEquals("[[1, a]]", sql("SELECT id, name FROM t").toString())
}
