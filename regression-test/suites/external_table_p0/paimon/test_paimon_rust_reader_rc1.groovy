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

suite("test_paimon_rust_reader_rc1", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String hdfsPort = context.config.otherConfigs.get("hive2HdfsPort")
    sql "DROP CATALOG IF EXISTS test_paimon_rust_reader_rc1"
    sql """CREATE CATALOG test_paimon_rust_reader_rc1 PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem',
        'warehouse'='hdfs://${externalEnvIp}:${hdfsPort}/user/doris/paimon1')"""
    sql "SWITCH test_paimon_rust_reader_rc1"
    sql "CREATE DATABASE IF NOT EXISTS test_paimon_rust_reader_rc1_db"
    sql "USE test_paimon_rust_reader_rc1_db"
    sql "DROP TABLE IF EXISTS rust_recursive"
    sql """CREATE TABLE rust_recursive (
        id INT, s STRUCT<first:INT,last:STRING>,
        a ARRAY<STRUCT<first:INT,last:STRING>>, m MAP<STRING,STRUCT<first:INT,last:STRING>>,
        v VARIANT
    ) ENGINE=paimon PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
    sql """INSERT INTO rust_recursive SELECT 1, named_struct('first',10,'last','struct-last'),
        array(named_struct('first',20,'last','array-last')),
        map('key',named_struct('first',30,'last','map-last')), parse_json('{"x":[1,null,"ok"]}')"""
    sql """INSERT INTO rust_recursive SELECT 2, NULL, NULL, NULL, parse_json('null')
        UNION ALL SELECT 3, NULL, NULL, NULL, NULL"""

    def originalForceJni = sql("SELECT @@force_jni_scanner")[0][0]
    def originalRust = sql("SELECT @@enable_paimon_rust_reader")[0][0]
    def originalProfile = sql("SELECT @@enable_profile")[0][0]
    def originalV2 = sql("SELECT @@enable_file_scanner_v2")[0][0]
    try {
        sql "SET enable_file_scanner_v2=true"
        sql "SET enable_profile=true"
        // Current-state audit forces the logical reader even for append-only Parquet. The
        // selected last children expose an accidental full-root/ordinal projection immediately.
        def queries = [
            """SELECT id, s.last, a[1].last, m['key'].last, CAST(v AS STRING)
                FROM rust_recursive\$audit_log ORDER BY id""",
            """SELECT rowkind, id, CAST(v['x'] AS STRING)
                FROM rust_recursive\$audit_log WHERE id < 3 AND rowkind = '+I' ORDER BY id""",
            "SELECT rowkind FROM rust_recursive\$audit_log ORDER BY rowkind"
        ]
        sql "SET force_jni_scanner=true"
        sql "SET enable_paimon_rust_reader=false"
        def expected = queries.collect { query -> sql(query) }
        sql "SET force_jni_scanner=false"
        sql "SET enable_paimon_rust_reader=true"
        def profiles = new ProfileAction(context)
        queries.eachWithIndex { query, index ->
            def actual = sql(query)
            assertEquals(expected[index], actual)
            String queryId = sql("SELECT last_query_id()")[0][0].toString()
            profiles.getProfile(queryId, ["PaimonRustReader", "Profile Completion State: COMPLETE"])
        }
    } finally {
        sql "SET force_jni_scanner=${originalForceJni}"
        sql "SET enable_paimon_rust_reader=${originalRust}"
        sql "SET enable_profile=${originalProfile}"
        sql "SET enable_file_scanner_v2=${originalV2}"
    }
}
