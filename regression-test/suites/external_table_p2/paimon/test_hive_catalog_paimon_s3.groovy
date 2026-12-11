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

suite("test_hive_catalog_paimon_s3", "p2,external,paimon") {
    if (!["enablePaimonTest", "enableExternalMinioTest"].every {
        "true".equalsIgnoreCase(context.config.otherConfigs.get(it)?.toString())
    }) {
        return
    }
    def config = context.config.otherConfigs
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def writer = "paimon_s3_writer_${suffix}"
    def mixed = "hms_s3_reader_${suffix}"
    def db = "paimon_s3_${suffix}"
    def warehouse = "s3://${config.extMinioBucket}/${db}"
    def props = """
        'hive.metastore.uris'='thrift://${config.externalEnvIp}:${config.hive3HmsPort}',
        'location-in-properties'='true',
        's3.endpoint'='http://${config.extMinioHost}:${config.extMinioPort}',
        's3.region'='${config.extMinioRegion}',
        'use_path_style'='true',
        's3.access_key'='${config.extMinioAk}',
        's3.secret_key'='${config.extMinioSk}'"""
    boolean created = false
    try {
        sql """CREATE CATALOG ${writer} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', 'warehouse'='${warehouse}', ${props})"""
        sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${props})"
        sql "CREATE DATABASE ${writer}.${db}"
        created = true
        sql "CREATE TABLE ${writer}.${db}.events (id INT) ENGINE=paimon"
        sql "INSERT INTO ${writer}.${db}.events VALUES (1), (2)"
        sql "SET enable_paimon_rust_reader=false"
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            assertEquals([[1], [2]], sql("SELECT id FROM ${mixed}.${db}.events ORDER BY id"))
        }
        assertEquals([[1L]], sql("SELECT MAX(snapshot_id) FROM ${mixed}.${db}.events\$snapshots"))
    } finally {
        try {
            if (created) {
                sql "DROP TABLE IF EXISTS ${writer}.${db}.events"
                sql "DROP DATABASE IF EXISTS ${writer}.${db}"
            }
        } finally {
            [mixed, writer].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
