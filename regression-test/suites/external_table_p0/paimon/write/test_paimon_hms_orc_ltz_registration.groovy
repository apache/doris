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

suite("test_paimon_hms_orc_ltz_registration", "p0,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        logger.info("disable paimon test.")
        return
    }
    // Registration uses the Hive fixture's metastore in addition to the Paimon services.
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableHiveTest"))) {
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    String legacyKey = "orc.timestamp-ltz.legacy.type"
    sql "DROP CATALOG IF EXISTS paimon_hms_ltz_registration"
    sql """CREATE CATALOG paimon_hms_ltz_registration PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='hms',
        'hive.metastore.uris'='thrift://${externalEnvIp}:${hmsPort}',
        'warehouse'='s3://warehouse/wh',
        's3.endpoint'='http://${externalEnvIp}:${minioPort}',
        's3.access_key'='admin', 's3.secret_key'='password', 's3.path.style.access'='true')"""
    try {
        sql "DROP DATABASE IF EXISTS paimon_hms_ltz_registration.test_ltz_registered FORCE"
        sql "CREATE DATABASE paimon_hms_ltz_registration.test_ltz_registered"
        spark_paimon "DROP DATABASE IF EXISTS paimon.test_ltz_registration_source CASCADE"
        spark_paimon "CREATE DATABASE paimon.test_ltz_registration_source"
        for (String policy : ["implicit", "true", "false", "materialized"]) {
            String table = "encoding_${policy}"
            String option = policy == "materialized" ? ", 'type'='materialized-table'" :
                    (policy == "implicit" ? "" : ", '${legacyKey}'='${policy}'")
            // The SDK compares field descriptions too; use identical explicit comments in both engines.
            spark_paimon """CREATE TABLE paimon.test_ltz_registration_source.${table}
                (id INT COMMENT 'row identifier', event_time TIMESTAMP COMMENT 'event instant') USING paimon
                TBLPROPERTIES ('file.format'='orc'${option})"""
            spark_paimon "INSERT INTO paimon.test_ltz_registration_source.${table} VALUES (1, NULL)"
            def before = spark_paimon("""SHOW TBLPROPERTIES
                paimon.test_ltz_registration_source.${table} ('${legacyKey}')""")
            def location = spark_paimon("DESCRIBE TABLE EXTENDED paimon.test_ltz_registration_source.${table}")
                    .find { it[0]?.toString()?.trim() == "Location" }
            assertNotNull(location, "Spark must expose the existing table's physical location")
            // LOCATION registers an existing schema; injecting a new false policy would fail SDK validation.
            sql """CREATE TABLE paimon_hms_ltz_registration.test_ltz_registered.${table}
                (id INT COMMENT 'row identifier', event_time TIMESTAMPTZ(6) COMMENT 'event instant') ENGINE=paimon
                PROPERTIES ('location'='${location[1]}', 'file.format'='orc'${policy == "materialized" ? option : ""})"""
            "qt_registered_${policy}" """SELECT id FROM
                paimon_hms_ltz_registration.test_ltz_registered.${table} ORDER BY id"""
            assertEquals(before, spark_paimon("""SHOW TBLPROPERTIES
                paimon.test_ltz_registration_source.${table} ('${legacyKey}')"""))
            if (policy in ["true", "false"]) {
                assertEquals([[legacyKey, policy]], before)
            }
        }
    } finally {
        try {
            sql "DROP DATABASE IF EXISTS paimon_hms_ltz_registration.test_ltz_registered FORCE"
        } finally {
            sql "DROP CATALOG IF EXISTS paimon_hms_ltz_registration"
            spark_paimon "DROP DATABASE IF EXISTS paimon.test_ltz_registration_source CASCADE"
        }
    }
}
