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

suite("test_paimon_hms_catalog_semantics", "p2,external,paimon,new_catalog_property") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    String hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String runId = UUID.randomUUID().toString().replace("-", "")
    String dbName = "paimon_hms_semantics_${runId}"
    String writer = "ph_semantics_writer_${runId}"
    String reader = "ph_semantics_reader_${runId}"
    String properties = """
        'type' = 'paimon',
        'paimon.catalog.type' = 'hms',
        'hive.metastore.uris' = 'thrift://${host}:${hmsPort}',
        'location-in-properties' = 'true',
        'warehouse' = 's3://warehouse/wh',
        's3.endpoint' = 'http://${host}:${minioPort}',
        's3.access_key' = 'admin',
        's3.secret_key' = 'password',
        's3.path.style.access' = 'true'
    """

    withPaimonFixtures { onCleanup ->
        sql """CREATE CATALOG ${writer} PROPERTIES (${properties})"""
        onCleanup "DROP CATALOG ${writer}"
        sql """
            CREATE CATALOG ${reader} PROPERTIES (
                ${properties}, 'meta.cache.paimon.table.ttl-second' = '3600'
            )
        """
        onCleanup "DROP CATALOG ${reader}"
        sql """CREATE DATABASE ${writer}.${dbName}"""
        onCleanup "DROP DATABASE IF EXISTS ${writer}.${dbName}"
        sql """
            CREATE TABLE ${writer}.${dbName}.snapshot_rows (id INT, label STRING) ENGINE=paimon
            PROPERTIES ("bucket" = "-1", "file.format" = "parquet")
        """
        onCleanup "DROP TABLE IF EXISTS ${writer}.${dbName}.snapshot_rows"
        sql """INSERT INTO ${writer}.${dbName}.snapshot_rows VALUES (1, 'first')"""
        order_qt_warm_cache """SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""

        // The writer catalog commits without refreshing the reader catalog's cached snapshot.
        sql """INSERT INTO ${writer}.${dbName}.snapshot_rows VALUES (2, 'second')"""
        order_qt_cached_snapshot """SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""
        sql """REFRESH TABLE ${reader}.${dbName}.snapshot_rows"""
        order_qt_refreshed_snapshot """SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""
        order_qt_first_snapshot """
            SELECT id, label FROM ${reader}.${dbName}.snapshot_rows FOR VERSION AS OF 1
        """
        order_qt_increment """
            SELECT id, label FROM ${reader}.${dbName}.snapshot_rows
            @incr('startSnapshotId'='1', 'endSnapshotId'='2', 'incrementalBetweenScanMode'='delta')
        """
        order_qt_snapshot_metadata """
            SELECT snapshot_id, total_record_count FROM ${reader}.${dbName}.snapshot_rows\$snapshots
        """

        sql """SET force_jni_scanner=false"""
        def nativePlan = sql """EXPLAIN VERBOSE SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""
        assertTrue(nativePlan.flatten().any { it.toString().contains("SplitStat [type=NATIVE") })
        order_qt_native_rows """SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""

        onCleanup "SET force_jni_scanner=false"
        sql """SET force_jni_scanner=true"""
        def jniPlan = sql """EXPLAIN VERBOSE SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""
        assertTrue(jniPlan.flatten().any { it.toString().contains("SplitStat [type=JNI") })
        order_qt_jni_rows """SELECT id, label FROM ${reader}.${dbName}.snapshot_rows"""
    }
}
