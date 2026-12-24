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

suite("test_paimon_incremental_clustering", "p0,external") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }
    String endpoint = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")

    // Both input runs cover the same keys. Keep enough data to roll multiple files after sorting.
    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.incremental_clustering_db;
        DROP TABLE IF EXISTS paimon.incremental_clustering_db.clustered;
        CREATE TABLE paimon.incremental_clustering_db.clustered (
            k INT, batch_id INT, payload STRING
        ) USING paimon TBLPROPERTIES (
            'bucket'='-1', 'file.format'='parquet', 'target-file-size'='128 kb',
            'clustering.incremental'='true', 'clustering.columns'='k',
            'num-sorted-run.compaction-trigger'='2', 'fields.batch_id.stats-mode'='counts');
        INSERT INTO paimon.incremental_clustering_db.clustered
            SELECT /*+ COALESCE(1) */ CAST(id * 7919 % 16384 AS INT), 1, md5(CAST(id AS STRING))
            FROM range(16384);
        INSERT INTO paimon.incremental_clustering_db.clustered
            SELECT /*+ COALESCE(1) */ CAST(id * 7919 % 16384 AS INT), 2, md5(CAST(id AS STRING))
            FROM range(16384);
    """
    sql "DROP CATALOG IF EXISTS test_paimon_incremental_clustering"
    sql """CREATE CATALOG test_paimon_incremental_clustering PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${endpoint}:${port}', 's3.region'='us-east-1',
            's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
    sql "SWITCH test_paimon_incremental_clustering"
    sql "USE incremental_clustering_db"
    sql "SET force_jni_scanner = false"
    sql "SET enable_paimon_rust_reader = false"

    def before = spark_paimon """SELECT file_path, level
        FROM paimon.incremental_clustering_db.`clustered\$files`"""
    assertTrue(before.size() > 1 && before.every { it[1] == 0 })

    // Each small Parquet file produces one native split. Count candidates from actual rows
    // so the expected plans do not depend on the writer's file count or manifest statistics.
    int beforeFiles = sql("""SELECT `__paimon_file_path` FROM clustered
        GROUP BY `__paimon_file_path` HAVING min(k) <= 8192 AND max(k) >= 8192""").size()
    explain {
        sql "SELECT k, batch_id FROM clustered WHERE k = 8192"
        contains "paimonNativeReadSplits=${beforeFiles}/${beforeFiles}\n"
    }
    qt_before "SELECT k, batch_id FROM clustered WHERE k = 8192 ORDER BY batch_id"

    spark_paimon "CALL paimon.sys.compact(table => 'incremental_clustering_db.clustered')"
    sql "REFRESH TABLE clustered"
    def after = spark_paimon """SELECT file_path, level
        FROM paimon.incremental_clustering_db.`clustered\$files`"""
    assertTrue(after.size() > 1 && after.every { it[1] > 0 })
    assertTrue(before.collect { it[0] }.intersect(after.collect { it[0] }).isEmpty())

    def bounds = sql """SELECT min(k), max(k) FROM clustered GROUP BY `__paimon_file_path`"""
    assertEquals(after.size(), bounds.size())
    int fileCount = after.size()
    explain {
        sql "SELECT * FROM clustered"
        contains "paimonNativeReadSplits=${fileCount}/${fileCount}\n"
    }
    // batch_id has counts only. Without min/max even an absent value must retain every file.
    explain {
        sql "SELECT * FROM clustered WHERE batch_id = 99"
        contains "paimonNativeReadSplits=${fileCount}/${fileCount}\n"
    }

    int equalityFiles = bounds.count { it[0] <= 8192 && it[1] >= 8192 }
    assertTrue(equalityFiles > 0 && equalityFiles < fileCount && equalityFiles < beforeFiles)
    explain {
        sql "SELECT k, batch_id FROM clustered WHERE k = 8192"
        contains "paimonNativeReadSplits=${equalityFiles}/${equalityFiles}\n"
    }
    qt_after "SELECT k, batch_id FROM clustered WHERE k = 8192 ORDER BY batch_id"

    int rangeFiles = bounds.count { it[0] <= 8193 && it[1] >= 8190 }
    explain {
        sql "SELECT k, batch_id FROM clustered WHERE k BETWEEN 8190 AND 8193"
        contains "paimonNativeReadSplits=${rangeFiles}/${rangeFiles}\n"
    }
    qt_range "SELECT k, batch_id FROM clustered WHERE k BETWEEN 8190 AND 8193 ORDER BY k, batch_id"
    qt_all """SELECT batch_id, count(*), count(distinct k), min(k), max(k), sum(k)
              FROM clustered GROUP BY batch_id ORDER BY batch_id"""

    spark_paimon """INSERT INTO paimon.incremental_clustering_db.clustered
                    VALUES (8192, 3, 'new'), (NULL, 3, 'missing')"""
    sql "REFRESH TABLE clustered"
    qt_append "SELECT k, batch_id FROM clustered WHERE k = 8192 OR k IS NULL ORDER BY batch_id, k"
    sql "UNSET VARIABLE enable_paimon_rust_reader"
    sql "UNSET VARIABLE force_jni_scanner"
}
