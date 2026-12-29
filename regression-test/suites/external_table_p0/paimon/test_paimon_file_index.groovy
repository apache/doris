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

suite("test_paimon_file_index", "p0,external") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }
    String endpoint = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")

    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.file_index_db;
        DROP TABLE IF EXISTS paimon.file_index_db.idx_zero;
        CREATE TABLE paimon.file_index_db.idx_zero (d DOUBLE, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
                'file-index.bloom-filter.columns'='d', 'file-index.in-manifest-threshold'='0 B');
        INSERT INTO paimon.file_index_db.idx_zero
            SELECT /*+ COALESCE(1) */ CAST(d AS DOUBLE), payload
            FROM VALUES ('-1.0', 1), ('-0.0', 2), ('1.0', 3) AS t(d, payload);
        DROP TABLE IF EXISTS paimon.file_index_db.idx_bitmap;
        CREATE TABLE paimon.file_index_db.idx_bitmap (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet', 'deletion-vectors.enabled'='true',
                'file-index.bitmap.columns'='id', 'file-index.in-manifest-threshold'='0 B');
        INSERT INTO paimon.file_index_db.idx_bitmap
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (3, 30), (9, 90);
        INSERT INTO paimon.file_index_db.idx_bitmap
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 11), (5, 50), (5, 51), (9, 91);
        DROP TABLE IF EXISTS paimon.file_index_db.idx_decimal;
        CREATE TABLE paimon.file_index_db.idx_decimal (d DECIMAL(3,0), payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet', 'write-only'='true',
                'file-index.range-bitmap.columns'='d', 'file-index.in-manifest-threshold'='0 B');
        INSERT INTO paimon.file_index_db.idx_decimal
            SELECT /*+ COALESCE(1) */ CAST(d AS DECIMAL(3,0)), payload
            FROM VALUES (99, 1), (100, 2), (101, 3) AS t(d, payload);
        INSERT INTO paimon.file_index_db.idx_decimal
            SELECT /*+ COALESCE(1) */ CAST(d AS DECIMAL(3,0)), payload
            FROM VALUES (99, 4), (101, 5) AS t(d, payload);
        DROP TABLE IF EXISTS paimon.file_index_db.idx_range;
        CREATE TABLE paimon.file_index_db.idx_range (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc',
                'file-index.range-bitmap.columns'='id', 'file-index.in-manifest-threshold'='0 B');
        INSERT INTO paimon.file_index_db.idx_range
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (3, 30), (9, 90);
        INSERT INTO paimon.file_index_db.idx_range
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 11), (5, 50), (5, 51), (9, 91);
        DROP TABLE IF EXISTS paimon.file_index_db.idx_bloom;
        CREATE TABLE paimon.file_index_db.idx_bloom (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
                'file-index.bloom-filter.columns'='id', 'file-index.in-manifest-threshold'='0 B');
        INSERT INTO paimon.file_index_db.idx_bloom
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (3, 30), (9, 90);
        INSERT INTO paimon.file_index_db.idx_bloom
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 11), (5, 50), (5, 51), (9, 91);
        DROP TABLE IF EXISTS paimon.file_index_db.idx_embedded;
        CREATE TABLE paimon.file_index_db.idx_embedded (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
                'file-index.bitmap.columns'='id', 'file-index.in-manifest-threshold'='1 MB');
        INSERT INTO paimon.file_index_db.idx_embedded
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (3, 30), (9, 90);
        INSERT INTO paimon.file_index_db.idx_embedded
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 11), (5, 50), (5, 51), (9, 91);
        DELETE FROM paimon.file_index_db.idx_bitmap WHERE payload = 51;
    """
    sql "DROP CATALOG IF EXISTS test_paimon_file_index"
    sql """CREATE CATALOG test_paimon_file_index PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${endpoint}:${port}', 's3.region'='us-east-1',
            's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
    sql "SWITCH test_paimon_file_index"
    sql "USE file_index_db"
    sql "SET enable_paimon_rust_reader = false"
    sql "SET force_jni_scanner = false"

    // Both files cover [1, 9]. Only the second contains 5, and its DV must still hide 51.
    explain {
        verbose true
        sql "SELECT payload FROM idx_bitmap WHERE id = 5"
        contains "paimonNativeReadSplits=1/1"
        contains "deleteFileNum=1"
    }
    qt_bitmap "SELECT payload FROM idx_bitmap WHERE id = 5 ORDER BY payload"
    explain {
        sql "SELECT payload FROM idx_range WHERE id BETWEEN 4 AND 6"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_range "SELECT payload FROM idx_range WHERE id BETWEEN 4 AND 6 ORDER BY payload"
    explain {
        sql "SELECT payload FROM idx_bloom WHERE id = 5"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_bloom "SELECT payload FROM idx_bloom WHERE id = 5 ORDER BY payload"
    explain {
        sql "SELECT payload FROM idx_embedded WHERE id = 5"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_embedded "SELECT payload FROM idx_embedded WHERE id = 5 ORDER BY payload"
    explain {
        sql "SELECT payload FROM idx_bitmap WHERE id = 4"
        contains "paimonNativeReadSplits=0/0"
    }
    qt_no_match "SELECT payload FROM idx_bitmap WHERE id = 4 ORDER BY payload"
    qt_unindexed "SELECT payload FROM idx_bitmap WHERE payload >= 30 ORDER BY payload"
    qt_or "SELECT payload FROM idx_bitmap WHERE id = 5 OR payload = 30 ORDER BY payload"

    // Both files span 100. The range bitmap must probe unscaled 100 for 1E2.
    explain {
        sql "SELECT payload FROM idx_decimal WHERE d = 1E2"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_decimal "SELECT payload FROM idx_decimal WHERE d = 1E2 ORDER BY payload"

    qt_zero "SELECT payload FROM idx_zero WHERE d = 0.0"
    qt_zero_in "SELECT payload FROM idx_zero WHERE d IN (0.0, 0.5) ORDER BY payload"

    // Only the read option changes. The files and the deletion vector stay the same.
    spark_paimon_multi """
        ALTER TABLE paimon.file_index_db.idx_decimal SET TBLPROPERTIES ('file-index.read.enabled'='false');
        ALTER TABLE paimon.file_index_db.idx_zero SET TBLPROPERTIES ('file-index.read.enabled'='false');
        ALTER TABLE paimon.file_index_db.idx_bitmap SET TBLPROPERTIES ('file-index.read.enabled'='false');
        ALTER TABLE paimon.file_index_db.idx_range SET TBLPROPERTIES ('file-index.read.enabled'='false');
        ALTER TABLE paimon.file_index_db.idx_bloom SET TBLPROPERTIES ('file-index.read.enabled'='false');
    """
    sql "REFRESH TABLE idx_decimal"
    explain {
        sql "SELECT payload FROM idx_decimal WHERE d = 1E2"
        contains "paimonNativeReadSplits=2/2"
    }
    qt_decimal_disabled "SELECT payload FROM idx_decimal WHERE d = 1E2 ORDER BY payload"
    sql "REFRESH TABLE idx_zero"
    qt_zero_disabled "SELECT payload FROM idx_zero WHERE d = 0.0"
    qt_zero_in_disabled "SELECT payload FROM idx_zero WHERE d IN (0.0, 0.5) ORDER BY payload"
    sql "REFRESH TABLE idx_bitmap"
    explain {
        sql "SELECT payload FROM idx_bitmap WHERE id = 5"
        contains "paimonNativeReadSplits=2/2"
    }
    explain {
        sql "SELECT payload FROM idx_bitmap WHERE id = 4"
        contains "paimonNativeReadSplits=2/2"
    }
    qt_bitmap_disabled "SELECT payload FROM idx_bitmap WHERE id = 5 ORDER BY payload"
    sql "REFRESH TABLE idx_range"
    explain {
        sql "SELECT payload FROM idx_range WHERE id BETWEEN 4 AND 6"
        contains "paimonNativeReadSplits=2/2"
    }
    qt_range_disabled "SELECT payload FROM idx_range WHERE id BETWEEN 4 AND 6 ORDER BY payload"
    sql "REFRESH TABLE idx_bloom"
    explain {
        sql "SELECT payload FROM idx_bloom WHERE id = 5"
        contains "paimonNativeReadSplits=2/2"
    }
    qt_bloom_disabled "SELECT payload FROM idx_bloom WHERE id = 5 ORDER BY payload"
}
