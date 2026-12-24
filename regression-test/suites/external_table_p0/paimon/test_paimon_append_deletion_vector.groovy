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

suite("test_paimon_append_deletion_vector", "p0,external") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }
    String endpoint = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")

    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.append_dv_db;
        DROP TABLE IF EXISTS paimon.append_dv_db.dv_parquet;
        DROP TABLE IF EXISTS paimon.append_dv_db.dv_orc;
        DROP TABLE IF EXISTS paimon.append_dv_db.no_dv;
        DROP TABLE IF EXISTS paimon.append_dv_db.dv_groups;
        CREATE TABLE paimon.append_dv_db.dv_groups (id BIGINT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
                'parquet.block.size'='65536', 'deletion-vectors.enabled'='true');
        INSERT INTO paimon.append_dv_db.dv_groups
            SELECT /*+ COALESCE(1) */ id FROM range(262144);
        DELETE FROM paimon.append_dv_db.dv_groups WHERE id = 262142;
        CREATE TABLE paimon.append_dv_db.dv_parquet (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
                'deletion-vectors.enabled'='true', 'deletion-vectors.bitmap64'='false');
        CREATE TABLE paimon.append_dv_db.dv_orc (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc',
                'deletion-vectors.enabled'='true', 'deletion-vectors.bitmap64'='true');
        CREATE TABLE paimon.append_dv_db.no_dv (id INT, payload INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        INSERT INTO paimon.append_dv_db.dv_parquet
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (2, 20), (3, NULL), (4, 40);
        INSERT INTO paimon.append_dv_db.dv_orc
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (2, 20), (3, NULL), (4, 40);
        INSERT INTO paimon.append_dv_db.no_dv VALUES (1, 10), (2, NULL);
    """
    sql "DROP CATALOG IF EXISTS test_paimon_append_deletion_vector"
    sql """CREATE CATALOG test_paimon_append_deletion_vector PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${endpoint}:${port}', 's3.region'='us-east-1',
            's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
    sql "SWITCH test_paimon_append_deletion_vector"
    sql "USE append_dv_db"
    sql "SET enable_push_down_no_group_agg = true"
    sql "SET enable_count_push_down_for_external_table = true"
    sql "SET enable_paimon_rust_reader = false"
    sql "SET force_jni_scanner = false"

    explain {
        sql "SELECT count(*) FROM no_dv"
        contains "pushdown agg=COUNT (2)"
    }
    explain {
        sql "SELECT count(*) FROM dv_parquet"
        contains "pushdown agg=COUNT (4)"
    }
    qt_before "SELECT count(*) FROM dv_parquet"

    spark_paimon_multi """
        DELETE FROM paimon.append_dv_db.dv_parquet WHERE id = 2;
        UPDATE paimon.append_dv_db.dv_parquet SET payload = 101 WHERE id = 1;
        INSERT INTO paimon.append_dv_db.dv_parquet VALUES (5, 50);
        DELETE FROM paimon.append_dv_db.dv_orc WHERE id = 2;
        UPDATE paimon.append_dv_db.dv_orc SET payload = 101 WHERE id = 1;
    """
    sql "REFRESH TABLE dv_parquet"
    sql "REFRESH TABLE dv_orc"

    // A rewritten table with the same visible rows must not pass for a DV read.
    explain {
        verbose true
        sql "SELECT id, payload FROM dv_parquet"
        contains "paimonNativeReadSplits=3/3"
        contains "deleteFileNum=1"
    }
    explain {
        verbose true
        sql "SELECT id, payload FROM dv_orc"
        contains "paimonNativeReadSplits=2/2"
        contains "deleteFileNum=1"
    }
    qt_parquet_dv """SELECT count(*) > 0 FROM `dv_parquet\$table_indexes`
                     WHERE index_type = 'DELETION_VECTORS' AND row_count > 0"""
    qt_orc_dv """SELECT count(*) > 0 FROM `dv_orc\$table_indexes`
                 WHERE index_type = 'DELETION_VECTORS' AND row_count > 0"""
    // The writer records DV cardinalities. The old row for id 1 and the deleted id 2
    // must both be excluded from the six physical Parquet rows.
    explain {
        sql "SELECT count(*) FROM dv_parquet"
        contains "pushdown agg=COUNT (4)"
    }
    qt_parquet_rows "SELECT id, payload FROM dv_parquet ORDER BY id"
    // One file with 64 KiB row groups. The deleted position is in the last group.
    def splitQuery = """SELECT /*+ SET_VAR(file_split_size=131072, file_split_size_on_fe=0) */ id
                        FROM dv_groups WHERE id >= 262140 ORDER BY id"""
    explain {
        verbose true
        sql splitQuery
        check { plan ->
            def counts = plan.findAll(/deleteSplitNum=(\d+)/) { match, count -> count.toInteger() }
            return counts.sum(0) > 1
        }
    }
    qt_parquet_split splitQuery
    qt_parquet_count "SELECT count(*) FROM dv_parquet"
    qt_parquet_nullable "SELECT count(payload) FROM dv_parquet"
    qt_parquet_mixed "SELECT count(*), min(id) FROM dv_parquet"
    qt_parquet_filter "SELECT count(*) FROM dv_parquet WHERE id IN (1, 2)"
    explain {
        sql "SELECT /*+ SET_VAR(enable_push_down_no_group_agg=false) */ count(*) FROM dv_parquet"
        contains "pushdown agg=NONE"
    }
    qt_parquet_scan """SELECT /*+ SET_VAR(enable_push_down_no_group_agg=false) */
                       count(*), count(payload), min(id) FROM dv_parquet"""

    qt_orc_rows "SELECT id, payload FROM dv_orc ORDER BY id"
    explain {
        sql "SELECT count(*) FROM dv_orc"
        contains "pushdown agg=COUNT (3)"
    }
    qt_orc_count "SELECT count(*) FROM dv_orc"
    qt_orc_nullable "SELECT count(payload) FROM dv_orc"
    qt_orc_scan """SELECT /*+ SET_VAR(enable_push_down_no_group_agg=false) */
                   count(*), count(payload) FROM dv_orc"""

    explain {
        sql "SELECT /*+ SET_VAR(force_jni_scanner=true) */ id, payload FROM dv_parquet"
        contains "paimonNativeReadSplits=0/"
    }
    qt_jni_parquet """SELECT /*+ SET_VAR(force_jni_scanner=true) */ id, payload
                      FROM dv_parquet ORDER BY id"""
    explain {
        sql "SELECT /*+ SET_VAR(force_jni_scanner=true) */ id, payload FROM dv_orc"
        contains "paimonNativeReadSplits=0/"
    }
    qt_jni_orc """SELECT /*+ SET_VAR(force_jni_scanner=true) */ id, payload
                  FROM dv_orc ORDER BY id"""

    spark_paimon "DELETE FROM paimon.append_dv_db.dv_orc WHERE id IN (1, 3, 4)"
    sql "REFRESH TABLE dv_orc"
    qt_empty "SELECT count(*) FROM dv_orc"

    sql "UNSET VARIABLE force_jni_scanner"
    sql "UNSET VARIABLE enable_paimon_rust_reader"
    sql "UNSET VARIABLE enable_push_down_no_group_agg"
    sql "UNSET VARIABLE enable_count_push_down_for_external_table"
}
