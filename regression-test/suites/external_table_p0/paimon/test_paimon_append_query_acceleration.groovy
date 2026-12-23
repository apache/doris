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

suite("test_paimon_append_query_acceleration", "p0,external,paimon,external_docker,external_docker_paimon") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }
    String endpoint = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")

    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.append_query_db;
        DROP TABLE IF EXISTS paimon.append_query_db.scores;
        CREATE TABLE paimon.append_query_db.scores (score INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet', 'deletion-vectors.enabled'='true');
        INSERT INTO paimon.append_query_db.scores
            SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2), (2), (NULL);
        INSERT INTO paimon.append_query_db.scores
            SELECT /*+ COALESCE(1) */ * FROM VALUES (7), (8), (8), (9);

        DROP TABLE IF EXISTS paimon.append_query_db.orc_scores;
        CREATE TABLE paimon.append_query_db.orc_scores (score INT, missing INT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc');
        INSERT INTO paimon.append_query_db.orc_scores
            SELECT /*+ COALESCE(1) */ * FROM VALUES (NULL, NULL), (-7, NULL), (12, NULL);

        DROP TABLE IF EXISTS paimon.append_query_db.long_keys;
        CREATE TABLE paimon.append_query_db.long_keys (k STRING)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        INSERT INTO paimon.append_query_db.long_keys
            SELECT /*+ COALESCE(1) */ repeat(k, 8192) FROM VALUES ('z'), ('a'), ('m') AS t(k);

        DROP TABLE IF EXISTS paimon.append_query_db.row_groups;
        CREATE TABLE paimon.append_query_db.row_groups (score BIGINT)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet', 'parquet.block.size'='65536');
        INSERT INTO paimon.append_query_db.row_groups
            SELECT /*+ COALESCE(1) */ id FROM range(262144);
    """
    sql "DROP CATALOG IF EXISTS test_paimon_append_query_acceleration"
    sql """CREATE CATALOG test_paimon_append_query_acceleration PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${endpoint}:${port}', 's3.region'='us-east-1',
            's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
    sql "SWITCH test_paimon_append_query_acceleration"
    sql "USE append_query_db"
    sql "SET enable_paimon_rust_reader = false"
    sql "SET force_jni_scanner = false"
    sql "SET enable_push_down_no_group_agg = true"
    sql "SET enable_count_push_down_for_external_table = true"

    explain {
        sql "SELECT count(*) FROM orc_scores"
        contains "pushdown agg=COUNT (3)"
    }
    qt_count "SELECT count(*) FROM orc_scores"
    explain {
        sql "SELECT min(score), max(score) FROM orc_scores"
        contains "pushdown agg=MINMAX"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_orc "SELECT min(score), max(score), min(missing), max(missing) FROM orc_scores"
    explain {
        sql "SELECT min(score), max(score) FROM scores"
        contains "pushdown agg=MINMAX"
    }
    qt_parquet "SELECT min(score), max(score) FROM scores"
    // Long binary values exceed the Parquet writer's statistics size limit.
    explain {
        sql "SELECT left(min(k), 1), left(max(k), 1) FROM long_keys"
        contains "pushdown agg=MINMAX"
    }
    qt_long_keys "SELECT left(min(k), 1), left(max(k), 1) FROM long_keys"

    // Ordinary append files have disjoint score ranges [1, 2] and [7, 9].
    explain {
        sql "SELECT score FROM scores"
        contains "paimonNativeReadSplits=2/2"
    }
    explain {
        sql "SELECT score FROM scores WHERE score >= 7"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_pruned "SELECT score FROM scores WHERE score >= 7 ORDER BY score"
    qt_sorted "SELECT score FROM scores ORDER BY score ASC NULLS LAST"

    sql "SET topn_filter_ratio = 0"
    explain {
        verbose true
        sql "SELECT score FROM row_groups ORDER BY score DESC LIMIT 1"
        notContains "TOPN OPT:"
    }
    qt_topn_disabled "SELECT score FROM row_groups ORDER BY score DESC LIMIT 1"

    sql "SET topn_filter_ratio = 0.5"
    explain {
        verbose true
        sql "SELECT score FROM row_groups ORDER BY score DESC LIMIT 1"
        contains "TOPN OPT:"
        contains "paimonNativeReadSplits=1/1"
    }
    qt_row_groups "SELECT score FROM row_groups ORDER BY score DESC LIMIT 1"

    // Exercise the filter even on the tiny nullable table.
    sql "SET topn_filter_ratio = 1000000"
    explain {
        verbose true
        sql "SELECT score FROM scores ORDER BY score ASC NULLS LAST LIMIT 1"
        contains "TOPN OPT:"
        contains "paimonNativeReadSplits=2/2"
    }
    qt_asc_last "SELECT score FROM scores ORDER BY score ASC NULLS LAST LIMIT 1"
    qt_asc_first "SELECT score FROM scores ORDER BY score ASC NULLS FIRST LIMIT 1"
    qt_desc_last "SELECT score FROM scores ORDER BY score DESC NULLS LAST LIMIT 1"
    qt_desc_first "SELECT score FROM scores ORDER BY score DESC NULLS FIRST LIMIT 1"
    qt_filtered "SELECT score FROM scores WHERE score < 9 ORDER BY score DESC NULLS LAST LIMIT 1"

    spark_paimon_multi """
        DELETE FROM paimon.append_query_db.scores WHERE score IN (1, 9);
    """
    sql "REFRESH TABLE scores"
    explain {
        verbose true
        sql "SELECT score FROM scores ORDER BY score DESC NULLS LAST LIMIT 1"
        check { plan ->
            def counts = plan.findAll(/deleteSplitNum=(\d+)/) { match, count -> count.toInteger() }
            return plan.contains("TOPN OPT:") && counts.sum(0) == 2
        }
    }
    qt_visible "SELECT score FROM scores ORDER BY score ASC NULLS LAST"
    qt_after_delete_asc "SELECT score FROM scores ORDER BY score ASC NULLS LAST LIMIT 1"
    qt_after_delete_desc "SELECT score FROM scores ORDER BY score DESC NULLS LAST LIMIT 1"
    explain {
        verbose true
        sql "SELECT min(score), max(score) FROM scores"
        check { plan ->
            def counts = plan.findAll(/deleteSplitNum=(\d+)/) { match, count -> count.toInteger() }
            return plan.contains("pushdown agg=MINMAX") && counts.sum(0) == 2
        }
    }
    qt_after_delete_minmax "SELECT min(score), max(score) FROM scores"
    qt_scan_minmax """SELECT /*+ SET_VAR(enable_push_down_no_group_agg=false) */
                      min(score), max(score) FROM scores"""
    sql "UNSET VARIABLE enable_count_push_down_for_external_table"
}
