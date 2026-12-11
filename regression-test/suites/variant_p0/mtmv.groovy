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

import org.codehaus.groovy.runtime.IOGroovyMethods

suite("regression_test_variant_mtmv"){
    def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
    sql "SET enable_nereids_planner=true"
    sql "SET enable_fallback_to_original_planner=false"
    sql "SET enable_materialized_view_rewrite=true"
    sql "SET enable_materialized_view_nest_rewrite = true"
    def load_json_data = {table_name, file_name ->
        // load the json data
        streamLoad {
            table "${table_name}"

            // set http request header params
            set 'read_json_by_line', 'true' 
            set 'format', 'json' 
            set 'max_filter_ratio', '0.1'
            set 'jsonpaths', '[\"$.v.id\", \"$.v.type\", \"$.v.actor\", \"$.v.repo\", \"$.v.payload\", \"$.v.public\", \"$.v.created_at\"]'
            file file_name // import json file
            time 10000 // limit inflight 10s

            // if declared a check callback, the default check condition will ignore.
            // So you must check all condition

            check { result, exception, startTime, endTime ->
                if (exception != null) {
                        throw exception
                }
                logger.info("Stream load ${file_name} result: ${result}".toString())
                def json = parseJson(result)
                assertEquals("success", json.Status.toLowerCase())
                // assertEquals(json.NumberTotalRows, json.NumberLoadedRows + json.NumberUnselectedRows)
                assertTrue(json.NumberLoadedRows > 0 && json.LoadBytes > 0)
            }
        }
    }

    def table_name = "github_events_mtmv"
    sql """DROP TABLE IF EXISTS ${table_name}"""
    sql """
        CREATE TABLE `${table_name}` (
          `id` BIGINT NOT NULL,
          `type` VARCHAR(30) NULL,
          `actor` VARIANT NULL,
          `repo` VARIANT NULL,
          `payload` VARIANT NULL,
          `public` BOOLEAN NULL,
          `created_at` DATETIME NULL,
          INDEX idx_payload (`payload`) USING INVERTED PROPERTIES("parser" = "english", "lower_case" = "true") COMMENT 'inverted index for payload'
        ) ENGINE=OLAP
        DUPLICATE KEY(`id`)
        DISTRIBUTED BY HASH(`id`) BUCKETS 1
        PROPERTIES (
        "replication_allocation" = "tag.location.default: 1"
        );  
    """
    load_json_data.call(table_name, """${getS3Url() + '/regression/gharchive.m/2015-01-01-3.json'}""")
    load_json_data.call(table_name, """${getS3Url() + '/regression/gharchive.m/2022-11-07-16.json'}""")
    sql """DROP MATERIALIZED VIEW IF EXISTS mv1"""
    sql """
        CREATE MATERIALIZED VIEW mv1
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1') 
            as SELECT id, type, actor['id'], actor['display_login'], actor, payload['ref'] FROM github_events_mtmv limit 1024;
    """ 
    String db = context.config.getDbNameByFile(context.file)
    def job_name_1 = getJobName(db, "mv1") 
    waitingMTMVTaskFinished(job_name_1)

    sql """DROP MATERIALIZED VIEW IF EXISTS mv2"""
    sql """
        CREATE MATERIALIZED VIEW mv2
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1') 
            as SELECT id, cast(actor['id'] as bigint) FROM github_events_mtmv limit 1024;
    """ 
    def job_name_2 = getJobName(db, "mv2") 
    waitingMTMVTaskFinished(job_name_2)

    sql """DROP TABLE IF EXISTS tbl1"""
    sql """
        CREATE TABLE tbl1 ( pk int, var VARIANT NULL ) engine=olap DUPLICATE KEY(pk) distributed by hash(pk) buckets 10 properties("replication_num"
= "1");
    """
    sql """insert into tbl1 values (1, ${variantV2Function}('{"a":1}'))"""
    sql """DROP MATERIALIZED VIEW IF EXISTS tbl1_mv"""
    sql """
        CREATE MATERIALIZED VIEW tbl1_mv BUILD IMMEDIATE REFRESH AUTO ON MANUAL DISTRIBUTED BY RANDOM BUCKETS 10 PROPERTIES
('replication_num' = '1') AS SELECT * FROM tbl1;
    """

    // a VARIANT the query computes is stored as a new column with the default subcolumn limit (2048),
    // as CTAS does, and the query is still rewritten to the MV
    sql "set debug_variant_max_subcolumns_count = 2048"
    sql "set debug_variant_enable_doc_mode = false"
    sql "set debug_variant_doc_materialization_min_rows = 0"
    sql "set debug_variant_doc_hash_shard_count = 0"
    sql "set debug_variant_max_sparse_column_statistics_size = 10000"
    sql "set debug_variant_enable_nested_group = false"
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_parse_to_variant"""
    sql """DROP TABLE IF EXISTS mv_parse_to_variant_src"""
    sql """
        CREATE TABLE mv_parse_to_variant_src (k int, s string) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
    """
    sql """INSERT INTO mv_parse_to_variant_src VALUES (1, '{"a": 1, "b": "x"}'), (2, '{"a": 2, "b": "y"}')"""
    // V1 needs the same VARIANT type at CREATE, at refresh and in the rewrite, and the refresh and rewrite
    // sessions do not keep this session's debug_variant_* values (CI fuzzes them), so the CAST states its properties
    def variantExpr = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant(s)"
            : """CAST(s AS VARIANT<PROPERTIES("variant_max_subcolumns_count" = "2048", "variant_enable_doc_mode" = "false",
                    "variant_sparse_hash_shard_count" = "1")>)"""
    sql """
        CREATE MATERIALIZED VIEW mv_parse_to_variant BUILD IMMEDIATE REFRESH AUTO ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')
        AS SELECT k, ${variantExpr} AS pv FROM mv_parse_to_variant_src;
    """
    def job_name_3 = getJobName(db, "mv_parse_to_variant")
    waitingMTMVTaskFinished(job_name_3)
    sql "set describe_extend_variant_column = true"
    // DESC prints a V1 column in the format of the versions before the serialize type
    quickTest(getFeConfig("enable_variant_v2").toBoolean() ? "desc_parse_to_variant_mv_v2" : "desc_parse_to_variant_mv_v1",
            "desc mv_parse_to_variant")
    def query_parse_to_variant = "SELECT k, ${variantExpr}, ${variantExpr}['a'] FROM mv_parse_to_variant_src"
    mv_rewrite_success_without_check_chosen(query_parse_to_variant, "mv_parse_to_variant")
    order_qt_select_parse_to_variant_mv query_parse_to_variant
}
