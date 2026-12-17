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

suite("test_variant_desc_rollup", "p0") {
    sql "SET debug_variant_enable_doc_mode = false"
    def variantV2Function = getFeConfig("enable_variant_v2").toBoolean() ? "parse_to_variant" : ""
    // V1 refuses a doc mode property on a column without doc mode
    def docMinRows = getFeConfig("enable_variant_v2").toBoolean() ? '"variant_doc_materialization_min_rows" = "0",' : ""
    sql "DROP TABLE IF EXISTS variant_desc_rollup"
    sql """
        CREATE TABLE variant_desc_rollup (
            id INT, pad INT, v VARIANT<PROPERTIES(
                "variant_enable_nested_group" = "false",
                ${docMinRows}
                "variant_max_subcolumns_count" = "8")>
        ) DUPLICATE KEY(id, pad)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "light_schema_change" = "true",
                    "disable_auto_compaction" = "true")
    """
    sql """INSERT INTO variant_desc_rollup VALUES (1, 10, ${variantV2Function}('{"key":1}'))"""
    sql "ALTER TABLE variant_desc_rollup ADD ROLLUP variant_desc_rollup_idx(id, v)"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE ROLLUP WHERE TableName='variant_desc_rollup' ORDER BY CreateTime DESC LIMIT 1"
        time 120
    }
    sql """INSERT INTO variant_desc_rollup VALUES (2, 20, ${variantV2Function}('{"key":2}'))"""

    def dbName = sql("SELECT DATABASE()")[0][0]
    def dbId = get_database_id("internal", dbName)
    def tableId = get_table_id("internal", dbName, "variant_desc_rollup")
    def indexPath = "/dbs/${dbId}/${tableId}/index_schema"
    def rollupId = sql("SHOW PROC '${indexPath}'").find { it[1] == "variant_desc_rollup_idx" }[0]

    sql "SET describe_extend_variant_column = true"
    quickRunTest("base_fields", "DESC variant_desc_rollup", true) { row -> row.take(1) }
    quickRunTest("rollup_fields", "SHOW PROC '${indexPath}/${rollupId}'", true) { row -> row.take(1) }
}
