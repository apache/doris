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

suite("topn_row_store_hidden_columns") {
    sql "DROP TABLE IF EXISTS topn_row_store_hidden_columns"
    sql """
        CREATE TABLE topn_row_store_hidden_columns (id INT NOT NULL, score INT NOT NULL, payload INT NOT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "light_schema_change" = "true", "store_row_column" = "true",
                    "disable_auto_compaction" = "true")
    """
    // Separate rowsets give the selected rows different publish versions.
    sql "INSERT INTO topn_row_store_hidden_columns VALUES (1, 10, 11), (2, 30, 22)"
    sql "INSERT INTO topn_row_store_hidden_columns VALUES (3, 0, 33), (4, 20, 44)"
    sql "SET show_hidden_columns = true"
    sql "SET enable_sql_cache = false"

    def checkTopN = { String name, String projection ->
        def query = "${projection} FROM topn_row_store_hidden_columns ORDER BY score, id LIMIT 3"
        def scan = "SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=0) */ ${query}"
        def lazy = "SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=1024) */ ${query}"
        explain {
            sql "VERBOSE ${lazy}"
            contains "VMaterializeNode"
            contains "column_descs_lists"
            contains "`__DORIS_VERSION_COL__` bigint"
        }
        quickTest(name, scan, lazy)
    }
    [1, 2].each { phase ->
        sql "SET sort_phase_num = ${phase}"
        checkTopN("hidden_${phase}", "__DORIS_VERSION_COL__")
        checkTopN("mixed_${phase}", "id, payload, __DORIS_VERSION_COL__")
    }
}
