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

suite("variant_v2_keep_empty_path_index", "p0,nonConcurrent") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_inverted_index_query_cache = false"
    sql "SET enable_inverted_index_query = true"

    setBeConfigTemporary([enable_vertical_compaction:true,
                          enable_vertical_compact_variant_subcolumns:true]) {
        // With a limit of one, 'other' exhausts sparse statistics. Without an empty
        // index SEARCH cannot tell whether 'label' is absent. A higher limit isolates
        // BM25 accounting from this absence check.
        [1, 100].each { limit ->
            def tbl = "variant_v2_keep_empty_path_index_${limit}"
            sql "DROP TABLE IF EXISTS ${tbl}"
            sql """
                CREATE TABLE ${tbl} (
                    id INT NOT NULL,
                    sort_key INT NOT NULL,
                    v VARIANT<'label': STRING, PROPERTIES(
                        "variant_enable_doc_mode" = "false",
                        "variant_enable_nested_group" = "false",
                        "variant_enable_typed_paths_to_sparse" = "false",
                        "variant_doc_materialization_min_rows" = "0",
                        "variant_max_subcolumns_count" = "0",
                        "variant_max_sparse_column_statistics_size" = "${limit}")>,
                    INDEX idx_v(v) USING INVERTED PROPERTIES(
                        "parser" = "unicode", "support_phrase" = "true")
                ) UNIQUE KEY(id) ORDER BY(sort_key)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                           "inverted_index_storage_format" = "SNII", "disable_auto_compaction" = "true")
            """
            sql """INSERT INTO ${tbl} VALUES (1, 1, parse_to_variant('{"label":"old"}'))"""
            sql """INSERT INTO ${tbl} VALUES
                (1, 1, parse_to_variant('{"other":1}')), (2, 2, parse_to_variant('{"other":2}'))"""
            trigger_and_wait_compaction(tbl, "full", 300)
            quickTest("empty_${limit}", "SELECT COUNT(*) FROM ${tbl} WHERE SEARCH('v.label:old')")

            // Both NULL documents in the compacted segment still count towards the score.
            sql """INSERT INTO ${tbl} VALUES (3, 3, parse_to_variant('{"label":"hit"}'))"""
            quickTest("score_${limit}", """
                SELECT id, ROUND(s, 5) FROM (
                    SELECT id, score() AS s FROM ${tbl}
                    WHERE SEARCH('v.label:hit') ORDER BY s DESC LIMIT 10
                ) hits ORDER BY id
            """)
        }

        // The sparse statistics cap forces late type inference for the previously hot
        // dynamic path. It can inherit the parent index when its writer is finalized.
        sql "DROP TABLE IF EXISTS variant_v2_keep_dynamic_path_index"
        sql """
            CREATE TABLE variant_v2_keep_dynamic_path_index (
                id INT NOT NULL,
                sort_key INT NOT NULL,
                v VARIANT<PROPERTIES(
                    "variant_enable_doc_mode" = "false",
                    "variant_enable_nested_group" = "false",
                    "variant_doc_materialization_min_rows" = "0",
                    "variant_max_subcolumns_count" = "1",
                    "variant_max_sparse_column_statistics_size" = "1")>,
                INDEX idx_v(v) USING INVERTED
            ) UNIQUE KEY(id) ORDER BY(sort_key)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                       "inverted_index_storage_format" = "SNII", "disable_auto_compaction" = "true")
        """
        sql """INSERT INTO variant_v2_keep_dynamic_path_index
               SELECT number, number, parse_to_variant('{"gone":7}') FROM numbers("number"="12")"""
        sql """INSERT INTO variant_v2_keep_dynamic_path_index
               SELECT number, number, parse_to_variant(concat('{"cold', CAST(number AS STRING), '":1}'))
               FROM numbers("number"="12")"""
        trigger_and_wait_compaction("variant_v2_keep_dynamic_path_index", "full", 300)
        qt_dynamic """SELECT COUNT(*) FROM variant_v2_keep_dynamic_path_index WHERE SEARCH('v.gone:7')"""
    }
}
