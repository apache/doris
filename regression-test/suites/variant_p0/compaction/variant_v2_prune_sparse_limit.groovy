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

suite("variant_v2_prune_sparse_limit", "p0,nonConcurrent") {
    sql "SET describe_extend_variant_column = true"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "SET group_commit = off_mode"
    def layout = { tag, tbl ->
        quickRunTest(tag, "DESC ${tbl}", true) { row -> [row[0]] }
    }
    setBeConfigTemporary([enable_vertical_compaction:true,
                          enable_vertical_compact_variant_subcolumns:true,
                          vertical_compaction_num_columns_per_group:1,
                          inverted_index_compaction_enable:true]) {
        // A top-level leaf can be dropped even when a demoted key fills the stats budget.
        [[0, 1], [0, 100], [1, 1]].each { count, limit ->
            def tbl = "variant_prune_typed_${count}_${limit}"
            sql "DROP TABLE IF EXISTS ${tbl}"
            sql """CREATE TABLE ${tbl} (
                id INT NOT NULL, seq INT NOT NULL,
                v VARIANT<'label': STRING, PROPERTIES(
                    "variant_enable_doc_mode" = "false",
                    "variant_enable_nested_group" = "false",
                    "variant_enable_typed_paths_to_sparse" = "false",
                    "variant_doc_materialization_min_rows" = "0",
                    "variant_doc_hash_shard_count" = "4",
                    "variant_max_subcolumns_count" = "${count}",
                    "variant_max_sparse_column_statistics_size" = "${limit}")>
            ) UNIQUE KEY(id) ORDER BY(seq) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                       "disable_auto_compaction"="true")"""
            sql """INSERT INTO ${tbl} VALUES
                (1,1,parse_to_variant('{"label":"old"}')), (2,2,parse_to_variant('{"a":1}'))"""
            sql """INSERT INTO ${tbl} VALUES
                (1,1,parse_to_variant('{"b":2}')), (3,3,parse_to_variant('{"b":3}'))"""
            trigger_and_wait_compaction(tbl, "full", 300)
            layout("typed_${count}_${limit}", tbl)
            quickTest("rows_${count}_${limit}", """
                SELECT id, CAST(v['label'] AS STRING), CAST(v AS STRING) FROM ${tbl} ORDER BY id
            """)
        }

        // Keep p.x as evidence of children when p.y may be missing from sparse statistics.
        def nested = "variant_prune_nested"
        sql "DROP TABLE IF EXISTS ${nested}"
        sql """CREATE TABLE ${nested} (
                id INT NOT NULL, seq INT NOT NULL,
                v VARIANT<PROPERTIES("variant_enable_doc_mode" = "false",
                    "variant_enable_nested_group" = "false",
                    "variant_doc_materialization_min_rows" = "2",
                    "variant_max_subcolumns_count" = "2",
                    "variant_max_sparse_column_statistics_size" = "1")>
            ) UNIQUE KEY(id) ORDER BY(seq) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                       "disable_auto_compaction"="true")"""
        sql """INSERT INTO ${nested} VALUES (1,1,parse_to_variant('{"p":{"x":7}}')),
                                            (2,2,parse_to_variant('{"p":{"x":7}}'))"""
        sql """INSERT INTO ${nested} VALUES (1,1,parse_to_variant('{"p":1}')),
                                            (2,2,parse_to_variant('{"p":1}'))"""
        sql """INSERT INTO ${nested} VALUES (3,3,parse_to_variant('{"a":0,"p":{"y":8}}'))"""
        trigger_and_wait_compaction(nested, "full", 300)
        layout("nested_layout", nested)
        quickTest("nested_rows", "SELECT id, CAST(v['p'] AS STRING) FROM ${nested} ORDER BY id")

        // Reintroduce the same keys with different types after their old string leaves disappear.
        def tblMixed = "variant_prune_mixed"
        sql "DROP TABLE IF EXISTS ${tblMixed}"
        sql """CREATE TABLE ${tblMixed} (
                id INT NOT NULL, seq INT NOT NULL,
                v VARIANT<PROPERTIES("variant_enable_doc_mode" = "false",
                    "variant_enable_nested_group" = "false",
                    "variant_doc_materialization_min_rows" = "0",
                    "variant_max_subcolumns_count" = "8")>
            ) UNIQUE KEY(id) ORDER BY(seq) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                       "disable_auto_compaction"="true")"""
        sql """INSERT INTO ${tblMixed} VALUES (1,1,parse_to_variant('{"b":"old","d":"old"}'))"""
        sql """INSERT INTO ${tblMixed} VALUES (1,1,parse_to_variant('{"live":1}'))"""
        trigger_and_wait_compaction(tblMixed, "full", 300)
        layout("mixed_pruned", tblMixed)
        sql """INSERT INTO ${tblMixed} SELECT 2,2,CAST(to_json(named_struct(
               'b', true, 'd', CAST(number+1.2 AS DECIMAL(20,1)))) AS VARIANT)
               FROM numbers("number"="1")"""
        sql """INSERT INTO ${tblMixed} SELECT 3,3,CAST(to_json(named_struct(
               'b', 1, 'd', CAST(number+1.2345 AS DECIMAL(20,4)))) AS VARIANT)
               FROM numbers("number"="1")"""
        trigger_and_wait_compaction(tblMixed, "full", 300)
        quickTest("mixed_rows", "SELECT id, CAST(v AS STRING) FROM ${tblMixed} ORDER BY id")

        // 'gone' is extracted in the first segment and sparse in the second.
        // Its type is inferred late. Keep the leaf for either root index scope.
        ["values", "subpath"].each { scope ->
            def tbl = "variant_prune_dynamic_${scope}"
            def props = scope == "values" ? 'PROPERTIES("variant_index_scope"="values","parser"="english")' : ''
            sql "DROP TABLE IF EXISTS ${tbl}"
            sql """CREATE TABLE ${tbl} (
                id INT NOT NULL, seq INT NOT NULL,
                v VARIANT<PROPERTIES(
                    "variant_enable_doc_mode" = "false",
                    "variant_enable_nested_group" = "false",
                    "variant_doc_materialization_min_rows" = "0",
                    "variant_max_subcolumns_count" = "1",
                    "variant_max_sparse_column_statistics_size" = "100")>,
                INDEX ix(v) USING INVERTED ${props}
            ) UNIQUE KEY(id) ORDER BY(seq) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                       "disable_auto_compaction"="true", "inverted_index_storage_format"="SNII")"""
            sql """INSERT INTO ${tbl} SELECT number, number, parse_to_variant('{"gone":"old"}')
                   FROM numbers("number"="12")"""
            sql """INSERT INTO ${tbl} VALUES
                (12,12,parse_to_variant('{"gone":"old","hot":"one"}')),
                (13,13,parse_to_variant('{"hot":"two"}'))"""
            sql """INSERT INTO ${tbl} SELECT number, number,
                   parse_to_variant(concat('{"cold', CAST(number AS STRING), '":"live"}'))
                   FROM numbers("number"="14")"""
            trigger_and_wait_compaction(tbl, "full", 300)
            layout("dynamic_${scope}", tbl)
            quickTest("counts_${scope}", "SELECT COUNT(*), COUNT(v['gone']) FROM ${tbl}")
            if (scope == "values") {
                qt_root """SELECT COUNT(*) FROM variant_prune_dynamic_values WHERE v MATCH_ANY 'live'"""
            }
        }
    }
}
