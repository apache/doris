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

suite("variant_v2_prune_empty_subcolumns", "p0,nonConcurrent") {
    sql "SET describe_extend_variant_column = true"
    sql "SET enable_sql_cache = false"
    sql "SET enable_inverted_index_query = true"
    sql "DROP TABLE IF EXISTS variant_v2_prune_empty_subcolumns"
    sql """
        CREATE TABLE variant_v2_prune_empty_subcolumns (
            id INT NOT NULL,
            sort_key INT NOT NULL,
            v VARIANT<'tags': ARRAY<INT>, 'label': STRING, 'empty_list': ARRAY<INT>,
                      'late': ARRAY<INT>, PROPERTIES(
                "variant_enable_doc_mode" = "false",
                "variant_enable_typed_paths_to_sparse" = "false",
                "variant_doc_materialization_min_rows" = "0",
                "variant_max_subcolumns_count" = "8")>,
            INDEX idx_tags(v) USING INVERTED PROPERTIES("field_pattern" = "tags")
        ) UNIQUE KEY(id) ORDER BY(sort_key)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                   "disable_auto_compaction" = "true")
    """
    sql """INSERT INTO variant_v2_prune_empty_subcolumns VALUES
        (1, 1, parse_to_variant('{"live":1,"empty_list":[]}')),
        (2, 2, parse_to_variant('{"gone":7,"label":"old","tags":[1,2]}'))"""
    sql """INSERT INTO variant_v2_prune_empty_subcolumns VALUES
        (2, 2, parse_to_variant('{"live":2}')), (3, 3, NULL)"""
    def rows = """SELECT id, CAST(v AS STRING), v IS NULL, v['gone'], v['label'], v['tags'],
                         v['empty_list'], v['late']
                  FROM variant_v2_prune_empty_subcolumns ORDER BY id"""
    // Compare physical column names without depending on the rendering of DDL properties.
    def checkLayout = { tag ->
        quickRunTest(tag, "DESC variant_v2_prune_empty_subcolumns", true) { row -> [row[0]] }
    }
    qt_before rows
    checkLayout("before_layout")

    setBeConfigTemporary([enable_vertical_compaction:true,
                          compaction_batch_size:2,
                          enable_vertical_compact_variant_subcolumns:true]) {
        trigger_and_wait_compaction("variant_v2_prune_empty_subcolumns", "full", 300)
        qt_after rows
        checkLayout("after_layout")

        // Reintroduced values must keep their row IDs in both pruned and indexed paths.
        sql """INSERT INTO variant_v2_prune_empty_subcolumns VALUES
            (4, 4, parse_to_variant('{"gone":9,"label":"new","tags":[3],"late":[5,6]}'))"""
        trigger_and_wait_compaction("variant_v2_prune_empty_subcolumns", "full", 300)
        qt_revived rows
        checkLayout("revived_layout")
        def hits = """SELECT id FROM variant_v2_prune_empty_subcolumns
                      WHERE array_contains(CAST(v['tags'] AS ARRAY<INT>), 3) ORDER BY id"""
        sql "SET enable_condition_cache = false"
        sql "SET inverted_index_skip_threshold = 0"
        // Reject row evaluation so a missing ARRAY index cannot pass via scan fallback.
        try {
            GetDebugPoint().enableDebugPointForAllBEs("array_func.array_contains", [result_bitmap: 1])
            qt_indexed hits
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("array_func.array_contains")
        }
        sql "SET enable_inverted_index_query = false"
        qt_scan hits
    }
}
