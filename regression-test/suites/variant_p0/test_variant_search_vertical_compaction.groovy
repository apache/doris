// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

suite("test_variant_search_vertical_compaction", "p0,nonConcurrent") {
    // The rowset counts and SEARCH must observe the same live compaction output.
    if (isCloudMode() && sql("SHOW BACKENDS").size() > 1) {
        logger.info("Skipping vertical compaction fixture on multi-BE Cloud")
        return
    }
    if (getFeConfig("enable_debug_points").toBoolean()) {
        sql "SET debug_variant_enable_doc_mode = false"
    }
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "SET enable_inverted_index_query_cache = false"
    sql "DROP TABLE IF EXISTS test_variant_search_vertical_compaction"
    sql """CREATE TABLE test_variant_search_vertical_compaction (
        id INT NOT NULL,
        v VARIANT<'label_*':TEXT, PROPERTIES(
            "variant_enable_nested_group"="false",
            "variant_doc_materialization_min_rows"="0",
            "variant_max_subcolumns_count"="1",
            "variant_max_sparse_column_statistics_size"="1",
            "variant_doc_hash_shard_count"="1")>,
        INDEX idx(v) USING INVERTED PROPERTIES("field_pattern"="label_*","parser"="english")
    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num"="1","inverted_index_storage_format"="V3",
               "disable_auto_compaction"="true")"""

    sql """INSERT INTO test_variant_search_vertical_compaction VALUES
        (1, parse_to_variant('{"hot":1,"noise_a":1,"noise_b":2,"label_other":"hit"}')),
        (2, parse_to_variant('{"hot":2,"noise_a":1,"noise_c":3,"label_other":"other"}'))"""
    sql """INSERT INTO test_variant_search_vertical_compaction VALUES
        (3, parse_to_variant('{"hot":3,"noise_a":1,"noise_b":2,"label_other":"hit"}')),
        (4, parse_to_variant('{"hot":4,"noise_a":1,"noise_c":3,"label_other":"other"}'))"""

    def tablet = sql_return_maparray("SHOW TABLETS FROM test_variant_search_vertical_compaction")[0].TabletId
    def rowsets = """SELECT count(*), sum(ROWSET_NUM_ROWS) FROM information_schema.rowsets
        WHERE TABLET_ID=${tablet} AND NUM_SEGMENTS>0"""
    def missing = """SELECT count(*) FROM test_variant_search_vertical_compaction
        WHERE SEARCH('v.label_Key:hit')"""
    def negated = """SELECT id FROM test_variant_search_vertical_compaction
        WHERE SEARCH('NOT v.label_Key:hit') ORDER BY id"""
    def indexed = """SELECT id FROM test_variant_search_vertical_compaction
        WHERE SEARCH('v.label_other:hit') ORDER BY id"""

    def checkResults = { long expectedRowsets ->
        // In Cloud, scan first so the BE has synced the latest rowsets before we count them.
        assertEquals([[0L]], sql(missing))
        assertEquals([expectedRowsets, 4L], sql(rowsets)[0].collect { it.toLong() })
        assertEquals([[1], [2], [3], [4]], sql(negated))
        assertEquals([[1], [3]], sql(indexed))
    }
    checkResults(2L)

    setBeConfigTemporary([enable_vertical_compaction: true,
                          enable_vertical_compact_variant_subcolumns: true,
                          enable_ordered_data_compaction: false,
                          vertical_compaction_num_columns_per_group: 1]) {
        trigger_and_wait_compaction("test_variant_search_vertical_compaction", "full")
    }

    checkResults(1L)
}
