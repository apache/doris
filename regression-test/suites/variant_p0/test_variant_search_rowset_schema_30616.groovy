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

suite("test_variant_search_rowset_schema_30616", "p0") {
    if (getFeConfig("enable_debug_points").toBoolean()) {
        sql "SET debug_variant_enable_doc_mode = false"
    }
    def parse = "parse_to_variant"
    // Preserve the reported queries and storage thresholds. Use a single bucket
    // so both independently inserted rowsets belong to the same tablet.
    def noise = groovy.json.JsonOutput.toJson((0..<12060).collectEntries { [("noise_" + it): it] })
    ["build2543_v3_sparse_norms_sparse_10","build2543_v3_sparse_norms_high_10"].each { tbl ->
        sql "DROP TABLE IF EXISTS ${tbl}"
        sql """CREATE TABLE ${tbl} (
            id INT, overflowProperties VARIANT<'string_*':TEXT, PROPERTIES(
                "variant_max_subcolumns_count"="2048", "variant_max_sparse_column_statistics_size"="10000",
                "variant_enable_typed_paths_to_sparse"="false","variant_sparse_hash_shard_count"="1")>,
            INDEX ix(overflowProperties) USING INVERTED PROPERTIES(
                "field_pattern"="string_*","parser"="english","norms"="true")
        ) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES(
            "replication_num"="1","inverted_index_storage_format"="V3","disable_auto_compaction"="true")"""
        sql """INSERT INTO ${tbl} VALUES (1,${parse}('{"string_subject":"attachment"}')),
            (2,${parse}('{"string_subject":"attachment"}')), (3,${parse}('{"string_subject":"other"}'))"""
        sql """INSERT INTO ${tbl} VALUES (4,${parse}('${noise}'))"""
    }
    def scored = sql """select * FROM build2543_v3_sparse_norms_high_10 WHERE search('overflowProperties.string_subject:attachment','{"default_operator":"AND","mode":"lucene","minimum_should_match":0}') order by score() limit 10;"""
    assertEquals([1,2], scored.collect { it[0] }.sort())
    assertEquals(2L, sql("""select count(*) FROM build2543_v3_sparse_norms_sparse_10 WHERE search('overflowProperties.string_subject:attachment','{"default_operator":"AND","mode":"lucene","minimum_should_match":0}');""")[0][0])
}
