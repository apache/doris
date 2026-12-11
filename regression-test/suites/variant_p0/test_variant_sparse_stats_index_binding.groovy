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

suite("test_variant_sparse_stats_index_binding") {
    sql "DROP TABLE IF EXISTS test_variant_sparse_stats_index_binding"
    sql """
        CREATE TABLE test_variant_sparse_stats_index_binding (
            id INT,
            v VARIANT<PROPERTIES(
                "variant_max_subcolumns_count" = "1",
                "variant_max_sparse_column_statistics_size" = "1",
                "variant_doc_hash_shard_count" = "1",
                "variant_doc_materialization_min_rows" = "0",
                "variant_enable_doc_mode" = "false"
            )>,
            INDEX idx_v (v) USING INVERTED PROPERTIES ("parser" = "unicode")
        )
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "inverted_index_storage_format" = "V2"
        )
    """
    // Both rows have a, so it is materialized and inherits idx_v. Only b and c go to sparse.
    sql """
        INSERT INTO test_variant_sparse_stats_index_binding VALUES
            (1, parse_to_variant('{"a":"apple","b":10}')),
            (2, parse_to_variant('{"a":"banana","c":20}'))
    """
    qt_search """
        SELECT id FROM test_variant_sparse_stats_index_binding
        WHERE SEARCH('v.a:apple') ORDER BY id
    """
}
