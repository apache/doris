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

suite("test_variant_sparse_stats_empty_array") {
    sql "DROP TABLE IF EXISTS test_variant_sparse_stats_empty_array"
    sql """
        CREATE TABLE test_variant_sparse_stats_empty_array (
            id INT,
            v VARIANT<'a': ARRAY<INT>, PROPERTIES(
                "variant_max_subcolumns_count" = "0",
                "variant_max_sparse_column_statistics_size" = "1",
                "variant_doc_hash_shard_count" = "1",
                "variant_doc_materialization_min_rows" = "0",
                "variant_enable_doc_mode" = "false"
            )>
        )
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    // a stays materialized as a declared path. Unrelated b and c truncate the sparse stats.
    sql """
        INSERT INTO test_variant_sparse_stats_empty_array VALUES
            (1, parse_to_variant('{"a":[1],"b":1}')),
            (2, parse_to_variant('{"a":[],"c":2}'))
    """
    qt_array_value "SELECT id, v['a'] FROM test_variant_sparse_stats_empty_array ORDER BY id"
    qt_array_count "SELECT COUNT(v['a']) FROM test_variant_sparse_stats_empty_array"
}
