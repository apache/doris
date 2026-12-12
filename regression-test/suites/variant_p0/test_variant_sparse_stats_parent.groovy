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

suite("test_variant_sparse_stats_parent") {
    // Query the parent and child separately to exercise storage path pruning.
    [
        ["capped", 1, 1, 1, 0],
        ["uncapped", 3, 1, 1, 0],
        ["sharded", 1, 3, 1, 0],
        ["more_materialized", 1, 1, 3, 0],
        ["deferred_materialization", 1, 1, 3, 4]
    ].each { tag, statsLimit, shards, maxSubcolumns, minRows ->
        sql "DROP TABLE IF EXISTS test_variant_sparse_stats_parent"
        sql """
            CREATE TABLE test_variant_sparse_stats_parent (
                id INT,
                v VARIANT<PROPERTIES(
                    "variant_max_subcolumns_count" = "${maxSubcolumns}",
                    "variant_max_sparse_column_statistics_size" = "${statsLimit}",
                    "variant_doc_hash_shard_count" = "${shards}",
                    "variant_doc_materialization_min_rows" = "${minRows}",
                    "variant_enable_doc_mode" = "false"
                )>
            )
            DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
        """
        sql """
            INSERT INTO test_variant_sparse_stats_parent VALUES
                (1, JSON_PARSE('{"a":1,"b":10}')),
                (2, JSON_PARSE('{"a":2}')),
                (3, JSON_PARSE('{"a":{"child":30}}'))
        """
        quickRunTest("${tag}_root", "SELECT id, v FROM test_variant_sparse_stats_parent ORDER BY id")
        quickRunTest("${tag}_parent", "SELECT id, v['a'] FROM test_variant_sparse_stats_parent ORDER BY id")
        quickRunTest("${tag}_child", "SELECT id, v['a']['child'] FROM test_variant_sparse_stats_parent ORDER BY id")
        quickRunTest("${tag}_count", "SELECT COUNT(*), COUNT(v['a']) FROM test_variant_sparse_stats_parent")
    }
}
