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

suite("test_ann_topk_limit_width", "nonConcurrent") {
    sql "set enable_sql_cache=false"
    // This suite checks the index implementation, including small segments.
    setBeConfigTemporary([ann_index_build_min_segment_rows: 0]) {
        ["hnsw", "ivf"].each { indexType ->
            sql "DROP TABLE IF EXISTS test_ann_topk_limit_width"
            def ivfProperties = indexType == "ivf" ? ', "nlist"="1", "quantizer"="flat"' : ''
            sql """CREATE TABLE test_ann_topk_limit_width (
                id INT NOT NULL, vec ARRAY<FLOAT> NOT NULL,
                INDEX ann_idx(vec) USING ANN PROPERTIES (
                    "index_type"="${indexType}", "metric_type"="l2_distance", "dim"="2"${ivfProperties})
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "disable_auto_compaction"="true")"""
            sql """INSERT INTO test_ann_topk_limit_width VALUES
                (1,[0.0,0.0]),(2,[1.0,0.0]),(3,[2.0,0.0])"""
            ["single_segment", "multiple_segments"].each { stage ->
                if (stage == "multiple_segments") {
                    sql """INSERT INTO test_ann_topk_limit_width VALUES
                        (4,[3.0,0.0]),(5,[4.0,0.0]),(6,[5.0,0.0])"""
                }
                "order_qt_exact_${indexType}_${stage}" """SELECT id,
                    l2_distance(vec,[0.0,0.0]) AS d FROM test_ann_topk_limit_width ORDER BY d LIMIT 10"""
                explain {
                    sql """SELECT id,l2_distance_approximate(vec,[0.0,0.0]) AS d
                        FROM test_ann_topk_limit_width ORDER BY d LIMIT 4294967297"""
                    contains "ANN SORT LIMIT: 4294967297"
                }
                try {
                    // A scalar fallback would read vec and fail. Successful results below
                    // therefore exercise the real ANN path, not just the planner annotation.
                    GetDebugPoint().enableDebugPointForAllBEs(
                        "segment_iterator._read_columns_by_index", [column_name: "vec"])
                    // Fail on the safe wrap-to-one case before an unfixed reader
                    // can allocate INT_MAX distance and label entries.
                    [4294967297L, 1, 2147483647L, 2147483648L, 4294967296L].each { limit ->
                        "order_qt_ann_${indexType}_${stage}_${limit}" """SELECT id,
                            l2_distance_approximate(vec,[0.0,0.0]) AS d
                            FROM test_ann_topk_limit_width ORDER BY d LIMIT ${limit}"""
                    }
                    "order_qt_offset_${indexType}_${stage}" """SELECT id,
                        l2_distance_approximate(vec,[0.0,0.0]) AS d
                        FROM test_ann_topk_limit_width ORDER BY d LIMIT 4294967296 OFFSET 1"""
                    // Confirm the debug point is active and detects the ordinary path.
                    test {
                        sql """SELECT id,l2_distance(vec,[0.0,0.0]) AS d
                            FROM test_ann_topk_limit_width ORDER BY d LIMIT 3"""
                        exception "does not need to read data"
                    }
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs("segment_iterator._read_columns_by_index")
                }
            }
        }
        sql "DROP TABLE IF EXISTS test_ann_topk_filtered_exploration"
        sql """CREATE TABLE test_ann_topk_filtered_exploration (
            id INT NOT NULL, tag INT NOT NULL, vec ARRAY<FLOAT> NOT NULL,
            INDEX tag_idx(tag) USING INVERTED,
            INDEX ann_idx(vec) USING ANN PROPERTIES (
                "index_type"="hnsw", "metric_type"="l2_distance", "dim"="2", "max_degree"="2")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "disable_auto_compaction"="true")"""
        def rows = (0..63).collect { i -> "(${i}, ${i}, [${i}.0, 0.0])" }
        sql "INSERT INTO test_ann_topk_filtered_exploration VALUES ${rows.join(',')}"
        sql "set hnsw_ef_search=1"
        sql "set ann_index_candidate_rows_threshold=0"
        sql "set ann_index_candidate_rows_percent_threshold=0"
        order_qt_filtered_exact """SELECT id,l2_distance(vec,[0.0,0.0]) AS d
            FROM test_ann_topk_filtered_exploration WHERE tag=63 ORDER BY d LIMIT 64"""
        try {
            GetDebugPoint().enableDebugPointForAllBEs(
                "segment_iterator._read_columns_by_index", [column_name: "vec"])
            [true, false].each { checkRelativeDistance ->
                sql "set hnsw_check_relative_distance=${checkRelativeDistance}"
                "order_qt_filtered_ann_${checkRelativeDistance}" """SELECT id,
                    l2_distance_approximate(vec,[0.0,0.0]) AS d
                    FROM test_ann_topk_filtered_exploration WHERE tag=63 ORDER BY d LIMIT 64"""
            }
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("segment_iterator._read_columns_by_index")
        }
    }
}
