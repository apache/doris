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

// Verify ANN below the candidate count and scalar fallback when LIMIT covers every candidate.
suite("ann_topn_large_limit", "nonConcurrent") {
    sql "SET enable_segment_limit_pushdown = true"
    sql "SET enable_no_need_read_data_opt = true"
    sql "SET enable_sql_cache = false"
    sql "SET enable_ann_index_result_cache = false"
    sql "SET ann_index_candidate_rows_threshold = 0"
    sql "SET ann_index_candidate_rows_percent_threshold = 0"
    sql "SET hnsw_ef_search = 256"
    sql "SET ivf_nprobe = 1"

    setBeConfigTemporary([ann_index_build_min_segment_rows: 0]) {
        for (def indexType : ['hnsw', 'ivf', 'ivf_on_disk']) {
            sql "DROP TABLE IF EXISTS ann_topn_large_limit"
            def indexProperties = indexType == 'hnsw' ? '"max_degree"="128"' : '"nlist"="1"'
            sql """
                CREATE TABLE ann_topn_large_limit (
                    id INT NOT NULL,
                    vec ARRAY<FLOAT> NOT NULL,
                    INDEX ann_vec(vec) USING ANN PROPERTIES (
                        "index_type"="${indexType}", "metric_type"="l2_distance",
                        "dim"="2", ${indexProperties})
                ) DUPLICATE KEY(id)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num"="1", "disable_auto_compaction"="true")
            """
            // Two writes into one bucket retain separate segments. Each has enough rows
            // to train IVF; all distances are distinct, exact integers, independent of ties.
            for (def batch : [0, 1]) {
                sql """INSERT INTO ann_topn_large_limit
                    SELECT number + ${batch * 64},
                           array(CAST(number + ${batch * 64} AS FLOAT), CAST(0 AS FLOAT))
                    FROM numbers("number"="64")"""
                sql "sync"
                // Every segment has 64 candidates. Cover both sides of that boundary as well
                // as limits that would wrap at the index's signed-int interface.
                for (def pushedLimit : [63L, 64L, 65L, 4294967297L,
                                       2147483647L, 2147483648L, 4294967296L]) {
                    for (def offset : [0L, 1L]) {
                        def statement = """SELECT id, l2_distance_approximate(vec, [0.0, 0.0]) AS d
                            FROM ann_topn_large_limit ORDER BY d
                            LIMIT ${pushedLimit - offset} OFFSET ${offset}"""
                        def label = "${indexType}_${batch}_${pushedLimit}_${offset}"
                        explain {
                            sql statement
                            contains "ANN SORT LIMIT: ${pushedLimit}"
                        }
                        def summarize = { query ->
                            "SELECT count(*), sum(id), min(id), max(id), sum(d) FROM (${query}) ranked"
                        }
                        // Record an independent exact-distance reference in the generated output.
                        quickTest("${label}_exact", summarize(statement.replace(
                                'l2_distance_approximate', 'l2_distance')))
                        try {
                            GetDebugPoint().enableDebugPointForAllBEs(
                                    "segment_iterator._read_columns_by_index", [column_name: "vec"])
                            if (pushedLimit < 64) {
                                // Small k must keep using the index without reading vec.
                                sql summarize(statement)
                            } else {
                                // At or above the candidate count, scalar evaluation reads vec.
                                test {
                                    sql summarize(statement)
                                    exception "does not need to read data"
                                }
                            }
                        } finally {
                            GetDebugPoint().disableDebugPointForAllBEs(
                                    "segment_iterator._read_columns_by_index")
                        }
                        quickTest("${label}_approximate", summarize(statement))
                    }
                }
            }
        }
    }
}
