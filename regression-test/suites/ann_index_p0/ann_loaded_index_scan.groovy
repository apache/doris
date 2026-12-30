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

import org.apache.doris.regression.util.Http

suite("ann_loaded_index_scan", "nonConcurrent") {
    sql "set enable_profile=true"
    sql "set profile_level=2"
    sql "set enable_sql_cache=false"
    sql "set enable_condition_cache=false"
    sql "set enable_ann_index_result_cache=false"
    sql "set ann_index_max_distance_computations=0"
    sql "set parallel_pipeline_task_num=1"

    def checkScan = { int expected ->
        def queryId = sql("select last_query_id()")[0][0]
        def url = "http://${context.config.feHttpAddress}/api/profile/text/?query_id=${queryId}"
        for (int i = 0; i < 50; ++i) {
            def text = Http.opsGet(url, false, false, context.config.feHttpUser,
                                   context.config.feHttpPassword).toString()
            def rows = text =~ /AnnLoadedIndexScanRows:\s*(\d+)/
            if (rows.find()) {
                assertEquals(expected, rows.group(1).toInteger(), text)
                assertTrue((text =~ /AnnIndexFallbackBruteForceCnt:\s*1/).find(), text)
                return
            }
            Thread.sleep(200)
        }
        throw new IllegalStateException("Missing ANN scan profile for ${queryId}")
    }

    setBeConfigTemporary([enable_ann_index_empty_array: true,
                          ann_index_build_min_segment_rows: 0]) {
        sql "drop table if exists ann_loaded_index_scan"
        sql """
            create table ann_loaded_index_scan (
                id int not null, grp int not null, vec array<float> not null,
                index idx(vec) using ann properties("index_type"="hnsw", "metric_type"="l2_distance",
                    "dim"="2", "quantizer"="sq8", "max_degree"="16")
            ) duplicate key(id) distributed by hash(id) buckets 1
            properties("replication_num"="1")
        """
        // Sparse labels, non-contiguous survivors, and an unselected nearest neighbor.
        sql """insert into ann_loaded_index_scan values
               (0,0,[]),(1,1,[8,1]),(2,0,[0,0]),(3,1,[4,0]),(4,0,[]),(5,1,[2,0])"""
        def filtered = """select id from ann_loaded_index_scan where grp = 1
                          order by l2_distance_approximate(vec, [0,0]) limit 2"""
        qt_cold filtered
        checkScan(0)
        sql """select id from ann_loaded_index_scan
               order by l2_distance_approximate(vec, [0,0]) limit 1"""
        qt_warm filtered
        checkScan(3)
        // The source column is still required when read pruning is disabled.
        sql "set enable_no_need_read_data_opt=false"
        qt_disabled filtered
        checkScan(0)
    }
}
