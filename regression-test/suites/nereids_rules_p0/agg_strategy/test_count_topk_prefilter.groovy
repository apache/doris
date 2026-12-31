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

import org.apache.doris.regression.action.ProfileAction

suite("test_count_topk_prefilter") {
    sql "set enable_sql_cache=false"
    sql "set enable_query_cache=false"
    sql "set enable_parallel_result_sink=false"
    sql "set enable_parallel_scan=true"
    sql "set enable_spill=false"
    sql "set enable_force_spill=false"
    sql "set enable_bucketed_hash_agg=true"
    sql "set bucketed_agg_min_input_rows=0"
    sql "set bucketed_agg_max_group_keys=0"
    sql "set bucketed_agg_high_card_threshold=1.0"
    sql "set parallel_pipeline_task_num=2"
    sql "set batch_size=65535"
    sql "set enable_profile=true"
    sql "set profile_level=2"

    sql "DROP TABLE IF EXISTS count_topk_prefilter"
    sql """
        CREATE TABLE count_topk_prefilter (id BIGINT NOT NULL, k STRING NOT NULL, low_card VARCHAR(4) NOT NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
        PROPERTIES ("replication_num" = "1")
    """
    // Each tablet sees the same frequent keys interleaved with a long tail.
    // Cross the minimum scan size while keeping the actual key set small.
    sql """
        INSERT INTO count_topk_prefilter
        SELECT number, CASE WHEN number % 100 < 20 THEN 'first'
                            WHEN number % 100 < 35 THEN 'second'
                            WHEN number % 100 < 45 THEN 'third'
                            ELSE CONCAT('tail-', CAST(number % 200003 AS STRING)) END,
               IF(number % 4 = 0, 'a', 'b')
        FROM numbers("number" = "4200000")
    """

    def singleBE = !isCloudMode() && (sql "show backends").size() == 1
    def profiles = new ProfileAction(context)
    def compare = { String query, boolean eligible ->
        sql "set enable_count_topk_prefilter=false"
        def expected = sql query
        sql "set enable_count_topk_prefilter=true"
        String token = UUID.randomUUID().toString()
        def actual = sql "/* ${token} */ ${query}"
        assertEquals(expected, actual)
        if (singleBE) {
            String text = profiles.getProfileBySql(token, ["RowsProduced"])
            if (eligible) {
                assertTrue(text.contains("CountTopKDecision: Probe"), text)
                assertTrue((text =~ /CountTopKPrunedRows: [1-9]/).find(), text)
                assertTrue((text =~ /CountTopKReplayRows: [1-9]/).find(), text)
            } else {
                assertFalse(text.contains("CountTopKReplayRows"), text)
            }
        }
        return actual
    }

    def top = "SELECT k, COUNT(*) AS c FROM count_topk_prefilter GROUP BY k ORDER BY c DESC"
    assertEquals([["first", 840000L], ["second", 630000L], ["third", 420000L]],
                 compare("${top} LIMIT 3", true))
    compare("SELECT 1, k, COUNT(*) AS c FROM count_topk_prefilter GROUP BY 1, k ORDER BY c DESC LIMIT 2 OFFSET 1", true)
    compare("SELECT k, COUNT(*) AS c FROM count_topk_prefilter WHERE id > 100 GROUP BY k ORDER BY c DESC LIMIT 3", false)
    compare("SELECT k, COUNT(*) AS c FROM count_topk_prefilter GROUP BY k ORDER BY c ASC, k LIMIT 3", false)
    compare("SELECT k, SUM(id) AS s FROM count_topk_prefilter GROUP BY k ORDER BY s DESC LIMIT 3", false)
    // Same plan shape but too few distinct values for a second scan to pay off.
    String token = UUID.randomUUID().toString()
    def lowCard = sql """/* ${token} */ SELECT low_card, COUNT(*) AS c FROM count_topk_prefilter
                         GROUP BY low_card ORDER BY c DESC LIMIT 1"""
    assertEquals([["b", 3150000L]], lowCard)
    if (singleBE) {
        String text = profiles.getProfileBySql(token, ["RowsProduced"])
        assertTrue(text.contains("CountTopKDecision: Bypass"), text)
        assertFalse((text =~ /CountTopKReplayRows: [1-9]/).find(), text)
    }
    sql "set enable_parallel_scan=false"
    compare("${top} LIMIT 3", false)
}
