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

import groovy.json.JsonSlurper
import org.apache.doris.regression.util.Http

def getProfileList = {
    return Http.GET("http://${context.config.feHttpAddress}/rest/v1/query_profile", false, false,
            context.config.feHttpUser, context.config.feHttpPassword)
}

def getProfile = { id ->
    return Http.opsGet("http://${context.config.feHttpAddress}/api/profile/text/?query_id=$id", false, false,
                context.config.feHttpUser, context.config.feHttpPassword)
}

def extractCounterValue = { String profileText, String counterName ->
    for (def line : profileText.split("\n")) {
        if (line.contains(counterName + ":")) {
            def m = (line =~ /${java.util.regex.Pattern.quote(counterName)}:\s*([0-9]+(?:\.[0-9]+)?)/)
            if (m.find()) {
                return m.group(1)
            }
        }
    }
    return null
}

suite("ann_topn_small_candidate_fallback", "nonConcurrent") {
    def getProfileWithToken = { token ->
        String profileId = ""
        int attempts = 0
        while (attempts < 10 && (profileId == null || profileId == "")) {
            List profileData = new JsonSlurper().parseText(getProfileList()).data.rows
            for (def profileItem in profileData) {
                if (profileItem["Sql Statement"].toString().contains(token)) {
                    profileId = profileItem["Profile ID"].toString()
                    break
                }
            }
            if (profileId == null || profileId == "") {
                Thread.sleep(300)
            }
            attempts++
        }
        assertTrue(profileId != null && profileId != "")
        Thread.sleep(800)
        return getProfile(profileId).toString()
    }

    sql "unset variable all;"
    sql "set enable_common_expr_pushdown=true;"
    sql "set experimental_enable_virtual_slot_for_cse=true;"
    sql "set enable_no_need_read_data_opt=true;"
    sql "set enable_profile=true;"
    sql "set profile_level=2;"
    sql "set parallel_pipeline_task_num=1;"
    sql "set enable_sql_cache=false;"
    sql "set enable_condition_cache=false;"
    sql "set enable_ann_index_result_cache=false;"

    sql "drop table if exists ann_topn_small_candidate_fallback"
    sql """
        create table ann_topn_small_candidate_fallback (
            id int not null,
            embedding array<float> not null,
            comment string not null,
            index idx_comment(`comment`) using inverted properties("parser" = "english"),
            index ann_embedding(`embedding`) using ann properties(
                "index_type"="hnsw",
                "metric_type"="l2_distance",
                "dim"="3"
            )
        ) duplicate key(id)
        distributed by hash(id) buckets 1
        properties("replication_num"="1");
    """

    sql """
        insert into ann_topn_small_candidate_fallback values
        (1, [0.0, 0.0, 0.0], 'small candidate'),
        (2, [0.2, 0.0, 0.0], 'small candidate'),
        (3, [0.4, 0.0, 0.0], 'small candidate'),
        (4, [10.0, 0.0, 0.0], 'large candidate'),
        (5, [11.0, 0.0, 0.0], 'large candidate'),
        (6, [12.0, 0.0, 0.0], 'large candidate'),
        (7, [13.0, 0.0, 0.0], 'large candidate'),
        (8, [14.0, 0.0, 0.0], 'large candidate'),
        (9, [15.0, 0.0, 0.0], 'large candidate'),
        (10, [16.0, 0.0, 0.0], 'large candidate');
    """

    // The default budget covers all three candidates, even at 30% of this segment.
    def tokenFallback = UUID.randomUUID().toString()
    def fallbackRows = sql """
        select id, "${tokenFallback}"
        from ann_topn_small_candidate_fallback
        where comment match_any 'small'
        order by l2_distance_approximate(embedding, [0.0, 0.0, 0.0])
        limit 2;
    """
    assertEquals([1, 2], fallbackRows.collect { it[0] })
    def fallbackProfile = getProfileWithToken(tokenFallback)
    def smallCandidateFallbackCnt =
            extractCounterValue(fallbackProfile, "AnnIndexTopNFallbackBySmallCandidateCnt")
    def smallCandidateRows =
            extractCounterValue(fallbackProfile, "AnnIndexTopNFallbackSmallCandidateRows")
    logger.info("small candidate fallback count=${smallCandidateFallbackCnt}, rows=${smallCandidateRows}")
    assertEquals("1", smallCandidateFallbackCnt)
    assertEquals("3", smallCandidateRows)

    // The range predicate starts with all ten vectors.
    sql "set ann_index_max_distance_computations=30;"
    def tokenRangeFallback = UUID.randomUUID().toString()
    def rangeRows = sql """
        select id, "${tokenRangeFallback}"
        from ann_topn_small_candidate_fallback
        where l2_distance_approximate(embedding, [0.0, 0.0, 0.0]) < 1.0
        order by id;
    """
    assertEquals([1, 2, 3], rangeRows.collect { it[0] })
    def rangeFallbackProfile = getProfileWithToken(tokenRangeFallback)
    def rangeSmallCandidateFallbackCnt =
            extractCounterValue(rangeFallbackProfile, "AnnIndexRangeFallbackBySmallCandidateCnt")
    def rangeSmallCandidateRows =
            extractCounterValue(rangeFallbackProfile, "AnnIndexRangeFallbackSmallCandidateRows")
    logger.info("range small candidate fallback count=${rangeSmallCandidateFallbackCnt}, " +
            "rows=${rangeSmallCandidateRows}")
    assertEquals("1", rangeSmallCandidateFallbackCnt)
    assertEquals("10", rangeSmallCandidateRows)

    try {
        GetDebugPoint().enableDebugPointForAllBEs(
                "segment_iterator._read_columns_by_index", [column_name: "embedding"])

        // Three candidates at dimension 3 fit exactly in a budget of 9.
        sql "set ann_index_max_distance_computations=9;"
        test {
            sql """
                select id
                from ann_topn_small_candidate_fallback
                where comment match_any 'small'
                order by l2_distance_approximate(embedding, [0.0, 0.0, 0.0])
                limit 2;
            """
            exception "does not need to read data"
        }

        sql "set ann_index_max_distance_computations=30;"
        test {
            sql """
                select id
                from ann_topn_small_candidate_fallback
                where l2_distance_approximate(embedding, [0.0, 0.0, 0.0]) < 1.0
                order by id;
            """
            exception "does not need to read data"
        }

        // One below each boundary must keep the index-only path, as must a zero budget.
        for (def budget : [8, 0]) {
            sql "set ann_index_max_distance_computations=${budget};"
            sql """
                select id
                from ann_topn_small_candidate_fallback
                where comment match_any 'small'
                order by l2_distance_approximate(embedding, [0.0, 0.0, 0.0])
                limit 2;
            """
        }
        for (def budget : [29, 0]) {
            sql "set ann_index_max_distance_computations=${budget};"
            sql """
                select id
                from ann_topn_small_candidate_fallback
                where l2_distance_approximate(embedding, [0.0, 0.0, 0.0]) < 1.0
                order by id;
            """
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs("segment_iterator._read_columns_by_index")
    }

    test {
        sql "set ann_index_max_distance_computations=-1;"
        exception "ann_index_max_distance_computations should be greater than or equal to 0"
    }
}
