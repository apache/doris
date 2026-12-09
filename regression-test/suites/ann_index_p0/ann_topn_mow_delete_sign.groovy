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
    return Http.GET("http://${context.config.feHttpAddress}/api/profile/text/?query_id=$id", false, false,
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

// MoW tables get a hidden `__DORIS_DELETE_SIGN__ = 0` filter. A segment without any delete-signed row
// must still use the ANN index for TopN, and row visibility must be applied before TopN picks its rows.
suite("ann_topn_mow_delete_sign", "nonConcurrent") {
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
    sql "set enable_profile=true;"
    sql "set profile_level=2;"
    sql "set parallel_pipeline_task_num=1;"
    sql "set enable_sql_cache=false;"
    sql "set enable_condition_cache=false;"
    sql "set ann_index_candidate_rows_percent_threshold=0;"
    sql "set ann_index_candidate_rows_threshold=0;"

    def tables = ["ann_topn_mow_delete_sign_dup": ["duplicate key(id)", ""],
                  "ann_topn_mow_delete_sign_mow":
                          ["unique key(id)", ", \"enable_unique_key_merge_on_write\"=\"true\""]]
    tables.each { name, spec ->
        sql "drop table if exists ${name}"
        sql """
            create table ${name} (
                id int not null,
                embedding array<float> not null,
                index ann_embedding(`embedding`) using ann properties(
                    "index_type"="hnsw",
                    "metric_type"="l2_distance",
                    "dim"="3"
                )
            ) ${spec[0]}
            distributed by hash(id) buckets 1
            properties("replication_num"="1"${spec[1]});
        """
        sql """
            insert into ${name} values
            (1, [0.0, 0.0, 0.0]), (2, [1.0, 0.0, 0.0]), (3, [2.0, 0.0, 0.0]),
            (4, [3.0, 0.0, 0.0]), (5, [4.0, 0.0, 0.0]), (6, [5.0, 0.0, 0.0]),
            (7, [6.0, 0.0, 0.0]), (8, [7.0, 0.0, 0.0]), (9, [8.0, 0.0, 0.0]),
            (10, [9.0, 0.0, 0.0]);
        """
    }

    // A segment with no delete-signed row: the MoW table must use the ANN index like the DUP table.
    tables.each { name, spec ->
        def token = UUID.randomUUID().toString()
        def rows = sql """
            select id, "${token}" from ${name}
            order by l2_distance_approximate(embedding, [0.0, 0.0, 0.0]) limit 2;
        """
        assertEquals([1, 2], rows.collect { it[0] })
        def profile = getProfileWithToken(token)
        def searchCnt = extractCounterValue(profile, "AnnIndexTopNSearchCnt")
        logger.info("${name}: AnnIndexTopNSearchCnt=${searchCnt}")
        assertEquals("1", searchCnt)
    }

    // Upsert id=1 far away: the old version is masked by the delete bitmap before TopN picks rows.
    sql "insert into ann_topn_mow_delete_sign_mow values (1, [100.0, 0.0, 0.0]);"
    def upserted = sql """
        select id from ann_topn_mow_delete_sign_mow
        order by l2_distance_approximate(embedding, [0.0, 0.0, 0.0]) limit 2;
    """
    assertEquals([2, 3], upserted.collect { it[0] })

    // A delete writes a delete-signed row: that segment must not use the always-true shortcut and
    // the deleted row must stay hidden.
    sql "delete from ann_topn_mow_delete_sign_mow where id = 2;"
    def deleted = sql """
        select id from ann_topn_mow_delete_sign_mow
        order by l2_distance_approximate(embedding, [0.0, 0.0, 0.0]) limit 2;
    """
    assertEquals([3, 4], deleted.collect { it[0] })

    sql "drop table if exists ann_topn_mow_delete_sign_dup"
    sql "drop table if exists ann_topn_mow_delete_sign_mow"
}
