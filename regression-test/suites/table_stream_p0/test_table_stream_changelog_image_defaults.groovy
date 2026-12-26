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

suite("test_table_stream_changelog_image_defaults", "nonConcurrent") {
    sql "DROP STREAM IF EXISTS image_defaults_null_delta"
    sql "DROP STREAM IF EXISTS image_defaults_delta"
    sql "DROP TABLE IF EXISTS image_defaults"
    sql """CREATE TABLE image_defaults (k INT NOT NULL, v INT NULL)
           UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
           PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                       "changelog.enable"="true", "changelog.need_historical_value"="true",
                       "disable_auto_compaction"="true")"""
    sql "INSERT INTO image_defaults VALUES (1,10), (2,NULL), (4,40)"
    // Both deletes have a NULL SQL predecessor TSO. Only key 6 has a live, same-transaction BEFORE.
    sql "BEGIN"
    sql "INSERT INTO image_defaults SELECT 6, CAST(NULL AS INT)"
    sql """INSERT INTO image_defaults(k, v, __DORIS_DELETE_SIGN__)
           SELECT 6, CAST(NULL AS INT), 1 UNION ALL SELECT 7, CAST(NULL AS INT), 1"""
    sql "COMMIT"
    def initialKeys = sql "SELECT k FROM image_defaults ORDER BY k"
    sql """CREATE STREAM image_defaults_delta ON TABLE image_defaults
           PROPERTIES ("type"="min_delta", "show_initial_rows"="false")"""
    // One segment contains an update with a live all-NULL predecessor and a new insert.
    sql "INSERT INTO image_defaults VALUES (1,10), (2,NULL), (3,30), (4,41)"
    sql "ALTER TABLE image_defaults ADD COLUMN region VARCHAR(16) NULL DEFAULT 'CN'"
    awaitUntil(60) { sql("DESC image_defaults").any { it[0] == "region" } }
    sql "INSERT INTO image_defaults VALUES (5,NULL,NULL), (4,41,NULL)"
    def nullKeys = sql "SELECT k FROM image_defaults WHERE region IS NULL ORDER BY k"
    sql """CREATE STREAM image_defaults_null_delta ON TABLE image_defaults
           PROPERTIES ("type"="min_delta", "show_initial_rows"="false")"""
    sql "INSERT INTO image_defaults VALUES (5,NULL,NULL), (4,42,'US')"

    def checkImages = { stage ->
        "qt_images_${stage}" """SELECT k, v, region, __DORIS_CHANGELOG_BEFORE_v__,
                                       __DORIS_CHANGELOG_BEFORE_region__
                                FROM changelog("table"="image_defaults")
                                ORDER BY k, __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__"""
        "qt_missing_before_${stage}" """SELECT k, COUNT(*) FROM changelog("table"="image_defaults")
                WHERE __DORIS_CHANGELOG_BEFORE_region__ IS NULL GROUP BY k ORDER BY k"""
        "qt_default_before_${stage}" """SELECT k, COUNT(*) FROM changelog("table"="image_defaults")
                WHERE __DORIS_CHANGELOG_BEFORE_region__='CN' GROUP BY k ORDER BY k"""
        "qt_delete_before_${stage}" """SELECT k, __DORIS_CHANGELOG_BEFORE_region__
                FROM changelog("table"="image_defaults")
                WHERE __DORIS_CHANGELOG_OP__=2 AND __DORIS_CHANGELOG_PREV_COMMIT_TSO__ IS NULL ORDER BY k"""
        "qt_public_predecessor_${stage}" """SELECT COUNT(*), COUNT(__DORIS_CHANGELOG_PREV_COMMIT_TSO__),
                       MAX(__DORIS_CHANGELOG_PREV_COMMIT_TSO__)
                FROM changelog("table"="image_defaults") WHERE k IN (6,7)"""
        "qt_detail_predecessor_${stage}" """SELECT COUNT(*), COUNT(__DORIS_CHANGELOG_PREV_COMMIT_TSO__)
                FROM image_defaults@incr("incrementType"="DETAIL") WHERE k IN (6,7)"""
        // Keys 1 and 2 are no-ops. Key 4 changed, and keys 3 and 5 were inserted.
        "qt_delta_${stage}" """SELECT k, v, region, __DORIS_STREAM_CHANGE_TYPE_COL__
                FROM image_defaults_delta ORDER BY k, __DORIS_STREAM_CHANGE_TYPE_COL__"""
        "qt_all_null_update_${stage}" """SELECT k, __DORIS_STREAM_CHANGE_TYPE_COL__ FROM image_defaults_null_delta WHERE k=5 ORDER BY k, __DORIS_STREAM_CHANGE_TYPE_COL__"""
        // Keep the predicate column even when the snapshot projects only keys.
        assertEquals(initialKeys, sql("SELECT k FROM image_defaults_delta@snapshot() WHERE region='CN' ORDER BY k"))
        assertEquals(nullKeys, sql("SELECT k FROM image_defaults_null_delta@snapshot() WHERE region IS NULL ORDER BY k"))
        "qt_snapshot_${stage}" """SELECT k, v, region FROM image_defaults_delta@snapshot() ORDER BY k"""
    }
    checkImages("unmerged")
    if (!isCloudMode()) {
        def tablet = sql_return_maparray("SHOW TABLETS FROM image_defaults").find { it.IsChangelog == "true" }
        assertNotNull(tablet)
        setBeConfigTemporary([changelog_compaction_goal_size_mbytes: 0,
                              changelog_compaction_file_count_threshold: 2,
                              changelog_compaction_wait_timesec_after_visible: 0]) {
            trigger_and_wait_compaction("image_defaults", "cumulative", 120, [] as String[], [tablet.TabletId])
        }
        // A rewrite of all fourteen input rows proves the output spans the ADD COLUMN.
        def (code, body, err) = curl("GET", tablet.MetaUrl)
        assertEquals(0, code)
        assertTrue(parseJson(body.trim()).rs_metas.any {
            it.start_version.toString().toLong() < it.end_version.toString().toLong()
                    && it.num_rows.toString().toLong() == 14
        })
        checkImages("merged")
        // This default has to be derived from the predecessor stored by compaction.
        sql "ALTER TABLE image_defaults ADD COLUMN stamp INT NULL DEFAULT '7'"
        awaitUntil(60) { sql("DESC image_defaults").any { it[0] == "stamp" } }
        qt_post_compaction_default """SELECT k, __DORIS_CHANGELOG_BEFORE_stamp__
                FROM changelog("table"="image_defaults") WHERE __DORIS_CHANGELOG_OP__=2 ORDER BY k"""
    }
}
