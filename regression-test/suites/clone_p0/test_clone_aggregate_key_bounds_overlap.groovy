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

import org.apache.doris.regression.suite.ClusterOptions

// Verifies that non-MOW multi-segment OVERLAPPING rowsets with aggregated key bounds
// (`enable_aggregate_non_mow_key_bounds=true`) preserve `segments_overlap = OVERLAPPING`
// and `segments_key_bounds_aggregated` across rowset-linking paths:
//   - Tablet clone (`EngineCloneTask` -> `SnapshotManager::convert_rowset_ids` -> `add_rowset` -> `build`)
//   - Cross-config clone (src agg=true -> dst agg=false, and src agg=false -> dst agg=true)
//   - Linked schema change (`LinkedSchemaChange::process` -> `add_rowset_for_linked_schema_change` -> `build`)
// and that subsequent compaction performs proper multi-way merge so short-key range queries
// match full-scan conditional aggregation and external ground truth across all 24 hours.
suite("test_clone_aggregate_key_bounds_overlap", "docker") {
    def options = new ClusterOptions()
    options.feNum = 1
    options.beNum = 2
    options.cloudMode = false
    options.feConfigs += [
        "disable_balance=true",
        "tablet_checker_interval_ms=500",
        "tablet_schedule_interval_ms=500",
        "schedule_batch_size=1000",
        "schedule_slot_num_per_hdd_path=1000",
        "storage_high_watermark_usage_percent=99",
        "storage_flood_stage_usage_percent=99",
        "publish_topic_info_interval_ms=1000",
    ]
    options.beConfigs += [
        "report_tablet_interval_seconds=1",
        "enable_segcompaction=false",
        "enable_adaptive_write_buffer_size=false",
        "write_buffer_size=262144",
        "enable_vertical_compaction=true",
        "ordered_data_compaction_min_segment_size=104857600",
    ]

    final int TARGET_DAY = 20780
    final int SENTINEL_DAY = 20779
    final int WAVES = 4
    final int HOURS = 24
    final int ROWS_PER_HOUR_PER_WAVE = 256
    final int EXPECTED_PER_HOUR = WAVES * ROWS_PER_HOUR_PER_WAVE // 1024
    final int EXPECTED_DAY_TOTAL = HOURS * EXPECTED_PER_HOUR      // 24576

    // Build deterministic 4-wave CSV covering all 24 hours per wave so that
    // MemTable flushes multiple heavily overlapping segments in a single rowset.
    StringBuilder csvBuilder = new StringBuilder(4 * 1024 * 1024)
    String padding = "x" * 100
    for (int w = 0; w < WAVES; w++) {
        for (int h = 0; h < HOURS; h++) {
            for (int i = 0; i < ROWS_PER_HOUR_PER_WAVE; i++) {
                int minute = (int) ((i * 60) / ROWS_PER_HOUR_PER_WAVE)
                int second = (int) (((i * 3600) / ROWS_PER_HOUR_PER_WAVE) % 60)
                int micro = w * 1000 + i
                String ts = String.format("2026-11-23 %02d:%02d:%02d.%06d", h, minute, second, micro)
                long eventId = w * 100000L + h * 1000L + i
                long userId = eventId
                csvBuilder.append(TARGET_DAY).append(",")
                        .append(ts).append(",")
                        .append(userId).append(",")
                        .append(eventId).append(",")
                        .append("w").append(w).append("_h").append(h).append("_i").append(i).append("_").append(padding)
                        .append("\n")
            }
        }
    }
    final String csvPayload = csvBuilder.toString()

    docker(options) {
        sql "SET enable_sql_cache = false"
        sql "SET enable_condition_cache = false"

        def backends = sql_return_maparray("SHOW BACKENDS")
        assertEquals(2, backends.size())
        def srcBe = backends[0]
        def dstBe = backends[1]
        logger.info("Using srcBe=${srcBe.BackendId}(${srcBe.Host}:${srcBe.HttpPort}), dstBe=${dstBe.BackendId}(${dstBe.Host}:${dstBe.HttpPort})")

        sql """ALTER SYSTEM MODIFY BACKEND '${srcBe.BackendId}' SET ('tag.location' = 'src')"""
        sql """ALTER SYSTEM MODIFY BACKEND '${dstBe.BackendId}' SET ('tag.location' = 'dst')"""

        // Wait until FE creates the `normal` workload group for `src` and `dst` compute groups
        // and publishes them to both BEs.
        sql "DROP TABLE IF EXISTS _wg_probe FORCE"
        sql """
            CREATE TABLE _wg_probe (k INT)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ("replication_allocation" = "tag.location.src: 1, tag.location.dst: 1")
        """
        long wgDeadline = System.currentTimeMillis() + 60 * 1000L
        boolean wgReady = false
        while (System.currentTimeMillis() < wgDeadline) {
            try {
                sql "INSERT INTO _wg_probe VALUES (1)"
                wgReady = true
                break
            } catch (Exception e) {
                logger.info("Waiting for workload group propagation on src/dst: ${e.message}")
                sleep(1000)
            }
        }
        assertTrue(wgReady, "Timed out waiting for workload group normal on src/dst")
        sql "DROP TABLE IF EXISTS _wg_probe FORCE"

        def setSingleBeConfig = { def be, String key, Object val ->
            def (code, out, err) = curl("POST",
                    "http://${be.Host}:${be.HttpPort}/api/update_config?${key}=${val}")
            assertEquals(0, code)
            assertTrue(out.contains("OK"), "Failed to set ${key}=${val} on BE ${be.BackendId}: ${out}")
        }

        def setBeAggConfigs = { boolean srcEnabled, boolean dstEnabled ->
            setSingleBeConfig(srcBe, "enable_aggregate_non_mow_key_bounds", srcEnabled)
            setSingleBeConfig(dstBe, "enable_aggregate_non_mow_key_bounds", dstEnabled)
            logger.info("Set enable_aggregate_non_mow_key_bounds: src=${srcEnabled}, dst=${dstEnabled}")
        }

        def getTabletInfo = { String tbl ->
            def tablets = sql_return_maparray("SHOW TABLETS FROM ${tbl}")
            assertEquals(1, tablets.size())
            return tablets[0]
        }

        def fetchHeader = { def be, String tabletId ->
            def (code, out, err) = curl("GET",
                    "http://${be.Host}:${be.HttpPort}/api/meta/header/${tabletId}",
                    null, 10, context.config.feHttpUser, context.config.feHttpPassword, 10)
            assertEquals(0, code, "GET /api/meta/header/${tabletId} failed: ${err}")
            return parseJson(out)
        }

        def fetchCompactionShow = { def be, String tabletId ->
            def (code, out, err) = be_show_tablet_status(be.Host, be.HttpPort.toString(), tabletId)
            assertEquals(0, code, "GET /api/compaction/show failed: ${err}")
            return parseJson(out)
        }

        def summarizeRowset = { def rsMeta ->
            def kb = rsMeta.segments_key_bounds ?: []
            return [
                rowset_id                     : rsMeta.rowset_id_v2 ?: rsMeta.rowset_id,
                version                       : "[${rsMeta.start_version}-${rsMeta.end_version}]",
                start_version                 : rsMeta.start_version as long,
                end_version                   : rsMeta.end_version as long,
                num_segments                  : rsMeta.num_segments as int,
                num_rows                      : rsMeta.num_rows as long,
                segments_overlap              : rsMeta.segments_overlap_pb ?: rsMeta.segments_overlap,
                segments_key_bounds_size      : kb.size(),
                segments_key_bounds_aggregated: (rsMeta.segments_key_bounds_aggregated ?: false) as boolean,
                segments_key_bounds_truncated : (rsMeta.segments_key_bounds_truncated ?: false) as boolean,
            ]
        }

        def logTabletMeta = { String tag, def be, String tabletId ->
            def header = fetchHeader(be, tabletId)
            def compShow = fetchCompactionShow(be, tabletId)
            def summaries = (header.rs_metas ?: []).collect { summarizeRowset(it) }
            logger.info("[META][${tag}] tablet=${tabletId}, schema_hash=${header.schema_hash}, backend=${be.BackendId}(${be.Host}), " +
                    "cumulative_point=${compShow['cumulative point']}, compShow_rowsets=${compShow['rowsets']}, " +
                    "rowsets=${summaries}")
            return [header: header, compShow: compShow, summaries: summaries]
        }

        def waitCompactionDone = { String tag, def be, String tabletId, long expectedEndVersion, int timeoutSec = 120 ->
            long deadline = System.currentTimeMillis() + timeoutSec * 1000L
            def lastStatus = null
            while (System.currentTimeMillis() < deadline) {
                def (code, out, err) = be_get_compaction_status(be.Host, be.HttpPort.toString(), tabletId)
                assertEquals(0, code, "[COMPACT][${tag}] GET /api/compaction/run_status failed on tablet=${tabletId}, be=${be.BackendId}: ${err}")
                def st = parseJson(out)
                lastStatus = st
                String stStatus = st?.status?.toString()?.toLowerCase()
                assertEquals("success", stStatus,
                        "[COMPACT][${tag}] compaction status returned non-success on tablet=${tabletId}, be=${be.BackendId}: ${out}")
                assertTrue(st instanceof Map && st.containsKey("run_status") && (st.run_status instanceof Boolean),
                        "[COMPACT][${tag}] compaction status missing explicit boolean run_status on tablet=${tabletId}, be=${be.BackendId}: ${out}")
                if (!st.run_status) {
                    def header = fetchHeader(be, tabletId)
                    def activeRowsets = (header.rs_metas ?: []).collect { summarizeRowset(it) }
                    boolean hasCompacted = activeRowsets.any {
                        (it.start_version as long) == 0L && (it.end_version as long) == expectedEndVersion
                    }
                    boolean hasUncompactedTail = activeRowsets.any {
                        (it.start_version as long) == expectedEndVersion && (it.end_version as long) == expectedEndVersion
                    }
                    assertTrue(hasCompacted && !hasUncompactedTail,
                            "[COMPACT][${tag}] compaction stopped (run_status=false) without producing active [0-${expectedEndVersion}] " +
                                    "on tablet=${tabletId}, be=${be.BackendId}: lastStatus=${lastStatus}, activeRowsets=${activeRowsets}")
                    return [status: st, activeRowsets: activeRowsets]
                }
                sleep(500)
            }
            def header = fetchHeader(be, tabletId)
            def activeRowsets = (header.rs_metas ?: []).collect { summarizeRowset(it) }
            throw new IllegalStateException(
                    "[COMPACT][${tag}] timeout waiting for active [0-${expectedEndVersion}] on tablet=${tabletId}, " +
                            "be=${be.BackendId}: lastStatus=${lastStatus}, activeRowsets=${activeRowsets}")
        }

        def triggerFullCompaction = { String tag, def be, String tabletId, long expectedEndVersion ->
            def (code, out, err) = be_run_full_compaction(be.Host, be.HttpPort.toString(), tabletId)
            logger.info("[COMPACT][${tag}] trigger full compaction tablet=${tabletId} on be=${be.BackendId}: code=${code}, out=${out}")
            assertEquals(0, code, "[COMPACT][${tag}] POST /api/compaction/run failed on tablet=${tabletId}, be=${be.BackendId}: ${err}")
            def resp = parseJson(out)
            String respStatus = resp?.status?.toString()?.toLowerCase()
            assertEquals("success", respStatus,
                    "[COMPACT][${tag}] full compaction trigger returned non-success on tablet=${tabletId}, be=${be.BackendId}: ${out}")
            def done = waitCompactionDone(tag, be, tabletId, expectedEndVersion)
            logger.info("[COMPACT][${tag}] verified active [0-${expectedEndVersion}]: status=${done.status}, activeRowsets=${done.activeRowsets}")
            return done
        }

        def createAndLoadMultiSegmentTable = { String tbl, boolean srcAgg, boolean dstAgg, boolean lightSchemaChange = true ->
            setBeAggConfigs(srcAgg, dstAgg)
            sql "DROP TABLE IF EXISTS ${tbl} FORCE"
            sql """
                CREATE TABLE ${tbl} (
                    `day` INT NOT NULL,
                    `time` DATETIMEV2(6) NOT NULL,
                    `user_id` BIGINT NOT NULL,
                    `event_id` BIGINT NOT NULL,
                    `payload` VARCHAR(256)
                )
                DUPLICATE KEY(`day`, `time`)
                DISTRIBUTED BY HASH(`user_id`) BUCKETS 1
                PROPERTIES (
                    "replication_allocation" = "tag.location.src: 1",
                    "disable_auto_compaction" = "true",
                    "light_schema_change" = "${lightSchemaChange}"
                )
            """
            // Create a small base rowset [0-3] with 2 sentinel rows (day=20779) so that
            // [4-4] holds the multi-segment overlapping load, matching [0-3] + [4-4] -> [0-4].
            sql """INSERT INTO ${tbl} VALUES (${SENTINEL_DAY}, '2026-11-22 00:00:00.000000', -1, -1, 'sentinel_1')"""
            sql """INSERT INTO ${tbl} VALUES (${SENTINEL_DAY}, '2026-11-22 00:00:01.000000', -2, -2, 'sentinel_2')"""
            def t0 = getTabletInfo(tbl)
            assertEquals(srcBe.BackendId.toString(), t0.BackendId.toString())
            triggerFullCompaction("${tbl}_init_base", srcBe, t0.TabletId.toString(), 3L)

            streamLoad {
                table tbl
                set "column_separator", ","
                set "columns", "day, time, user_id, event_id, payload"
                inputText csvPayload
                time 60000
                check { result, exception, startTime, endTime ->
                    if (exception != null) {
                        throw exception
                    }
                    def json = parseJson(result)
                    assertEquals("success", json.Status.toLowerCase())
                    assertEquals(EXPECTED_DAY_TOTAL, json.NumberTotalRows as int)
                    assertEquals(0, json.NumberFilteredRows as int)
                }
            }
            sql "SYNC"

            def metaBefore = logTabletMeta("${tbl}_before", srcBe, t0.TabletId.toString())
            def rs4 = metaBefore.summaries.find { it.start_version == 4L && it.end_version == 4L }
            assertNotNull(rs4, "Expected [4-4] rowset in ${tbl}: ${metaBefore.summaries}")
            assertTrue(rs4.num_segments >= 3, "Expected multi-segment rowset (>=3 segments) in ${tbl}, got ${rs4}")
            assertEquals(EXPECTED_DAY_TOTAL as long, rs4.num_rows)
            assertEquals("OVERLAPPING", rs4.segments_overlap.toString())
            assertEquals(srcAgg, rs4.segments_key_bounds_aggregated)
            if (srcAgg) {
                assertEquals(1, rs4.segments_key_bounds_size)
            } else {
                assertEquals(rs4.num_segments, rs4.segments_key_bounds_size)
            }
            return [tabletId: t0.TabletId.toString(), metaBefore: metaBefore, rs4Before: rs4]
        }

        def cloneTableToDst = { String tbl, long expectedVersion ->
            sql """ALTER TABLE ${tbl} MODIFY PARTITION (*) SET ("replication_allocation" = "tag.location.dst: 1")"""
            sql """ALTER TABLE ${tbl} SET ("default.replication_allocation" = "tag.location.dst: 1")"""
            long deadline = System.currentTimeMillis() + 120 * 1000L
            def dstTablet = null
            while (System.currentTimeMillis() < deadline) {
                def tablets = sql_return_maparray("SHOW TABLETS FROM ${tbl}")
                if (tablets.size() == 1 &&
                        tablets[0].BackendId.toString() == dstBe.BackendId.toString() &&
                        tablets[0].State.toString() == "NORMAL" &&
                        (tablets[0].Version as long) == expectedVersion) {
                    dstTablet = tablets[0]
                    break
                }
                sleep(500)
            }
            assertNotNull(dstTablet, "Timed out waiting for ${tbl} clone migration to dstBe ${dstBe.BackendId}")
            return dstTablet
        }

        def waitAlterColumnFinish = { String tbl, int timeoutSec = 120 ->
            long deadline = System.currentTimeMillis() + timeoutSec * 1000L
            while (System.currentTimeMillis() < deadline) {
                def rows = sql_return_maparray("SHOW ALTER TABLE COLUMN WHERE TableName = '${tbl}' ORDER BY CreateTime DESC LIMIT 1")
                if (!rows.isEmpty()) {
                    String state = rows[0].State.toString()
                    if (state == "FINISHED") {
                        return
                    }
                    if (state == "CANCELLED") {
                        throw new IllegalStateException("ALTER TABLE COLUMN cancelled for ${tbl}: ${rows[0]}")
                    }
                }
                sleep(500)
            }
            throw new IllegalStateException("Timeout waiting for ALTER TABLE COLUMN on ${tbl}")
        }

        def verifyAllHours = { String tbl, String stageTag ->
            def totalDayCount = sql("SELECT COUNT(*) FROM ${tbl} WHERE `day` = ${TARGET_DAY}")[0][0] as long
            def totalAllCount = sql("SELECT COUNT(*) FROM ${tbl}")[0][0] as long
            assertEquals(EXPECTED_DAY_TOTAL as long, totalDayCount,
                    "[QUERY][${stageTag}] unexpected totalDay count for ${tbl}")
            assertEquals((EXPECTED_DAY_TOTAL + 2) as long, totalAllCount,
                    "[QUERY][${stageTag}] unexpected totalAll count for ${tbl}")
            List<Map> mismatches = []
            for (int h = 0; h < HOURS; h++) {
                String startTs = String.format("2026-11-23 %02d:00:00", h)
                String endTs = (h < 23) ? String.format("2026-11-23 %02d:00:00", h + 1) : "2026-11-24 00:00:00"
                long cntA = sql("SELECT COUNT(*) FROM ${tbl} WHERE `day` = ${TARGET_DAY} AND `time` >= '${startTs}' AND `time` < '${endTs}'")[0][0] as long
                long cntB = sql("SELECT SUM(CASE WHEN `day` = ${TARGET_DAY} AND `time` >= '${startTs}' AND `time` < '${endTs}' THEN 1 ELSE 0 END) FROM ${tbl}")[0][0] as long
                if (cntA != cntB || cntA != EXPECTED_PER_HOUR || cntB != EXPECTED_PER_HOUR) {
                    mismatches.add([hour: h, queryA: cntA, queryB: cntB, expected: EXPECTED_PER_HOUR])
                }
            }
            logger.info("[QUERY][${stageTag}] totalAll=${totalAllCount}, totalDay=${totalDayCount}, mismatchedHours=${mismatches.size()}/24")
            if (!mismatches.isEmpty()) {
                logger.info("[MISMATCH][${stageTag}] sample=${mismatches.take(5)}")
            }
            return [totalAll: totalAllCount, totalDay: totalDayCount, mismatches: mismatches]
        }

        List<String> failures = []

        // =========================================================================
        // Case A (Control): agg=true, NO Clone, Compaction on srcBe
        // =========================================================================
        logger.info("================ CASE A: agg=true, no clone, compact ================")
        String tblA = "test_clone_overlap_case_a"
        def infoA = createAndLoadMultiSegmentTable(tblA, true, true)
        triggerFullCompaction("CaseA", srcBe, infoA.tabletId, 4L)
        logTabletMeta("CaseA_after_compact", srcBe, infoA.tabletId)
        def resA = verifyAllHours(tblA, "CaseA_after_compact")
        assertEquals(0, resA.mismatches.size(), "Case A must have 0 mismatches")

        // =========================================================================
        // Case B (Control): agg=false, Clone src -> dst, Compaction on dstBe
        // =========================================================================
        logger.info("================ CASE B: agg=false, clone, compact ================")
        String tblB = "test_clone_overlap_case_b"
        def infoB = createAndLoadMultiSegmentTable(tblB, false, false)
        cloneTableToDst(tblB, 4L)
        def metaBAfterClone = logTabletMeta("CaseB_after_clone", dstBe, infoB.tabletId)
        def rs4B = metaBAfterClone.summaries.find { it.start_version == 4L && it.end_version == 4L }
        assertEquals("OVERLAPPING", rs4B.segments_overlap.toString())
        assertFalse(rs4B.segments_key_bounds_aggregated)
        assertEquals(rs4B.num_segments, rs4B.segments_key_bounds_size)
        triggerFullCompaction("CaseB", dstBe, infoB.tabletId, 4L)
        def resB = verifyAllHours(tblB, "CaseB_after_compact")
        assertEquals(0, resB.mismatches.size(), "Case B must have 0 mismatches")

        // =========================================================================
        // Case C: agg=true, Clone src -> dst, NO Compaction
        // =========================================================================
        logger.info("================ CASE C: agg=true, clone, no compact ================")
        String tblC = "test_clone_overlap_case_c"
        def infoC = createAndLoadMultiSegmentTable(tblC, true, true)
        cloneTableToDst(tblC, 4L)
        def metaC = logTabletMeta("CaseC_after_clone", dstBe, infoC.tabletId)
        def rs4C = metaC.summaries.find { it.start_version == 4L && it.end_version == 4L }
        if (rs4C.segments_overlap.toString() != "OVERLAPPING") {
            failures.add("Case C: overlap=${rs4C.segments_overlap} (expected OVERLAPPING)")
        }
        if (!rs4C.segments_key_bounds_aggregated || rs4C.segments_key_bounds_size != 1) {
            failures.add("Case C: aggregated=${rs4C.segments_key_bounds_aggregated}, bounds=${rs4C.segments_key_bounds_size}")
        }
        def resC = verifyAllHours(tblC, "CaseC_after_clone_no_compact")
        assertEquals(0, resC.mismatches.size())

        // =========================================================================
        // Case D: agg=true, Clone src -> dst, Compaction on dstBe (Primary bug path)
        // =========================================================================
        logger.info("================ CASE D: agg=true, clone, compact ================")
        String tblD = "test_clone_overlap_case_d"
        def infoD = createAndLoadMultiSegmentTable(tblD, true, true)
        cloneTableToDst(tblD, 4L)
        def metaDAfterClone = logTabletMeta("CaseD_after_clone", dstBe, infoD.tabletId)
        def rs4D = metaDAfterClone.summaries.find { it.start_version == 4L && it.end_version == 4L }
        if (rs4D.segments_overlap.toString() != "OVERLAPPING") {
            failures.add("Case D: overlap=${rs4D.segments_overlap} (expected OVERLAPPING)")
        }
        triggerFullCompaction("CaseD", dstBe, infoD.tabletId, 4L)
        logTabletMeta("CaseD_after_compact", dstBe, infoD.tabletId)
        def resD = verifyAllHours(tblD, "CaseD_after_compact")
        if (!resD.mismatches.isEmpty()) {
            failures.add("Case D: mismatchedHours=${resD.mismatches.size()}/24")
        }

        // =========================================================================
        // Case E: Cross-config Clone (src agg=true -> dst agg=false), Compaction
        // =========================================================================
        logger.info("================ CASE E: cross-config src agg=true -> dst agg=false ================")
        String tblE = "test_clone_overlap_case_e"
        def infoE = createAndLoadMultiSegmentTable(tblE, true, false)
        cloneTableToDst(tblE, 4L)
        def metaEAfterClone = logTabletMeta("CaseE_after_clone", dstBe, infoE.tabletId)
        def rs4E = metaEAfterClone.summaries.find { it.start_version == 4L && it.end_version == 4L }
        if (rs4E.segments_overlap.toString() != "OVERLAPPING") {
            failures.add("Case E: overlap=${rs4E.segments_overlap} (expected OVERLAPPING)")
        }
        if (!rs4E.segments_key_bounds_aggregated || rs4E.segments_key_bounds_size != 1) {
            failures.add("Case E: aggregated=${rs4E.segments_key_bounds_aggregated} (expected true), bounds=${rs4E.segments_key_bounds_size}")
        }
        triggerFullCompaction("CaseE", dstBe, infoE.tabletId, 4L)
        logTabletMeta("CaseE_after_compact", dstBe, infoE.tabletId)
        def resE = verifyAllHours(tblE, "CaseE_after_compact")
        if (!resE.mismatches.isEmpty()) {
            failures.add("Case E: mismatchedHours=${resE.mismatches.size()}/24")
        }

        // =========================================================================
        // Case F: Reverse cross-config Clone (src agg=false -> dst agg=true), Compaction
        // =========================================================================
        logger.info("================ CASE F: cross-config src agg=false -> dst agg=true ================")
        String tblF = "test_clone_overlap_case_f"
        def infoF = createAndLoadMultiSegmentTable(tblF, false, true)
        cloneTableToDst(tblF, 4L)
        def metaFAfterClone = logTabletMeta("CaseF_after_clone", dstBe, infoF.tabletId)
        def rs4F = metaFAfterClone.summaries.find { it.start_version == 4L && it.end_version == 4L }
        if (rs4F.segments_overlap.toString() != "OVERLAPPING") {
            failures.add("Case F: overlap=${rs4F.segments_overlap} (expected OVERLAPPING)")
        }
        if (!rs4F.segments_key_bounds_aggregated || rs4F.segments_key_bounds_size != 1) {
            failures.add("Case F: aggregated=${rs4F.segments_key_bounds_aggregated} (expected true), bounds=${rs4F.segments_key_bounds_size}")
        }
        triggerFullCompaction("CaseF", dstBe, infoF.tabletId, 4L)
        logTabletMeta("CaseF_after_compact", dstBe, infoF.tabletId)
        def resF = verifyAllHours(tblF, "CaseF_after_compact")
        if (!resF.mismatches.isEmpty()) {
            failures.add("Case F: mismatchedHours=${resF.mismatches.size()}/24")
        }

        // =========================================================================
        // Case G: Linked Schema Change (light_schema_change=false, agg=true), Compaction
        // =========================================================================
        logger.info("================ CASE G: linked schema change (agg=true) + compact ================")
        String tblG = "test_clone_overlap_case_g_linked_sc"
        createAndLoadMultiSegmentTable(tblG, true, true, false)
        sql """ALTER TABLE ${tblG} ADD COLUMN extra_col INT DEFAULT "0" """
        waitAlterColumnFinish(tblG)
        def newTabletG = getTabletInfo(tblG)
        def metaGAfterSc = logTabletMeta("CaseG_after_linked_sc", srcBe, newTabletG.TabletId.toString())
        def rs4G = metaGAfterSc.summaries.find { it.start_version == 4L && it.end_version == 4L }
        assertNotNull(rs4G, "Expected [4-4] rowset after linked schema change: ${metaGAfterSc.summaries}")
        if (rs4G.segments_overlap.toString() != "OVERLAPPING") {
            failures.add("Case G (linked SC): overlap=${rs4G.segments_overlap} (expected OVERLAPPING)")
        }
        if (!rs4G.segments_key_bounds_aggregated || rs4G.segments_key_bounds_size != 1) {
            failures.add("Case G (linked SC): aggregated=${rs4G.segments_key_bounds_aggregated}, bounds=${rs4G.segments_key_bounds_size}")
        }
        triggerFullCompaction("CaseG_linked_sc", srcBe, newTabletG.TabletId.toString(), 4L)
        logTabletMeta("CaseG_after_compact", srcBe, newTabletG.TabletId.toString())
        def resG = verifyAllHours(tblG, "CaseG_after_compact")
        if (!resG.mismatches.isEmpty()) {
            failures.add("Case G (linked SC): mismatchedHours=${resG.mismatches.size()}/24")
        }

        // Restore default BE configs
        setBeAggConfigs(true, true)

        assertTrue(failures.isEmpty(), "Key bounds overlap regressions detected: ${failures}")
    }
}
