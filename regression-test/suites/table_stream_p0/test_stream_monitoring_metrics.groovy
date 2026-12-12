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
import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_stream_monitoring_metrics", "nonConcurrent") {
    // Cloud mode monitoring is covered by cloud_p0/table_stream/test_cloud_stream_monitoring_metrics.groovy.
    if (isCloudMode()) {
        return
    }

    sql "DROP STREAM IF EXISTS stream_mon_s"
    sql "DROP STREAM IF EXISTS stream_mon_init_s"
    sql "DROP STREAM IF EXISTS stream_mon_ttl_s"
    sql "DROP TABLE IF EXISTS stream_mon_base"
    sql "DROP TABLE IF EXISTS stream_mon_sink"
    sql "DROP TABLE IF EXISTS stream_mon_ttl_base"

    sql """
        CREATE TABLE stream_mon_base (
            k1 INT,
            v1 VARCHAR(32)
        ) DUPLICATE KEY(k1)
        PARTITION BY RANGE(k1) (
            PARTITION p1 VALUES LESS THAN (100),
            PARTITION p2 VALUES LESS THAN (200)
        )
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        )
    """
    sql """
        CREATE TABLE stream_mon_sink (
            k1 INT,
            v1 VARCHAR(32)
        ) DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE STREAM stream_mon_s ON TABLE stream_mon_base
        PROPERTIES ("show_initial_rows" = "false")
    """

    sql """
        CREATE TABLE stream_mon_ttl_base (
            k1 INT,
            v1 VARCHAR(32)
        ) DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true",
            "changelog.ttl_seconds" = "2"
        )
    """

    String masterMetricsUrl = "http://${getMasterIp()}:${getMasterPort()}/metrics"

    def fetchStreamMetrics = { String streamId ->
        Map<String, Double> found = [:]
        String idFragment = "stream_id=\"${streamId}\""
        for (String line : Http.GET(masterMetricsUrl, false, false).readLines()) {
            if ((line.startsWith("doris_fe_stream_pending_age_seconds{")
                    || line.startsWith("doris_fe_stream_can_resume{"))
                    && line.contains(idFragment)) {
                int split = line.lastIndexOf(' ')
                String metric = line.substring(0, line.indexOf('{'))
                found.put(metric, Double.parseDouble(line.substring(split + 1)))
            }
        }
        return found
    }

    def queryConsumption = { String streamName ->
        return sql_return_maparray("""
            SELECT STREAM_ID, UNIT, PENDING_AGE_SECONDS, CAN_RESUME, UNRESUMABLE_REASON
            FROM information_schema.table_stream_consumption
            WHERE DB_NAME = '${context.dbName}' AND STREAM_NAME = '${streamName}'
            ORDER BY UNIT
        """)
    }

    // 1. Empty multi-partition stream is caught up (age=0, can_resume=1).
    def rows = queryConsumption("stream_mon_s")
    assertEquals(2, rows.size())
    String streamId = rows[0].STREAM_ID.toString()
    for (def r : rows) {
        assertEquals(0.0d, Double.parseDouble(r.PENDING_AGE_SECONDS.toString()), 1e-6d)
        assertEquals(1, Integer.parseInt(r.CAN_RESUME.toString()))
        assertEquals("", r.UNRESUMABLE_REASON.toString())
    }

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
                && metrics["doris_fe_stream_can_resume"] == 1.0d
    })

    // 2. Writing to p1 increases p1 pending age while p2 stays 0; UNIT filter and show_initial_rows=true work.
    sql "INSERT INTO stream_mon_base VALUES (1, 'a')"
    sql """
        CREATE STREAM stream_mon_init_s ON TABLE stream_mon_base
        PROPERTIES ("show_initial_rows" = "true")
    """
    sleep(1500)

    def p1Filtered = sql_return_maparray("""
        SELECT UNIT, PENDING_AGE_SECONDS, CAN_RESUME, UNRESUMABLE_REASON
        FROM information_schema.table_stream_consumption
        WHERE DB_NAME = '${context.dbName}'
          AND STREAM_NAME = 'stream_mon_s'
          AND UNIT = 'p1'
          AND CAN_RESUME = 1
    """)
    assertEquals(1, p1Filtered.size())
    assertTrue(Double.parseDouble(p1Filtered[0].PENDING_AGE_SECONDS.toString()) > 0.0d)
    assertEquals("", p1Filtered[0].UNRESUMABLE_REASON.toString())

    rows = queryConsumption("stream_mon_s")
    assertEquals(2, rows.size())
    assertEquals("p1", rows[0].UNIT.toString())
    assertTrue(Double.parseDouble(rows[0].PENDING_AGE_SECONDS.toString()) > 0.0d)
    assertEquals("p2", rows[1].UNIT.toString())
    assertEquals(0.0d, Double.parseDouble(rows[1].PENDING_AGE_SECONDS.toString()), 1e-6d)

    def initRows = queryConsumption("stream_mon_init_s")
    assertEquals(2, initRows.size())
    assertTrue(Double.parseDouble(initRows[0].PENDING_AGE_SECONDS.toString()) > 0.0d)
    assertEquals(1, Integer.parseInt(initRows[0].CAN_RESUME.toString()))

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] > 0.0d
                && metrics["doris_fe_stream_can_resume"] == 1.0d
    })

    // 3. Consuming stream_mon_s resets pending age back to 0.
    sql "INSERT INTO stream_mon_sink SELECT k1, v1 FROM stream_mon_s"
    rows = queryConsumption("stream_mon_s")
    assertEquals(2, rows.size())
    for (def r : rows) {
        assertEquals(0.0d, Double.parseDouble(r.PENDING_AGE_SECONDS.toString()), 1e-6d)
        assertEquals(1, Integer.parseInt(r.CAN_RESUME.toString()))
    }

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
                && metrics["doris_fe_stream_can_resume"] == 1.0d
    })

    // 4. Caught-up partition older than changelog.ttl_seconds stays RESUMABLE; once a new unconsumed write
    //    arrives after the consumed offset expired, CAN_RESUME flips to 0 with TTL_EXPIRED.
    //    Sleep past changelog.ttl_seconds=2 BEFORE creating stream_mon_ttl_s so T1 is already past TTL
    //    before the first ChangelogMonitor tick can observe the stream.
    sql "INSERT INTO stream_mon_ttl_base VALUES (1, 'x')"
    sleep(3500)
    sql """
        CREATE STREAM stream_mon_ttl_s ON TABLE stream_mon_ttl_base
        PROPERTIES ("show_initial_rows" = "false")
    """
    def ttlRows = queryConsumption("stream_mon_ttl_s")
    assertEquals(1, ttlRows.size())
    String ttlStreamId = ttlRows[0].STREAM_ID.toString()
    assertEquals(0.0d, Double.parseDouble(ttlRows[0].PENDING_AGE_SECONDS.toString()), 1e-6d)
    assertEquals(1, Integer.parseInt(ttlRows[0].CAN_RESUME.toString()))
    assertEquals("", ttlRows[0].UNRESUMABLE_REASON.toString())

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(ttlStreamId)
        return metrics.containsKey("doris_fe_stream_can_resume")
                && metrics["doris_fe_stream_can_resume"] == 1.0d
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
    })

    // Now write a new fresh row: because stream_mon_ttl_base is DUPLICATE KEY (APPEND_ONLY clipping mode)
    // and the stream was caught up right before this write, clipping skips zero pending rows -> CAN_RESUME stays 1
    // until this pending write itself ages past changelog.ttl_seconds=2.
    sql "INSERT INTO stream_mon_ttl_base VALUES (2, 'y')"
    sleep(3000)
    Awaitility.await().atMost(30, SECONDS).pollInterval(1, SECONDS).until({
        def cur = sql_return_maparray("""
            SELECT PENDING_AGE_SECONDS, CAN_RESUME, UNRESUMABLE_REASON
            FROM information_schema.table_stream_consumption
            WHERE DB_NAME = '${context.dbName}'
              AND STREAM_NAME = 'stream_mon_ttl_s'
              AND CAN_RESUME = 0
        """)
        return cur.size() == 1
                && cur[0].UNRESUMABLE_REASON.toString() == "TTL_EXPIRED"
    })

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(ttlStreamId)
        return metrics.containsKey("doris_fe_stream_can_resume")
                && metrics["doris_fe_stream_can_resume"] == 0.0d
                && metrics["doris_fe_stream_pending_age_seconds"] > 0.0d
    })

    // Unfiltered zero-column COUNT(*) exercises Nereids minimum-slot selection (must pick STREAM_ID,
    // never a monitoring column) and succeeds cleanly.
    def unfilteredCntRows = sql_return_maparray("""
        SELECT COUNT(*) AS cnt FROM information_schema.table_stream_consumption
    """)
    assertTrue(Long.parseLong(unfilteredCntRows[0].cnt.toString()) >= 5L)

    def cntRows = sql_return_maparray("""
        SELECT COUNT(*) AS cnt FROM information_schema.table_stream_consumption
        WHERE DB_NAME = '${context.dbName}'
    """)
    assertTrue(Long.parseLong(cntRows[0].cnt.toString()) >= 5L)

    // 5. Stream-level CANNOT_RESUME when base table is dropped transitions stream_mon_s
    //    from (can_resume=1, pending_age=0) in Step 3 to (can_resume=0, pending_age=-1) on /metrics.
    sql "DROP TABLE stream_mon_base FORCE"
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_can_resume")
                && metrics["doris_fe_stream_can_resume"] == 0.0d
                && metrics["doris_fe_stream_pending_age_seconds"] == -1.0d
    })
}
