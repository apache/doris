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
    sql "DROP TABLE IF EXISTS stream_mon_base"
    sql "DROP TABLE IF EXISTS stream_mon_sink"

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

    String masterMetricsUrl = "http://${getMasterIp()}:${getMasterPort()}/metrics"

    def fetchStreamMetrics = { String streamId ->
        Map<String, Double> found = [:]
        String idFragment = "stream_id=\"${streamId}\""
        for (String line : Http.GET(masterMetricsUrl, false, false).readLines()) {
            if (line.startsWith("doris_fe_stream_pending_age_seconds{")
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
            SELECT STREAM_ID, UNIT, PENDING_AGE_SECONDS
            FROM information_schema.table_stream_consumption
            WHERE DB_NAME = '${context.dbName}' AND STREAM_NAME = '${streamName}'
            ORDER BY UNIT
        """)
    }

    // 1. Empty multi-partition stream is caught up (age=0).
    def rows = queryConsumption("stream_mon_s")
    assertEquals(2, rows.size())
    String streamId = rows[0].STREAM_ID.toString()
    for (def r : rows) {
        assertEquals(0.0d, Double.parseDouble(r.PENDING_AGE_SECONDS.toString()), 1e-6d)
    }

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
    })

    // 2. Writing to p1 increases p1 pending age while p2 stays 0; UNIT filter and show_initial_rows=true work.
    sql "INSERT INTO stream_mon_base VALUES (1, 'a')"
    sql """
        CREATE STREAM stream_mon_init_s ON TABLE stream_mon_base
        PROPERTIES ("show_initial_rows" = "true")
    """
    sleep(1500)

    def p1Filtered = sql_return_maparray("""
        SELECT UNIT, PENDING_AGE_SECONDS
        FROM information_schema.table_stream_consumption
        WHERE DB_NAME = '${context.dbName}'
          AND STREAM_NAME = 'stream_mon_s'
          AND UNIT = 'p1'
          AND PENDING_AGE_SECONDS > 0
    """)
    assertEquals(1, p1Filtered.size())
    assertTrue(Double.parseDouble(p1Filtered[0].PENDING_AGE_SECONDS.toString()) > 0.0d)

    rows = queryConsumption("stream_mon_s")
    assertEquals(2, rows.size())
    assertEquals("p1", rows[0].UNIT.toString())
    assertTrue(Double.parseDouble(rows[0].PENDING_AGE_SECONDS.toString()) > 0.0d)
    assertEquals("p2", rows[1].UNIT.toString())
    assertEquals(0.0d, Double.parseDouble(rows[1].PENDING_AGE_SECONDS.toString()), 1e-6d)

    def initRows = queryConsumption("stream_mon_init_s")
    assertEquals(2, initRows.size())
    assertTrue(Double.parseDouble(initRows[0].PENDING_AGE_SECONDS.toString()) > 0.0d)

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] > 0.0d
    })

    // 3. Consuming stream_mon_s resets pending age back to 0.
    sql "INSERT INTO stream_mon_sink SELECT k1, v1 FROM stream_mon_s"
    rows = queryConsumption("stream_mon_s")
    assertEquals(2, rows.size())
    for (def r : rows) {
        assertEquals(0.0d, Double.parseDouble(r.PENDING_AGE_SECONDS.toString()), 1e-6d)
    }

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
    })

    // Unfiltered zero-column COUNT(*) exercises Nereids minimum-slot selection (must pick STREAM_ID,
    // never a monitoring column) and succeeds cleanly.
    def unfilteredCntRows = sql_return_maparray("""
        SELECT COUNT(*) AS cnt FROM information_schema.table_stream_consumption
    """)
    assertTrue(Long.parseLong(unfilteredCntRows[0].cnt.toString()) >= 4L)

    def cntRows = sql_return_maparray("""
        SELECT COUNT(*) AS cnt FROM information_schema.table_stream_consumption
        WHERE DB_NAME = '${context.dbName}'
    """)
    assertTrue(Long.parseLong(cntRows[0].cnt.toString()) >= 4L)

    // 4. Dropping base table transitions stream_mon_s pending_age from 0 to -1 on /metrics.
    sql "DROP TABLE stream_mon_base FORCE"
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == -1.0d
    })
}
