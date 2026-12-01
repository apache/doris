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

suite("test_stream_monitoring_metrics") {
    sql "DROP STREAM IF EXISTS stream_mon_s"
    sql "DROP STREAM IF EXISTS stream_mon_ttl_s"
    sql "DROP TABLE IF EXISTS stream_mon_base"
    sql "DROP TABLE IF EXISTS stream_mon_sink"
    sql "DROP TABLE IF EXISTS stream_mon_ttl_base"
    sql "DROP TABLE IF EXISTS stream_mon_ttl_sink"

    sql """
        CREATE TABLE stream_mon_base (
            k1 INT,
            v1 VARCHAR(32)
        ) DUPLICATE KEY(k1)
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
    sql """
        CREATE TABLE stream_mon_ttl_sink (
            k1 INT,
            v1 VARCHAR(32)
        ) DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE STREAM stream_mon_ttl_s ON TABLE stream_mon_ttl_base
        PROPERTIES ("show_initial_rows" = "false")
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
            SELECT STREAM_ID, PENDING_AGE_SECONDS, CAN_RESUME, UNRESUMABLE_REASON
            FROM information_schema.table_stream_consumption
            WHERE DB_NAME = '${context.dbName}' AND STREAM_NAME = '${streamName}'
        """)
    }

    // 1. Empty stream is caught up (age=0, can_resume=1).
    def rows = queryConsumption("stream_mon_s")
    assertEquals(1, rows.size())
    String streamId = rows[0].STREAM_ID.toString()
    assertEquals(0.0d, Double.parseDouble(rows[0].PENDING_AGE_SECONDS.toString()), 1e-6d)
    assertEquals(1, Integer.parseInt(rows[0].CAN_RESUME.toString()))
    assertEquals("", rows[0].UNRESUMABLE_REASON.toString())

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
                && metrics["doris_fe_stream_can_resume"] == 1.0d
    })

    // 2. Writing unconsumed data increases pending age > 0 while remaining resumable.
    sql "INSERT INTO stream_mon_base VALUES (1, 'a')"
    sleep(1500)
    rows = queryConsumption("stream_mon_s")
    assertEquals(1, rows.size())
    assertTrue(Double.parseDouble(rows[0].PENDING_AGE_SECONDS.toString()) > 0.0d)
    assertEquals(1, Integer.parseInt(rows[0].CAN_RESUME.toString()))
    assertEquals("", rows[0].UNRESUMABLE_REASON.toString())

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] > 0.0d
                && metrics["doris_fe_stream_can_resume"] == 1.0d
    })

    // 3. Consuming the stream resets pending age back to 0.
    sql "INSERT INTO stream_mon_sink SELECT k1, v1 FROM stream_mon_s"
    rows = queryConsumption("stream_mon_s")
    assertEquals(1, rows.size())
    assertEquals(0.0d, Double.parseDouble(rows[0].PENDING_AGE_SECONDS.toString()), 1e-6d)
    assertEquals(1, Integer.parseInt(rows[0].CAN_RESUME.toString()))

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(streamId)
        return metrics.containsKey("doris_fe_stream_pending_age_seconds")
                && metrics["doris_fe_stream_pending_age_seconds"] == 0.0d
                && metrics["doris_fe_stream_can_resume"] == 1.0d
    })

    // 4. Expiring a consumed offset past changelog.ttl_seconds reports can_resume=0 and TTL_EXPIRED.
    sql "INSERT INTO stream_mon_ttl_base VALUES (1, 'x')"
    sql "INSERT INTO stream_mon_ttl_sink SELECT k1, v1 FROM stream_mon_ttl_s"
    def ttlRows = queryConsumption("stream_mon_ttl_s")
    assertEquals(1, ttlRows.size())
    String ttlStreamId = ttlRows[0].STREAM_ID.toString()

    Awaitility.await().atMost(30, SECONDS).pollInterval(1, SECONDS).until({
        def cur = queryConsumption("stream_mon_ttl_s")
        return cur.size() == 1
                && Integer.parseInt(cur[0].CAN_RESUME.toString()) == 0
                && cur[0].UNRESUMABLE_REASON.toString() == "TTL_EXPIRED"
    })

    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        def metrics = fetchStreamMetrics(ttlStreamId)
        return metrics.containsKey("doris_fe_stream_can_resume")
                && metrics["doris_fe_stream_can_resume"] == 0.0d
    })
}
