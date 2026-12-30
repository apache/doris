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

    def rows = sql_return_maparray("""
        SELECT STREAM_ID FROM information_schema.table_stream_consumption
        WHERE DB_NAME = '${context.dbName}' AND STREAM_NAME = 'stream_mon_s'
        LIMIT 1
    """)
    assertEquals(1, rows.size())
    String streamId = rows[0].STREAM_ID.toString()

    String masterMetricsUrl = "http://${getMasterIp()}:${getMasterPort()}/metrics"
    def fetchPendingAge = { ->
        String idFragment = "stream_id=\"${streamId}\""
        for (String line : Http.GET(masterMetricsUrl, false, false).readLines()) {
            if (line.startsWith("doris_fe_stream_pending_age_seconds{") && line.contains(idFragment)) {
                return Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1))
            }
        }
        return null
    }

    // 1. Empty stream is caught up (pending_age == 0).
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        Double age = fetchPendingAge()
        return age != null && age == 0.0d
    })

    // 2. Writing to p1 increases pending_age > 0.
    sql "INSERT INTO stream_mon_base VALUES (1, 'a')"
    sleep(1500)
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        Double age = fetchPendingAge()
        return age != null && age > 0.0d
    })

    // 3. Consuming stream resets pending_age back to 0.
    sql "INSERT INTO stream_mon_sink SELECT k1, v1 FROM stream_mon_s"
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        Double age = fetchPendingAge()
        return age != null && age == 0.0d
    })

    // 4. Dropping base table transitions pending_age to -1 (bound strictly below the 45s default snapshot expiry).
    sql "DROP TABLE stream_mon_base FORCE"
    Awaitility.await().atMost(30, SECONDS).pollInterval(1, SECONDS).until({
        Double age = fetchPendingAge()
        return age != null && age == -1.0d
    })
}
