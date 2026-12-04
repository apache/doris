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

import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_stream_keepalive", "nonConcurrent") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"

    def oldIntervalRows = master_sql_return_maparray(
            "ADMIN SHOW FRONTEND CONFIG LIKE '%stream_keepalive_interval_second'")
    String oldInterval = oldIntervalRows[0].Value.toString()

    sql "DROP MATERIALIZED VIEW IF EXISTS stream_keepalive_mv"
    sql "DROP STREAM IF EXISTS stream_keepalive_s"
    sql "DROP TABLE IF EXISTS stream_keepalive_sink"
    sql "DROP TABLE IF EXISTS stream_keepalive_base"

    try {
        master_sql "ADMIN SET FRONTEND CONFIG ('stream_keepalive_interval_second' = '1')"

        sql """
            CREATE TABLE stream_keepalive_base (
                dt DATE NOT NULL,
                id BIGINT NOT NULL,
                v INT
            )
            UNIQUE KEY(dt, id)
            PARTITION BY RANGE(dt) (
                PARTITION p1 VALUES [('2026-01-01'), ('2026-02-01')),
                PARTITION p2 VALUES [('2026-02-01'), ('2026-03-01'))
            )
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "enable_unique_key_merge_on_write" = "true",
                "changelog.enable" = "true",
                "changelog.need_historical_value" = "true",
                "changelog.ttl_seconds" = "6"
            )
        """
        sql """
            CREATE TABLE stream_keepalive_sink (
                dt DATE NOT NULL,
                id BIGINT NOT NULL,
                v INT
            )
            DUPLICATE KEY(dt, id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """

        sql """
            INSERT INTO stream_keepalive_base VALUES
                ('2026-01-10', 1, 10),
                ('2026-02-10', 2, 20)
        """
        sql """
            CREATE STREAM stream_keepalive_s ON TABLE stream_keepalive_base
            PROPERTIES ("show_initial_rows" = "false")
        """
        sql """
            CREATE MATERIALIZED VIEW stream_keepalive_mv
            BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
            PARTITION BY (dt)
            DISTRIBUTED BY HASH(dt) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
            AS SELECT dt, SUM(v) AS sum_v, COUNT(*) AS cnt
               FROM stream_keepalive_base
               GROUP BY dt
        """

        // Initial COMPLETE build establishes the IVM stream offsets on both partitions.
        sql "REFRESH MATERIALIZED VIEW stream_keepalive_mv COMPLETE"
        def waitForTask = { String prevTaskId ->
            def taskResult
            Awaitility.await().atMost(180, SECONDS).pollInterval(1, SECONDS).until({
                taskResult = sql_return_maparray("""
                    SELECT TaskId, Status, IvmRefreshMethod FROM tasks('type'='mv')
                    WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'stream_keepalive_mv'
                    ORDER BY CreateTime DESC, TaskId DESC LIMIT 1
                """)
                return !taskResult.isEmpty()
                        && taskResult[0].TaskId.toString() != prevTaskId
                        && taskResult[0].Status.toString() != 'PENDING'
                        && taskResult[0].Status.toString() != 'RUNNING'
            })
            return taskResult[0]
        }
        def t0 = waitForTask(null)
        assertEquals("SUCCESS", t0.Status.toString())

        // Stay completely idle past changelog.ttl_seconds=6 so StreamKeepAliveDaemon renews the safe watermark.
        sleep(8000)

        // Write a new row to p1 after the original offset expired; both the user stream and the strict
        // INCREMENTAL MV refresh must succeed incrementally using the keep-alive watermark.
        sql "INSERT INTO stream_keepalive_base VALUES ('2026-01-10', 3, 30)"

        sql "INSERT INTO stream_keepalive_sink SELECT dt, id, v FROM stream_keepalive_s"
        def sinkRows = sql_return_maparray("SELECT dt, id, v FROM stream_keepalive_sink ORDER BY id")
        assertEquals(1, sinkRows.size())
        assertEquals(3L, Long.parseLong(sinkRows[0].id.toString()))
        assertEquals(30, Integer.parseInt(sinkRows[0].v.toString()))

        sql "REFRESH MATERIALIZED VIEW stream_keepalive_mv INCREMENTAL"
        def t1 = waitForTask(t0.TaskId.toString())
        assertEquals("SUCCESS", t1.Status.toString())
        assertEquals("INCREMENTAL", t1.IvmRefreshMethod.toString())

        def mvRows = sql_return_maparray("SELECT dt, sum_v, cnt FROM stream_keepalive_mv ORDER BY dt")
        assertEquals(2, mvRows.size())
        assertEquals(40L, Long.parseLong(mvRows[0].sum_v.toString()))
        assertEquals(2L, Long.parseLong(mvRows[0].cnt.toString()))
        assertEquals(20L, Long.parseLong(mvRows[1].sum_v.toString()))
        assertEquals(1L, Long.parseLong(mvRows[1].cnt.toString()))
    } finally {
        master_sql "ADMIN SET FRONTEND CONFIG ('stream_keepalive_interval_second' = '${oldInterval}')"
    }
}
