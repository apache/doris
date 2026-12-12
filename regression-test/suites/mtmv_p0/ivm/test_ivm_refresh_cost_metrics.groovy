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

suite("test_ivm_refresh_cost_metrics", "nonConcurrent") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"

    String masterMetricsUrl = "http://${getMasterIp()}:${getMasterPort()}/metrics"

    def fetchMvCostMetrics = { String mvName, String mvId ->
        Map<String, Double> found = [:]
        String identityPrefix = "db_name=\"${context.dbName}\", mv_name=\"${mvName}\", mv_id=\"${mvId}\""
        for (String line : Http.GET(masterMetricsUrl, false, false).readLines()) {
            if (!line.contains(identityPrefix)) {
                continue
            }
            if (line.startsWith("doris_fe_ivm_refresh_execution_seconds_total{")) {
                int split = line.lastIndexOf(' ')
                if (line.contains('mode="incremental"')) {
                    found.put("incremental", Double.parseDouble(line.substring(split + 1)))
                } else if (line.contains('mode="rebuild"')) {
                    found.put("rebuild", Double.parseDouble(line.substring(split + 1)))
                }
            } else if (line.startsWith("doris_fe_ivm_refresh_rows_total{")) {
                int split = line.lastIndexOf(' ')
                found.put("rows", Double.parseDouble(line.substring(split + 1)))
            }
        }
        return found
    }

    def waitForLatestTaskFinished = { String mvName, String previousTaskId ->
        def taskResult
        Awaitility.await().atMost(180, SECONDS).pollInterval(1, SECONDS).until({
            taskResult = sql_return_maparray("""
                SELECT TaskId, Status FROM tasks('type'='mv')
                WHERE MvDatabaseName = '${context.dbName}' AND MvName = '${mvName}'
                ORDER BY CreateTime DESC, TaskId DESC LIMIT 1
            """)
            return !taskResult.isEmpty()
                    && taskResult[0].TaskId.toString() != previousTaskId
                    && taskResult[0].Status.toString() != 'PENDING'
                    && taskResult[0].Status.toString() != 'RUNNING'
        })
        assertEquals("SUCCESS", taskResult[0].Status.toString())
        return taskResult[0].TaskId.toString()
    }

    def oldMonitorIntervalRows = master_sql_return_maparray(
            "ADMIN SHOW FRONTEND CONFIG LIKE '%changelog_monitor_interval_seconds'")
    String oldMonitorInterval = oldMonitorIntervalRows[0].Value.toString()

    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_cost_metrics_mv"
    sql "DROP TABLE IF EXISTS ivm_cost_metrics_t"
    try {
        master_sql "ADMIN SET FRONTEND CONFIG ('changelog_monitor_interval_seconds' = '1')"
    sql """
        CREATE TABLE ivm_cost_metrics_t (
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
            "changelog.need_historical_value" = "true"
        )
    """

    sql """
        INSERT INTO ivm_cost_metrics_t VALUES
            ('2026-01-10', 1, 10),
            ('2026-01-10', 2, 20),
            ('2026-02-10', 3, 30)
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_cost_metrics_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        PARTITION BY (dt)
        DISTRIBUTED BY HASH(dt) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT dt, SUM(v) AS sum_v, COUNT(*) AS cnt
           FROM ivm_cost_metrics_t
           GROUP BY dt
    """

    String mvId = sql_return_maparray("""
        SELECT Id FROM mv_infos('database'='${context.dbName}') WHERE Name = 'ivm_cost_metrics_mv'
    """)[0].Id.toString()

    // 1. Initial refresh runs COMPLETE rebuild: writes 2 aggregated rows (one per dt).
    sql "REFRESH MATERIALIZED VIEW ivm_cost_metrics_mv COMPLETE"
    String lastTaskId = waitForLatestTaskFinished("ivm_cost_metrics_mv", null)

    Map<String, Double> afterComplete = [:]
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        afterComplete = fetchMvCostMetrics("ivm_cost_metrics_mv", mvId)
        return afterComplete.containsKey("rows") && afterComplete["rows"] == 2.0d
                && afterComplete.containsKey("rebuild") && afterComplete.containsKey("incremental")
    })
    assertTrue(afterComplete["rebuild"] > 0.0d)
    assertEquals(0.0d, afterComplete["incremental"], 1e-6d)

    // 2. Incremental refresh after inserting into p1: commits 1 delta row, rebuild unchanged.
    sql "INSERT INTO ivm_cost_metrics_t VALUES ('2026-01-10', 4, 40)"
    sql "REFRESH MATERIALIZED VIEW ivm_cost_metrics_mv INCREMENTAL"
    lastTaskId = waitForLatestTaskFinished("ivm_cost_metrics_mv", lastTaskId)

    Map<String, Double> afterIncr = [:]
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        afterIncr = fetchMvCostMetrics("ivm_cost_metrics_mv", mvId)
        return afterIncr["rows"] == 3.0d
    })
    assertEquals(afterComplete["rebuild"], afterIncr["rebuild"], 1e-6d)
    assertTrue(afterIncr["incremental"] > 0.0d)

    // 3. No-change incremental refresh does not increase rows counter.
    sql "REFRESH MATERIALIZED VIEW ivm_cost_metrics_mv INCREMENTAL"
    lastTaskId = waitForLatestTaskFinished("ivm_cost_metrics_mv", lastTaskId)
    // Wait for at least two 1s ChangelogMonitor cycles so /metrics serves a post-task snapshot.
    sleep(3000)
    Map<String, Double> afterNoChange = fetchMvCostMetrics("ivm_cost_metrics_mv", mvId)
    assertEquals(3.0d, afterNoChange["rows"], 1e-6d)
    assertEquals(afterIncr["rebuild"], afterNoChange["rebuild"], 1e-6d)

    // 4. MIXED refresh: truncate p1 (forces partition rebuild of p1, 1 row) + insert into p2 (incremental delta, 1 row).
    sql "TRUNCATE TABLE ivm_cost_metrics_t PARTITION(p1)"
    sql "INSERT INTO ivm_cost_metrics_t VALUES ('2026-01-15', 5, 50), ('2026-02-10', 6, 60)"
    sql "REFRESH MATERIALIZED VIEW ivm_cost_metrics_mv INCREMENTAL"
    lastTaskId = waitForLatestTaskFinished("ivm_cost_metrics_mv", lastTaskId)

    Map<String, Double> afterMixed = [:]
    Awaitility.await().atMost(45, SECONDS).pollInterval(1, SECONDS).until({
        afterMixed = fetchMvCostMetrics("ivm_cost_metrics_mv", mvId)
        return afterMixed["rows"] == 5.0d
    })
    assertTrue(afterMixed["rebuild"] > afterNoChange["rebuild"])
    assertTrue(afterMixed["incremental"] > afterNoChange["incremental"])

    // Verify Prometheus exposition emits each metric family TYPE header once without colliding with cluster metrics.
    String metricsBody = Http.GET(masterMetricsUrl, false, false)
    assertEquals(1, metricsBody.readLines().count {
        it == "# TYPE doris_fe_ivm_refresh_execution_seconds_total counter"
    })
    assertEquals(1, metricsBody.readLines().count {
        it == "# TYPE doris_fe_ivm_refresh_rows_total counter"
    })
    assertEquals(1, metricsBody.readLines().count {
        it == "# TYPE doris_fe_ivm_refresh_duration_seconds_total counter"
    })
    } finally {
        master_sql "ADMIN SET FRONTEND CONFIG ('changelog_monitor_interval_seconds' = '${oldMonitorInterval}')"
    }
}
