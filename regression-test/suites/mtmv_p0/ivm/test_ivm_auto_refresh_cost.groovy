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

suite("test_ivm_auto_refresh_cost") {
    if (isCloudMode()) {
        return
    }
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_auto_cost_mv"
    sql "DROP TABLE IF EXISTS ivm_auto_cost_base"
    sql """
        CREATE TABLE ivm_auto_cost_base (d INT NOT NULL, id INT NOT NULL, v INT NOT NULL)
        UNIQUE KEY(d, id)
        PARTITION BY RANGE(d) (
            PARTITION p1 VALUES LESS THAN ("10"),
            PARTITION p2 VALUES LESS THAN ("20")
        )
        DISTRIBUTED BY HASH(d, id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true",
                    "disable_auto_compaction"="true")
    """
    sql """INSERT INTO ivm_auto_cost_base SELECT 1, number, number FROM numbers("number"="64")"""
    sql """INSERT INTO ivm_auto_cost_base SELECT 11, number, number FROM numbers("number"="64")"""
    sql "SYNC"
    sql """
        CREATE MATERIALIZED VIEW ivm_auto_cost_mv
        BUILD DEFERRED REFRESH AUTO ON MANUAL
        PARTITION BY (d)
        DISTRIBUTED BY HASH(d, id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "disable_auto_compaction"="true")
        AS SELECT d, id, v FROM ivm_auto_cost_base
    """

    explain {
        sql "EXPLAIN REFRESH MATERIALIZED VIEW ivm_auto_cost_mv AUTO"
        contains "Cost-based selection enabled: false"
        contains "Recommendation: DEFAULT"
        contains "needs a refresh baseline"
    }

    def tasks = """
        FROM tasks('type'='mv')
        WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'ivm_auto_cost_mv'
    """
    quickTest("auto_explain_does_not_submit_task",
            "SELECT COUNT(*) ${tasks}",
            "SELECT COUNT(*) FROM ivm_auto_cost_base WHERE FALSE")

    def reportAndAwait = { Closure<Boolean> condition ->
        sql_return_maparray("SHOW BACKENDS").findAll { it.Alive.toString().toBoolean() }.each { backend ->
            be_report_tablet(backend.Host.toString(), backend.HttpPort as int)
        }
        Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until(condition)
    }
    def awaitChangelogCount = { long expected ->
        reportAndAwait {
            def stats = sql_return_maparray(
                    "SHOW INDEX STATS ivm_auto_cost_base `changelog(ivm_auto_cost_base)`")
            !stats.isEmpty() && stats.every { (it.report_row_count_for_nereids as long) >= expected }
        }
    }
    def awaitRecommendation = { String strategy ->
        reportAndAwait {
            sql("EXPLAIN REFRESH MATERIALIZED VIEW ivm_auto_cost_mv AUTO")
                    .any { row -> row[0].toString().contains("Recommendation: ${strategy}") }
        }
    }

    awaitChangelogCount(128L)
    sql "REFRESH MATERIALIZED VIEW ivm_auto_cost_mv COMPLETE"
    waitingMTMVTaskFinishedByMvName("ivm_auto_cost_mv")
    sql "UPDATE ivm_auto_cost_base SET v = v + 1 WHERE d = 1 AND id = 0"
    sql "SYNC"
    awaitChangelogCount(129L)
    awaitRecommendation("INCREMENTAL")
    sql "REFRESH MATERIALIZED VIEW ivm_auto_cost_mv AUTO"
    waitingMTMVTaskFinishedByMvName("ivm_auto_cost_mv")
    quickTest("default_auto_refresh_uses_delta",
            "SELECT IvmRefreshMethod ${tasks} ORDER BY CAST(TaskId AS BIGINT) DESC LIMIT 1",
            "SELECT 'INCREMENTAL'")

    sql 'ALTER MATERIALIZED VIEW ivm_auto_cost_mv SET ("ivm_cost_based_auto_refresh"="true")'
    // Accumulate enough history in the same partition that scanning the partition is cheaper.
    8.times {
        sql "UPDATE ivm_auto_cost_base SET v = v + 1 WHERE d = 1"
        sql "SYNC"
    }
    awaitChangelogCount(641L)
    awaitRecommendation("PARTITIONS")
    sql "REFRESH MATERIALIZED VIEW ivm_auto_cost_mv AUTO"
    waitingMTMVTaskFinishedByMvName("ivm_auto_cost_mv")
    quickTest("cost_selected_partition_refresh",
            "SELECT IvmRefreshMethod ${tasks} ORDER BY CAST(TaskId AS BIGINT) DESC LIMIT 1",
            "SELECT 'PARTITION_REBUILD'")

    quickTest("partition_refresh_matches_definition",
            "SELECT d, id, v FROM ivm_auto_cost_mv ORDER BY d, id",
            "SELECT d, id, v FROM ivm_auto_cost_base ORDER BY d, id")
    sql "UPDATE ivm_auto_cost_base SET v = v + 1 WHERE d = 1 AND id = 0"
    sql "SYNC"
    sql "REFRESH MATERIALIZED VIEW ivm_auto_cost_mv INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_auto_cost_mv")
    quickTest("next_incremental_matches_definition",
            "SELECT d, id, v FROM ivm_auto_cost_mv ORDER BY d, id",
            "SELECT d, id, v FROM ivm_auto_cost_base ORDER BY d, id")
}
