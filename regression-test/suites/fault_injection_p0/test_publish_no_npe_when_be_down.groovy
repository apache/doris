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
import org.apache.doris.regression.util.DebugPoint
import org.apache.doris.regression.util.NodeType

// A temporary BE outage must leave in-flight publishes retryable. Marking them
// finished without a result used to cause an NPE loop in the master FE.
suite("test_publish_no_npe_when_be_down", "docker") {
    def options = new ClusterOptions()
    options.cloudMode = false
    options.beNum = 3
    options.feNum = 1
    options.enableDebugPoints()
    // Speed up AgentTaskCleanupDaemon: 5s interval * 3 failures = 15s to trigger cleanup.
    options.feConfigs += [
        "agent_task_health_check_intervals_ms=5000",
        "publish_version_interval_ms=10",
        "publish_version_timeout_second=60",
    ]

    docker(options) {
        GetDebugPoint().clearDebugPointsForAllBEs()

        def tblName = "test_publish_no_npe_when_be_down"
        sql """ DROP TABLE IF EXISTS ${tblName} """
        sql """
            CREATE TABLE IF NOT EXISTS ${tblName} (
                `k` int NOT NULL,
                `v` int NOT NULL
            )
            DUPLICATE KEY(`k`)
            DISTRIBUTED BY HASH(`k`) BUCKETS 8
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 3"
            )
        """

        def stoppedBeId = cluster.getBeByIndex(1).backendId.toString()
        def hasPendingPublish = {
            sql_return_maparray("SHOW PROC '/tasks/PUBLISH_VERSION'").any {
                it.BackendId == stoppedBeId && it.TotalNum.toLong() > 0
            }
        }

        // Block publish on all replicas so quorum cannot complete while one BE is down.
        GetDebugPoint().enableDebugPointForAllBEs("EnginePublishVersionTask::execute.enable_spin_wait")
        GetDebugPoint().enableDebugPointForAllBEs("EnginePublishVersionTask::execute.block")

        // Kick off a write that produces an in-flight publish.
        def loadFuture = thread {
            try {
                sql """
                    INSERT INTO ${tblName}
                    SELECT number, number FROM numbers("number" = "1024")
                """
            } catch (Throwable t) {
                logger.warn("expected: insert may fail when BE is killed mid-publish: ${t.message}")
            }
        }

        awaitUntil(30) { hasPendingPublish() }
        cluster.stopBackends(1)

        // Three missed health checks trigger cleanup. Observe two more cycles for
        // the same BE so that a publish-daemon NPE has time to surface.
        def feLog = new File(cluster.getFeByIndex(1).path, "log/fe.log")
        feLog.withReader { reader ->
            awaitUntil(60) {
                String line
                while ((line = reader.readLine()) != null) {
                    if (line.contains("Check failure on be=${stoppedBeId}, times=5")) {
                        return true
                    }
                }
                return false
            }
        }
        assertTrue(hasPendingPublish(), "Publish task must remain retryable on BE ${stoppedBeId}")
        feLog.eachLine { line ->
            assertFalse(line.contains('PublishVersionTask.getSuccTablets()" is null'), line)
            assertFalse(line.contains('checkReplicaContinuousVersionSucc'), line)
        }

        cluster.getAllBackends(true).each { be ->
            DebugPoint.disableDebugPoint(be.host, be.httpPort, NodeType.BE, "EnginePublishVersionTask::execute.block")
            DebugPoint.disableDebugPoint(be.host, be.httpPort, NodeType.BE,
                    "EnginePublishVersionTask::execute.enable_spin_wait")
        }
        loadFuture.get()

        // Cluster should still be healthy: the table is queryable, transactions are not stuck.
        cluster.startBackends(1)
        sleep(5000)
        GetDebugPoint().clearDebugPointsForAllBEs()

        def rowCount = sql """ SELECT COUNT(*) FROM ${tblName} """
        logger.info("rowCount after recovery: ${rowCount}")
    }
}
