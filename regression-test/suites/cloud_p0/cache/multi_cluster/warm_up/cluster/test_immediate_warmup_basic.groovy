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
import org.apache.doris.regression.util.WarmupMetricsUtils

suite('test_immediate_warmup_basic', 'docker') {
    def options = new ClusterOptions()
    options.feConfigs += [
        'cloud_cluster_check_interval_second=1',
        'cloud_tablet_rebalancer_interval_second=1',
    ]
    options.beConfigs += [
        'file_cache_enter_disk_resource_limit_mode_percent=99',
        'enable_evict_file_cache_in_advance=false',
        'block_file_cache_monitor_interval_sec=1',
    ]
    options.enableDebugPoints()
    options.cloudMode = true

    docker(options) {
        def clusterName1 = "warmup_source"
        def clusterName2 = "warmup_target"

        // Add two clusters
        cluster.addBackend(1, clusterName1)
        cluster.addBackend(1, clusterName2)

        def sqlRunner = { q -> sql(q) }
        def targets = WarmupMetricsUtils.getClusterBackends(sqlRunner, clusterName2)
        assertEquals(1, targets.size())
        def target = targets[0]
        def (code, out, err) = update_be_config(target[1], target[4], "enable_warmup_immediately_on_new_rowset", "true")
        assertEquals(0, code, err)
        assertEquals("OK", parseJson(out)[0].status, out)

        def metric = { name -> WarmupMetricsUtils.getBackendMetricSum(targets, name) }
        // The target BE is dedicated to this suite. Each check includes all preceding loads.
        def checkWarmup = { long rowsets, long segments ->
            // A query can finish before the last background download callback.
            def completed = WarmupMetricsUtils.waitForBackendMetricSum(targets,
                    "file_cache_warm_up_rowset_complete_num", { it >= rowsets }, 30000)
            assertEquals(rowsets, completed)
            assertEquals(rowsets, metric("file_cache_warm_up_rowset_triggered_by_sync_rowset_num"))
            assertEquals(0L, metric("file_cache_warm_up_rowset_triggered_by_job_num"))
            assertEquals(segments, metric("file_cache_download_submitted_num"))
            assertEquals(segments, metric("file_cache_warm_up_segment_complete_num"))
            assertEquals(0L, metric("file_cache_warm_up_segment_failed_num"))
        }

        // Ensure we are in source cluster
        sql """use @${clusterName1}"""

        sql """
            create table test (
                col0 int not null,
                col1 variant NOT NULL
            ) DUPLICATE KEY(`col0`)
            DISTRIBUTED BY HASH(col0) BUCKETS 1
            PROPERTIES ("file_cache_ttl_seconds" = "3600", "disable_auto_compaction" = "true");
        """

        WarmupMetricsUtils.clearFileCacheOnAllBackends(sqlRunner)
        sleep(15000)

        sql """insert into test values (1, '{"a":1}')"""
        sql """insert into test values (2, '{"a":111.1111}')"""
        sql """insert into test values (3, '{"a":"11111"}')"""
        sql """insert into test values (4, '{"a":1111111111}')"""
        sql """insert into test values (5, '{"a":1111.11111}')"""

        // switch to read cluster, trigger a sync rowset
        sql """use @${clusterName2}"""
        qt_sql """select * from test order by col0"""
        checkWarmup(5, 5)

        // switch to source cluster and trigger compaction
        sql """use @${clusterName1}"""
        trigger_and_wait_compaction("test", "cumulative")
        sql """insert into test values (6, '{"a":1111.11111}')"""
        sleep(2000)

        // switch to read cluster, trigger a sync rowset
        sql """use @${clusterName2}"""
        qt_sql """select * from test order by col0"""
        checkWarmup(7, 7)

        // Flush each input block into a separate segment of one new rowset.
        sql "use @${clusterName1}"
        sql "DROP TABLE IF EXISTS test_multi_segments"
        sql """
            CREATE TABLE test_multi_segments (k INT, v INT)
            UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
        """
        try {
            GetDebugPoint().enableDebugPointForAllBEs("MemTable.need_flush")
            sql "SET batch_size = 8192"
            sql "SET parallel_pipeline_task_num = 1"
            sql """
                INSERT INTO test_multi_segments
                SELECT number, number FROM numbers("number" = "32768")
            """
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("MemTable.need_flush")
        }

        def tablets = sql_return_maparray("SHOW TABLETS FROM test_multi_segments")
        assertEquals(1, tablets.size())
        def (metaCode, meta, metaErr) = opsGet(tablets[0].MetaUrl + "?include_cloud_rowsets=true")
        assertEquals(0, metaCode, metaErr)
        def dataRowsets = parseJson(meta).rs_metas.findAll { it.num_segments > 0 }
        assertEquals(1, dataRowsets.size())
        def segmentCount = dataRowsets[0].num_segments as long
        assertTrue(segmentCount > 1, "Expected multiple segments, got ${segmentCount}")

        sql "use @${clusterName2}"
        sql "SELECT SUM(v) FROM test_multi_segments"
        checkWarmup(8, 7 + segmentCount)
    }
}
