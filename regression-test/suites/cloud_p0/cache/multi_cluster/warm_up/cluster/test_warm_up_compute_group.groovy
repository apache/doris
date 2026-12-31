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

import org.apache.doris.regression.util.WarmupMetricsUtils
import org.awaitility.core.ConditionTimeoutException

suite("test_warm_up_compute_group", "nonConcurrent") {
    String source = "regression_cluster_name0"
    String target = "regression_cluster_name1"
    def backends = sql_return_maparray("SHOW BACKENDS")
    def beIds = [source, target].collectEntries { group ->
        def ids = backends.findAll { be ->
            be.Alive.toBoolean() && parseJson(be.Tag).compute_group_name == group
        }.collect { it.BackendId as Long }
        assertTrue(!ids.isEmpty(), "No alive backends in ${group}")
        [(group): ids]
    }

    // Sync load is static in FE. Only the explicit warm-up should populate the target.
    def originalSyncLoad = sql("SELECT @@enable_multi_cluster_sync_load")[0][0]
    onFinish {
        sql "SET enable_multi_cluster_sync_load = ${originalSyncLoad}"
    }
    sql "SET enable_multi_cluster_sync_load = false"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    sql "USE @${source}"

    def tables = ["warmup_cg_a", "warmup_cg_b"]
    def tableIds = []
    def tabletIds = [] as Set
    // Older hotspots can consume the destination's capacity before this case's tables are selected.
    sql "TRUNCATE TABLE __internal_schema.cloud_cache_hotspot"
    tables.each { table ->
        sql "DROP TABLE IF EXISTS ${table} FORCE"
        sql """CREATE TABLE ${table} (k BIGINT, v VARCHAR(64))
               DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 2
               PROPERTIES ("file_cache_ttl_seconds" = "3600")"""
        tableIds.add(getTableId(table))
        tabletIds.addAll(sql("SHOW TABLETS FROM ${table}").collect { it[0] as Long })
        sql """INSERT INTO ${table} SELECT number, concat('${table}', cast(number AS STRING))
               FROM numbers("number" = "4096")"""
        // COUNT(*) can be folded without scanning the source tablets.
        sql "SELECT sum(k), sum(length(v)) FROM ${table}"
    }
    assertEquals(2 * tables.size(), tabletIds.size())

    def ttlBytes = { group ->
        sql "USE @${group}"
        def rows = sql """SELECT tablet_id, sum(size) FROM information_schema.file_cache_info
                          WHERE tablet_id IN (${tabletIds.join(',')})
                            AND be_id IN (${beIds[group].join(',')}) AND lower(type) = 'ttl'
                          GROUP BY tablet_id"""
        rows.collectEntries { [(it[0] as Long): it[1] as Long] }
    }

    setFeConfigTemporary([cloud_warm_up_force_all_partitions: false]) {
        // Wait for this run's new table IDs, independent of the collector's polling phase.
        awaitUntil(180) {
            def hot = sql """SELECT DISTINCT table_id FROM __internal_schema.cloud_cache_hotspot
                             WHERE cluster_name = '${source}' AND query_per_day > 0
                               AND table_id IN (${tableIds.join(',')})"""
            logger.info("Warm-up source ${source} hotspots=${hot}, expected=${tableIds}")
            hot.size() == tableIds.size()
        }
        sql "USE @${target}"
        awaitUntil(120) {
            def routed = tables.collectMany { table ->
                sql_return_maparray("SHOW TABLETS FROM ${table}").findAll {
                    (it.PrimaryBackendId as Long) in beIds[target]
                }.collect { it.TabletId as Long }
            }
            logger.info("Warm-up target ${target} missing primary routes for ${tabletIds - routed}")
            routed.containsAll(tabletIds)
        }

        // File cache metadata is published asynchronously. Never scan the data on the target.
        def expected = [:]
        awaitUntil(120) {
            expected = ttlBytes(source)
            logger.info("Warm-up source TTL bytes=${expected}, tablets=${tabletIds}")
            expected.keySet() == tabletIds && expected.values().every { it > 0 }
        }
        assertTrue(ttlBytes(target).isEmpty(), "Target already cached tablets ${tabletIds} before warm-up")

        def jobId = sql("WARM UP COMPUTE GROUP ${target} WITH COMPUTE GROUP ${source}")[0][0]
        try {
            awaitUntil(120) {
                def job = WarmupMetricsUtils.showWarmupJob({ q -> sql(q) }, jobId)
                assertTrue(job.status != "CANCELLED", "Warm-up job ${jobId} cancelled: ${job.errMsg}")
                job.status == "FINISHED"
            }
        } catch (ConditionTimeoutException e) {
            sql "CANCEL WARM UP JOB WHERE ID = ${jobId}"
            throw e
        }
        awaitUntil(120) {
            def actual = ttlBytes(target)
            logger.info("Warm-up job ${jobId} TTL bytes by tablet: source=${expected}, target=${actual}")
            actual == expected
        }
    }
}
