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
import org.apache.doris.regression.util.Http

suite("test_filecache_with_base_compaction", "docker") {
    def options = new ClusterOptions()
    options.cloudMode = true
    options.setFeNum(1)
    options.setBeNum(1)
    // Isolate the hit-ratio decision from spare cache capacity and asynchronous writes.
    options.beConfigs.add('enable_file_cache_adaptive_write=false')
    options.beConfigs.add('enable_file_cache_keep_base_compaction_output=false')
    options.beConfigs.add('enable_flush_file_cache_async=false')
    options.beConfigs.add('enable_async_file_cache_write=false')
    options.beConfigs.add('file_cache_enter_disk_resource_limit_mode_percent=99')
    options.beConfigs.add('enable_evict_file_cache_in_advance=false')
    options.beConfigs.add('file_cache_path=[{"path":"/opt/apache-doris/be/storage/file_cache","total_size":83886080,"query_limit":83886080}]')

    docker(options) {
        sql "set global enable_auto_analyze = false"
        def backend = sql_return_maparray("SHOW BACKENDS")[0]
        def readInputBytes = { String metric ->
            def url = "http://${backend.Host}:${backend.BrpcPort}/vars/base_compaction_${metric}"
            def (code, out, err) = curl("GET", url)
            assertEquals(0, code, err)
            return out.trim().split(":", 2)[1].trim().toLong()
        }

        def checkOutput = { double threshold, boolean expectCached ->
            sql "DROP TABLE IF EXISTS test_filecache_with_base_compaction FORCE"
            sql """CREATE TABLE test_filecache_with_base_compaction (
                       siteid INT, citycode SMALLINT NOT NULL, username VARCHAR(32), pv BIGINT
                   ) DUPLICATE KEY(siteid, citycode, username)
                   DISTRIBUTED BY HASH(siteid) BUCKETS 1
                   PROPERTIES ("disable_auto_compaction" = "true")"""

            def tablets = sql_return_maparray "SHOW TABLETS FROM test_filecache_with_base_compaction"
            assertEquals(1, tablets.size())
            def tablet = tablets[0]

            // Keep a single data segment and enough delete versions to trigger base compaction.
            sql "INSERT INTO test_filecache_with_base_compaction VALUES (1, 1, 'xxx', 1)"
            7.times { sql "DELETE FROM test_filecache_with_base_compaction WHERE siteid = 2" }
            sql "SYNC"
            sql "SELECT * FROM test_filecache_with_base_compaction"

            long totalBefore = readInputBytes("input_size")
            long cachedBefore = readInputBytes("input_cached_size")
            setBeConfigTemporary(["file_cache_keep_base_compaction_output_min_hit_ratio": threshold.toString()]) {
                2.times { trigger_and_wait_compaction("test_filecache_with_base_compaction", "cumulative", 60) }
                trigger_and_wait_compaction("test_filecache_with_base_compaction", "base", 60)
            }
            long total = readInputBytes("input_size") - totalBefore
            long cached = readInputBytes("input_cached_size") - cachedBefore
            assertTrue(total > 0, "Expected base compaction to process data")
            assertEquals(total, cached, "Expected the entire input segment to be cached")

            def (code, out) = be_show_tablet_status(backend.Host, backend.HttpPort, tablet.TabletId)
            assertEquals(0, code)
            def rowsets = parseJson(out).rowsets
            def output = rowsets.find { it.startsWith("[2-9] 1 DATA ") }
            assertNotNull(output, "Expected one compacted segment, got ${rowsets}".toString())

            // Opening the segment can cache its footer as INDEX even when data caching is off.
            def segment = output.tokenize()[4] + "_0.dat"
            def cacheApi = "http://${backend.Host}:${backend.HttpPort}/api/file_cache"
            def hash = Http.opsGet("${cacheApi}?op=hash&value=${segment}", true).hash
            def paths = Http.opsGet("${cacheApi}?op=list_cache&value=${segment}", true)
            // Wait for persisted metadata to catch up with the downloaded blocks.
            def types
            awaitUntil(60) {
                types = sql """SELECT lower(type) FROM information_schema.file_cache_info
                               WHERE tablet_id = ${tablet.TabletId} AND `hash` = '${hash}'"""
                return types.size() == paths.size()
            }
            def details = "threshold=${threshold}, cached input=${cached}/${total}, segment=${segment}, cache types=${types}"
            logger.info(details)
            assertEquals(expectCached, types.any { it[0] == "normal" }, details.toString())
        }

        // A fully cached input exceeds 0.5 but only equals 1.0.
        checkOutput(0.5d, true)
        checkOutput(1.0d, false)
    }
}
