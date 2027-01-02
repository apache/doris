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

suite("test_adaptive_random_bucket_group_commit", "p0") {
    // With multiple replicas SHOW TABLETS and the load can independently choose different owners.
    if (!isCloudMode() || !getFeConfig("enable_adaptive_random_bucket_load").toBoolean()
            || getFeConfig("enable_cloud_multi_replica").toBoolean()) {
        return
    }

    sql "DROP TABLE IF EXISTS test_adaptive_random_bucket_group_commit"
    sql """
        CREATE TABLE test_adaptive_random_bucket_group_commit (entry_be BIGINT NOT NULL)
        DUPLICATE KEY(entry_be)
        DISTRIBUTED BY RANDOM BUCKETS 12
        PROPERTIES ("replication_num" = "1", "group_commit_interval_ms" = "200")
    """

    def backends = sql_return_maparray("SHOW BACKENDS").collectEntries { [(it.BackendId.toString()): it] }
    def tablets = sql_return_maparray("SHOW TABLETS FROM test_adaptive_random_bucket_group_commit")
    def tabletsByBackend = tablets.groupBy { it.BackendId.toString() }
    assertFalse(tabletsByBackend.isEmpty())

    // Mark each row with the BE that owns its Group Commit queue. Every chosen BE has
    // a local bucket, so a successful load alone would miss an unnecessary remote write.
    tabletsByBackend.keySet().each { backendId ->
        def backend = backends[backendId]
        streamLoad {
            table "test_adaptive_random_bucket_group_commit"
            directToBe backend.Host, backend.HttpPort as int
            unset "label"
            set "group_commit", "sync_mode"
            inputText "${backendId}\n"
            time 60000
            check { result, exception, startTime, endTime ->
                if (exception != null) {
                    throw exception
                }
                def json = parseJson(result)
                assertEquals("Success", json.Status, result)
                assertTrue(json.GroupCommit, result)
            }
        }
    }

    sql "sync"
    tabletsByBackend.each { backendId, localTablets ->
        def ids = localTablets.collect { it.TabletId }.join(",")
        def rows = sql """
            SELECT entry_be FROM test_adaptive_random_bucket_group_commit TABLET(${ids}) ORDER BY entry_be
        """
        assertEquals([backendId], rows.collect { it[0].toString() }, "tablets ${ids} on BE ${backendId}")
    }
}
