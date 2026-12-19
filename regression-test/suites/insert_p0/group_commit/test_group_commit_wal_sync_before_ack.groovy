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

suite("test_group_commit_wal_sync_before_ack", "docker") {
    def options = new ClusterOptions()
    options.setFeNum(1)
    options.setBeNum(1)
    options.enableDebugPoints()
    options.beConfigs.add('group_commit_wal_sync_before_ack=true')

    docker(options) {
        sql """ DROP TABLE IF EXISTS test_group_commit_wal_sync_before_ack """
        sql """
            CREATE TABLE test_group_commit_wal_sync_before_ack (
                `k` int,
                `v` int
            ) engine=olap
            DISTRIBUTED BY HASH(`k`)
            BUCKETS 5
            properties("replication_num" = "1", "group_commit_interval_ms" = "2000")
        """

        GetDebugPoint().clearDebugPointsForAllBEs()
        try {
            sql "set group_commit = async_mode"
            GetDebugPoint().enableDebugPointForAllBEs("LocalFileWriter.sync.fail")
            // A forced synchronous plan bypasses the async WAL sync even after SET async_mode.
            if (isGroupCommitMode()) {
                sql "insert into test_group_commit_wal_sync_before_ack values (0, 0)"
            } else {
                test {
                    sql "insert into test_group_commit_wal_sync_before_ack values (0, 0)"
                    exception "injected WAL sync failure"
                }
            }

            // Verify positive async INSERT succeeds and commits when WAL sync is healthy.
            GetDebugPoint().disableDebugPointForAllBEs("LocalFileWriter.sync.fail")
            sql "insert into test_group_commit_wal_sync_before_ack values (1, 10)"
            def syncedVisible = false
            for (int i = 0; i < 30; i++) {
                def rows = sql "select count(*) from test_group_commit_wal_sync_before_ack where k = 1 and v = 10"
                if (rows[0][0] == 1) {
                    syncedVisible = true
                    break
                }
                sleep(1000)
            }
            assertTrue(syncedVisible, "async insert with group_commit_wal_sync_before_ack=true did not commit")
        } finally {
            GetDebugPoint().clearDebugPointsForAllBEs()
        }
    }
}
