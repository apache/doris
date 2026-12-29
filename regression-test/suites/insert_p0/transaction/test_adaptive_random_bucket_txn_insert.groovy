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

suite("test_adaptive_random_bucket_txn_insert", "p0,nonConcurrent") {
    if (!isCloudMode()) {
        return
    }

    def tableName = "test_adaptive_random_bucket_txn_insert"
    def enableAdaptiveRandomBucketConfig =
            sql """ ADMIN SHOW FRONTEND CONFIG LIKE 'enable_adaptive_random_bucket_load'; """
    String oldEnableAdaptiveRandomBucket = enableAdaptiveRandomBucketConfig[0][1]

    try {
        sql """ ADMIN SET FRONTEND CONFIG ('enable_adaptive_random_bucket_load' = 'true') """
        sql """ DROP TABLE IF EXISTS ${tableName} """
        // With a single bucket the partition has one tablet, so transactions dispatched to any
        // other backend in the compute group must route writes to the tablet owner instead of
        // failing with "unknown partition channel".
        sql """
            CREATE TABLE ${tableName} (
                k int NOT NULL,
                v string
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY RANDOM BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1"
            )
        """

        int txnCount = 20
        int rowsPerTxn = 2
        for (int i = 0; i < txnCount; i++) {
            int firstKey = i * rowsPerTxn
            int secondKey = firstKey + 1
            sql "BEGIN"
            try {
                sql """ INSERT INTO ${tableName} VALUES (${firstKey}, 'v_${firstKey}') """
                sql """ INSERT INTO ${tableName} VALUES (${secondKey}, 'v_${secondKey}') """
                sql "COMMIT"
            } catch (Throwable t) {
                try {
                    sql "ROLLBACK"
                } catch (Throwable ignored) {
                }
                throw t
            }
        }

        // Verify rollback leaves committed rows intact.
        sql "BEGIN"
        sql """ INSERT INTO ${tableName} VALUES (-1, 'rolled_back') """
        sql "ROLLBACK"

        sql "sync"

        def stats = sql "SELECT count(*), min(k), max(k) FROM ${tableName}"
        assertEquals(txnCount * rowsPerTxn, stats[0][0] as int)
        assertEquals(0, stats[0][1] as int)
        assertEquals(txnCount * rowsPerTxn - 1, stats[0][2] as int)
    } finally {
        sql """ ADMIN SET FRONTEND CONFIG ('enable_adaptive_random_bucket_load' = '${oldEnableAdaptiveRandomBucket}') """
    }
}
