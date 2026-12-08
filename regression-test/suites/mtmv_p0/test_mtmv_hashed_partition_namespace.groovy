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

suite("test_mtmv_hashed_partition_namespace", "mtmv") {
    sql "DROP MATERIALIZED VIEW IF EXISTS hashed_partition_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS hashed_partition_both_mv"
    sql "DROP TABLE IF EXISTS hashed_partition_base"
    // This short value used to have exactly the same generated partition name as the long one.
    def longValue = "A" * 60
    def shortValue = "AAAAAAAAAAAAAAAAAAAAAAAAAAAA4378c3ef798feccd"
    sql """
        CREATE TABLE hashed_partition_base (
            k VARCHAR(100) NOT NULL,
            id INT
        )
        DUPLICATE KEY(k)
        PARTITION BY LIST(k) (
            PARTITION long_key VALUES IN ('${longValue}')
        )
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES('replication_num' = '1')
    """
    sql "INSERT INTO hashed_partition_base VALUES ('${longValue}', 1)"
    sql "SYNC"
    sql """
        CREATE MATERIALIZED VIEW hashed_partition_mv
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL
        PARTITION BY(k) DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES('replication_num' = '1')
        AS SELECT k, id FROM hashed_partition_base
    """
    waitingMTMVTaskFinishedByMvName("hashed_partition_mv")
    order_qt_initial "SELECT id, k FROM hashed_partition_mv"

    // Alignment and explicitly refreshing a not-yet-materialized short partition must not
    // confuse it with the previously generated long partition.
    sql "ALTER TABLE hashed_partition_base ADD PARTITION short_key VALUES IN ('${shortValue}')"
    sql "INSERT INTO hashed_partition_base VALUES ('${shortValue}', 2)"
    sql "SYNC"
    sql "REFRESH MATERIALIZED VIEW hashed_partition_mv PARTITIONS(p_${shortValue})"
    waitingMTMVTaskFinishedByMvName("hashed_partition_mv")
    order_qt_aligned "SELECT id, k FROM hashed_partition_mv"

    // The same two keys must also coexist when both are present at MV creation.
    sql """
        CREATE MATERIALIZED VIEW hashed_partition_both_mv
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL
        PARTITION BY(k) DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES('replication_num' = '1')
        AS SELECT k, id FROM hashed_partition_base
    """
    waitingMTMVTaskFinishedByMvName("hashed_partition_both_mv")
    order_qt_created "SELECT id, k FROM hashed_partition_both_mv"
}
