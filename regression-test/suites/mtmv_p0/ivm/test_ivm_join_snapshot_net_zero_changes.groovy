// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_ivm_join_snapshot_net_zero_changes") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"

    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_snapshot_net_zero_mv"
    sql "DROP TABLE IF EXISTS ivm_snapshot_net_zero_fact"
    sql "DROP TABLE IF EXISTS ivm_snapshot_net_zero_dim"
    sql """
        CREATE TABLE ivm_snapshot_net_zero_fact (id INT NOT NULL, dim_id INT NOT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true")
    """
    sql """
        CREATE TABLE ivm_snapshot_net_zero_dim (id INT NOT NULL, label VARCHAR(20) NOT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true")
    """
    sql "INSERT INTO ivm_snapshot_net_zero_dim VALUES (1, 'first'), (2, 'second')"
    sql "INSERT INTO ivm_snapshot_net_zero_fact VALUES (10, 2)"
    sql "SYNC"
    def definition = """
        SELECT f.id, f.dim_id, d.label FROM ivm_snapshot_net_zero_fact f
        LEFT JOIN ivm_snapshot_net_zero_dim d ON f.dim_id = d.id
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_snapshot_net_zero_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ("replication_num"="1")
        AS ${definition}
    """
    sql "REFRESH MATERIALIZED VIEW ivm_snapshot_net_zero_mv COMPLETE"
    waitingMTMVTaskFinishedByMvName("ivm_snapshot_net_zero_mv")

    // The new left row needs the right row from the old snapshot. The right delta is empty.
    sql "INSERT INTO ivm_snapshot_net_zero_dim VALUES (1, 'first')"
    sql "INSERT INTO ivm_snapshot_net_zero_fact VALUES (20, 1)"
    sql "SYNC"
    sql "REFRESH MATERIALIZED VIEW ivm_snapshot_net_zero_mv INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_snapshot_net_zero_mv")
    quickTest("join_reads_net_zero_key_from_old_snapshot",
            "SELECT id, dim_id, label FROM ivm_snapshot_net_zero_mv ORDER BY id",
            "${definition} ORDER BY f.id")
}
