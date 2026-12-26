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

suite("test_ivm_agg_net_zero_delta") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_net_zero_mv"
    sql "DROP TABLE IF EXISTS ivm_net_zero_base"
    sql """
        CREATE TABLE ivm_net_zero_base (id INT, grp INT, amount DECIMAL(12, 2) NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "changelog.enable" = "true",
                    "changelog.need_historical_value" = "true",
                    "enable_unique_key_merge_on_write" = "true")
    """
    sql "INSERT INTO ivm_net_zero_base VALUES (1,1,10),(2,1,20),(3,2,0),(4,2,0),(5,3,NULL)"
    sql """
        CREATE MATERIALIZED VIEW ivm_net_zero_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ('replication_num' = '1')
        AS SELECT grp, SUM(amount) AS total, COUNT(*) AS cnt FROM ivm_net_zero_base GROUP BY grp
    """
    def refresh = {
        sql "REFRESH MATERIALIZED VIEW ivm_net_zero_mv INCREMENTAL"
        waitingMTMVTaskFinishedByMvName("ivm_net_zero_mv")
    }
    refresh()
    sql "INSERT INTO ivm_net_zero_base VALUES (1,1,15),(2,1,15)"
    order_qt_cancelled "REFRESH MATERIALIZED VIEW ivm_net_zero_mv INCREMENTAL WITH DRY RUN"
    refresh()
    order_qt_unchanged "SELECT grp, total, cnt FROM ivm_net_zero_mv"

    sql "INSERT INTO ivm_net_zero_base VALUES (1,1,16),(3,2,NULL)"
    refresh()
    sql "DELETE FROM ivm_net_zero_base WHERE id IN (4,5)"
    refresh()
    order_qt_hidden_count_and_last_null "SELECT grp, total, cnt FROM ivm_net_zero_mv"
}
