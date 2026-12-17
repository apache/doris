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

suite("test_ivm_unnamed_agg", "mtmv") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_unnamed_avg"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_unnamed_mixed"
    sql "DROP TABLE IF EXISTS ivm_unnamed_base"
    sql """
        CREATE TABLE ivm_unnamed_base (k BIGINT, v DECIMAL(10, 2))
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "changelog.enable" = "true", "changelog.need_historical_value" = "true")
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_unnamed_avg
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        PROPERTIES ("replication_num" = "1")
        AS SELECT AVG(v) FROM ivm_unnamed_base
    """
    waitingMTMVTaskFinishedByMvName("ivm_unnamed_avg")
    sql """
        CREATE MATERIALIZED VIEW ivm_unnamed_mixed
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        PROPERTIES ("replication_num" = "1")
        AS SELECT /*+ SET_VAR(query_timeout=180) */ k, SUM(v), COUNT(v), AVG(v) AS mean_v
           FROM ivm_unnamed_base GROUP BY k
    """
    waitingMTMVTaskFinishedByMvName("ivm_unnamed_mixed")

    sql "INSERT INTO ivm_unnamed_base VALUES (1, 100)"
    ivm_hidden_qt("unnamed_dry_run", "REFRESH MATERIALIZED VIEW ivm_unnamed_avg INCREMENTAL WITH DRY RUN")
    sql "REFRESH MATERIALIZED VIEW ivm_unnamed_avg INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_unnamed_avg")
    order_qt_avg "SELECT __avg_0 FROM ivm_unnamed_avg"
    sql "REFRESH MATERIALIZED VIEW ivm_unnamed_mixed INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_unnamed_mixed")
    order_qt_mixed "SELECT k, __sum_1, __count_2, mean_v FROM ivm_unnamed_mixed"

    sql "INSERT INTO ivm_unnamed_base VALUES (1, NULL), (2, 30)"
    sql "REFRESH MATERIALIZED VIEW ivm_unnamed_mixed INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_unnamed_mixed")
    order_qt_updated "SELECT k, __sum_1, __count_2, mean_v FROM ivm_unnamed_mixed"
}
