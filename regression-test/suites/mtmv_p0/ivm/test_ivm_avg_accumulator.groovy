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

suite("test_ivm_avg_accumulator") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"

    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_avg_acc_scalar"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_avg_acc_grouped"
    sql "DROP TABLE IF EXISTS ivm_avg_acc_base"
    sql """
        CREATE TABLE ivm_avg_acc_base (
            id INT NOT NULL, k INT NOT NULL, n BIGINT NULL,
            ti TINYINT, si SMALLINT, iv INT, li LARGEINT,
            fv FLOAT, dv DOUBLE, dc DECIMAL(18, 2)
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """
        INSERT INTO ivm_avg_acc_base (id, k, n) VALUES
            (1, 1, 5000000000000000000), (2, 1, 5000000000000000000),
            (3, 1, 0), (4, 2, 0), (5, 2, NULL)
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_avg_acc_scalar
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ("replication_num" = "1")
        AS SELECT AVG(n) AS avg_n FROM ivm_avg_acc_base WHERE k = 1
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_avg_acc_grouped
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ("replication_num" = "1")
        AS SELECT k, AVG(n) AS avg_n, COUNT(n) AS cnt, AVG(ti) AS avg_ti, AVG(si) AS avg_si,
                  AVG(iv) AS avg_i, AVG(li) AS avg_li, AVG(fv) AS avg_f, AVG(dv) AS avg_d,
                  AVG(dc) AS avg_dc
           FROM ivm_avg_acc_base GROUP BY k
    """
    sql "REFRESH MATERIALIZED VIEW ivm_avg_acc_scalar COMPLETE"
    waitingMTMVTaskFinishedByMvName("ivm_avg_acc_scalar")
    sql "REFRESH MATERIALIZED VIEW ivm_avg_acc_grouped COMPLETE"
    waitingMTMVTaskFinishedByMvName("ivm_avg_acc_grouped")
    sql "SET show_hidden_columns = true"
    order_qt_initial_state """
        SELECT __DORIS_IVM_AGG_0_SUM_COL__, __DORIS_IVM_AGG_0_COUNT_COL__ FROM ivm_avg_acc_scalar
    """
    sql "SET show_hidden_columns = false"

    sql """
        INSERT INTO ivm_avg_acc_base VALUES
            (6, 1, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            (7, 2, 5000000000000000000, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            (8, 2, 5000000000000000000, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            (9, 3, -5000000000000000000, -100, -30000, -2000000000, -9223372036854775809, -0.5, -0.5, -0.5),
            (10, 3, 10, 10, 10, 10, 10, 0.5, 0.5, 0.5)
    """
    sql "REFRESH MATERIALIZED VIEW ivm_avg_acc_scalar INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_avg_acc_scalar")
    order_qt_scalar "SELECT avg_n FROM ivm_avg_acc_scalar"
    sql "REFRESH MATERIALIZED VIEW ivm_avg_acc_grouped INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_avg_acc_grouped")
    order_qt_delta "SELECT k, avg_n, cnt FROM ivm_avg_acc_grouped ORDER BY k"

    sql "DELETE FROM ivm_avg_acc_base WHERE id = 9"
    sql "INSERT INTO ivm_avg_acc_base VALUES (11, 3, 20, 20, 20, 20, 20, 1.5, 1.5, 1.5)"
    sql "REFRESH MATERIALIZED VIEW ivm_avg_acc_grouped INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("ivm_avg_acc_grouped")
    order_qt_after_delete "SELECT * FROM ivm_avg_acc_grouped ORDER BY k"
    order_qt_base """
        SELECT k, AVG(n), COUNT(n), AVG(ti), AVG(si), AVG(iv), AVG(li), AVG(fv), AVG(dv), AVG(dc)
        FROM ivm_avg_acc_base GROUP BY k ORDER BY k
    """
}
