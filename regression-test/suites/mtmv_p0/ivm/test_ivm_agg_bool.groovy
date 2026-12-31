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

suite("test_ivm_agg_bool") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_bool_grouped"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_bool_scalar"
    sql "DROP TABLE IF EXISTS ivm_bool_base"
    sql """
        CREATE TABLE ivm_bool_base (id INT, k INT, flag BOOLEAN, required_flag BOOLEAN NOT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true',
                    'changelog.enable' = 'true', 'changelog.need_historical_value' = 'true')
    """
    sql """INSERT INTO ivm_bool_base VALUES (1, 1, TRUE, TRUE), (2, 1, TRUE, FALSE), (3, 1, FALSE, TRUE),
            (4, 1, NULL, TRUE), (5, 2, NULL, FALSE), (6, 3, FALSE, TRUE)"""
    def grouped = """SELECT k, BOOL_AND(flag) AS all_true, BOOL_OR(flag) AS any_true, COUNT(flag) AS cnt,
                            BOOL_AND(required_flag) AS required_all, BOOL_OR(required_flag) AS required_any
                     FROM ivm_bool_base GROUP BY k"""
    def scalar = """SELECT BOOL_AND(NOT flag) AS all_false, BOOL_OR(NOT flag) AS any_false FROM ivm_bool_base"""
    sql """CREATE MATERIALIZED VIEW ivm_bool_grouped BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
           DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ('replication_num' = '1') AS ${grouped}"""
    sql """CREATE MATERIALIZED VIEW ivm_bool_scalar BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
           DISTRIBUTED BY RANDOM BUCKETS 1 PROPERTIES ('replication_num' = '1') AS ${scalar}"""

    def refresh = { mode ->
        for (def mv in ['ivm_bool_grouped', 'ivm_bool_scalar']) {
            if (mode == 'INCREMENTAL') {
                sql "REFRESH MATERIALIZED VIEW ${mv} INCREMENTAL WITH DRY RUN"
            }
            sql "REFRESH MATERIALIZED VIEW ${mv} ${mode}"
            waitingMTMVTaskFinishedByMvName(mv)
        }
        order_qt_grouped "SELECT * FROM ivm_bool_grouped"
        order_qt_grouped_source grouped
        order_qt_scalar "SELECT * FROM ivm_bool_scalar"
        order_qt_scalar_source scalar
    }
    refresh('COMPLETE')
    sql "DELETE FROM ivm_bool_base WHERE id IN (1, 3, 6)"
    sql "INSERT INTO ivm_bool_base VALUES (5, 2, FALSE, FALSE), (7, 4, TRUE, TRUE)"
    refresh('INCREMENTAL')
    // The last row of group 3 was deleted. A complete refresh could mask a failed retraction.
    qt_group_delete_refresh """SELECT Status, IvmRefreshMethod FROM tasks('type'='mv')
            WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'ivm_bool_grouped'
            ORDER BY CreateTime DESC, TaskId DESC LIMIT 1"""
    sql "INSERT INTO ivm_bool_base VALUES (2, 1, NULL, TRUE), (5, 2, TRUE, TRUE), (7, 4, FALSE, FALSE)"
    refresh('INCREMENTAL')
    sql "DELETE FROM ivm_bool_base WHERE id IN (5, 7)"
    refresh('INCREMENTAL')
    sql "DELETE FROM ivm_bool_base WHERE k = 1"
    refresh('INCREMENTAL')
}
