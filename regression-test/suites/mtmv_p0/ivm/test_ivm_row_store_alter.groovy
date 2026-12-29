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

suite("test_ivm_row_store_alter") {
    sql """SET enable_materialized_view_rewrite = false;"""
    sql """SET enable_dml_materialized_view_rewrite = false;"""

    String dbName = context.config.getDbNameByFile(context.file)

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_row_store_hash"""
    sql """DROP TABLE IF EXISTS t_ivm_row_store_base"""

    sql """
        CREATE TABLE t_ivm_row_store_base (
            id INT NOT NULL,
            grp VARCHAR(16),
            val INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    sql """INSERT INTO t_ivm_row_store_base VALUES (1, 'a', 10), (2, 'b', 20)"""

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_row_store_hash
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS SELECT id, grp, val FROM t_ivm_row_store_base
    """

    def jobName = getJobName(dbName, "mv_ivm_row_store_hash")
    sql """REFRESH MATERIALIZED VIEW mv_ivm_row_store_hash COMPLETE"""
    waitingMTMVTaskFinished(jobName)

    // Enable row store online on the IVM MV and wait for schema change to finish
    sql """ALTER TABLE mv_ivm_row_store_hash SET ('store_row_column' = 'true')"""
    waitForSchemaChangeDone {
        sql """SHOW ALTER TABLE COLUMN WHERE TableName = 'mv_ivm_row_store_hash' ORDER BY CreateTime DESC LIMIT 1"""
        time 600
    }

    // Verify TopN lazy materialization reads the pre-ALTER converted row from the row store
    explain {
        sql("""SELECT id, grp, val FROM mv_ivm_row_store_hash ORDER BY id LIMIT 1""")
        contains("VMaterializeNode")
    }
    qt_after_alter_topn_before_dml """SELECT id, grp, val FROM mv_ivm_row_store_hash ORDER BY id LIMIT 1"""

    // Subsequent DML + strict REFRESH INCREMENTAL must succeed without PLAN_SIGNATURE_MISMATCH
    sql """UPDATE t_ivm_row_store_base SET val = 99 WHERE id = 1"""
    sql """DELETE FROM t_ivm_row_store_base WHERE id = 2"""
    sql """INSERT INTO t_ivm_row_store_base VALUES (3, 'c', 30)"""

    refreshIvm("mv_ivm_row_store_hash", "REFRESH MATERIALIZED VIEW mv_ivm_row_store_hash INCREMENTAL")
    def incrTask = latestIvmTask("mv_ivm_row_store_hash")
    def incrTaskQuery = """
        SELECT Status, IvmRefreshMethod
        FROM tasks('type' = 'mv')
        WHERE JobName = '${jobName}' AND TaskId = '${incrTask.TaskId}'
    """
    // The task turns SUCCESS before it publishes IvmRefreshMethod (shown as NULL until then),
    // so wait for the method first.
    awaitUntil(60) {
        def rows = sql_return_maparray(incrTaskQuery)
        def method = rows.isEmpty() ? null : rows[0].IvmRefreshMethod
        method != null && !(method.toString() in ["", "\\N"])
    }
    qt_after_row_store_task incrTaskQuery

    // Under committed-mode refresh, the task can report SUCCESS/INCREMENTAL before the new
    // version becomes VISIBLE; wait for the newly inserted id=3 row to be visible.
    awaitUntil(60) {
        def rows = sql_return_maparray("""SELECT id FROM mv_ivm_row_store_hash WHERE id = 3""")
        rows.size() == 1
    }

    order_qt_after_row_store_incr """SELECT id, grp, val FROM mv_ivm_row_store_hash ORDER BY id"""

    // Reads that depend on the online-enabled row store: a key-equality query is a short-circuit
    // point query candidate, and TopN lazy materialization fetches rows from the row store.
    order_qt_after_row_store_point """SELECT id, grp, val FROM mv_ivm_row_store_hash WHERE id = 1"""
    qt_after_row_store_topn """SELECT id, grp, val FROM mv_ivm_row_store_hash ORDER BY id LIMIT 1"""
}
