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

suite("test_ivm_unpartitioned_rename_replace") {
    sql """SET enable_materialized_view_rewrite = false;"""
    sql """SET enable_dml_materialized_view_rewrite = false;"""

    String dbName = context.config.getDbNameByFile(context.file)

    def waitPublishedIvmTask = { String jobName, String prevTaskId ->
        def published = null
        awaitUntil(120) {
            def rows = sql_return_maparray """
                SELECT TaskId, Status, IvmRefreshMethod
                FROM tasks('type' = 'mv')
                WHERE JobName = '${jobName}'
                ORDER BY CreateTime DESC, TaskId DESC
                LIMIT 1
            """
            if (rows.isEmpty()) {
                return false
            }
            def row = rows[0]
            def taskId = row.TaskId.toString()
            def status = row.Status.toString()
            def method = row.IvmRefreshMethod == null ? "" : row.IvmRefreshMethod.toString()
            if (taskId != prevTaskId && status == "SUCCESS" && !(method in ["", "\\N"])) {
                published = row
                return true
            }
            return false
        }
        return published
    }

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unp_ren"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unp_ren_new"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unp_rep_a"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unp_rep_b"""
    sql """DROP TABLE IF EXISTS t_ivm_unp_ren"""

    sql """
        CREATE TABLE t_ivm_unp_ren (
            dt DATE NOT NULL,
            id INT NOT NULL,
            v INT
        ) UNIQUE KEY(dt, id)
        PARTITION BY RANGE(dt) (
            PARTITION p1 VALUES [('2026-01-01'), ('2026-01-02')),
            PARTITION p2 VALUES [('2026-01-02'), ('2026-01-03'))
        )
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    sql """INSERT INTO t_ivm_unp_ren VALUES ('2026-01-01', 1, 10), ('2026-01-02', 2, 20)"""

    // 1. Unpartitioned IVM MV RENAME
    sql """
        CREATE MATERIALIZED VIEW mv_unp_ren
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(dt) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT dt, SUM(v) AS sv FROM t_ivm_unp_ren GROUP BY dt
    """

    def jobRen = getJobName(dbName, "mv_unp_ren")
    sql """REFRESH MATERIALIZED VIEW mv_unp_ren COMPLETE"""
    def renCompleteTask = waitPublishedIvmTask(jobRen, null)

    sql """ALTER MATERIALIZED VIEW mv_unp_ren RENAME mv_unp_ren_new"""

    sql """INSERT INTO t_ivm_unp_ren VALUES ('2026-01-01', 3, 30)"""
    sql """REFRESH MATERIALIZED VIEW mv_unp_ren_new INCREMENTAL"""
    def renIncrTask = waitPublishedIvmTask(jobRen, renCompleteTask.TaskId.toString())
    assertEquals("SUCCESS", renIncrTask.Status.toString())
    assertEquals("INCREMENTAL", renIncrTask.IvmRefreshMethod.toString())

    order_qt_after_rename """SELECT dt, sv FROM mv_unp_ren_new ORDER BY dt"""

    // 2. Unpartitioned IVM MV REPLACE (swap = true)
    sql """
        CREATE MATERIALIZED VIEW mv_unp_rep_a
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(dt) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT dt, SUM(v) AS sv FROM t_ivm_unp_ren GROUP BY dt
    """
    sql """
        CREATE MATERIALIZED VIEW mv_unp_rep_b
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(dt) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT dt, SUM(v) AS sv FROM t_ivm_unp_ren GROUP BY dt
    """

    def jobRepA = getJobName(dbName, "mv_unp_rep_a")
    def jobRepB = getJobName(dbName, "mv_unp_rep_b")
    sql """REFRESH MATERIALIZED VIEW mv_unp_rep_a COMPLETE"""
    waitPublishedIvmTask(jobRepA, null)
    sql """REFRESH MATERIALIZED VIEW mv_unp_rep_b COMPLETE"""
    def repBCompleteTask = waitPublishedIvmTask(jobRepB, null)

    sql """ALTER MATERIALIZED VIEW mv_unp_rep_a REPLACE WITH MATERIALIZED VIEW mv_unp_rep_b PROPERTIES('swap' = 'true')"""

    sql """INSERT INTO t_ivm_unp_ren VALUES ('2026-01-02', 4, 40)"""
    sql """REFRESH MATERIALIZED VIEW mv_unp_rep_a INCREMENTAL"""
    def repIncrTask = waitPublishedIvmTask(jobRepB, repBCompleteTask.TaskId.toString())
    assertEquals("SUCCESS", repIncrTask.Status.toString())
    assertEquals("INCREMENTAL", repIncrTask.IvmRefreshMethod.toString())

    order_qt_after_replace """SELECT dt, sv FROM mv_unp_rep_a ORDER BY dt"""
}
