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

suite("test_owner_mtmv") {
    String dbName = context.config.getDbNameByFile(context.file)
    String baseTbl = "t_owner_mtmv_base"
    String partBaseTbl = "t_owner_mtmv_part_base"
    String mvName = "mv_owner_mtmv_basic"
    String rpMvName = "mv_owner_mtmv_row_policy"
    String partRpMvName = "mv_owner_mtmv_part_rp"
    String ownerUser = "u_mtmv_owner_basic"
    String rpOwnerUser = "u_mtmv_owner_rp"
    String pwd = "Password123!"

    sql """drop materialized view if exists ${mvName};"""
    sql """drop materialized view if exists ${rpMvName};"""
    sql """drop materialized view if exists ${partRpMvName};"""
    sql """drop table if exists ${baseTbl};"""
    sql """drop table if exists ${partBaseTbl};"""
    sql """drop row policy if exists rp_mtmv_owner on ${dbName}.${baseTbl} for ${rpOwnerUser};"""
    sql """drop row policy if exists rp_mtmv_owner_part on ${dbName}.${partBaseTbl} for ${rpOwnerUser};"""
    sql """drop user if exists '${ownerUser}'@'%';"""
    sql """drop user if exists '${rpOwnerUser}'@'%';"""

    sql """
        CREATE TABLE ${baseTbl} (
            id INT,
            val VARCHAR(32)
        )
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES ("replication_num" = "1");
    """
    sql """INSERT INTO ${baseTbl} VALUES (1, 'a'), (2, 'b'), (3, 'c');"""

    sql """CREATE DATABASE IF NOT EXISTS regression_test;"""
    // 1. User with CREATE on MV + SELECT on base table (no LOAD_PRIV) creates and refreshes MV.
    sql """CREATE USER '${ownerUser}'@'%' IDENTIFIED BY '${pwd}';"""
    sql """GRANT SELECT_PRIV ON regression_test.* TO '${ownerUser}'@'%';"""
    sql """GRANT SELECT_PRIV ON ${dbName}.${baseTbl} TO '${ownerUser}'@'%';"""
    sql """GRANT CREATE_PRIV, SELECT_PRIV ON ${dbName}.${mvName} TO '${ownerUser}'@'%';"""
    if (isCloudMode()) {
        def clusters = sql_return_maparray "SHOW COMPUTE GROUPS"
        if (!clusters.isEmpty()) {
            def cg = clusters[0].Name
            sql """GRANT USAGE_PRIV ON COMPUTE GROUP '${cg}' TO '${ownerUser}'@'%';"""
            sql """SET PROPERTY FOR '${ownerUser}' 'default_compute_group' = '${cg}';"""
        }
    }

    connect(ownerUser, pwd, context.config.jdbcUrl) {
        sql """use ${dbName};"""
        sql """
            CREATE MATERIALIZED VIEW ${mvName}
            BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES ("replication_num" = "1")
            AS SELECT id, val FROM ${baseTbl};
        """
    }

    def jobName = getJobName(dbName, mvName)
    waitingMTMVTaskFinished(jobName)
    order_qt_owner_info "SELECT Name, Owner FROM mv_infos('database'='${dbName}') WHERE Name='${mvName}'"
    order_qt_job_user "SELECT MvName, User FROM jobs('type'='mv') WHERE MvName='${mvName}' AND MvDatabaseName='${dbName}'"
    order_qt_initial_data "SELECT id, val FROM ${mvName}"

    // 2. Revoking owner's SELECT on base table causes refresh triggered by root to fail.
    sql """REVOKE SELECT_PRIV ON ${dbName}.${baseTbl} FROM '${ownerUser}'@'%';"""
    sql """INSERT INTO ${baseTbl} VALUES (4, 'd');"""
    sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE;"""
    waitingMTMVTaskFinishedNotNeedSuccess(jobName)
    def revokeSelectTasks = sql_return_maparray """
        SELECT Status, ErrorMsg FROM tasks('type'='mv')
        WHERE MvName='${mvName}' AND MvDatabaseName='${dbName}'
        ORDER BY CreateTime DESC LIMIT 1
    """
    assertEquals("FAILED", revokeSelectTasks[0].Status)

    // Restoring SELECT_PRIV allows refresh to succeed again.
    sql """GRANT SELECT_PRIV ON ${dbName}.${baseTbl} TO '${ownerUser}'@'%';"""
    sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE;"""
    waitingMTMVTaskFinished(jobName)
    order_qt_after_restore_select "SELECT id, val FROM ${mvName}"

    // 3. Revoking owner's CREATE_PRIV on MV causes refresh to fail; restoring makes it succeed.
    sql """REVOKE CREATE_PRIV ON ${dbName}.${mvName} FROM '${ownerUser}'@'%';"""
    sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE;"""
    waitingMTMVTaskFinishedNotNeedSuccess(jobName)
    def revokeCreateTasks = sql_return_maparray """
        SELECT Status, ErrorMsg FROM tasks('type'='mv')
        WHERE MvName='${mvName}' AND MvDatabaseName='${dbName}'
        ORDER BY CreateTime DESC LIMIT 1
    """
    assertEquals("FAILED", revokeCreateTasks[0].Status)

    sql """GRANT CREATE_PRIV ON ${dbName}.${mvName} TO '${ownerUser}'@'%';"""
    sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE;"""
    waitingMTMVTaskFinished(jobName)

    // 4. Dropping the owner fails subsequent refreshes fast with an explicit owner-missing error.
    sql """DROP USER '${ownerUser}'@'%';"""
    sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE;"""
    waitingMTMVTaskFinishedNotNeedSuccess(jobName)
    def droppedOwnerTasks = sql_return_maparray """
        SELECT Status, ErrorMsg FROM tasks('type'='mv')
        WHERE MvName='${mvName}' AND MvDatabaseName='${dbName}'
        ORDER BY CreateTime DESC LIMIT 1
    """
    assertEquals("FAILED", droppedOwnerTasks[0].Status)
    assertTrue(droppedOwnerTasks[0].ErrorMsg.contains("does not exist"))

    // 5. Row policy on owner applies to MV refresh and does not mis-rewrite unrestricted root queries.
    sql """CREATE USER '${rpOwnerUser}'@'%' IDENTIFIED BY '${pwd}';"""
    sql """GRANT SELECT_PRIV ON regression_test.* TO '${rpOwnerUser}'@'%';"""
    sql """GRANT SELECT_PRIV ON ${dbName}.${baseTbl} TO '${rpOwnerUser}'@'%';"""
    sql """GRANT CREATE_PRIV, SELECT_PRIV ON ${dbName}.${rpMvName} TO '${rpOwnerUser}'@'%';"""
    if (isCloudMode()) {
        def clusters = sql_return_maparray "SHOW COMPUTE GROUPS"
        if (!clusters.isEmpty()) {
            def cg = clusters[0].Name
            sql """GRANT USAGE_PRIV ON COMPUTE GROUP '${cg}' TO '${rpOwnerUser}'@'%';"""
            sql """SET PROPERTY FOR '${rpOwnerUser}' 'default_compute_group' = '${cg}';"""
        }
    }
    sql """
        CREATE ROW POLICY rp_mtmv_owner ON ${dbName}.${baseTbl}
        AS RESTRICTIVE TO ${rpOwnerUser} USING (id > 1);
    """

    connect(rpOwnerUser, pwd, context.config.jdbcUrl) {
        sql """use ${dbName};"""
        sql """
            CREATE MATERIALIZED VIEW ${rpMvName}
            BUILD IMMEDIATE REFRESH COMPLETE ON MANUAL
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES ("replication_num" = "1")
            AS SELECT id, val FROM ${baseTbl};
        """
    }

    def rpJobName = getJobName(dbName, rpMvName)
    waitingMTMVTaskFinished(rpJobName)
    order_qt_rp_mv_data "SELECT id, val FROM ${rpMvName}"

    // Owner with the matching row policy can transparently rewrite queries on base table to the MV.
    connect(rpOwnerUser, pwd, context.config.jdbcUrl) {
        sql """use ${dbName};"""
        sql """SET enable_materialized_view_rewrite = true;"""
        def ownerExplain = sql """EXPLAIN SELECT id, val FROM ${baseTbl}"""
        def explainText = ownerExplain.toString()
        assertTrue(explainText.contains("TABLE: ${dbName}.${rpMvName}"),
                "Expected owner query scan node to use ${rpMvName}, explain: ${explainText}")
        order_qt_owner_base_with_rp "SELECT id, val FROM ${baseTbl}"
    }

    // Unrestricted root query on base table must still see all rows (including id=1).
    sql """SET enable_materialized_view_rewrite = true;"""
    order_qt_root_base_data "SELECT id, val FROM ${baseTbl}"

    // Dropping the row policy without rebuilding must still not expose stale filtered MV rows to rewrite.
    sql """drop row policy if exists rp_mtmv_owner on ${dbName}.${baseTbl} for ${rpOwnerUser};"""
    order_qt_root_base_after_drop_rp "SELECT id, val FROM ${baseTbl}"
    connect(rpOwnerUser, pwd, context.config.jdbcUrl) {
        sql """use ${dbName};"""
        sql """SET enable_materialized_view_rewrite = true;"""
        order_qt_owner_base_after_drop_rp "SELECT id, val FROM ${baseTbl}"
    }

    // After a complete refresh without any policy, the MV contains all rows again.
    sql """REFRESH MATERIALIZED VIEW ${rpMvName} COMPLETE;"""
    waitingMTMVTaskFinished(rpJobName)
    order_qt_rp_mv_after_rebuild "SELECT id, val FROM ${rpMvName}"

    // 6. Admin altering workload_group validates USAGE against the MV owner, not admin.
    test {
        sql """ALTER MATERIALIZED VIEW ${rpMvName} SET ("workload_group" = "wg_owner_no_priv_test");"""
        exception "Access denied"
    }

    // 7. Partitioned MV + row policy exercises both partition predicate and owner row filter together.
    sql """
        CREATE TABLE ${partBaseTbl} (
            dt DATE,
            id INT,
            val VARCHAR(32)
        )
        PARTITION BY RANGE(dt) (
            PARTITION p1 VALUES [("2024-01-01"), ("2024-01-02")),
            PARTITION p2 VALUES [("2024-01-02"), ("2024-01-03"))
        )
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES ("replication_num" = "1");
    """
    sql """INSERT INTO ${partBaseTbl} VALUES ('2024-01-01', 1, 'a'), ('2024-01-01', 2, 'b'), ('2024-01-02', 1, 'c'), ('2024-01-02', 3, 'd');"""
    sql """GRANT SELECT_PRIV ON ${dbName}.${partBaseTbl} TO '${rpOwnerUser}'@'%';"""
    sql """GRANT CREATE_PRIV, SELECT_PRIV ON ${dbName}.${partRpMvName} TO '${rpOwnerUser}'@'%';"""
    sql """
        CREATE ROW POLICY rp_mtmv_owner_part ON ${dbName}.${partBaseTbl}
        AS RESTRICTIVE TO ${rpOwnerUser} USING (id > 1);
    """

    connect(rpOwnerUser, pwd, context.config.jdbcUrl) {
        sql """use ${dbName};"""
        sql """
            CREATE MATERIALIZED VIEW ${partRpMvName}
            BUILD IMMEDIATE REFRESH AUTO ON MANUAL
            PARTITION BY (dt)
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES ("replication_num" = "1")
            AS SELECT dt, id, val FROM ${partBaseTbl};
        """
    }
    def partRpJobName = getJobName(dbName, partRpMvName)
    waitingMTMVTaskFinished(partRpJobName)
    order_qt_part_rp_mv_data "SELECT dt, id, val FROM ${partRpMvName}"

    // Dropping the row policy causes the next AUTO refresh to detect policy signature mismatch
    // and escalate to COMPLETE refresh even without new base-table writes.
    sql """drop row policy if exists rp_mtmv_owner_part on ${dbName}.${partBaseTbl} for ${rpOwnerUser};"""
    sql """REFRESH MATERIALIZED VIEW ${partRpMvName} AUTO;"""
    waitingMTMVTaskFinished(partRpJobName)
    order_qt_part_rp_mv_after_auto_refresh "SELECT dt, id, val FROM ${partRpMvName}"

    sql """drop row policy if exists rp_mtmv_owner on ${dbName}.${baseTbl} for ${rpOwnerUser};"""
    sql """drop user if exists '${rpOwnerUser}'@'%';"""
}
