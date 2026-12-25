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

suite("test_ivm_cross_db_drop_database") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    String srcDbForce = "test_ivm_drop_db_src_force"
    String srcDbNormal = "test_ivm_drop_db_src_normal"
    String mvDb = "test_ivm_drop_db_mv_db"

    sql """DROP DATABASE IF EXISTS `${mvDb}` FORCE"""
    sql """DROP DATABASE IF EXISTS `${srcDbForce}` FORCE"""
    sql """DROP DATABASE IF EXISTS `${srcDbNormal}` FORCE"""

    sql """CREATE DATABASE `${srcDbForce}`"""
    sql """CREATE DATABASE `${srcDbNormal}`"""
    sql """CREATE DATABASE `${mvDb}`"""

    sql """
        CREATE TABLE `${srcDbForce}`.t_base (
            id INT,
            k INT,
            v INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """
    sql """INSERT INTO `${srcDbForce}`.t_base VALUES (1, 1, 100), (2, 2, 200)"""

    sql """
        CREATE TABLE `${srcDbNormal}`.t_base2 (
            id INT,
            k INT,
            v INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """
    sql """INSERT INTO `${srcDbNormal}`.t_base2 VALUES (1, 1, 10)"""

    // Cross-db IVM and regular MTMV referencing srcDbForce.t_base.
    sql """
        CREATE MATERIALIZED VIEW `${mvDb}`.mv_ivm_force
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, SUM(v) AS sv FROM `${srcDbForce}`.t_base GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW `${mvDb}`.mv_complete_force
        BUILD DEFERRED REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, SUM(v) AS sv FROM `${srcDbForce}`.t_base GROUP BY k
    """
    // Cross-db IVM referencing srcDbNormal.t_base2 (dropped without FORCE).
    sql """
        CREATE MATERIALIZED VIEW `${mvDb}`.mv_ivm_normal
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, SUM(v) AS sv FROM `${srcDbNormal}`.t_base2 GROUP BY k
    """

    sql """REFRESH MATERIALIZED VIEW `${mvDb}`.mv_ivm_force COMPLETE"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_force", mvDb)

    sql """REFRESH MATERIALIZED VIEW `${mvDb}`.mv_complete_force COMPLETE"""
    waitingMTMVTaskFinishedByMvName("mv_complete_force", mvDb)

    sql """REFRESH MATERIALIZED VIEW `${mvDb}`.mv_ivm_normal COMPLETE"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_normal", mvDb)

    // 1. DROP DATABASE ... FORCE must transition downstream cross-db MVs to SCHEMA_CHANGE
    //    while leaving unrelated MVs in NORMAL.
    sql """DROP DATABASE `${srcDbForce}` FORCE"""

    order_qt_after_force_drop """
        SELECT Name, State, SchemaChangeDetail, SyncWithBaseTables
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name IN ('mv_ivm_force', 'mv_complete_force', 'mv_ivm_normal')
    """

    // 2. Non-FORCE DROP DATABASE must also transition downstream cross-db MVs to SCHEMA_CHANGE.
    sql """DROP DATABASE `${srcDbNormal}`"""

    order_qt_after_normal_drop """
        SELECT Name, State, SchemaChangeDetail, SyncWithBaseTables
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name = 'mv_ivm_normal'
    """

    // 3. Recreating the dropped database and table keeps the MV in SCHEMA_CHANGE until refreshed,
    //    and a subsequent INCREMENTAL refresh recovers to NORMAL and resumes incremental tracking.
    sql """CREATE DATABASE `${srcDbForce}`"""
    sql """
        CREATE TABLE `${srcDbForce}`.t_base (
            id INT,
            k INT,
            v INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """
    order_qt_after_recreate """
        SELECT Name, State, SchemaChangeDetail, SyncWithBaseTables
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name = 'mv_ivm_force'
    """

    sql """INSERT INTO `${srcDbForce}`.t_base VALUES (1, 1, 300), (3, 3, 400)"""
    sql """REFRESH MATERIALIZED VIEW `${mvDb}`.mv_ivm_force INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_force", mvDb)

    order_qt_after_recover_info """
        SELECT Name, State, SchemaChangeDetail, SyncWithBaseTables
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name = 'mv_ivm_force'
    """
    order_qt_after_recover_data """
        SELECT k, sv FROM `${mvDb}`.mv_ivm_force
    """

    sql """INSERT INTO `${srcDbForce}`.t_base VALUES (4, 1, 50)"""
    sql """REFRESH MATERIALIZED VIEW `${mvDb}`.mv_ivm_force INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_force", mvDb)

    order_qt_after_followup_inc """
        SELECT k, sv FROM `${mvDb}`.mv_ivm_force
    """
}
