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

    // 1. DROP DATABASE ... FORCE must transition downstream cross-db MVs to SCHEMA_CHANGE.
    sql """DROP DATABASE `${srcDbForce}` FORCE"""

    def ivmForceInfo = sql_return_maparray """
        SELECT State, SchemaChangeDetail
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name = 'mv_ivm_force'
    """
    assertEquals(1, ivmForceInfo.size())
    assertEquals("SCHEMA_CHANGE", ivmForceInfo[0].State)
    assertTrue(ivmForceInfo[0].SchemaChangeDetail.toString().contains("The base table has been deleted:"))

    def completeForceInfo = sql_return_maparray """
        SELECT State, SchemaChangeDetail
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name = 'mv_complete_force'
    """
    assertEquals(1, completeForceInfo.size())
    assertEquals("SCHEMA_CHANGE", completeForceInfo[0].State)
    assertTrue(completeForceInfo[0].SchemaChangeDetail.toString().contains("The base table has been deleted:"))

    // 2. Non-FORCE DROP DATABASE must also transition downstream cross-db MVs to SCHEMA_CHANGE.
    sql """DROP DATABASE `${srcDbNormal}`"""

    def ivmNormalInfo = sql_return_maparray """
        SELECT State, SchemaChangeDetail
        FROM mv_infos('database' = '${mvDb}')
        WHERE Name = 'mv_ivm_normal'
    """
    assertEquals(1, ivmNormalInfo.size())
    assertEquals("SCHEMA_CHANGE", ivmNormalInfo[0].State)
    assertTrue(ivmNormalInfo[0].SchemaChangeDetail.toString().contains("The base table has been deleted:"))

    // 3. Recreating the dropped database and table keeps the MV in SCHEMA_CHANGE (does not stay NORMAL).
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
    def afterRecreate = sql_return_maparray """
        SELECT State FROM mv_infos('database' = '${mvDb}') WHERE Name = 'mv_ivm_force'
    """
    assertEquals(1, afterRecreate.size())
    assertEquals("SCHEMA_CHANGE", afterRecreate[0].State)
}
