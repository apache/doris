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

import org.awaitility.Awaitility
import static java.util.concurrent.TimeUnit.SECONDS

suite("test_remote_doris_background_job", "p0,external") {
    String host = context.config.otherConfigs.get("extArrowFlightSqlHost")
    String user = context.config.otherConfigs.get("extArrowFlightSqlUser")
    String password = context.config.otherConfigs.get("extArrowFlightSqlPassword")
    def frontends = sql "show frontends"
    String arrowPort = frontends[0][6]
    String httpPort = frontends[0][3]
    String thriftPort = frontends[0][5]
    String db = context.dbName
    String catalog = "test_remote_doris_background_job_catalog"
    String explainCatalog = "test_remote_doris_background_explain_catalog"

    sql "DROP JOB IF EXISTS WHERE jobName = 'test_remote_doris_background_job'"
    sql "DROP MATERIALIZED VIEW IF EXISTS remote_doris_background_mv"
    sql "DROP TABLE IF EXISTS remote_doris_background_source"
    sql "DROP TABLE IF EXISTS remote_doris_background_target"
    sql "DROP CATALOG IF EXISTS ${catalog}"
    sql "DROP CATALOG IF EXISTS ${explainCatalog}"

    sql """
        CREATE TABLE remote_doris_background_source (id INT NOT NULL, v INT)
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql """
        CREATE TABLE remote_doris_background_target (id INT NOT NULL, v INT)
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql "INSERT INTO remote_doris_background_source VALUES (1, 10), (2, 20)"
    sql """
        CREATE CATALOG ${catalog} PROPERTIES (
            'type' = 'doris',
            'fe_thrift_hosts' = '${host}:${thriftPort}',
            'fe_http_hosts' = 'http://${host}:${httpPort}',
            'fe_arrow_hosts' = '${host}:${arrowPort}',
            'user' = '${user}',
            'password' = '${password}',
            'use_arrow_flight' = 'true'
        )
    """

    String remoteTable = "${catalog}.${db}.remote_doris_background_source"
    order_qt_select "SELECT id, v FROM ${remoteTable}"
    sql "INSERT INTO remote_doris_background_target SELECT id, v FROM ${remoteTable}"
    order_qt_insert "SELECT id, v FROM remote_doris_background_target"
    sql "TRUNCATE TABLE remote_doris_background_target"

    // Metadata remains accessible, but the data query cannot use Flight on the HTTP port.
    // EXPLAIN must not attempt to execute a remote query, even with a leading SQL comment.
    sql """
        CREATE CATALOG ${explainCatalog} PROPERTIES (
            'type' = 'doris',
            'fe_thrift_hosts' = '${host}:${thriftPort}',
            'fe_http_hosts' = 'http://${host}:${httpPort}',
            'fe_arrow_hosts' = '${host}:${httpPort}',
            'user' = '${user}',
            'password' = '${password}',
            'use_arrow_flight' = 'true'
        )
    """
    def explainRows = sql """
        /* leading comment */ EXPLAIN SELECT id, v FROM ${explainCatalog}.${db}.remote_doris_background_source
    """
    assertTrue(explainRows.flatten().any { it.toString().contains("REMOTE_DORIS_SCAN_NODE") })

    try {
        sql """
            CREATE JOB test_remote_doris_background_job
            ON SCHEDULE EVERY 5 SECOND STARTS CURRENT_TIMESTAMP
            DO INSERT INTO ${db}.remote_doris_background_target SELECT id, v FROM ${remoteTable}
        """
        Awaitility.await("two remote Doris insert tasks").atMost(90, SECONDS).until {
            def jobs = sql """
                SELECT SucceedTaskCount, FailedTaskCount FROM jobs("type" = "insert")
                WHERE Name = 'test_remote_doris_background_job'
            """
            if (!jobs.isEmpty()) {
                assertEquals(0L, jobs[0][1] as long)
                return (jobs[0][0] as long) >= 2
            }
            return false
        }
    } finally {
        sql "DROP JOB IF EXISTS WHERE jobName = 'test_remote_doris_background_job'"
    }
    order_qt_job "SELECT id, v FROM remote_doris_background_target"

    sql """
        CREATE MATERIALIZED VIEW remote_doris_background_mv
        BUILD DEFERRED REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT id, v FROM ${remoteTable}
    """
    sql "REFRESH MATERIALIZED VIEW remote_doris_background_mv COMPLETE"
    waitingMTMVTaskFinishedByMvName("remote_doris_background_mv", db)
    order_qt_mv "SELECT id, v FROM remote_doris_background_mv"
}
