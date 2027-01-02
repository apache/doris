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

// SHOW ... WHERE and every SHOW TABLE STATUS answer from a query on information_schema that the frontend
// runs and reads itself. How the client gets the rows of its own queries must not change that query, and
// the query must show the client no more than its user may see.
suite("test_show_where_client_session", "query") {
    // SHOW COLUMNS ... WHERE also lists tables of the same name in other databases, so the names are unique.
    sql "DROP DATABASE IF EXISTS show_where_session FORCE"
    sql "CREATE DATABASE show_where_session"
    sql """
        CREATE TABLE show_where_session.show_where_session_t1 (k INT NOT NULL COMMENT 'the key', v VARCHAR(20))
        DUPLICATE KEY(k) COMMENT 'first' DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql """
        CREATE TABLE show_where_session.show_where_session_t2 (k INT)
        DUPLICATE KEY(k) COMMENT 'second' DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql """
        CREATE VIEW show_where_session.show_where_session_v1
        AS SELECT k FROM show_where_session.show_where_session_t1
    """

    // The other columns of SHOW TABLE STATUS hold times and sizes.
    def nameEngineAndComment = { row -> [row[0], row[1], row[17]] }

    // The client of a server-side prepared statement gets binary rows.
    def preparedUrl = getServerPrepareJdbcUrl(context.config.jdbcUrl, "show_where_session", false) +
            "&emulateUnsupportedPstmts=false"
    connect(context.config.jdbcUser, context.config.jdbcPassword, preparedUrl) {
        def runPrepared = { String tag, String statement, Closure rowConverter = null ->
            context.getConnection().prepareStatement(statement).withCloseable { stmt ->
                assertTrue(stmt instanceof com.mysql.cj.jdbc.ServerPreparedStatement)
                quickRunTest(tag, stmt, true, rowConverter)
            }
        }
        runPrepared("prepared_tables", "SHOW TABLES WHERE table_name LIKE '%session_t%'")
        runPrepared("prepared_full_tables", "SHOW FULL TABLES WHERE table_name LIKE '%1'")
        runPrepared("prepared_views", "SHOW VIEWS WHERE table_name LIKE '%'")
        runPrepared("prepared_databases", "SHOW DATABASES WHERE schema_name = 'show_where_session'")
        runPrepared("prepared_columns", "SHOW COLUMNS FROM show_where_session_t1 WHERE Field = 'k'")
        runPrepared("prepared_full_columns", "SHOW FULL COLUMNS FROM show_where_session_t1 WHERE Field LIKE '%'")
        runPrepared("prepared_table_status", "SHOW TABLE STATUS", nameEngineAndComment)
        runPrepared("prepared_table_status_like", "SHOW TABLE STATUS LIKE '%session_t%'", nameEngineAndComment)
        runPrepared("prepared_table_status_where", "SHOW TABLE STATUS WHERE Name LIKE '%1'", nameEngineAndComment)
    }

    // The limit is for the client's own SELECT statements.
    sql "SET sql_select_limit = 1"
    order_qt_select_limit_tables "SHOW TABLES FROM show_where_session WHERE table_name LIKE '%session_t%'"
    quickRunTest("select_limit_table_status",
            "SHOW TABLE STATUS FROM show_where_session", true, nameEngineAndComment)
    sql "SET sql_select_limit = DEFAULT"

    sql "DROP USER IF EXISTS show_where_session_user"
    sql "CREATE USER show_where_session_user IDENTIFIED BY 'Show_where_1'"
    sql "GRANT SELECT_PRIV ON show_where_session.show_where_session_t1 TO show_where_session_user"
    if (isCloudMode()) {
        def computeGroups = sql "SHOW COMPUTE GROUPS"
        sql "GRANT USAGE_PRIV ON COMPUTE GROUP '${computeGroups[0][0]}' TO show_where_session_user"
    }
    connect("show_where_session_user", "Show_where_1",
            context.config.buildUrlWithDb(context.config.jdbcUrl, "show_where_session")) {
        order_qt_user_tables "SHOW TABLES WHERE table_name LIKE '%'"
        quickRunTest("user_table_status", "SHOW TABLE STATUS", true, nameEngineAndComment)
    }
}
