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

suite("test_flight_jdbc_update", "arrow_flight_sql") {
    jdbc_sql "DROP TABLE IF EXISTS flight_jdbc_update"
    jdbc_sql """
        CREATE TABLE flight_jdbc_update (k INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    def connection = context.getArrowFlightSqlConnection()
    connection.createStatement().withCloseable { statement ->
        test {
            sql("") { query ->
                [[statement.executeUpdate(query)]]
            }
            exception "Statement update SQL cannot be empty"
        }
        // A nonempty request with no statements remains a valid no-op.
        statement.executeUpdate("/* comment */;")
        statement.executeUpdate("USE information_schema")
        statement.executeUpdate("USE ${context.dbName}")
        def count = statement.executeUpdate("INSERT INTO flight_jdbc_update VALUES (1), (2)")
        def large = statement.executeLargeUpdate("INSERT INTO flight_jdbc_update VALUES (3)")
        def empty = statement.executeUpdate("INSERT INTO flight_jdbc_update SELECT 4 WHERE 1 = 0")
        def hasRows = statement.execute("INSERT INTO flight_jdbc_update VALUES (5)")
        qt_statement "SELECT ${count}, ${large}, ${empty}, ${hasRows}, ${statement.getUpdateCount()}"

        def prefixed = statement.executeUpdate("SET @flight_key = 8; INSERT INTO flight_jdbc_update VALUES (@flight_key)")
        qt_prefixed "SELECT ${prefixed}, k FROM flight_jdbc_update WHERE k = 8 ORDER BY k"

        statement.executeUpdate("UNSET SESSION VARIABLE query_timeout")
        statement.executeUpdate("SET @flight_default_timeout = @@session.query_timeout")
        statement.executeUpdate("SET SESSION query_timeout = 71")
        test {
            sql("INSERT INTO flight_jdbc_update SELECT " +
                    "/*+ SET_VAR(max_execution_time=17000, no_such_flight_variable=1) */ 10") { query ->
                [[statement.executeUpdate(query)]]
            }
            exception "Can not set session variable 'no_such_flight_variable'"
        }
        statement.executeQuery("SELECT @@session.query_timeout").withCloseable { result ->
            result.next()
            qt_timeout "SELECT ${result.getInt(1)}"
        }

        def prefix = "UNSET SESSION VARIABLE query_timeout"
        if (isCloudMode()) {
            def group = sql_return_maparray("SHOW COMPUTE GROUPS").find { it.IsCurrent == "TRUE" }
            prefix += "; USE @`${group.Name}`"
        }
        def unset = statement.executeUpdate("${prefix}; INSERT INTO flight_jdbc_update " +
                "SELECT 13 WHERE @@session.query_timeout = @flight_default_timeout")
        qt_unset "SELECT ${unset}, k FROM flight_jdbc_update WHERE k = 13 ORDER BY k"

        // Reuse the connection so that a missed rollback would also commit the first row.
        statement.executeUpdate("SET @flight_txn_key = 22")
        statement.execute("BEGIN")
        statement.executeUpdate("INSERT INTO flight_jdbc_update VALUES (11)")
        statement.executeUpdate("ROLLBACK")
        statement.executeUpdate("BEGIN")
        statement.executeUpdate("INSERT INTO flight_jdbc_update VALUES (@flight_txn_key)")
        statement.executeUpdate("COMMIT")
        qt_transaction "SELECT k FROM flight_jdbc_update WHERE k IN (11, 22) ORDER BY k"

        statement.executeUpdate("ANALYZE TABLE flight_jdbc_update WITH SYNC")
        def autoAnalyze = statement.executeUpdate(
                "ANALYZE TABLE flight_jdbc_update PROPERTIES('use.auto.analyzer'='true')")
        qt_auto_analyze "SELECT ${autoAnalyze}"
        test {
            sql("ANALYZE TABLE flight_jdbc_update") { query ->
                [[statement.executeUpdate(query)]]
            }
            exception "Statement updates cannot return a result set"
        }
        test {
            sql("INSERT INTO flight_jdbc_update VALUES (12); SELECT 1") { query ->
                [[statement.executeUpdate(query)]]
            }
            exception "Only local session settings may precede a statement update"
        }

        statement.executeUpdate("DROP WORKLOAD POLICY IF EXISTS flight_jdbc_update_policy")
        try {
            statement.executeUpdate("""
                CREATE WORKLOAD POLICY flight_jdbc_update_policy
                CONDITIONS(be_scan_rows > 1) ACTIONS(cancel_query) PROPERTIES('enabled'='false')
            """)
            qt_policy """SELECT name, enabled FROM information_schema.workload_policy
                         WHERE name = 'flight_jdbc_update_policy' ORDER BY name"""
        } finally {
            statement.executeUpdate("DROP WORKLOAD POLICY IF EXISTS flight_jdbc_update_policy")
        }

        // A predicate delete commits a filter. The BE does not report how many rows matched it.
        def deleted = statement.executeUpdate("DELETE FROM flight_jdbc_update WHERE k = 3")
        def noMatch = statement.executeUpdate("DELETE FROM flight_jdbc_update WHERE 1 = 0")
        qt_deleted "SELECT ${deleted}, ${noMatch}"
        test {
            sql("INSERT INTO flight_jdbc_update (missing_column) VALUES (8)") { query ->
                [[statement.executeUpdate(query)]]
            }
            exception "Unknown column"
        }
    }

    connection.prepareStatement("INSERT INTO flight_jdbc_update VALUES (6), (7)").withCloseable { prepared ->
        prepared.executeQuery().withCloseable { status ->
            qt_prepared "SELECT '${status.metaData.getColumnLabel(1)}', ${status.next()}"
        }
        qt_execute "SELECT ${prepared.execute()}, ${prepared.getUpdateCount()}"
    }

    // Both released drivers send the same upload for all these calls. None may insert even one row.
    def rejectedCalls = [
        { it.executeBatch() },
        { it.addBatch(); it.executeBatch() },
        { it.addBatch(); it.addBatch(); it.executeLargeBatch() },
        { it.executeUpdate() },
        { it.executeLargeUpdate() }
    ]
    rejectedCalls.each { call ->
        test {
            sql("INSERT INTO flight_jdbc_update VALUES (9)") { query ->
                connection.prepareStatement(query).withCloseable { prepared ->
                    [[call(prepared)]]
                }
            }
            exception "Prepared updates and batches are not supported"
        }
    }
    qt_rows "SELECT k FROM flight_jdbc_update ORDER BY k"

    jdbc_sql "DROP TABLE IF EXISTS flight_jdbc_update_mow"
    jdbc_sql """
        CREATE TABLE flight_jdbc_update_mow (k INT, v INT)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true")
    """
    connection.createStatement().withCloseable { statement ->
        statement.executeUpdate("INSERT INTO flight_jdbc_update_mow VALUES (1, 10), (2, 20)")
        def deleted = statement.executeUpdate("DELETE FROM flight_jdbc_update_mow WHERE k = 2")
        qt_mow_deleted "SELECT ${deleted}"
    }
    qt_mow_rows "SELECT k, v FROM flight_jdbc_update_mow ORDER BY k"
}
