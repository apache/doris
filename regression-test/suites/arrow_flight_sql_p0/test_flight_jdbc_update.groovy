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
        statement.execute("USE ${context.dbName}")
        def count = statement.executeUpdate("INSERT INTO flight_jdbc_update VALUES (1), (2)")
        def large = statement.executeLargeUpdate("INSERT INTO flight_jdbc_update VALUES (3)")
        def empty = statement.executeUpdate("INSERT INTO flight_jdbc_update SELECT 4 WHERE 1 = 0")
        def hasRows = statement.execute("INSERT INTO flight_jdbc_update VALUES (5)")
        qt_statement "SELECT ${count}, ${large}, ${empty}, ${hasRows}, ${statement.getUpdateCount()}"
    }

    connection.prepareStatement("INSERT INTO flight_jdbc_update VALUES (6), (7)").withCloseable { prepared ->
        def count = prepared.executeUpdate()
        def large = prepared.executeLargeUpdate()
        qt_prepared "SELECT ${count}, ${large}"
    }

    test {
        sql "INSERT INTO flight_jdbc_update (missing_column) VALUES (8)"
        exception "missing_column"
    }
    qt_rows "SELECT k FROM flight_jdbc_update ORDER BY k"
}
