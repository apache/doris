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

suite("test_flight_map_nullable_keys", "arrow_flight_sql") {
    def flight = context.getArrowFlightSqlConnection()
    jdbc_sql "DROP TABLE IF EXISTS flight_map_nullable_keys"
    jdbc_sql """CREATE TABLE flight_map_nullable_keys (id INT, m MAP<STRING, INT>)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")"""
    jdbc_sql """INSERT INTO flight_map_nullable_keys VALUES
        (1, MAP('a', 10)), (2, MAP(NULL, 100, 'b', NULL)),
        (3, MAP_FROM_ARRAYS(CAST([] AS ARRAY<STRING>), CAST([] AS ARRAY<INT>))), (4, NULL)"""
    def originalMapPolicy = arrow_flight_sql("SHOW VARIABLES LIKE 'arrow_flight_sql_map_as_list'")[0][1]
    def originalParallelSink = arrow_flight_sql("SHOW VARIABLES LIKE 'enable_parallel_result_sink'")[0][1]
    arrow_flight_sql "SET arrow_flight_sql_map_as_list = false"
    order_qt_arrow_flight_sql_default "SELECT id, m FROM flight_map_nullable_keys WHERE id = 1"
    try {
        // TestAction reads the normal connection; temporarily use this suite's Flight connection.
        def originalConnection = context.threadLocalConn.get()
        context.threadLocalConn.set(context.threadArrowFlightSqlConn.get())
        try {
            test {
                sql "SELECT m FROM flight_map_nullable_keys WHERE id = 2", false
                exception "null value of map key"
            }
        } finally {
            context.threadLocalConn.set(originalConnection)
        }
        arrow_flight_sql "SET arrow_flight_sql_map_as_list = true"
        order_qt_arrow_flight_sql_constant "SELECT MAP(CAST(NULL AS STRING), 100) AS m"
        order_qt_arrow_flight_sql_values "SELECT id, m FROM flight_map_nullable_keys ORDER BY id"
        order_qt_arrow_flight_sql_nested """SELECT id, ARRAY(m) AS a, NAMED_STRUCT('m', m) AS s,
            MAP('outer', m) AS nested_map FROM flight_map_nullable_keys ORDER BY id"""
        order_qt_arrow_flight_sql_empty "SELECT m FROM flight_map_nullable_keys WHERE id < 0"
        flight.prepareStatement("SELECT m FROM flight_map_nullable_keys WHERE id = 2").withCloseable { statement ->
            quickRunTest("arrow_flight_sql_prepared", statement, true)
        }
        arrow_flight_sql "SET enable_parallel_result_sink = false"
        order_qt_arrow_flight_sql_serial "SELECT id, m FROM flight_map_nullable_keys ORDER BY id"
    } finally {
        arrow_flight_sql "SET arrow_flight_sql_map_as_list = ${originalMapPolicy}"
        arrow_flight_sql "SET enable_parallel_result_sink = ${originalParallelSink}"
    }
}
