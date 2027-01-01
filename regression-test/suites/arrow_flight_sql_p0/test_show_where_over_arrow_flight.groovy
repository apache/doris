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

// SHOW ... WHERE and every SHOW TABLE STATUS answer from a query on information_schema. The frontend
// reads the rows of that query itself, and it cannot read the Arrow rows an Arrow Flight SQL client gets.
suite("test_show_where_over_arrow_flight", "arrow_flight_sql") {
    // SHOW COLUMNS ... WHERE also lists tables of the same name in other databases, so the names are unique.
    sql "DROP DATABASE IF EXISTS show_where_flight FORCE"
    sql "CREATE DATABASE show_where_flight"
    sql """
        CREATE TABLE show_where_flight.show_where_flight_t1 (k INT NOT NULL COMMENT 'the key', v VARCHAR(20))
        DUPLICATE KEY(k) COMMENT 'first' DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql """
        CREATE TABLE show_where_flight.show_where_flight_t2 (k INT)
        DUPLICATE KEY(k) COMMENT 'second' DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql """
        CREATE VIEW show_where_flight.show_where_flight_v1
        AS SELECT k FROM show_where_flight.show_where_flight_t1
    """

    // Without an answer the statements below fail after a minute instead of the default 15 minutes.
    arrow_flight_sql "SET query_timeout = 60"

    order_qt_arrow_flight_sql_tables "SHOW TABLES FROM show_where_flight WHERE table_name LIKE '%flight_t%'"
    order_qt_arrow_flight_sql_tables_none "SHOW TABLES FROM show_where_flight WHERE table_name = 'none'"
    order_qt_arrow_flight_sql_full_tables "SHOW FULL TABLES FROM show_where_flight WHERE table_name LIKE '%1'"
    order_qt_arrow_flight_sql_views "SHOW VIEWS FROM show_where_flight WHERE table_name LIKE '%'"
    order_qt_arrow_flight_sql_databases "SHOW DATABASES WHERE schema_name = 'show_where_flight'"
    order_qt_arrow_flight_sql_columns """
        SHOW COLUMNS FROM show_where_flight.show_where_flight_t1 WHERE Field = 'k'
    """
    order_qt_arrow_flight_sql_full_columns """
        SHOW FULL COLUMNS FROM show_where_flight.show_where_flight_t1 WHERE Field LIKE '%'
    """

    // The other columns hold times and sizes.
    def nameEngineAndComment = { row -> [row[0], row[1], row[17]] }
    quickRunTest("arrow_flight_sql_table_status",
            "SHOW TABLE STATUS FROM show_where_flight", true, nameEngineAndComment)
    quickRunTest("arrow_flight_sql_table_status_like",
            "SHOW TABLE STATUS FROM show_where_flight LIKE '%flight_t%'", true, nameEngineAndComment)
    quickRunTest("arrow_flight_sql_table_status_where",
            "SHOW TABLE STATUS FROM show_where_flight WHERE Name LIKE '%1'", true, nameEngineAndComment)
}
