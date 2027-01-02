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

suite("test_point_query_prepared_sql_mode", "p0") {
    sql "DROP TABLE IF EXISTS test_point_query_prepared_sql_mode_tbl"
    sql """CREATE TABLE test_point_query_prepared_sql_mode_tbl (k1 INT, k2 VARCHAR(10), v INT)
        UNIQUE KEY(k1, k2) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                   "store_row_column" = "true")"""
    sql """INSERT INTO test_point_query_prepared_sql_mode_tbl VALUES (1, "a'b", 10)"""
    def database = sql("SELECT DATABASE()")[0][0]
    def prepareUrl = getServerPrepareJdbcUrl(context.config.jdbcUrl, database, false)
    connectToDoris(context.config.jdbcUser, context.config.jdbcPassword, prepareUrl) {
        sql "SET enable_sql_cache = false"
        sql "SET enable_short_circuit_query = true"
        sql "SET sql_mode = ''"
        explain {
            sql "SELECT v FROM test_point_query_prepared_sql_mode_tbl WHERE k1 = 1 AND k2 = 'a''b'"
            contains "SHORT-CIRCUIT"
        }
        try (def statement = prepareStatement(
                "SELECT v FROM test_point_query_prepared_sql_mode_tbl WHERE k1 = ? AND k2 = 'a\\'b'")) {
            assertEquals(statement.class, com.mysql.cj.jdbc.ServerPreparedStatement)
            statement.setInt(1, 1)
            quickRunTest("prepared_short_circuit", statement, true)
            // The statement keeps the sql_mode it was prepared with.
            sql "SET sql_mode = 'NO_BACKSLASH_ESCAPES'"
            sql "SET enable_short_circuit_query = false"
            quickRunTest("prepared_switch_off", statement, true)
            quickRunTest("prepared_switch_off_again", statement, true)
        }
        quickRunTest("text_switch_off",
                "SELECT v FROM test_point_query_prepared_sql_mode_tbl WHERE k1 = 1 AND k2 = 'a''b'", true)
    }
}
