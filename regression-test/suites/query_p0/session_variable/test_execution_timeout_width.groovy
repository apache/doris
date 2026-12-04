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

suite("test_execution_timeout_width", "p0") {
    sql "DROP TABLE IF EXISTS test_execution_timeout_width_left"
    sql "DROP TABLE IF EXISTS test_execution_timeout_width_right"
    sql """CREATE TABLE test_execution_timeout_width_left(id INT, v INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES("replication_num"="1")"""
    sql """CREATE TABLE test_execution_timeout_width_right(id INT, v INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2 PROPERTIES("replication_num"="1")"""
    sql "INSERT INTO test_execution_timeout_width_left VALUES (1,10),(2,20),(3,30)"
    sql "INSERT INTO test_execution_timeout_width_right VALUES (1,10),(3,30)"
    def originalTimeout = sql("SELECT @@query_timeout")[0][0]
    def originalWait = sql("SELECT @@runtime_filter_wait_infinitely")[0][0]
    def originalCache = sql("SELECT @@enable_sql_cache")[0][0]
    try {
        sql "SET runtime_filter_wait_infinitely=true"
        sql "SET enable_sql_cache=false"
        [2147483, 2147484, 2147483647].each { seconds ->
            sql "SET query_timeout=${seconds}"
            "order_qt_timeout_${seconds}" "SELECT @@query_timeout"
            explain {
                sql """SELECT a.id FROM test_execution_timeout_width_left a
                    JOIN test_execution_timeout_width_right b ON a.id=b.id"""
                contains "RF"
            }
            "order_qt_join_${seconds}" """SELECT a.id FROM test_execution_timeout_width_left a
                JOIN test_execution_timeout_width_right b ON a.id=b.id"""
        }
    } finally {
        sql "SET query_timeout=${originalTimeout}"
        sql "SET runtime_filter_wait_infinitely=${originalWait}"
        sql "SET enable_sql_cache=${originalCache}"
    }
}
