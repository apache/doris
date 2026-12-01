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

suite("test_txn_time_cast_validation") {
    try {
        [true, false].each { fastAnalyze ->
            sql "SET enable_fast_analyze_into_values = ${fastAnalyze}"
            sql "DROP TABLE IF EXISTS txn_time_cast_validation"
            sql """CREATE TABLE txn_time_cast_validation (id INT, v VARCHAR(100))
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1")"""

            sql "BEGIN"
            try {
                // TIME-to-string is deterministic and remains supported.
                sql """INSERT INTO txn_time_cast_validation VALUES
                    (1, CAST(SEC_TO_TIME(1) AS STRING))"""
                test {
                    // The first row must not enter the transaction buffer when the second row fails.
                    sql """INSERT INTO txn_time_cast_validation VALUES
                        (2, 'first row of rejected statement'),
                        (3, CAST(CAST(SEC_TO_TIME(1) AS DATETIME) AS STRING))"""
                    exception "non-constant expr in transactional insert operation"
                }
                test {
                    sql """INSERT INTO txn_time_cast_validation VALUES
                        (4, CAST(TRY_CAST(SEC_TO_TIME(1) AS DATETIME) AS STRING))"""
                    exception "non-constant expr in transactional insert operation"
                }
                // A typed NULL can fold without depending on the query date.
                sql """INSERT INTO txn_time_cast_validation VALUES
                    (5, CAST(CAST(SEC_TO_TIME(NULL) AS DATETIME) AS STRING))"""
                sql "COMMIT"
            } finally {
                sql "ROLLBACK"
            }
            sql "SYNC"
            "order_qt_commit_${fastAnalyze}"("SELECT id, v FROM txn_time_cast_validation ORDER BY id")

            sql "BEGIN"
            try {
                sql "INSERT INTO txn_time_cast_validation VALUES (6, 'rolled back')"
                test {
                    sql """INSERT INTO txn_time_cast_validation VALUES
                        (7, CAST(CAST(SEC_TO_TIME(1) AS DATE) AS STRING))"""
                    exception "non-constant expr in transactional insert operation"
                }
            } finally {
                sql "ROLLBACK"
            }
            sql "SYNC"
            "order_qt_rollback_${fastAnalyze}"("SELECT id, v FROM txn_time_cast_validation ORDER BY id")
        }
    } finally {
        sql "SET enable_fast_analyze_into_values = DEFAULT"
    }
}
