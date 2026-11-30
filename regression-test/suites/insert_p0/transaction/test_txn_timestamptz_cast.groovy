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

suite("test_txn_timestamptz_cast") {
    sql "DROP TABLE IF EXISTS txn_timestamptz_cast"
    sql """CREATE TABLE txn_timestamptz_cast (
        id INT, ts TIMESTAMPTZ(6), dt DATETIME(6)
    ) DUPLICATE KEY(id)
    DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES ("replication_num" = "1")"""

    sql "SET time_zone = '+00:00'"
    sql """INSERT INTO txn_timestamptz_cast VALUES
        (1, CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6)), CURRENT_TIMESTAMP(6))"""
    sql "BEGIN"
    try {
        sql """INSERT INTO txn_timestamptz_cast VALUES
            (2, CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6)), CURRENT_TIMESTAMP(6))"""
    } finally {
        sql "ROLLBACK"
    }
    qt_rollback "SELECT COUNT(*) FROM txn_timestamptz_cast"

    sql "BEGIN"
    try {
        sql """INSERT INTO txn_timestamptz_cast VALUES
            (3, CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6)), CURRENT_TIMESTAMP(6)),
            (4, TRY_CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6)), CURRENT_TIMESTAMP(6))"""
        sql "COMMIT"
    } finally {
        sql "ROLLBACK"
    }
    sql "SYNC"
    order_qt_commit """SELECT id, ts IS NOT NULL, ts = CAST(dt AS TIMESTAMPTZ(6))
        FROM txn_timestamptz_cast ORDER BY id"""

    sql "SET time_zone = '+05:45'"
    sql "BEGIN"
    try {
        sql """INSERT INTO txn_timestamptz_cast VALUES
            (5, CAST(CAST(CURRENT_TIMESTAMP(6) AS DATETIME(6)) AS TIMESTAMPTZ(6)),
                CURRENT_TIMESTAMP(6))"""
        sql "COMMIT"
    } finally {
        sql "ROLLBACK"
    }
    sql "SYNC"
    order_qt_offset """SELECT id, ts IS NOT NULL, ts = CAST(dt AS TIMESTAMPTZ(6))
        FROM txn_timestamptz_cast WHERE id = 5 ORDER BY id"""
}
