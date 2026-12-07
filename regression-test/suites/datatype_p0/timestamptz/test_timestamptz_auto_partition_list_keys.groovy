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

suite("test_timestamptz_auto_partition_list_keys") {
    sql "SET time_zone = '+08:00'"
    sql "SET enable_insert_strict = true"
    sql "DROP TABLE IF EXISTS tz_auto_list_key_collision"
    sql """CREATE TABLE tz_auto_list_key_collision (
        a VARCHAR(64) NOT NULL, ts TIMESTAMPTZ(0) NOT NULL, b VARCHAR(64) NOT NULL
    ) DUPLICATE KEY(a, ts, b) AUTO PARTITION BY LIST(a, ts, b) ()
    DISTRIBUTED BY HASH(a) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""

    // The two composite keys have the same concatenated value/length text after UTC normalization.
    sql """INSERT INTO tz_auto_list_key_collision VALUES
        ('a', '2024-06-17 08:00:00+08:00', 'xx312024-06-17 00:00:00+00:0025'),
        ('a12024-06-17 00:00:00+00:0025xx', '2024-06-17 08:00:00+08:00', '3')"""
    order_qt_distinct_keys "SELECT a, ts, b FROM tz_auto_list_key_collision ORDER BY a, ts, b"
    order_qt_partition_count """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_list_key_collision'"""

    // A different textual offset for each existing key must reuse both partitions.
    sql "SET time_zone = '+00:00'"
    sql """INSERT INTO tz_auto_list_key_collision VALUES
        ('a', '2024-06-17 00:00:00+00:00', 'xx312024-06-17 00:00:00+00:0025'),
        ('a12024-06-17 00:00:00+00:0025xx', '2024-06-17 00:00:00+00:00', '3')"""
    order_qt_reused_keys """SELECT a, ts, b, COUNT(*) FROM tz_auto_list_key_collision
        GROUP BY a, ts, b ORDER BY a, ts, b"""
    order_qt_reused_partition_count """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_list_key_collision'"""
}
