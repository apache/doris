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

suite("test_timestamptz_auto_partition_overwrite_filter") {
    sql "SET time_zone = '+00:00'"
    sql "SET enable_insert_strict = false"
    sql "SET insert_max_filter_ratio = 1"
    sql "SET enable_auto_create_when_overwrite = true"
    sql "DROP TABLE IF EXISTS tz_overwrite_filter_source"
    sql """CREATE TABLE tz_overwrite_filter_source (ts TIMESTAMPTZ(6) NOT NULL, v INT NULL)
        DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1
        PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_overwrite_filter_source VALUES
        ('2024-01-04 10:00:00+00:00', 7), ('2024-01-04 20:00:00+00:00', NULL)"""
    sql "DROP TABLE IF EXISTS tz_overwrite_filter_target"
    sql """CREATE TABLE tz_overwrite_filter_target (ts TIMESTAMPTZ(6) NOT NULL, v INT NOT NULL)
        DUPLICATE KEY(ts) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION p_old VALUES [('2024-01-03 16:00:00+00:00'), ('2024-01-04 16:00:00+00:00')),
         PARTITION p_next VALUES [('2024-01-04 16:00:00+00:00'), ('2024-01-05 16:00:00+00:00')))
        DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_overwrite_filter_target VALUES
        ('2024-01-04 08:00:00+00:00', 10), ('2024-01-04 20:00:00+00:00', 99)"""
    // p_next is selected only by a rejected row. Its existing value 99 must survive.
    sql "INSERT OVERWRITE TABLE tz_overwrite_filter_target PARTITION(*) SELECT * FROM tz_overwrite_filter_source"
    order_qt_preserve_rejected_partition "SELECT ts, v FROM tz_overwrite_filter_target ORDER BY ts, v"
    // A valid row still replaces p_next when another row for that partition is rejected.
    sql "INSERT INTO tz_overwrite_filter_source VALUES ('2024-01-04 21:00:00+00:00', 33)"
    sql """INSERT OVERWRITE TABLE tz_overwrite_filter_target PARTITION(*)
        SELECT * FROM tz_overwrite_filter_source WHERE ts >= '2024-01-04 20:00:00+00:00'"""
    order_qt_replace_valid_partition "SELECT ts, v FROM tz_overwrite_filter_target ORDER BY ts, v"
    // A batch with no accepted rows must not register any partition replacement.
    sql """INSERT OVERWRITE TABLE tz_overwrite_filter_target PARTITION(*)
        SELECT * FROM tz_overwrite_filter_source WHERE v IS NULL"""
    order_qt_preserve_all_rejected "SELECT ts, v FROM tz_overwrite_filter_target ORDER BY ts, v"
}
