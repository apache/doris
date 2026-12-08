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

// UTC input contract and name lookup limits:
// https://doris.apache.org/docs/dev/sql-manual/sql-functions/scalar-functions/string-functions/auto-partition-name/#timestamptz-list-names
suite("test_timestamptz_auto_partition_rejected_rows") {
    sql "SET time_zone = '+00:00'"
    sql "SET enable_insert_strict = false"
    sql "SET insert_max_filter_ratio = 1"
    sql "DROP TABLE IF EXISTS tz_rejected_source"
    sql """CREATE TABLE tz_rejected_source (ts TIMESTAMPTZ(6) NOT NULL, v INT NULL)
        DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1
        PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_rejected_source VALUES
        ('2024-01-04 10:00:00+00:00', 7), ('2024-01-04 20:00:00+00:00', NULL)"""
    sql "DROP TABLE IF EXISTS tz_rejected_target"
    sql """CREATE TABLE tz_rejected_target (ts TIMESTAMPTZ(6) NOT NULL, v INT NOT NULL)
        DUPLICATE KEY(ts) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION legacy VALUES [('2024-01-03 16:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))
        DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    // The rejected row is outside legacy, but must not create a partition or be replayed.
    sql "INSERT INTO tz_rejected_target SELECT * FROM tz_rejected_source"
    order_qt_valid_row "SELECT ts, v FROM tz_rejected_target ORDER BY ts"
    order_qt_no_rejected_partition """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_rejected_target' ORDER BY partition_name"""

    // A valid missing row still needs a new partition; rejection must preserve source row indexes.
    sql "INSERT INTO tz_rejected_source VALUES ('2024-01-05 02:00:00+00:00', 9)"
    sql "INSERT INTO tz_rejected_target SELECT * FROM tz_rejected_source"
    order_qt_mixed_rows "SELECT ts, v FROM tz_rejected_target ORDER BY ts, v"
    order_qt_only_valid_partitions """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_rejected_target' ORDER BY partition_name"""
}
