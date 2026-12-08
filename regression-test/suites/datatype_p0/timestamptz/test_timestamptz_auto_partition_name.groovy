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
suite("test_timestamptz_auto_partition_name") {
    sql "SET time_zone = '+08:00'"
    sql "DROP TABLE IF EXISTS tz_auto_name_scale6"
    sql """CREATE TABLE tz_auto_name_scale6 (ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(ts) AUTO PARTITION BY LIST(ts) ()
        DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_name_scale6 VALUES ('2024-06-17 08:00:00+08:00')"
    order_qt_session_text """SELECT CAST(ts AS STRING), AUTO_PARTITION_NAME('list', CAST(ts AS STRING))
        FROM tz_auto_name_scale6"""
    order_qt_session_lookup """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_scale6'
        AND partition_name IN (
            SELECT AUTO_PARTITION_NAME('list', CAST(ts AS STRING)) FROM tz_auto_name_scale6)"""
    order_qt_explicit_utc_lookup """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_scale6'
        AND partition_name = AUTO_PARTITION_NAME('list', '2024-06-17 00:00:00.000000+00:00')"""

    sql "SET time_zone = '+00:00'"
    order_qt_utc_text """SELECT CAST(ts AS STRING), AUTO_PARTITION_NAME('list', CAST(ts AS STRING))
        FROM tz_auto_name_scale6"""
    order_qt_utc_lookup """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_scale6'
        AND partition_name IN (
            SELECT AUTO_PARTITION_NAME('list', CAST(ts AS STRING)) FROM tz_auto_name_scale6)"""

    sql "DROP TABLE IF EXISTS tz_auto_name_scale0"
    sql """CREATE TABLE tz_auto_name_scale0 (ts TIMESTAMPTZ(0) NOT NULL)
        DUPLICATE KEY(ts) AUTO PARTITION BY LIST(ts) ()
        DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_name_scale0 VALUES ('2024-06-17 08:00:00+08:00')"
    order_qt_scale0_lookup """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_scale0'
        AND partition_name IN (
            SELECT AUTO_PARTITION_NAME('list', CAST(ts AS STRING)) FROM tz_auto_name_scale0)"""
    order_qt_wrong_precision """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_scale0'
        AND partition_name = AUTO_PARTITION_NAME('list', '2024-06-17 00:00:00.000000+00:00')"""

    // An offset inside an ordinary string is data, not a request for time zone conversion.
    sql "DROP TABLE IF EXISTS tz_auto_name_varchar"
    sql """CREATE TABLE tz_auto_name_varchar (s VARCHAR(64) NOT NULL)
        DUPLICATE KEY(s) AUTO PARTITION BY LIST(s) ()
        DISTRIBUTED BY HASH(s) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_name_varchar VALUES ('2024-06-17 08:00:00.000000+08:00')"
    order_qt_varchar_lookup """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_varchar'
        AND partition_name IN (SELECT AUTO_PARTITION_NAME('list', s) FROM tz_auto_name_varchar)"""

    // FE encodes the combined tuple; the scalar function encodes each argument independently.
    sql "DROP TABLE IF EXISTS tz_auto_name_composite_minus"
    sql """CREATE TABLE tz_auto_name_composite_minus (ts TIMESTAMPTZ(0) NOT NULL, v VARCHAR(8) NOT NULL)
        DUPLICATE KEY(ts, v) AUTO PARTITION BY LIST(ts, v) ()
        DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_name_composite_minus VALUES ('2024-06-17 00:00:00+00:00', '-a')"
    order_qt_composite_minus_values "SELECT ts, v FROM tz_auto_name_composite_minus ORDER BY ts, v"
    order_qt_composite_minus_function """SELECT AUTO_PARTITION_NAME('list', CAST(ts AS STRING), v)
        FROM tz_auto_name_composite_minus"""
    order_qt_composite_minus_name """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_composite_minus'"""
    qt_composite_minus_lookup """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_name_composite_minus'
        AND partition_name IN (SELECT AUTO_PARTITION_NAME('list', CAST(ts AS STRING), v)
            FROM tz_auto_name_composite_minus)"""
}
