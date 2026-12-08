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

// See docs/timestamptz-auto-partition-upgrade.md for the maintenance and audit procedure.
suite("test_timestamptz_auto_partition_upgrade") {
    sql "SET time_zone = '+00:00'"
    sql "DROP TABLE IF EXISTS tz_upgrade_live"
    sql """CREATE TABLE tz_upgrade_live (id INT NOT NULL, ts TIMESTAMPTZ(6) NOT NULL, v INT NOT NULL)
        UNIQUE KEY(id, ts) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION p_old VALUES [('2024-01-03 16:00:00+00:00'), ('2024-01-04 16:00:00+00:00')),
         PARTITION p_next VALUES [('2024-01-04 16:00:00+00:00'), ('2024-01-05 16:00:00+00:00')))
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true")"""
    sql """INSERT INTO tz_upgrade_live VALUES
        (1, '2024-01-04 20:00:00+00:00', 20), (2, '2024-01-04 10:00:00+00:00', 7)"""
    sql "DROP TABLE IF EXISTS tz_upgrade_audit"
    sql """CREATE TABLE tz_upgrade_audit
        (id INT, ts TIMESTAMPTZ(6), v INT, source_partition VARCHAR(128))
        DUPLICATE KEY(id, ts) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    // Copy each explicit partition without a timestamp predicate that could prune misplaced rows.
    sql """INSERT INTO tz_upgrade_audit
        SELECT id, ts, v, 'p_old' FROM tz_upgrade_live PARTITION(p_old)"""
    sql """INSERT INTO tz_upgrade_audit
        SELECT id, ts, v, 'p_next' FROM tz_upgrade_live PARTITION(p_next)"""
    // Model the visible row left in p_old by an old UTC writer. This is an audit fixture,
    // not a simulation of an old BE binary; the real routing difference has a BE unit test.
    sql "INSERT INTO tz_upgrade_audit VALUES (1, '2024-01-04 20:00:00+00:00', 10, 'p_old')"
    qt_old_misplaced """SELECT COUNT(*) FROM tz_upgrade_audit WHERE source_partition = 'p_old'
        AND (ts IS NULL OR ts < CAST('2024-01-03 16:00:00+00:00' AS TIMESTAMPTZ(6))
            OR ts >= CAST('2024-01-04 16:00:00+00:00' AS TIMESTAMPTZ(6)))"""
    order_qt_conflicting_keys """SELECT id, ts, COUNT(*) FROM tz_upgrade_audit
        GROUP BY id, ts HAVING COUNT(*) > 1 ORDER BY id, ts"""

    sql "DROP TABLE IF EXISTS tz_upgrade_rebuilt"
    sql """CREATE TABLE tz_upgrade_rebuilt (id INT NOT NULL, ts TIMESTAMPTZ(6) NOT NULL, v INT NOT NULL)
        UNIQUE KEY(id, ts) AUTO PARTITION BY RANGE (date_trunc(ts, 'day')) ()
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true")"""
    // In this fixture tz_upgrade_live holds the known authoritative values. Do not let
    // INSERT order choose between the conflicting rows in tz_upgrade_audit.
    sql "INSERT INTO tz_upgrade_rebuilt SELECT id, ts, v FROM tz_upgrade_live"
    order_qt_rebuilt_values "SELECT id, ts, v FROM tz_upgrade_rebuilt ORDER BY id, ts"
    sql """ALTER TABLE tz_upgrade_live REPLACE WITH TABLE tz_upgrade_rebuilt PROPERTIES ("swap" = "true")"""
    sql "SET time_zone = '+08:00'"
    sql "INSERT INTO tz_upgrade_live VALUES (1, '2024-01-05 04:00:00+08:00', 30)"
    sql "SET time_zone = '+00:00'"
    order_qt_after_upsert "SELECT id, ts, v FROM tz_upgrade_live ORDER BY id, ts"

    sql "DROP TABLE IF EXISTS tz_upgrade_verified"
    sql "CREATE TABLE tz_upgrade_verified LIKE tz_upgrade_audit"
    sql """INSERT INTO tz_upgrade_verified SELECT id, ts, v, 'p20240104000000'
        FROM tz_upgrade_live PARTITION(p20240104000000)"""
    qt_repaired_misplaced """SELECT COUNT(*) FROM tz_upgrade_verified
        WHERE ts IS NULL OR ts < CAST('2024-01-04 00:00:00+00:00' AS TIMESTAMPTZ(6))
            OR ts >= CAST('2024-01-05 00:00:00+00:00' AS TIMESTAMPTZ(6))"""
    order_qt_repaired_key_counts """SELECT id, ts, COUNT(*) FROM tz_upgrade_verified
        GROUP BY id, ts ORDER BY id, ts"""
}
