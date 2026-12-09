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

suite("test_timestamptz_auto_partition_immutable") {
    sql "SET time_zone = '+08:00'"
    sql "SET enable_auto_create_when_overwrite = true"
    sql "SET enable_insert_strict = false"
    sql "SET insert_max_filter_ratio = 0.5"
    sql "DROP TABLE IF EXISTS tz_immutable_source"
    sql """CREATE TABLE tz_immutable_source (ts TIMESTAMPTZ(6) NOT NULL, v INT NULL)
        DUPLICATE KEY(ts) DISTRIBUTED BY HASH(ts) BUCKETS 1
        PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_immutable_source VALUES
        ('2024-01-03 20:00:00+00:00', 7), ('2024-01-04 10:00:00+00:00', 8)"""
    sql "DROP TABLE IF EXISTS tz_immutable_target"
    sql """CREATE TABLE tz_immutable_target (ts TIMESTAMPTZ(6) NOT NULL, v INT NOT NULL)
        DUPLICATE KEY(ts) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION p3 VALUES [('2024-01-03 00:00:00+00:00'), ('2024-01-04 00:00:00+00:00')),
         PARTITION p4 VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-05 00:00:00+00:00')))
        DISTRIBUTED BY HASH(ts) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_immutable_target VALUES
        ('2024-01-03 10:00:00+00:00', 10), ('2024-01-04 10:00:00+00:00', 99)"""
    sql "ALTER TABLE tz_immutable_target MODIFY PARTITION p4 SET ('mutable' = 'false')"
    String dbName = context.config.getDbNameByFile(context.file)
    sql "DROP TABLE IF EXISTS tz_immutable_original_id"
    sql """CREATE TABLE tz_immutable_original_id (id BIGINT) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_immutable_original_id SELECT PartitionId
        FROM partitions('database'='${dbName}', 'table'='tz_immutable_target') WHERE PartitionName = 'p4'"""

    // Replace p3, but preserve the populated immutable p4, including its ID and property.
    sql "INSERT OVERWRITE TABLE tz_immutable_target PARTITION(*) SELECT * FROM tz_immutable_source"
    order_qt_mixed_overwrite "SELECT ts, v FROM tz_immutable_target ORDER BY ts, v"
    order_qt_immutable_metadata """SELECT p.PartitionName, p.IsMutable, p.PartitionId = o.id
        FROM partitions('database'='${dbName}', 'table'='tz_immutable_target') p,
             tz_immutable_original_id o WHERE p.PartitionName = 'p4'"""
    sql """INSERT OVERWRITE TABLE tz_immutable_target PARTITION(*)
        SELECT * FROM tz_immutable_source WHERE v = 8"""
    order_qt_all_immutable "SELECT ts, v FROM tz_immutable_target ORDER BY ts, v"

    // A NULL payload is rejected by conversion. Its immutable target must not count it again.
    sql "ALTER TABLE tz_immutable_target MODIFY PARTITION p4 SET ('mutable' = 'false')"
    sql "TRUNCATE TABLE tz_immutable_source"
    sql """INSERT INTO tz_immutable_source VALUES
        ('2024-01-03 21:00:00+00:00', 17), ('2024-01-04 11:00:00+00:00', NULL)"""
    sql "INSERT INTO tz_immutable_target SELECT * FROM tz_immutable_source"
    order_qt_single_rejection "SELECT ts, v FROM tz_immutable_target ORDER BY ts, v"
}
