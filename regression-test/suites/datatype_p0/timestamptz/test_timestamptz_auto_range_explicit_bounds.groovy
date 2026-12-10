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

suite("test_timestamptz_auto_range_explicit_bounds") {
    sql "DROP TABLE IF EXISTS tz_auto_range_explicit"
    sql "SET time_zone = '+08:00'"
    // This is a fresh AUTO RANGE table, not a layout inherited from an older version.
    // Explicit ranges may split a UTC day. Both ranges are needed to expose a successful
    // write to the wrong partition instead of a missing-partition error.
    sql """CREATE TABLE tz_auto_range_explicit (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id)
        AUTO PARTITION BY RANGE(date_trunc(ts, 'day')) (
            PARTITION p1 VALUES [('2024-01-03 16:00:00+00:00'), ('2024-01-04 16:00:00+00:00')),
            PARTITION p2 VALUES [('2024-01-04 16:00:00+00:00'), ('2024-01-05 16:00:00+00:00'))
        )
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1')"""

    // One row is sufficient. Its original instant is Jan 4 20:00Z, inside p2.
    // The +08:00 day floor is Jan 4 16:00Z (also p2), but the UTC day floor is
    // Jan 4 00:00Z (p1). The UTC floor is for creating missing partitions only;
    // existing partitions must be selected using the original instant.
    sql "INSERT INTO tz_auto_range_explicit VALUES (1, '2024-01-05 04:00:00+08:00')"
    sql "SET time_zone = '+00:00'"
    order_qt_stored_value "SELECT id, CAST(ts AS STRING) FROM tz_auto_range_explicit ORDER BY id"

    // A total row count alone cannot detect this bug: the INSERT succeeds either way.
    // Check the physical partition without a timestamp predicate: p1 is empty, p2 has one row.
    qt_p1 "SELECT COUNT(*) FROM tz_auto_range_explicit PARTITION(p1)"
    qt_p2 "SELECT COUNT(*) FROM tz_auto_range_explicit PARTITION(p2)"

    // This predicate excludes p1 according to its declared upper bound (16:00Z),
    // but includes the original 20:00Z row. Before the fix, the row was stored in p1
    // and disappeared from this query. After the fix, the query must return id = 1.
    order_qt_pruned_value """SELECT id, CAST(ts AS STRING) FROM tz_auto_range_explicit
        WHERE ts >= CAST('2024-01-04 18:00:00+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""
}
