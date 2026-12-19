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

suite("test_olap_table_stream_unconsumed_partition") {
    if (isCloudMode()) {
        return
    }

    sql "DROP DATABASE IF EXISTS test_olap_table_stream_unconsumed_partition_db"
    sql "CREATE DATABASE test_olap_table_stream_unconsumed_partition_db"
    sql "USE test_olap_table_stream_unconsumed_partition_db"

    // A duplicate-key stream has no before image, so the partition it has never consumed is read
    // from the base table instead of from the first changelog TSO the stream still retains.
    sql """
        CREATE TABLE tbl_dup_unconsumed (
            k INT NULL,
            v INT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(k)
        PARTITION BY RANGE(k)
        (
            PARTITION p1 VALUES LESS THAN (100)
        )
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "changelog.enable" = "true"
        )
    """
    sql "INSERT INTO tbl_dup_unconsumed VALUES (1, 10), (2, 20)"
    sql """
        CREATE STREAM s_dup_unconsumed ON TABLE tbl_dup_unconsumed
        PROPERTIES (
            "show_initial_rows" = "false"
        )
    """
    // p2 is added after the stream is created, so it has no consumption baseline.
    sql "ALTER TABLE tbl_dup_unconsumed ADD PARTITION p2 VALUES LESS THAN (200)"
    sql "INSERT INTO tbl_dup_unconsumed VALUES (101, 110), (102, 120)"
    // p1 already has an offset, so it keeps reading the changelog incrementally.
    sql "INSERT INTO tbl_dup_unconsumed VALUES (3, 30)"
    sql "sync"

    explain {
        sql "SELECT k, v FROM s_dup_unconsumed"
        // One scan reads p1 from the changelog; p2 is read from the base table.
        multiContains("changelog(tbl_dup_unconsumed)", 1)
        contains "partitions=1/2 (p1)"
        contains "partitions=1/2 (p2)"
        notContains "partitions=2/2"
    }
    order_qt_dup_unconsumed_rows """
        SELECT k, v FROM s_dup_unconsumed ORDER BY k
    """

    // A merge-on-write MIN_DELTA stream also answers an unconsumed partition with the base
    // snapshot: the rows of that snapshot are the appends that bring the reader up to date.
    sql """
        CREATE TABLE tbl_mow_unconsumed (
            k INT NULL,
            v INT NULL
        ) ENGINE=OLAP
        UNIQUE KEY(k)
        PARTITION BY RANGE(k)
        (
            PARTITION p1 VALUES LESS THAN (100)
        )
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql "INSERT INTO tbl_mow_unconsumed VALUES (1, 10), (2, 20)"
    sql """
        CREATE STREAM s_mow_min_delta ON TABLE tbl_mow_unconsumed
        PROPERTIES (
            "type" = "min_delta",
            "show_initial_rows" = "false"
        )
    """
    // APPEND_ONLY and DETAIL cannot use the base snapshot without forging the change type or
    // the before image, so they must keep reading the changelog for the same partition.
    sql """
        CREATE STREAM s_mow_append_only ON TABLE tbl_mow_unconsumed
        PROPERTIES (
            "type" = "append_only",
            "show_initial_rows" = "false"
        )
    """
    sql """
        CREATE STREAM s_mow_detail ON TABLE tbl_mow_unconsumed
        PROPERTIES (
            "type" = "detail",
            "show_initial_rows" = "false"
        )
    """
    sql "ALTER TABLE tbl_mow_unconsumed ADD PARTITION p2 VALUES LESS THAN (200)"
    sql "INSERT INTO tbl_mow_unconsumed VALUES (101, 110), (102, 120)"
    sql "INSERT INTO tbl_mow_unconsumed VALUES (3, 30)"
    sql "sync"

    explain {
        sql "SELECT k, v FROM s_mow_min_delta"
        multiContains("changelog(tbl_mow_unconsumed)", 1)
        contains "partitions=1/2 (p1)"
        contains "partitions=1/2 (p2)"
        notContains "partitions=2/2"
    }
    order_qt_mow_min_delta_rows """
        SELECT k, v, __DORIS_STREAM_CHANGE_TYPE_COL__ FROM s_mow_min_delta
        ORDER BY k, v, __DORIS_STREAM_CHANGE_TYPE_COL__
    """

    explain {
        sql "SELECT k, v FROM s_mow_append_only"
        multiContains("changelog(tbl_mow_unconsumed)", 1)
        contains "partitions=2/2 (p1,p2)"
        notContains "partitions=1/2"
    }
    order_qt_mow_append_only_rows """
        SELECT k, v, __DORIS_STREAM_CHANGE_TYPE_COL__ FROM s_mow_append_only
        ORDER BY k, v, __DORIS_STREAM_CHANGE_TYPE_COL__
    """

    explain {
        sql "SELECT k, v FROM s_mow_detail"
        multiContains("changelog(tbl_mow_unconsumed)", 1)
        contains "partitions=2/2 (p1,p2)"
        notContains "partitions=1/2"
    }
    order_qt_mow_detail_rows """
        SELECT k, v, __DORIS_STREAM_CHANGE_TYPE_COL__ FROM s_mow_detail
        ORDER BY k, v, __DORIS_STREAM_CHANGE_TYPE_COL__
    """
}
