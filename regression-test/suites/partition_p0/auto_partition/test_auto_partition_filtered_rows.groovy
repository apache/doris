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

import com.mysql.cj.jdbc.StatementImpl

suite("test_auto_partition_filtered_rows") {
    // Prepare source rows containing valid integers and an invalid string that casts to NULL
    // in non-strict mode (with underlying default slot payload 0).
    sql """DROP TABLE IF EXISTS auto_part_filtered_src"""
    sql """
        CREATE TABLE auto_part_filtered_src (
            k1 BIGINT NOT NULL,
            c_str VARCHAR(64) NOT NULL
        ) DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 2
        PROPERTIES("replication_num" = "1");
    """
    sql """INSERT INTO auto_part_filtered_src VALUES (1, "10"), (2, "not_a_number"), (3, "20")"""

    // 1. Auto LIST partition: filtered rows must not create a spurious "0" partition,
    // double-count filtered rows, or underflow ExchangeOlapWriter rows_input_counter.
    sql """DROP TABLE IF EXISTS auto_part_filtered_list"""
    sql """
        CREATE TABLE auto_part_filtered_list (
            k1 BIGINT NOT NULL,
            c_int INT NOT NULL
        ) UNIQUE KEY(k1, c_int)
        AUTO PARTITION BY LIST (c_int) ()
        DISTRIBUTED BY HASH(k1) BUCKETS 2
        PROPERTIES("replication_num" = "1");
    """
    sql """INSERT INTO auto_part_filtered_list SELECT k1, c_str FROM auto_part_filtered_src WHERE k1 = 1"""

    sql """SET enable_insert_strict = false"""
    sql """SET enable_strict_cast = false"""
    sql """SET insert_max_filter_ratio = 1.0"""

    sql """SET enable_memtable_on_sink_node = true"""
    sql """INSERT INTO auto_part_filtered_list SELECT k1, c_str FROM auto_part_filtered_src WHERE k1 = 2"""

    sql """SET enable_memtable_on_sink_node = false"""
    sql """INSERT INTO auto_part_filtered_list SELECT k1, c_str FROM auto_part_filtered_src WHERE k1 = 2"""

    sql """SET enable_memtable_on_sink_node = true"""
    sql """INSERT INTO auto_part_filtered_list SELECT k1, c_str FROM auto_part_filtered_src WHERE k1 IN (2, 3)"""

    order_qt_auto_list_partitions """
        SELECT partition_name, partition_description
        FROM information_schema.partitions
        WHERE table_schema = database() AND table_name = "auto_part_filtered_list"
        ORDER BY partition_name
    """
    order_qt_auto_list_rows """SELECT k1, c_int FROM auto_part_filtered_list ORDER BY k1"""

    // 2. Non-auto RANGE partition: 1 valid row + 1 filtered row (payload 0 outside [10, 20))
    // must report filter ratio 1/2 <= 0.5, not double-count as 2/2.
    sql """DROP TABLE IF EXISTS non_auto_part_filtered_range"""
    sql """
        CREATE TABLE non_auto_part_filtered_range (
            k1 BIGINT NOT NULL,
            c_int INT NOT NULL
        ) DUPLICATE KEY(k1)
        PARTITION BY RANGE(c_int) (
            PARTITION p1 VALUES [("10"), ("20"))
        )
        DISTRIBUTED BY HASH(k1) BUCKETS 2
        PROPERTIES("replication_num" = "1");
    """
    sql """SET insert_max_filter_ratio = 0.5"""
    sql """INSERT INTO non_auto_part_filtered_range SELECT k1, c_str FROM auto_part_filtered_src WHERE k1 IN (1, 2)"""
    order_qt_non_auto_rows """SELECT k1, c_int FROM non_auto_part_filtered_range ORDER BY k1"""

    // 3. Group commit sync_mode on non-auto RANGE partition: same 1/2 <= 0.5 check.
    // Verify the statement actually routed through group commit and wait until visible.
    sql """SET group_commit = sync_mode"""
    def gcStmt = prepareStatement """INSERT INTO non_auto_part_filtered_range VALUES (10, "15"), (11, "not_a_number")"""
    gcStmt.executeUpdate()
    def gcServerInfo = (((StatementImpl) gcStmt).results).getServerInfo()
    logger.info("group commit server info: " + gcServerInfo)
    assertTrue(gcServerInfo.contains("'label':'group_commit_"), "expected group commit route, got: " + gcServerInfo)
    sql """SET group_commit = off_mode"""
    for (int i = 0; i < 50; i++) {
        def cnt = sql """SELECT count(*) FROM non_auto_part_filtered_range"""
        if (cnt[0][0] >= 2) {
            break
        }
        sleep(200)
    }
    order_qt_group_commit_rows """SELECT k1, c_int FROM non_auto_part_filtered_range ORDER BY k1"""

    // 4. Auto-detect INSERT OVERWRITE PARTITION(*): filtered row with missing-partition payload 0
    // must not fail with "Cannot found origin partitions" or replace untouched partition p2.
    sql """DROP TABLE IF EXISTS auto_overwrite_filtered_range"""
    sql """
        CREATE TABLE auto_overwrite_filtered_range (
            k1 BIGINT NOT NULL,
            c_int INT NOT NULL
        ) DUPLICATE KEY(k1)
        PARTITION BY RANGE(c_int) (
            PARTITION p1 VALUES [("1"), ("15")),
            PARTITION p2 VALUES [("20"), ("30"))
        )
        DISTRIBUTED BY HASH(k1) BUCKETS 2
        PROPERTIES("replication_num" = "1");
    """
    sql """INSERT INTO auto_overwrite_filtered_range VALUES (100, 10), (200, 25)"""
    sql """SET insert_max_filter_ratio = 1.0"""
    sql """INSERT OVERWRITE TABLE auto_overwrite_filtered_range PARTITION(*) SELECT k1, c_str FROM auto_part_filtered_src WHERE k1 IN (1, 2)"""
    order_qt_overwrite_rows """SELECT k1, c_int FROM auto_overwrite_filtered_range ORDER BY k1"""
}
