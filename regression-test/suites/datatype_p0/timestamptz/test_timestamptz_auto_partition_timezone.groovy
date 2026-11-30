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

import java.sql.DriverManager
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

suite("test_timestamptz_auto_partition_timezone") {
    sql "SET time_zone = '+00:00'"
    sql "DROP TABLE IF EXISTS tz_auto_list"
    sql """CREATE TABLE tz_auto_list (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY LIST (ts) ()
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""

    def dbName = sql("SELECT DATABASE()")[0][0]
    def url = getServerPrepareJdbcUrl(context.config.jdbcUrl, dbName)
            .replace("&useServerPrepStmts=true", "")
    def pool = Executors.newFixedThreadPool(2)
    try {
        // Race the first creation of five different keys, with equal instants in two sessions.
        for (int day = 17; day <= 21; day++) {
            def ready = new CountDownLatch(2)
            def start = new CountDownLatch(1)
            def futures = [0, 8].collect { offset ->
                def insertDay = day
                pool.submit({
                    def connection = DriverManager.getConnection(url,
                            context.config.jdbcUser, context.config.jdbcPassword)
                    try {
                        def statement = connection.createStatement()
                        try {
                            statement.execute("SET time_zone = '+0${offset}:00'")
                            ready.countDown()
                            if (!start.await(60, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Timed out starting concurrent INSERT")
                            }
                            statement.execute("""INSERT INTO tz_auto_list VALUES
                                (${insertDay * 10 + offset},
                                 '2024-06-${insertDay} 0${offset}:00:00+0${offset}:00')""")
                        } finally {
                            statement.close()
                        }
                    } finally {
                        connection.close()
                    }
                    return null
                } as Callable)
            }
            if (!ready.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Concurrent INSERT sessions were not ready")
            }
            start.countDown()
            futures.each { it.get(60, TimeUnit.SECONDS) }
        }
    } finally {
        pool.shutdownNow()
        pool.awaitTermination(60, TimeUnit.SECONDS)
    }
    sql "SYNC"
    qt_list_counts "SELECT COUNT(*), COUNT(DISTINCT ts) FROM tz_auto_list"
    order_qt_list_keys "SELECT ts, COUNT(*) FROM tz_auto_list GROUP BY ts ORDER BY ts"
    qt_list_partitions """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_list'"""

    sql "DROP TABLE IF EXISTS tz_auto_list_legacy"
    sql """CREATE TABLE tz_auto_list_legacy (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY LIST (ts)
        (PARTITION old_shanghai VALUES IN ('2024-06-17 08:00:00+08:00'))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_list_legacy VALUES (1, '2024-06-17 00:00:00+00:00')"
    order_qt_list_legacy "SELECT id, ts FROM tz_auto_list_legacy ORDER BY id"
    order_qt_list_legacy_name """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_list_legacy' ORDER BY partition_name"""

    sql "DROP TABLE IF EXISTS tz_auto_range"
    sql """CREATE TABLE tz_auto_range (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'day')) ()
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_range VALUES (1, '2024-01-04 01:00:00+00:00')"
    sql "SET time_zone = 'Asia/Shanghai'"
    sql "INSERT INTO tz_auto_range VALUES (2, '2024-01-04 09:00:00+08:00')"
    sql "SET time_zone = '+05:45'"
    sql "INSERT INTO tz_auto_range VALUES (3, '2024-01-04 06:45:00+05:45')"
    // Also create a new day in a non-UTC session, then consume it in UTC.
    sql "INSERT INTO tz_auto_range VALUES (4, '2024-01-05 06:45:00+05:45')"
    sql "SET time_zone = '+00:00'"
    sql "INSERT INTO tz_auto_range VALUES (5, '2024-01-05 01:00:00+00:00')"
    order_qt_range_values "SELECT id, ts FROM tz_auto_range ORDER BY id"
    qt_range_counts "SELECT COUNT(*), COUNT(DISTINCT ts) FROM tz_auto_range"
    order_qt_range_names """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range' ORDER BY partition_name"""

    // Preserve a range created by the old Shanghai boundary rule. Routing must use
    // the original instant: the UTC floor of row 2 falls inside old_shanghai, but row 2 does not.
    sql "DROP TABLE IF EXISTS tz_auto_range_legacy"
    sql """CREATE TABLE tz_auto_range_legacy (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION old_shanghai VALUES [('2024-01-03 16:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_auto_range_legacy VALUES
        (1, '2024-01-04 01:00:00+00:00'), (2, '2024-01-04 20:00:00+00:00')"""
    order_qt_legacy_values "SELECT id, ts FROM tz_auto_range_legacy ORDER BY id"
    order_qt_legacy_pruned """SELECT id, ts FROM tz_auto_range_legacy
        WHERE ts >= CAST('2024-01-04 16:00:00+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""
    order_qt_legacy_original "SELECT id FROM tz_auto_range_legacy PARTITION(old_shanghai) ORDER BY id"
    qt_legacy_partitions """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range_legacy'"""

    // One missing UTC bucket can represent rows in two different gaps. Preserve
    // subsecond boundaries while creating both gaps in the same createPartition RPC.
    sql "DROP TABLE IF EXISTS tz_auto_range_gaps"
    sql """CREATE TABLE tz_auto_range_gaps (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION middle VALUES [('2024-01-04 08:00:00.123456+00:00'),
                                  ('2024-01-04 16:00:00.123456+00:00')))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_auto_range_gaps VALUES
        (1, '2024-01-04 02:00:00+00:00'), (2, '2024-01-04 08:00:00.123456+00:00'),
        (3, '2024-01-04 16:00:00.123455+00:00'), (4, '2024-01-04 16:00:00.123456+00:00'),
        (5, '2024-01-04 20:00:00+00:00')"""
    order_qt_gap_values "SELECT id, ts FROM tz_auto_range_gaps ORDER BY id"
    order_qt_gap_middle "SELECT id FROM tz_auto_range_gaps PARTITION(middle) ORDER BY id"
    order_qt_gap_pruned """SELECT id FROM tz_auto_range_gaps
        WHERE ts >= CAST('2024-01-04 16:00:00.123456+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""
    qt_gap_partitions """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range_gaps'"""
    sql "DROP TABLE IF EXISTS tz_auto_overwrite"
    sql """CREATE TABLE tz_auto_overwrite (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION middle VALUES [('2024-01-04 08:00:00+00:00'), ('2024-01-04 16:00:00+00:00')),
         PARTITION untouched VALUES [('2024-01-06 00:00:00+00:00'), ('2024-01-07 00:00:00+00:00')))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO tz_auto_overwrite VALUES
        (-1, '2024-01-04 10:00:00+00:00'), (-2, '2024-01-06 10:00:00+00:00')"""
    def originalBatch = sql("SHOW VARIABLES LIKE 'batch_size'")[0][1]
    def originalParallel = sql("SHOW VARIABLES LIKE 'parallel_pipeline_task_num'")[0][1]
    def originalAutoCreate = sql("SHOW VARIABLES LIKE 'enable_auto_create_when_overwrite'")[0][1]
    try {
        sql "SET enable_auto_create_when_overwrite = true"
        sql "SET batch_size = 1024"
        sql "SET parallel_pipeline_task_num = 1"
        // Flush missing rows before encountering the old middle partition. Reused
        // metadata must not mark that old partition as newly created and skip overwrite.
        sql """INSERT OVERWRITE TABLE tz_auto_overwrite PARTITION(*)
            SELECT number, CAST(IF(number < 20000, '2024-01-04 02:00:00+00:00',
                '2024-01-04 10:00:00+00:00') AS TIMESTAMPTZ(6))
            FROM numbers("number"="20001") ORDER BY number"""
    } finally {
        sql "SET batch_size = ${originalBatch}"
        sql "SET parallel_pipeline_task_num = ${originalParallel}"
        sql "SET enable_auto_create_when_overwrite = ${originalAutoCreate}"
    }
    qt_overwrite_counts """SELECT COUNT(*), SUM(id = -1), SUM(id = -2), MAX(id)
        FROM tz_auto_overwrite"""
    order_qt_overwrite_middle """SELECT id FROM tz_auto_overwrite
        WHERE ts = CAST('2024-01-04 10:00:00+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""

}
