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

    sql "DROP TABLE IF EXISTS tz_auto_list_manual"
    sql """CREATE TABLE tz_auto_list_manual (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY LIST (ts)
        (PARTITION manual_name VALUES IN ('2024-06-17 08:00:00+08:00'))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_list_manual VALUES (1, '2024-06-17 00:00:00+00:00')"
    order_qt_list_manual "SELECT id, ts FROM tz_auto_list_manual ORDER BY id"
    order_qt_list_manual_name """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_list_manual' ORDER BY partition_name"""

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

    // A partial range must not be extended or silently reused as a complete UTC day.
    sql "DROP TABLE IF EXISTS tz_auto_range_partial"
    sql """CREATE TABLE tz_auto_range_partial (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION partial VALUES [('2024-01-04 00:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO tz_auto_range_partial VALUES (1, '2024-01-04 01:00:00+00:00')"
    test {
        sql "INSERT INTO tz_auto_range_partial VALUES (2, '2024-01-04 20:00:00+00:00')"
        exception "is intersected"
    }
    order_qt_partial_values "SELECT id, ts FROM tz_auto_range_partial ORDER BY id"
    order_qt_partial_pruned """SELECT id FROM tz_auto_range_partial
        WHERE ts >= CAST('2024-01-04 16:00:00+00:00' AS TIMESTAMPTZ(6)) ORDER BY id"""
    qt_partial_partitions """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range_partial'"""

    sql "DROP TABLE IF EXISTS tz_auto_range_non_utc"
    sql """CREATE TABLE tz_auto_range_non_utc (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'day'))
        (PARTITION non_utc VALUES [('2024-01-03 16:00:00+00:00'), ('2024-01-04 16:00:00+00:00')))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    test {
        sql "INSERT INTO tz_auto_range_non_utc VALUES (1, '2024-01-04 20:00:00+00:00')"
        exception "is intersected"
    }
    qt_non_utc_rows "SELECT COUNT(*) FROM tz_auto_range_non_utc"
    qt_non_utc_partitions """SELECT COUNT(*) FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range_non_utc'"""

    sql "DROP TABLE IF EXISTS tz_auto_week_boundary"
    sql """CREATE TABLE tz_auto_week_boundary (id INT, ts TIMESTAMPTZ(6) NOT NULL)
        DUPLICATE KEY(id) AUTO PARTITION BY RANGE (date_trunc(ts, 'week')) ()
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
    sql "SET time_zone = '-08:00'"
    sql """INSERT INTO tz_auto_week_boundary VALUES
        (1, '0000-01-01 12:00:00+00:00'), (2, '0000-01-02 12:00:00+00:00'),
        (3, '0000-03-01 12:00:00+00:00')"""
    sql "SET time_zone = '+00:00'"
    order_qt_week_boundary_values "SELECT id, ts FROM tz_auto_week_boundary ORDER BY id"
    order_qt_week_boundary_names """SELECT partition_name FROM information_schema.partitions
        WHERE table_schema = DATABASE() AND table_name = 'tz_auto_week_boundary' ORDER BY partition_name"""
    order_qt_week_first "SELECT id FROM tz_auto_week_boundary PARTITION(p00000101000000) ORDER BY id"
    order_qt_week_second "SELECT id FROM tz_auto_week_boundary PARTITION(p00000102000000) ORDER BY id"
    order_qt_week_march "SELECT id FROM tz_auto_week_boundary PARTITION(p00000227000000) ORDER BY id"

}
