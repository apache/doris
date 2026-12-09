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
    def dbName = sql("SELECT DATABASE()")[0][0]
    def url = getServerPrepareJdbcUrl(context.config.jdbcUrl, dbName)
            .replace("&useServerPrepStmts=true", "")
    def pool = Executors.newFixedThreadPool(2)
    try {
        // Both writers start with a fresh empty table in each round.
        for (int round = 0; round < 5; round++) {
            sql "DROP TABLE IF EXISTS tz_auto_list"
            sql """CREATE TABLE tz_auto_list (id INT, ts TIMESTAMPTZ(6) NOT NULL)
                DUPLICATE KEY(id) AUTO PARTITION BY LIST(ts) ()
                DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
            def ready = new CountDownLatch(2)
            def start = new CountDownLatch(1)
            def futures = [
                ["+00:00", "2024-06-17 00:00:00+00:00", 1],
                ["Asia/Shanghai", "2024-06-17 08:00:00+08:00", 2]
            ].collect { writer ->
                pool.submit({
                    def connection = DriverManager.getConnection(url,
                            context.config.jdbcUser, context.config.jdbcPassword)
                    try {
                        def statement = connection.createStatement()
                        try {
                            statement.execute("SET time_zone = '${writer[0]}'")
                            ready.countDown()
                            if (!start.await(60, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Timed out starting concurrent INSERT")
                            }
                            statement.execute("INSERT INTO tz_auto_list VALUES (${writer[2]}, '${writer[1]}')")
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
            qt_list_counts "SELECT COUNT(*), COUNT(DISTINCT ts) FROM tz_auto_list"
            order_qt_list_partitions """SELECT partition_name FROM information_schema.partitions
                WHERE table_schema = DATABASE() AND table_name = 'tz_auto_list' ORDER BY partition_name"""
        }
    } finally {
        pool.shutdownNow()
        pool.awaitTermination(60, TimeUnit.SECONDS)
    }

    // Each variant uses two independent connections and a fresh table. Reverse the
    // order too, so creating the first partition in a non-UTC session is covered.
    for (def writer : [["Asia/Shanghai", "2024-01-04 09:00:00+08:00"],
                      ["+05:45", "2024-01-04 06:45:00+05:45"]]) {
        for (boolean reverse : [false, true]) {
            sql "DROP TABLE IF EXISTS tz_auto_range"
            sql """CREATE TABLE tz_auto_range (id INT, ts TIMESTAMPTZ(6) NOT NULL)
                DUPLICATE KEY(id) AUTO PARTITION BY RANGE(date_trunc(ts, 'day')) ()
                DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
            def writers = [["+00:00", "2024-01-04 01:00:00+00:00"], writer]
            if (reverse) {
                writers = writers.reverse()
            }
            writers.eachWithIndex { session, index ->
                def connection = DriverManager.getConnection(url,
                        context.config.jdbcUser, context.config.jdbcPassword)
                try {
                    def statement = connection.createStatement()
                    try {
                        statement.execute("SET time_zone = '${session[0]}'")
                        statement.execute("INSERT INTO tz_auto_range VALUES (${index + 1}, '${session[1]}')")
                    } finally {
                        statement.close()
                    }
                } finally {
                    connection.close()
                }
            }
            qt_range_counts "SELECT COUNT(*), COUNT(DISTINCT ts) FROM tz_auto_range"
            order_qt_range_partitions """SELECT partition_name FROM information_schema.partitions
                WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range' ORDER BY partition_name"""
            // An instant across UTC midnight must use the adjacent day, even though
            // both rows are on Jan 4 in Shanghai. Predicates also check pruning.
            sql "SET time_zone = 'Asia/Shanghai'"
            sql "INSERT INTO tz_auto_range VALUES (3, '2024-01-04 07:59:59.999999+08:00')"
            qt_range_day """SELECT COUNT(*) FROM tz_auto_range
                WHERE ts >= CAST('2024-01-04 00:00:00+00:00' AS TIMESTAMPTZ(6))"""
            order_qt_range_adjacent """SELECT partition_name FROM information_schema.partitions
                WHERE table_schema = DATABASE() AND table_name = 'tz_auto_range' ORDER BY partition_name"""
        }
    }
    // Ordinary scalar conversion and truncation keep session-local semantics.
    sql "SET time_zone = 'Asia/Shanghai'"
    qt_scalar """SELECT CAST(CAST('2024-01-04 01:00:00+00:00' AS TIMESTAMPTZ(6)) AS STRING),
        CAST(date_trunc(CAST('2024-01-04 01:00:00+00:00' AS TIMESTAMPTZ(6)), 'day') AS STRING)"""
}
