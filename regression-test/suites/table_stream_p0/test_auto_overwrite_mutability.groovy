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

import org.awaitility.Awaitility
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import static java.util.concurrent.TimeUnit.SECONDS

suite("test_auto_overwrite_mutability", "nonConcurrent") {
    // This debug point controls the shared-nothing commit-to-visible interval.
    if (isCloudMode()) {
        return
    }
    def blockVisible = "DatabaseTransactionMgr.finishTransaction.block_visible"
    GetDebugPoint().disableDebugPointForAllFEs(blockVisible)
    sql "DROP STREAM IF EXISTS auto_overwrite_mutability_stream"
    sql "DROP TABLE IF EXISTS auto_overwrite_mutability_src"
    sql "DROP TABLE IF EXISTS auto_overwrite_mutability_dst"
    sql """CREATE TABLE auto_overwrite_mutability_src (id INT, v INT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num'='1', 'changelog.enable'='true')"""
    sql """CREATE TABLE auto_overwrite_mutability_dst (id INT, v INT)
        DUPLICATE KEY(id) AUTO PARTITION BY LIST(id) (PARTITION p1 VALUES IN ('1'))
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
    sql "INSERT INTO auto_overwrite_mutability_src VALUES (1,7)"
    sql "INSERT INTO auto_overwrite_mutability_dst VALUES (1,99)"
    sql """CREATE STREAM auto_overwrite_mutability_stream ON TABLE auto_overwrite_mutability_src
        PROPERTIES ('type'='append_only', 'show_initial_rows'='true')"""
    order_qt_pending_before "SELECT id,v FROM auto_overwrite_mutability_stream ORDER BY id,v"
    def offset = {
        sql("""SELECT CONSUMPTION_STATUS FROM information_schema.table_stream_consumption
            WHERE DB_NAME = '${context.dbName}' AND STREAM_NAME = 'auto_overwrite_mutability_stream'
            ORDER BY UNIT""").collect { it[0].toString() }
    }
    def offsetBefore = offset()
    def worker = Executors.newSingleThreadExecutor()
    def connection = null
    def overwrite = null
    try {
        GetDebugPoint().enableDebugPointForAllFEs(blockVisible,
                [value: "auto_overwrite_mutability_dst", timeout: "180"])
        overwrite = worker.submit({
            connection = context.getConnection()
            def statement = connection.createStatement()
            try {
                statement.setQueryTimeout(150)
                statement.execute("SET insert_visible_timeout_ms = 120000")
                statement.execute("""INSERT OVERWRITE TABLE auto_overwrite_mutability_dst PARTITION(*)
                    SELECT id,v FROM auto_overwrite_mutability_stream""")
            } finally {
                statement.close()
            }
            return null
        } as Callable)
        // The offset advances at COMMITTED. The blocked visible step keeps the overwrite before its swap.
        Awaitility.await().atMost(60, SECONDS).pollInterval(1, SECONDS).until {
            offset() != offsetBefore
        }
        order_qt_pending_after_commit "SELECT id,v FROM auto_overwrite_mutability_stream ORDER BY id,v"
        order_qt_original_before_swap "SELECT id,v FROM auto_overwrite_mutability_dst ORDER BY id,v"
        test {
            sql "ALTER TABLE auto_overwrite_mutability_dst MODIFY PARTITION p1 SET ('mutable'='false')"
            exception "immutable while automatic overwrite task group"
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(blockVisible)
        try {
            if (overwrite != null) {
                overwrite.get(60, SECONDS)
            }
        } finally {
            if (connection != null) {
                connection.close()
            }
            worker.shutdownNow()
        }
    }
    order_qt_published_rows "SELECT id,v FROM auto_overwrite_mutability_dst ORDER BY id,v"
    order_qt_consumed_rows "SELECT id,v FROM auto_overwrite_mutability_stream ORDER BY id,v"
    // Retrying the ALTER after publication succeeds and preserves the consumed row.
    sql "ALTER TABLE auto_overwrite_mutability_dst MODIFY PARTITION p1 SET ('mutable'='false')"
    order_qt_after_alter "SELECT id,v FROM auto_overwrite_mutability_dst ORDER BY id,v"
    // An empty-stream retry must not lose or duplicate the row that was already published.
    sql """INSERT OVERWRITE TABLE auto_overwrite_mutability_dst PARTITION(*)
        SELECT id,v FROM auto_overwrite_mutability_stream"""
    order_qt_after_retry "SELECT id,v FROM auto_overwrite_mutability_dst ORDER BY id,v"
}
