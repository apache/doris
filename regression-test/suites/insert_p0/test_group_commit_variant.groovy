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
import static java.util.concurrent.TimeUnit.SECONDS

suite("test_group_commit_variant", "nonConcurrent") {

    sql "set group_commit=async_mode"

    def testTable = "test_group_commit_variant"

    def waitVisibleRows = { String table, int expected ->
        Awaitility.await().atMost(60, SECONDS).pollInterval(1, SECONDS).until({
            def result = sql "select count(*) from ${table}"
            return result[0][0] == expected
        })
    }

    sql "DROP TABLE IF EXISTS ${testTable}"
    sql """
            CREATE TABLE IF NOT EXISTS ${testTable} (
                k bigint,
                id int,
                v1 variant,
                note varchar(32),
                v2 variant,
                v3 variant,
                v4 variant,
                tail bigint
                )
                UNIQUE KEY(`k`)
                DISTRIBUTED BY HASH (`k`) BUCKETS 1
                properties("replication_num" = "1",
                "disable_auto_compaction" = "false");
        """

    try {
        sql "insert into ${testTable} (k) values (1),(2);"
        sql "insert into ${testTable} (k) values (3),(4);"
    } catch (Exception e) {
        // should not throw exception
        logger.info(e.getMessage())
        assertTrue(False)
    }

    waitVisibleRows(testTable, 4)
    String loadError = "LoadBlockQueue._finish_group_commit_load.load_error"
    String replayStop = "WalTable.replay_wals.stop"
    try {
        GetDebugPoint().enableDebugPointForAllBEs(loadError)
        GetDebugPoint().enableDebugPointForAllBEs(replayStop)

        // SQL NULL, JSON null, mixed types and sparse paths must survive WAL replay.
        sql """
            insert into ${testTable} values
                (11, 101, null, 'sql_null', 'null', '{"p": 1}', CAST('{"n": {"x": 1}}' AS JSON), 11),
                (12, 102, '{"p": 1}', 'mixed_type', CAST('{"p": "s"}' AS JSON), '{"p": [1, 2]}', '{"n": {"x": null}}', 12),
                (13, 103, '{"a.b": 1}', 'sparse', '{"c": {"d": true}}', '{"e": [1, {"f": 2}]}', '{"g": 3.5}', 13)
        """
        assertEquals(4L, (sql("select count(*) from ${testTable}")[0][0] as Number).longValue())
        // Keep failing the original load so only replay can make the new rows visible.
        GetDebugPoint().disableDebugPointForAllBEs(replayStop)
        waitVisibleRows(testTable, 7)
        order_qt_replayed """
            select k, id, v1, note, v2, v3, v4, tail,
                   variant_type(v2['p']), cast(v4['n']['x'] as int)
            from ${testTable} order by k
        """
    } finally {
        try {
            GetDebugPoint().disableDebugPointForAllBEs(replayStop)
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs(loadError)
        }
    }
}
