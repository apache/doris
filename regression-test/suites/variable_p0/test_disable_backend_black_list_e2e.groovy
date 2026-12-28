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

suite("test_disable_backend_black_list_e2e", "nonConcurrent,p0") {
    if (isCloudMode()) {
        logger.info("SimpleScheduler backend blacklist is disabled in cloud mode, skip")
        return
    }
    if (!getFeConfig("enable_debug_points").equalsIgnoreCase("true")) {
        logger.info("Config.enable_debug_points=true is required, skip")
        return
    }

    sql """ DROP TABLE IF EXISTS test_disable_backend_black_list_e2e_tbl """
    sql """
        CREATE TABLE test_disable_backend_black_list_e2e_tbl (
            `k` int NOT NULL,
            `v` string NOT NULL
        ) ENGINE=OLAP
        UNIQUE KEY(`k`)
        DISTRIBUTED BY HASH(`k`) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "store_row_column" = "true"
        )
    """
    sql """ INSERT INTO test_disable_backend_black_list_e2e_tbl VALUES (1, 'a'), (2, 'b') """

    def aliveBeIds = sql_return_maparray("SHOW BACKENDS")
            .findAll { it.Alive.toString().equalsIgnoreCase("true") }
            .collect { it.BackendId.toString() }
            .join(",")
    assertTrue(aliveBeIds.length() > 0, "Expected at least one alive backend")

    def currentDb = sql("SELECT DATABASE()")[0][0]
    def savedSqlCache = sql("SHOW VARIABLES LIKE 'enable_sql_cache'")[0][1]
    try {
        sql """ SET enable_sql_cache = false """
        GetDebugPoint().enableDebugPointForAllFEs("SimpleScheduler.blacklist", [blacklistedBeIds: aliveBeIds])

        // 1. Default session: SimpleScheduler.getHost (via BackendDistributedPlanWorkerManager.randomAvailableWorker)
        //    rejects blacklisted BEs with the blacklist reason.
        test {
            sql """ SELECT * FROM (SELECT 1 AS a) t WHERE a = 2 """
            exception "in black list(debug blacklisted)"
        }

        // 2. Default session: BeSelectionPolicy (via numbers TVF) rejects blacklisted BEs.
        test {
            sql """ SELECT number FROM numbers("number" = "3") ORDER BY number """
            exception "No available backends for compute group"
        }

        // 3. Default session: PointQueryExecutor returns an empty batch when all replica BEs are blacklisted
        //    (existing PointQueryExecutor.getNext() behavior when candidateBackends is empty).
        def blacklistedPointRows = sql """ SELECT * FROM test_disable_backend_black_list_e2e_tbl WHERE k = 1 """
        assertEquals([], blacklistedPointRows)

        // 4. Bypass session: all three paths succeed.
        sql """ SET disable_backend_black_list = true """
        def emptyRows = sql """ SELECT * FROM (SELECT 1 AS a) t WHERE a = 2 """
        assertEquals([], emptyRows)
        def numRows = sql """ SELECT number FROM numbers("number" = "3") ORDER BY number """
        assertEquals([[0L], [1L], [2L]], numRows)
        def pointRows = sql """ SELECT * FROM test_disable_backend_black_list_e2e_tbl WHERE k = 1 """
        assertEquals([[1, "a"]], pointRows)

        // 5. Separate session without the variable is still blocked.
        connect(context.config.jdbcUser, context.config.jdbcPassword, context.config.jdbcUrl) {
            sql """ USE ${currentDb} """
            sql """ SET enable_sql_cache = false """
            test {
                sql """ SELECT * FROM (SELECT 1 AS a) t WHERE a = 2 """
                exception "in black list(debug blacklisted)"
            }
            test {
                sql """ SELECT number FROM numbers("number" = "3") ORDER BY number """
                exception "No available backends for compute group"
            }
            def otherPointRows = sql """ SELECT * FROM test_disable_backend_black_list_e2e_tbl WHERE k = 1 """
            assertEquals([], otherPointRows)
        }

        // 6. Resetting to DEFAULT re-enables blacklist checking for this session.
        sql """ SET disable_backend_black_list = DEFAULT """
        test {
            sql """ SELECT * FROM (SELECT 1 AS a) t WHERE a = 2 """
            exception "in black list(debug blacklisted)"
        }

        // 7. SET_VAR hint bypasses blacklist checking for one statement only.
        def hintRows = sql """
            SELECT /*+ SET_VAR(disable_backend_black_list=true) */ number
            FROM numbers("number" = "3")
            ORDER BY number
        """
        assertEquals([[0L], [1L], [2L]], hintRows)
        test {
            sql """ SELECT * FROM (SELECT 1 AS a) t WHERE a = 2 """
            exception "in black list(debug blacklisted)"
        }

        // 8. Query-unavailable BE is still rejected even when disable_backend_black_list=true.
        GetDebugPoint().disableDebugPointForAllFEs("SimpleScheduler.blacklist")
        GetDebugPoint().enableDebugPointForAllFEs("Backend.isQueryAvailable", [unavailableBeIds: aliveBeIds])
        sql """ SET disable_backend_black_list = true """
        test {
            sql """ SELECT * FROM (SELECT 1 AS a) t WHERE a = 2 """
            exception "disable query"
        }
        test {
            sql """ SELECT number FROM numbers("number" = "3") ORDER BY number """
            exception "No available backends for compute group"
        }
    } finally {
        sql """ SET enable_sql_cache = ${savedSqlCache} """
        sql """ SET disable_backend_black_list = DEFAULT """
        GetDebugPoint().disableDebugPointForAllFEs("SimpleScheduler.blacklist")
        GetDebugPoint().disableDebugPointForAllFEs("Backend.isQueryAvailable")
    }
}
