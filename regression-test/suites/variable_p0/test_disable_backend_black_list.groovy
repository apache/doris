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

suite("test_disable_backend_black_list", "p0") {
    sql """ DROP TABLE IF EXISTS test_disable_backend_black_list_tbl """
    sql """
        CREATE TABLE test_disable_backend_black_list_tbl (
            `k` int NOT NULL,
            `v` string NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(`k`) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1"
        )
    """
    sql """ INSERT INTO test_disable_backend_black_list_tbl VALUES (2, 'b'), (1, 'a') """

    // Default value is false in both session and global views.
    def sessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
    assertEquals(1, sessionVar.size())
    assertEquals("disable_backend_black_list", sessionVar[0][0])
    assertEquals("false", sessionVar[0][1])
    assertEquals("false", sessionVar[0][2])
    assertEquals("0", sessionVar[0][3])

    def globalVar = sql """ SHOW GLOBAL VARIABLES LIKE 'disable_backend_black_list' """
    assertEquals(1, globalVar.size())
    assertEquals("disable_backend_black_list", globalVar[0][0])
    assertEquals("false", globalVar[0][1])

    try {
        // 1. Enable for the current session only; verify a separate session still sees false.
        sql """ SET disable_backend_black_list = true """
        sessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
        assertEquals("true", sessionVar[0][1])
        assertEquals("1", sessionVar[0][3])

        connect(context.config.jdbcUser, context.config.jdbcPassword, context.config.jdbcUrl) {
            def otherSessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
            assertEquals(1, otherSessionVar.size())
            assertEquals("false", otherSessionVar[0][1])
        }

        // Confirm original session retained true and queries execute normally.
        sessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
        assertEquals("true", sessionVar[0][1])
        def rows = sql """ SELECT k, v FROM test_disable_backend_black_list_tbl ORDER BY k """
        assertEquals([[1, "a"], [2, "b"]], rows)

        // 2. SESSION_ONLY rejects SET GLOBAL.
        test {
            sql """ SET GLOBAL disable_backend_black_list = true """
            exception "Variable 'disable_backend_black_list' is a SESSION variable and can't be used with SET GLOBAL"
        }

        // 3. Invalid boolean value is rejected without changing the current session value.
        test {
            sql """ SET disable_backend_black_list = 'not_a_bool' """
            exception "Variable 'disable_backend_black_list' can't be set to the value of 'not_a_bool'"
        }
        sessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
        assertEquals("true", sessionVar[0][1])

        // 4. Reset to default via DEFAULT keyword.
        sql """ SET disable_backend_black_list = DEFAULT """
        sessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
        assertEquals("false", sessionVar[0][1])
        assertEquals("0", sessionVar[0][3])

        // 5. SET_VAR hint applies only for the single statement and restores afterward.
        def hintVal = sql("SELECT /*+ SET_VAR(disable_backend_black_list=true) */ @@disable_backend_black_list")[0][0]
                .toString().toLowerCase()
        assertTrue(hintVal in ["true", "1"], "Unexpected SET_VAR value: ${hintVal}")
        sessionVar = sql """ SHOW VARIABLES LIKE 'disable_backend_black_list' """
        assertEquals("false", sessionVar[0][1])

        // 6. Global view remains false after session changes.
        globalVar = sql """ SHOW GLOBAL VARIABLES LIKE 'disable_backend_black_list' """
        assertEquals("false", globalVar[0][1])
    } finally {
        sql """ SET disable_backend_black_list = DEFAULT """
    }
}

