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

import java.sql.SQLException

suite("test_select_into_user_variable") {
    def tableName = "tbl_select_into_user_variable"
    sql "DROP TABLE IF EXISTS ${tableName}"
    sql """
        CREATE TABLE ${tableName} (
            k1 INT,
            v_str VARCHAR(64),
            v_dec DECIMAL(10, 2),
            v_bool BOOLEAN
        ) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
    """
    sql """
        INSERT INTO ${tableName} VALUES
        (1, 'hello', 12.34, true),
        (2, NULL, 56.78, false);
    """

    def conn = context.getConnection()

    // 1. MySqlConnector 2.6.2 & 2.3.7 cleanup queries must return OK (no ResultSet).
    conn.createStatement().withCloseable { stmt ->
        assertFalse(stmt.execute("SELECT SLEEP(0) INTO @__MySqlConnector__Sleep"))
        assertFalse(stmt.execute("SELECT SLEEP(0) INTO @\uE001MySqlConnector\uE001Sleep"))
    }
    qt_sleep_vars "SELECT @__MySqlConnector__Sleep, @\uE001MySqlConnector\uE001Sleep"

    // 2. FE constant evaluation and table query into multiple user variables.
    conn.createStatement().withCloseable { stmt ->
        assertFalse(stmt.execute("SELECT 100, 'doris', NULL INTO @fe_int, @fe_str, @fe_null"))
    }
    qt_fe_vars "SELECT @fe_int, @fe_str, @fe_null"

    conn.createStatement().withCloseable { stmt ->
        assertFalse(stmt.execute("SELECT k1, v_str, v_dec, v_bool FROM ${tableName} WHERE k1 = 1 INTO @t_k1, @t_str, @t_dec, @t_bool"))
    }
    qt_table_vars_row1 "SELECT @t_k1, @t_str, @t_dec, @t_bool"

    conn.createStatement().withCloseable { stmt ->
        assertFalse(stmt.execute("SELECT v_str, v_bool FROM ${tableName} WHERE k1 = 2 INTO @t_str, @t_bool"))
    }
    qt_table_vars_row2 "SELECT @t_str, @t_bool"

    // 3. Zero rows leaves existing variables unchanged and returns OK.
    conn.createStatement().withCloseable { stmt ->
        assertFalse(stmt.execute("SELECT k1 FROM ${tableName} WHERE k1 = 999 INTO @t_k1"))
    }
    qt_zero_row_unchanged "SELECT @t_k1"

    // 4. CTE and ORDER BY / LIMIT into user variable.
    conn.createStatement().withCloseable { stmt ->
        assertFalse(stmt.execute("WITH cte AS (SELECT k1 FROM ${tableName}) SELECT k1 FROM cte ORDER BY k1 DESC LIMIT 1 INTO @max_k1"))
    }
    qt_cte_var "SELECT @max_k1"

    // 5. Column count mismatch -> error code 1222.
    SQLException colEx = null
    try {
        conn.createStatement().withCloseable { stmt ->
            stmt.execute("SELECT k1, v_str FROM ${tableName} WHERE k1 = 1 INTO @only_one")
        }
    } catch (SQLException e) {
        colEx = e
    }
    assertNotNull(colEx)
    assertEquals(1222, colEx.getErrorCode())

    // 6. More than one row -> error code 1172.
    SQLException rowEx = null
    try {
        conn.createStatement().withCloseable { stmt ->
            stmt.execute("SELECT k1 FROM ${tableName} INTO @multi_row")
        }
    } catch (SQLException e) {
        rowEx = e
    }
    assertNotNull(rowEx)
    assertEquals(1172, rowEx.getErrorCode())

    sql "DROP TABLE IF EXISTS ${tableName}"
}
