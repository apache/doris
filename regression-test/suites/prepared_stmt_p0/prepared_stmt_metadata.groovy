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

import java.math.BigDecimal;

suite("test_prepared_stmt_metadata", "nonConcurrent") {
    def tableName = "tbl_prepared_stmt_metadata"
    def user = context.config.jdbcUser
    def password = context.config.jdbcPassword
    // def url = context.config.jdbcUrl + "&useServerPrepStmts=true"
    String url = getServerPrepareJdbcUrl(context.config.jdbcUrl, "regression_test_prepared_stmt_p0")
    sql """set global max_prepared_stmt_count = 1024"""
    def result1 = connect(user, password, url) {
        sql """DROP TABLE IF EXISTS ${tableName} """
        sql """
             CREATE TABLE IF NOT EXISTS ${tableName} (
                     `k1` tinyint NULL COMMENT "",
                     `k2` smallint NULL COMMENT "",
                     `k3` int NULL COMMENT "",
                     `k4` bigint NULL COMMENT "",
                     `k5` decimalv3(27, 9) NULL COMMENT "",
                     `k6` varchar(30) NULL COMMENT "",
                     `k7` date NULL COMMENT "",
                     `k8` datetime NULL COMMENT "",
                     `k9` float NULL COMMENT "",
                     `k10` datetimev2 NULL COMMENT "",
                     `k11` datev2 NULL COMMENT ""
                   ) ENGINE=OLAP
                   DUPLICATE KEY(`k1`, `k2`, `k3`)
                   DISTRIBUTED BY HASH(`k1`, `k2`, `k3`) BUCKETS 1
                   PROPERTIES (
                   "replication_allocation" = "tag.location.default: 1",
                   "light_schema_change" = "true",
                   "storage_format" = "V2"
                   )
               """

        sql """ INSERT INTO ${tableName} VALUES(1, 1300, 55356821, 15982329875, 119291.11, "abcd", null, "2020-01-01 12:36:38", null, "1022-01-01 11:30:38", "1022-01-01 11:30:38") """
        sql """ INSERT INTO ${tableName} VALUES(2, 1301, 56052706, 14285329801, 12222.99121135, "doris", "2023-01-02", "2021-01-01 12:36:38", 522.762, "2022-01-01 11:30:38", "2022-01-01 11:30:38") """
        sql """ INSERT INTO ${tableName} VALUES(3, 1302, 55702967, 17754445280, 1.392932911, "superman", "2024-01-02", "2022-01-01 12:36:38", 52.862, "3022-01-01 11:30:38", "3022-01-01 11:30:38") """
        sql """ INSERT INTO ${tableName} VALUES(4, 1303, 56054326, 15669391193, 12919291.129191137, "xxabcd", "2025-01-02", "2023-01-01 12:36:38", 552.872, "4022-01-01 11:30:38", "4022-01-01 11:30:38") """
        sql """ INSERT INTO ${tableName} VALUES(5, 1304, 36548425, 15229335116, 991129292901.11138, "dd", "2120-01-02", "2024-01-01 12:36:38", 652.692, "5022-01-01 11:30:38", "5022-01-01 11:30:38") """
        sql """ INSERT INTO ${tableName} VALUES(6, 1305, 56054803, 18031831909, 100320.11139, "haha abcd", "2220-01-02", "2025-01-01 12:36:38", 2.7692, "6022-01-01 11:30:38", "6022-01-01 11:30:38") """
        sql """ INSERT INTO ${tableName} VALUES(7, 1306, 56055112, 13777918563, 120939.11130, "a    abcd", "2030-01-02", "2026-01-01 12:36:38", 22.822, "7022-01-01 11:30:38", "7022-01-01 11:30:38") """
        sql """sync"""

        String[] columnNames = ["k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8", "k9", "k10", "k11"]
        String[] columnTypeNames = ["TINYINT", "SMALLINT", "INT", "BIGINT", "DECIMAL", "VARCHAR", "DATE", "DATETIME", "FLOAT", "DATETIME", "DATE"]
        qt_sql """select * from  ${tableName} order by 1, 2, 3"""

        def stmt_read = prepareStatement "select * from ${tableName} WHERE `k1` IN (?, ?, ?, ?, ?) order by 1"
        def md = stmt_read.getMetaData()
        int columnCount = md.getColumnCount()
        assertEquals(11, columnCount)
        for (int i = 1; i <= columnCount; i++) {
            String columnName = md.getColumnName(i)
            String columnTypeName = md.getColumnTypeName(i)
            assertEquals(columnNames[i-1], columnName)
            assertEquals(columnTypeNames[i-1], columnTypeName)
        }
        assertEquals(30, md.getColumnDisplaySize(6))
        stmt_read.setByte(1, (byte) 1)
        stmt_read.setByte(2, (byte) 2)
        stmt_read.setByte(3, (byte) 3)
        stmt_read.setByte(4, (byte) 4)
        stmt_read.setByte(5, (byte) 5)
        qe_stmt_read1_1 stmt_read

        stmt_read = prepareStatement "select k2, k3 from ${tableName} WHERE `k1` = ?"
        md = stmt_read.getMetaData()
        columnCount = md.getColumnCount()
        assertEquals(2, columnCount)
        for (int i = 1; i <= columnCount; i++) {
            String columnName = md.getColumnName(i)
            String columnTypeName = md.getColumnTypeName(i)
            assertEquals(columnNames[i], columnName)
            assertEquals(columnTypeNames[i], columnTypeName)
        }
        stmt_read.setByte(1, (byte) 2)
        qe_stmt_read1_2 stmt_read

        // Check the metadata before execution: clients can cache these column definitions at prepare time.
        stmt_read = prepareStatement """select k2 as first_alias, k3, k2 + 1 as expr_alias, k2 as second_alias
            from tbl_prepared_stmt_metadata where k1 = ? order by k1"""
        md = stmt_read.getMetaData()
        assertEquals(4, md.getColumnCount())
        assertEquals(["first_alias", "k3", "expr_alias", "second_alias"],
                (1..4).collect { md.getColumnLabel(it) })
        assertEquals("k2", md.getColumnName(1))
        assertEquals("k3", md.getColumnName(2))
        assertEquals("k2", md.getColumnName(4))
        assertEquals("SMALLINT", md.getColumnTypeName(1))
        assertEquals("INT", md.getColumnTypeName(2))
        assertEquals("SMALLINT", md.getColumnTypeName(4))
        stmt_read.setByte(1, (byte) 2)
        qe_stmt_read_alias_first stmt_read
        stmt_read.setByte(1, (byte) 3)
        qe_stmt_read_alias_second stmt_read
        stmt_read.close()

        //        stmt_read = prepareStatement "select * from tbl_prepared_stmt_metadata WHERE `k1` > 0 order by k1 limit ?"
        //        md = stmt_read.getMetaData()
        //        columnCount = md.getColumnCount()
        //        assertEquals(11, columnCount)
        //        for (int i = 1; i <= columnCount; i++) {
        //            String columnName = md.getColumnName(i)
        //            String columnTypeName = md.getColumnTypeName(i)
        //            assertEquals(columnNames[i-1], columnName)
        //            assertEquals(columnTypeNames[i-1], columnTypeName)
        //        }
        //        stmt_read.setInt(1, 3)
        //        qe_stmt_read1_3 stmt_read

        columnNames = ["job_id", "catalog_name", "db_name", "tbl_name", "col_name", "job_type", "analysis_type", "message", "last_exec_time_in_ms", "state", "progress", "schedule_type", "start_time", "end_time", "priority", "enable_partition"]
        columnTypeNames = ["VARCHAR", "LONGTEXT", "LONGTEXT", "LONGTEXT", "LONGTEXT", "VARCHAR", "VARCHAR", "LONGTEXT", "LONGTEXT", "VARCHAR", "LONGTEXT", "LONGTEXT", "LONGTEXT", "LONGTEXT", "LONGTEXT", "VARCHAR"]
        stmt_read = prepareStatement "show analyze"
        md = stmt_read.getMetaData()
        columnCount = md.getColumnCount()
        assertEquals(16, columnCount)
        for (int i = 1; i <= columnCount; i++) {
            String columnName = md.getColumnName(i)
            String columnTypeName = md.getColumnTypeName(i)
            logger.info("column meta " + i + " " + columnName + " " + columnTypeName)
            assertEquals(columnNames[i-1], columnName)
            assertEquals(columnTypeNames[i-1], columnTypeName)
        }

        // Verify string column display sizes cover actual values instead of being capped at 255 / 3 = 85.
        def stmt_str = prepareStatement "select repeat('A', 100), repeat('中', 100), cast(repeat('A', 500) as varchar(4000)), cast(repeat('A', 500) as string)"
        def strMd = stmt_str.getMetaData()
        assertEquals(4, strMd.getColumnCount())
        assertTrue(strMd.getColumnDisplaySize(1) >= 100)
        assertTrue(strMd.getColumnDisplaySize(2) >= 100)
        assertEquals(4000, strMd.getColumnDisplaySize(3))
        assertTrue(strMd.getColumnDisplaySize(4) >= 500)
        // Before constant folding at prepare time, Repeat returns unbounded VARCHAR -> LONGTEXT.
        assertEquals("LONGTEXT", strMd.getColumnTypeName(1))
        assertEquals("LONGTEXT", strMd.getColumnTypeName(2))
        assertEquals("VARCHAR", strMd.getColumnTypeName(3))
        assertEquals("LONGTEXT", strMd.getColumnTypeName(4))
        def strRs = stmt_str.executeQuery()
        def strExecMd = strRs.getMetaData()
        assertTrue(strRs.next())
        assertEquals("A" * 100, strRs.getString(1))
        assertEquals("中" * 100, strRs.getString(2))
        assertEquals("A" * 500, strRs.getString(3))
        assertEquals("A" * 500, strRs.getString(4))
        assertTrue(strExecMd.getColumnDisplaySize(1) >= 100)
        assertTrue(strExecMd.getColumnDisplaySize(2) >= 100)
        assertTrue(strExecMd.getColumnDisplaySize(3) >= 500)
        assertTrue(strExecMd.getColumnDisplaySize(4) >= 500)
        strRs.close()
        stmt_str.close()

        // Synthetic SHOW / DESC metadata must stay wide enough for emitted values.
        def showVarStmt = prepareStatement "SHOW GLOBAL VARIABLES LIKE 'max_prepared_stmt_count'"
        def showVarPrepMd = showVarStmt.getMetaData()
        assertTrue(showVarPrepMd.getColumnDisplaySize(1) >= "max_prepared_stmt_count".length())
        def showVarRs = showVarStmt.executeQuery()
        def showVarMd = showVarRs.getMetaData()
        assertTrue(showVarRs.next())
        String varName = showVarRs.getString(1)
        assertEquals("max_prepared_stmt_count", varName)
        assertTrue(showVarMd.getColumnDisplaySize(1) >= varName.length())
        assertTrue(showVarMd.getPrecision(1) >= varName.length())
        showVarRs.close()
        showVarStmt.close()

        def longColTbl = "tbl_prepared_stmt_string_meta_bounds"
        def longColName = "col_with_a_very_long_name_exceeding_thirty_chars"
        sql """DROP TABLE IF EXISTS ${longColTbl}"""
        sql """
            CREATE TABLE ${longColTbl} (
                `id` int NOT NULL,
                `${longColName}` varchar(4000) NULL,
                `v_max` varchar(65533) NULL
            ) ENGINE=OLAP
            DUPLICATE KEY(`id`)
            DISTRIBUTED BY HASH(`id`) BUCKETS 1
            PROPERTIES ("replication_allocation" = "tag.location.default: 1")
        """
        String short100 = "A" * 100
        sql """INSERT INTO ${longColTbl} VALUES (1, '${short100}', 'A')"""

        def descStmt = prepareStatement "DESC ${longColTbl}"
        def descRs = descStmt.executeQuery()
        def descMd = descRs.getMetaData()
        boolean foundLongCol = false
        while (descRs.next()) {
            String descColName = descRs.getString(1)
            assertTrue(descMd.getColumnDisplaySize(1) >= descColName.length())
            assertTrue(descMd.getPrecision(1) >= descColName.length())
            if (descColName == longColName) {
                foundLongCol = true
            }
        }
        assertTrue(foundLongCol)
        descRs.close()
        descStmt.close()

        // Unrestricted dynamic VARCHAR expression (REPEAT exceeding 65533) must advertise sufficient width.
        def dynStmt = prepareStatement "SELECT REPEAT(v_max, 70000) FROM ${longColTbl}"
        def dynRs = dynStmt.executeQuery()
        def dynMd = dynRs.getMetaData()
        assertTrue(dynRs.next())
        String dynVal = dynRs.getString(1)
        assertEquals(70000, dynVal.length())
        assertTrue(dynMd.getColumnDisplaySize(1) >= dynVal.length())
        assertTrue(dynMd.getPrecision(1) >= dynVal.length())
        dynRs.close()
        dynStmt.close()

        // VARCHAR wider than 255 with a shorter stored value must not be treated as CHAR under padCharsWithSpace=true.
        String padUrl = url + "&padCharsWithSpace=true"
        connect(user, password, padUrl) {
            def padStmt = prepareStatement "SELECT `${longColName}` FROM ${longColTbl}"
            def padRs = padStmt.executeQuery()
            def padMd = padRs.getMetaData()
            assertEquals("VARCHAR", padMd.getColumnTypeName(1))
            assertEquals(4000, padMd.getColumnDisplaySize(1))
            assertTrue(padRs.next())
            assertEquals(short100, padRs.getString(1))
            padRs.close()
            padStmt.close()
        }
        sql """DROP TABLE IF EXISTS ${longColTbl}"""
    }
}
