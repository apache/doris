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

suite("test_dml_insert_auth","p0,auth_call") {

    String user = 'test_dml_insert_auth_user'
    String pwd = 'C123_567p'
    String dbName = 'test_dml_insert_auth_db'
    String tableName = 'test_dml_insert_auth_tb'
    String srcTableName = 'test_dml_insert_auth_tb_src'

    def asUser = { Closure action ->
        connect(user, pwd, context.config.jdbcUrl) {
            assertEquals("'${user}'@'%'".toString(), sql("SELECT CURRENT_USER()")[0][0])
            action()
        }
    }
    def cleanup = {
        sql "DROP USER IF EXISTS '${user}'"
        sql "DROP DATABASE IF EXISTS ${dbName}"
    }
    cleanup()
    onFail(cleanup)
    sql """CREATE USER '${user}' IDENTIFIED BY '${pwd}'"""
    //cloud-mode
    if (isCloudMode()) {
        def clusters = sql " SHOW CLUSTERS; "
        assertTrue(!clusters.isEmpty())
        def validCluster = clusters[0][0]
        sql """GRANT USAGE_PRIV ON CLUSTER `${validCluster}` TO ${user}""";
    }
    sql """grant select_priv on regression_test to ${user}"""
    sql """create database ${dbName}"""

    sql """create table ${dbName}.${tableName} (
                id BIGINT,
                username VARCHAR(20)
            )
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );"""
    sql """create table ${dbName}.${srcTableName} (
                id BIGINT,
                username VARCHAR(20)
            )
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_num" = "1"
            );"""
    sql """
            INSERT INTO ${dbName}.${srcTableName} (id, username)
            VALUES (1, "111"),
                   (2, "222"),
                   (3, "333")
            """

    def readRows = "SELECT id, username FROM ${dbName}.${tableName} ORDER BY id"
    def insertRow = "INSERT INTO ${dbName}.${tableName} VALUES (5, '555')"
    def expectReadDenied = {
        test {
            sql readRows
            exception "Permission denied"
        }
    }
    def expectWriteDenied = {
        test {
            sql insertRow
            exception "LOAD command denied"
        }
    }

    asUser {
        sql "SHOW LAST INSERT"
        expectReadDenied()
        expectWriteDenied()
        test {
            sql "INSERT OVERWRITE TABLE ${dbName}.${tableName} VALUES (4, '444')"
            exception "LOAD command denied"
        }
    }
    assertTrue(sql(readRows).isEmpty())
    sql """grant load_priv on ${dbName}.${tableName} to ${user}"""
    asUser {
        sql """
                INSERT INTO ${dbName}.${tableName} (id, username)
                VALUES (1, "111"),
                       (2, "222"),
                       (3, "333")
                """
        def insert_res = sql """SHOW LAST INSERT"""
        logger.info("insert_res: " + insert_res)
        test {
            sql """select count() from ${dbName}.${tableName}"""
            exception "denied"
        }
    }
    def rows = sql """select count() from ${dbName}.${tableName}"""
    assertTrue(rows[0][0] == 3)

    // insert overwrite
    asUser {
        sql """
            INSERT OVERWRITE table ${dbName}.${tableName} VALUES (4, "444");
            """
    }
    rows = sql """select count() from ${dbName}.${tableName}"""
    assertTrue(rows[0][0] == 1)

    sql """grant select_priv on ${dbName}.${srcTableName} to ${user}"""
    asUser {
        sql """INSERT OVERWRITE table ${dbName}.${tableName} SELECT * FROM ${dbName}.${srcTableName};"""
    }
    rows = sql """select count() from ${dbName}.${tableName}"""
    assertTrue(rows[0][0] == 3)

    sql "GRANT SELECT_PRIV ON ${dbName}.${tableName} TO ${user}"
    def expected = sql("SELECT id, username FROM ${dbName}.${srcTableName} ORDER BY id")
    asUser {
        assertEquals(expected, sql(readRows))
        sql insertRow
        expected = expected + [[5L, "555"]]
        assertEquals(expected, sql(readRows))
    }
    assertEquals(expected, sql(readRows))

    sql "REVOKE LOAD_PRIV ON ${dbName}.${tableName} FROM ${user}"
    asUser {
        assertEquals(expected, sql(readRows))
        expectWriteDenied()
    }
    assertEquals(expected, sql(readRows))

    sql "REVOKE SELECT_PRIV ON ${dbName}.${tableName} FROM ${user}"
    asUser {
        expectReadDenied()
        expectWriteDenied()
    }
    assertEquals(expected, sql(readRows))
    cleanup()
}
