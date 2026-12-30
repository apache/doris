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

suite("test_show_tablet_auth","p0,auth_call") {
    String user = 'test_show_tablet_auth_user'
    String pwd = 'C123_567p'
    String dbName = 'test_show_tablet_auth_db'
    String tableName = 'test_show_tablet_auth_tb'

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
    sql """
        insert into ${dbName}.`${tableName}` values 
        (1, "111"),
        (2, "222"),
        (3, "333");
        """

    sql """grant select_priv on ${dbName}.${tableName} to ${user}"""
    def readRows = "SELECT id, username FROM ${dbName}.${tableName} ORDER BY id"
    def expected = sql(readRows)
    assertEquals(3, expected.size())
    def checkReader = {
        assertEquals(expected, sql(readRows))
        test {
            sql "SHOW TABLETS FROM ${dbName}.${tableName}"
            exception "Access denied; you need (at least one of) the (SHOW TABLETS)"
        }
    }
    asUser {
        checkReader()
        test {
            sql """SHOW TABLET 1000"""
            exception "denied"
        }
        test {
            sql """SHOW TABLETS BELONG 1000"""
            exception "denied"
        }
        test {
            sql """SHOW PLUGINS"""
            exception "denied"
        }
    }

    sql """grant admin_priv on *.*.* to ${user}"""
    asUser {
        def res = sql """SHOW TABLETS FROM ${dbName}.${tableName}"""

        def tablet_res = sql """SHOW TABLET ${res[0][0]}"""
        assertTrue(tablet_res.size() == 1)
        
        checkNereidsExecute("SHOW TABLETS BELONG ${res[0][0]}")
        checkNereidsExecute("SHOW TABLETS BELONG 100,101")

        tablet_res = sql """SHOW TABLETS BELONG ${res[0][0]}"""
        assertTrue(tablet_res.size() == 1)

        sql """SHOW PLUGINS"""
    }

    sql "REVOKE ADMIN_PRIV ON *.*.* FROM ${user}"
    asUser(checkReader)
    cleanup()
}
