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

suite("test_replace_table_auth", "p0,auth") {
    def db = "test_replace_table_auth_db"
    def user = "test_replace_table_auth_user"
    def pwd = "C123_567p"
    def url = context.config.getConnectionUrlByDbName(db)
    def replace = """ALTER TABLE a REPLACE WITH TABLE b PROPERTIES ("swap" = "true")"""
    def asUser = { Closure action ->
        connect(user, pwd, url) {
            assertEquals("'${user}'@'%'".toString(), sql("SELECT CURRENT_USER()")[0][0])
            action()
        }
    }

    sql "DROP USER IF EXISTS '${user}'"
    sql "DROP DATABASE IF EXISTS ${db} FORCE"
    try {
        sql "CREATE USER '${user}' IDENTIFIED BY '${pwd}'"
        if (isCloudMode()) {
            def groups = sql "SHOW COMPUTE GROUPS"
            assertFalse(groups.isEmpty())
            sql "GRANT USAGE_PRIV ON COMPUTE GROUP '${groups[0][0]}' TO '${user}'"
        }
        sql "CREATE DATABASE ${db}"
        sql """CREATE TABLE ${db}.a (id INT) DISTRIBUTED BY HASH(id) BUCKETS 1
               PROPERTIES ("replication_num" = "1")"""
        sql "CREATE TABLE ${db}.b LIKE ${db}.a"
        sql "INSERT INTO ${db}.a VALUES (1)"
        sql "INSERT INTO ${db}.b VALUES (2)"

        def readA = "SELECT id FROM ${db}.a ORDER BY id"
        def readB = "SELECT id FROM ${db}.b ORDER BY id"
        def originalA = sql(readA)
        def originalB = sql(readB)
        assertFalse(originalA == originalB)
        def expectDenied = { expectedA, expectedB ->
            asUser {
                test {
                    sql replace
                    exception "ALTER TABLE command denied"
                }
            }
            assertEquals(expectedA, sql(readA))
            assertEquals(expectedB, sql(readB))
        }

        sql "GRANT ALTER_PRIV ON ${db}.a TO '${user}'"
        expectDenied(originalA, originalB)
        sql "GRANT ALTER_PRIV ON ${db}.b TO '${user}'"
        sql "REVOKE ALTER_PRIV ON ${db}.a FROM '${user}'"
        expectDenied(originalA, originalB)

        sql "GRANT ALTER_PRIV ON ${db}.a TO '${user}'"
        asUser { sql replace }
        assertEquals(originalB, sql(readA))
        assertEquals(originalA, sql(readB))

        sql "REVOKE ALTER_PRIV ON ${db}.b FROM '${user}'"
        expectDenied(originalB, originalA)
    } finally {
        sql "DROP USER IF EXISTS '${user}'"
        sql "DROP DATABASE IF EXISTS ${db} FORCE"
    }
}
