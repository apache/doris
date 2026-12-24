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

suite("test_active_queries_auth", "p0,auth") {
    def reader = "active_queries_auth_reader"
    def password = "C123_567p"
    def db = "active_queries_auth_db"
    def readerUrl = context.config.getConnectionUrlByDbName(db)
    def countQuery = "SELECT COUNT(*) FROM information_schema.active_queries"
    def expectAdminDenied = { statement ->
        test {
            sql statement
            exception "Access denied; you need (at least one of) the (Admin_priv)"
        }
    }

    sql "DROP DATABASE IF EXISTS ${db} FORCE"
    sql "DROP USER IF EXISTS '${reader}'"
    try {
        sql "CREATE USER '${reader}' IDENTIFIED BY '${password}'"
        if (isCloudMode()) {
            sql "GRANT USAGE_PRIV ON CLUSTER * TO '${reader}'"
        }
        sql "CREATE DATABASE ${db}"
        sql """CREATE TABLE ${db}.active_queries (id INT)
               DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")"""
        sql """CREATE VIEW ${db}.active_queries_view AS
               SELECT COUNT(*) AS query_count FROM information_schema.active_queries"""
        sql "GRANT SELECT_PRIV ON ${db}.* TO '${reader}'"

        connect(reader, password, readerUrl) {
            expectAdminDenied(countQuery)
            sql "SELECT query_count FROM ${db}.active_queries_view"
            expectAdminDenied("SELECT SQL FROM information_schema.active_queries")
            expectAdminDenied("SELECT SQL FROM information_schema.active_queries LIMIT 0")
            expectAdminDenied("SELECT * FROM information_schema.active_queries WHERE 1 = 0")
            expectAdminDenied("WITH q AS (${countQuery}) SELECT * FROM q")
            expectAdminDenied("SELECT (${countQuery})")
            sql "WITH q AS (${countQuery}) SELECT 1"
            sql "WITH active_queries AS (SELECT 1 AS id) SELECT id FROM active_queries"
            sql "SELECT COUNT(*) FROM information_schema.tables"
            sql "SELECT id FROM ${db}.active_queries"
        }

        sql "GRANT ADMIN_PRIV ON *.*.* TO '${reader}'"
        connect(reader, password, readerUrl) {
            sql countQuery
        }
        sql "REVOKE ADMIN_PRIV ON *.*.* FROM '${reader}'"
        connect(reader, password, readerUrl) {
            expectAdminDenied(countQuery)
        }
    } finally {
        sql "DROP USER IF EXISTS '${reader}'"
    }
}
