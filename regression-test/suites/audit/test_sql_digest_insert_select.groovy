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

suite("test_sql_digest_insert_select", "nonConcurrent") {
    // Preserve the complete marker for both SELECT and VALUES sources, even with short site limits.
    setGlobalVarTemporary([enable_audit_plugin: true, audit_plugin_max_sql_length: 2097152,
            audit_plugin_max_insert_stmt_length: 2147483647]) {
        // Match this execution even if a previous run still has audit events queued.
        def insertAndGetAuditQuery = { String insert ->
            def marker = UUID.randomUUID().toString()
            context.getConnection().createStatement().withCloseable { statement ->
                statement.execute("/* ${marker} */ ${insert}")
            }
            // Split the marker so that the audited lookup cannot match itself.
            def query = """
                SELECT CAST(is_query AS INT), COALESCE(sql_digest, ''), stmt_type
                FROM __internal_schema.audit_log
                WHERE stmt LIKE concat('%', '${marker.substring(0, 6)}', '${marker.substring(6)}', '%')
                ORDER BY `time`
            """
            // Missing final BE statistics can delay dispatch for 60s. Allow time for the worker
            // and loader as well, since flush_audit_log only flushes events already dispatched.
            awaitUntil(120, 1) {
                sql "call flush_audit_log()"
                return !sql(query).isEmpty()
            }
            return query
        }

        sql "drop table if exists sql_digest_insert_select_src"
        sql """
            CREATE TABLE `sql_digest_insert_select_src` (
              `id` bigint,
              `name` varchar(32)
            ) ENGINE=OLAP
            DUPLICATE KEY(`id`)
            DISTRIBUTED BY HASH(`id`) BUCKETS 1
            PROPERTIES (
              "replication_allocation" = "tag.location.default: 1"
            )
        """
        sql "drop table if exists sql_digest_insert_select_dst"
        sql """
            CREATE TABLE `sql_digest_insert_select_dst` (
              `id` bigint,
              `name` varchar(32)
            ) ENGINE=OLAP
            DUPLICATE KEY(`id`)
            DISTRIBUTED BY HASH(`id`) BUCKETS 1
            PROPERTIES (
              "replication_allocation" = "tag.location.default: 1"
            )
        """
        sql "insert into sql_digest_insert_select_src values (1, 'a'), (2, 'b')"

        def insertSelect = "insert into sql_digest_insert_select_dst select * from sql_digest_insert_select_src"
        setFeConfigTemporary([sql_digest_generation_threshold_ms: 0]) {
            // Only the SELECT contributes to the digest. The statement remains a non-query INSERT.
            qt_insert_select insertAndGetAuditQuery(insertSelect)
            qt_ordered_select insertAndGetAuditQuery(
                    "insert into sql_digest_insert_select_dst select * from sql_digest_insert_select_src order by id limit 1")

            // VALUES has no SELECT digest, including when wrapped in a CTE.
            qt_values insertAndGetAuditQuery("insert into sql_digest_insert_select_dst values (3, 'c')")
            qt_limited_values insertAndGetAuditQuery(
                    "insert into sql_digest_insert_select_dst values (6, 'f'), (7, 'g') limit 1")
            qt_ordered_values insertAndGetAuditQuery(
                    "insert into sql_digest_insert_select_dst values (81, 'a'), (82, 'b') order by 1 limit 1")
            qt_values_union insertAndGetAuditQuery(
                    "insert into sql_digest_insert_select_dst values (8, 'h') union all values (9, 'i')")
            qt_mixed_union insertAndGetAuditQuery(
                    "insert into sql_digest_insert_select_dst values (10, 'j') "
                            + "union all select * from sql_digest_insert_select_src")
            qt_cte_values insertAndGetAuditQuery(
                    "with c as (select * from sql_digest_insert_select_src) "
                            + "insert into sql_digest_insert_select_dst values (4, 'd')")
            qt_local_cte_values insertAndGetAuditQuery(
                    "insert into sql_digest_insert_select_dst "
                            + "with c as (select * from sql_digest_insert_select_src) values (5, 'e')")
        }

        setFeConfigTemporary([sql_digest_generation_threshold_ms: 100000]) {
            qt_below_threshold insertAndGetAuditQuery(insertSelect)
        }
    }
}
