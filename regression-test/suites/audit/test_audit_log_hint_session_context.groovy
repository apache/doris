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

// StmtExecutor restores SET_VAR values before audit logging. Verify that the audit row
// retains the session_context that was in effect during the query.
suite("test_audit_log_hint_session_context", "nonConcurrent") {
    setGlobalVarTemporary([enable_audit_plugin: true, audit_plugin_max_sql_length: 2097152]) {
        sql "drop table if exists audit_hint_session_context"
        sql """
            CREATE TABLE audit_hint_session_context (`id` bigint) ENGINE=OLAP
            DUPLICATE KEY(`id`)
            DISTRIBUTED BY HASH(`id`) BUCKETS 1
            PROPERTIES ("replication_allocation" = "tag.location.default: 1")
        """
        sql "insert into audit_hint_session_context values (1)"

        // A SQL cache hit bypasses hint parsing.
        sql "set enable_sql_cache = false"
        String hintTrace = "trace_id:hint_sc_${UUID.randomUUID()}"
        sql """select /*+ SET_VAR(session_context="${hintTrace}") */ id from audit_hint_session_context"""
        def queryId = sql("select last_query_id()")[0][0]

        // Wait for the row independently of the value so a missing hint fails immediately.
        def query = """select element_at(changed_variables, 'session_context')
                       from __internal_schema.audit_log where query_id = '${queryId}'"""
        def rows = []
        for (int retry = 0; retry < 60 && rows.isEmpty(); retry++) {
            sleep(3000)
            sql "call flush_audit_log()"
            rows = sql query
        }
        assertFalse(rows.isEmpty(), "No audit_log row for query ${queryId}")
        assertEquals(hintTrace, rows[0][0], "Unexpected session_context for query ${queryId}")
    }
}
