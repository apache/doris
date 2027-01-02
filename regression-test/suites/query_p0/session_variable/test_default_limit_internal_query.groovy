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

suite("test_default_limit_internal_query", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_default_limit_internal_query"
    sql """
        CREATE TABLE test_default_limit_internal_query (
            k1 INT,
            v1 INT,
            v2 INT
        )
        DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO test_default_limit_internal_query VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)"

    setGlobalVarTemporary([sql_select_limit: 1], {
        // A new session takes the global value, so a query of a user is limited.
        connect(context.config.jdbcUser, context.config.jdbcPassword, context.config.jdbcUrl) {
            qt_user_query "SELECT k1 FROM ${context.dbName}.test_default_limit_internal_query ORDER BY k1"
        }

        // The FE collects and shows the statistics with queries of its own, and needs all their rows.
        sql "ANALYZE TABLE test_default_limit_internal_query WITH SYNC"
        quickRunTest("column_stats", "SHOW COLUMN STATS test_default_limit_internal_query", true) { row ->
            // The columns after these change from run to run, such as the time of the analysis.
            row.take(9)
        }
    })
}
