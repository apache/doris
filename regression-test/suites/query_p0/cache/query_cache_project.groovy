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

suite("query_cache_project") {
    sql "set enable_sql_cache = false"
    sql "set enable_query_cache = true"
    sql "set agg_phase = 1"
    sql "set disable_join_reorder = true"
    // A runtime filter target would exclude the fragment from the query cache on its own.
    sql "set runtime_filter_mode = OFF"
    sql "set disable_nereids_rules = 'INFER_JOIN_NOT_NULL,INFER_PREDICATES'"

    sql "DROP TABLE IF EXISTS query_cache_project_probe"
    sql """
        CREATE TABLE query_cache_project_probe (s VARCHAR(32) NOT NULL)
        DUPLICATE KEY(s) DISTRIBUTED BY HASH(s) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO query_cache_project_probe VALUES ('00:00:00'), ('00:00:00')"
    sql "DROP TABLE IF EXISTS query_cache_project_build"
    sql """
        CREATE TABLE query_cache_project_build (d DATETIME NOT NULL)
        DUPLICATE KEY(d) DISTRIBUTED BY HASH(d) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    // A stale date still matches the join. Check the date as well as the group count.
    sql """
        INSERT INTO query_cache_project_build VALUES
            (CURRENT_DATE() - INTERVAL 1 DAY), (CURRENT_DATE()), (CURRENT_DATE() + INTERVAL 1 DAY)
    """
    def query = """
        SELECT b.d = CAST(CURRENT_DATE() AS DATETIME) AS is_today, p.n
        FROM (
            SELECT CAST(CAST(s AS TIME) AS DATETIME) AS dt, COUNT(*) AS n
            FROM query_cache_project_probe GROUP BY s
        ) p JOIN [shuffle] query_cache_project_build b ON p.dt = b.d
    """
    explain {
        sql query
        contains "CAST(CAST"
        notContains "QUERY_CACHE"
    }
    order_qt_first query
    order_qt_second query
}
