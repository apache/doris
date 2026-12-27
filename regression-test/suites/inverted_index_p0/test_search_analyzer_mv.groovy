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

suite("test_search_analyzer_mv", "p0") {
    sql "SET enable_materialized_view_rewrite = true"
    sql "SET enable_sql_cache = false"
    sql "SET enable_common_expr_pushdown = true"
    sql "DROP MATERIALIZED VIEW IF EXISTS mv_analyzer_legacy"
    sql "DROP TABLE IF EXISTS mv_analyzer_docs"
    sql """
        CREATE TABLE mv_analyzer_docs (
            id INT NOT NULL,
            body STRING,
            INDEX idx_body (body) USING INVERTED PROPERTIES ("parser" = "standard")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO mv_analyzer_docs VALUES (1, 'app'), (2, 'apple'), (3, 'app store')"

    def match = """MATCH(body, 'app', '{"search_analyzer":"standard"}')"""
    def search = """SEARCH('body:app', '{"index_analyzers":{"body":"standard"}}')"""
    def error = "MATCH and SEARCH analyzer options are not supported in materialized view definitions"
    for (String predicate in [
            match,
            """MATCH_ANY(body, 'app', '{"index_analyzer":"standard"}')""",
            """MATCH_ALL(body, 'app', '{"search_analyzer":"standard"}')""",
            search,
            """SEARCH('body:app', '{"search_analyzer":"standard"}')"""]) {
        test {
            sql """CREATE MATERIALIZED VIEW mv_analyzer_sync AS
                   SELECT id AS doc_id FROM mv_analyzer_docs WHERE ${predicate}"""
            exception error
        }
        test {
            sql """
                CREATE MATERIALIZED VIEW mv_analyzer_async
                BUILD DEFERRED REFRESH COMPLETE ON MANUAL
                DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
                AS SELECT id FROM mv_analyzer_docs WHERE ${predicate}
            """
            exception error
        }
    }

    def legacy = "SELECT id FROM mv_analyzer_docs WHERE body MATCH 'app' USING ANALYZER standard"
    def legacySearch = """SELECT id FROM mv_analyzer_docs
                          WHERE SEARCH('app', '{"default_field":"body","mode":"standard"}')"""
    def lateLegacy = """SELECT id FROM mv_analyzer_docs WHERE SEARCH('body:app', IF(id = 1, '{}', '{}'))"""
    def options = """'{"search_analyzer":"standard"}'"""
    def lateSearch = """SELECT id FROM mv_analyzer_docs WHERE SEARCH('body:app', IF(id = 1, ${options}, ${options}))"""
    def db = context.config.getDbNameByFile(context.file)
    async_mv_rewrite_success(db, legacy, legacy, "mv_analyzer_legacy")
    mv_rewrite_success("${legacy} UNION ALL ${legacySearch}", "mv_analyzer_legacy")
    mv_rewrite_success("${legacy} UNION ALL ${lateLegacy}", "mv_analyzer_legacy")
    order_qt_legacy_match legacy
    order_qt_legacy_search legacySearch

    // Even the eligible branch must stay on the base table when another branch opts in.
    def mixedMatch = "${legacy} UNION ALL SELECT id FROM mv_analyzer_docs WHERE ${match}"
    def mixedSearch = "${legacy} UNION ALL SELECT id FROM mv_analyzer_docs WHERE ${search}"
    for (String query in [mixedMatch, mixedSearch, "${legacy} UNION ALL ${lateSearch}"]) {
        explain {
            sql("memo plan ${query}")
            notContains(".mv_analyzer_legacy")
        }
    }
    order_qt_mixed_match mixedMatch
    order_qt_mixed_search mixedSearch
    def dropAlias = "DROP FUNCTION IF EXISTS mv_analyzer_search(STRING)"
    sql dropAlias
    try {
        sql """CREATE ALIAS FUNCTION mv_analyzer_search(STRING)
               WITH PARAMETER(opts) AS SEARCH('body:app', opts)"""
        test {
            sql """CREATE MATERIALIZED VIEW mv_analyzer_sync AS
                   SELECT id AS doc_id FROM mv_analyzer_docs WHERE mv_analyzer_search(${options})"""
            exception error
        }
        test {
            sql """CREATE MATERIALIZED VIEW mv_analyzer_sync AS
                   SELECT id AS doc_id FROM mv_analyzer_docs
                   WHERE SEARCH('body:app', IF(id = 1, '{}', '{"mode":"standard"}'))"""
            exception "SEARCH options must be a constant JSON string"
        }
        for (String predicate in ["SEARCH('body:app', IF(TRUE, 'null', body))", "mv_analyzer_search('null')"]) {
            test {
                sql """CREATE MATERIALIZED VIEW mv_analyzer_sync AS
                       SELECT id AS doc_id FROM mv_analyzer_docs WHERE ${predicate}"""
                exception "SEARCH options must be a JSON object"
            }
        }
        // With data, slot binding sees the options after the equal branches fold away.
        def viaAlias = "SELECT id FROM mv_analyzer_docs WHERE mv_analyzer_search"
        def foldedOptions = "CONCAT(IF(id = 1, ${options}, ${options}), '')"
        mv_rewrite_success("${legacy} UNION ALL ${viaAlias}('{}')", "mv_analyzer_legacy")
        explain {
            sql("memo plan ${legacy} UNION ALL ${viaAlias}(${foldedOptions})")
            notContains(".mv_analyzer_legacy")
        }
        qt_alias_search "${viaAlias}(${foldedOptions}) ORDER BY id"
    } finally {
        sql dropAlias
    }

    mv_rewrite_success(legacy, "mv_analyzer_legacy")
}
