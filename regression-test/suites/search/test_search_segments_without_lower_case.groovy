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

suite("test_search_segments_without_lower_case", "nonConcurrent") {
    // The debug points write segments like test_index_lowercase_fault_injection, which skips cloud mode.
    if (isCloudMode()) {
        return
    }

    // SEARCH needs index execution even when CI fuzzes these session defaults.
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_inverted_index_query = true"

    def createTable = { String indexProperty ->
        sql "DROP TABLE IF EXISTS test_search_segments_without_lower_case"
        sql """
            CREATE TABLE test_search_segments_without_lower_case (
                id INT NOT NULL,
                txt STRING NULL,
                INDEX idx_txt(txt) USING INVERTED
                    PROPERTIES(${indexProperty}, "support_phrase" = "true")
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default:1",
                "inverted_index_storage_format" = "V2",
                "disable_auto_compaction" = "true"
            )
        """
    }
    def insert = { int firstId, List<String> debugPoints ->
        try {
            debugPoints.each { GetDebugPoint().enableDebugPointForAllBEs(it) }
            sql """
                INSERT INTO test_search_segments_without_lower_case
                VALUES (${firstId}, 'hello'), (${firstId + 1}, 'HELLO'), (${firstId + 2}, 'other')
            """
            sql "sync"
        } finally {
            debugPoints.each { GetDebugPoint().disableDebugPointForAllBEs(it) }
        }
    }
    def filter = { String segments ->
        for (def text : ["HELLO", "hello"]) {
            order_qt_filter """
                SELECT '${segments}', '${text}', id FROM test_search_segments_without_lower_case
                WHERE SEARCH('txt:${text}')
            """
        }
    }
    def score = { String segments ->
        for (def text : ["HELLO", "hello"]) {
            // Scores depend on statistics, so only their sign is compared.
            order_qt_score """
                SELECT '${segments}', '${text}', id, s > 0
                FROM (SELECT id, score() AS s FROM test_search_segments_without_lower_case
                      WHERE SEARCH('txt:${text}') ORDER BY s DESC LIMIT 10) hits
            """
        }
    }

    // A segment older than the default lower_case=true keeps the case of its terms and does not
    // record lower_case. FE adds lower_case to a new table with a parser, so scores, which use the
    // properties of the table, are left to CollectionStatisticsTest.
    createTable('"parser" = "chinese"')
    insert(1, ["inverted_index_parser.get_parser_lowercase_from_properties", "tablet_schema.to_schema_pb"])
    filter("older")
    insert(4, [])
    filter("older and new")

    // A cloud segment has lowercase terms, but its index keeps the properties from FE, which leave
    // lower_case out for an analyzer.
    createTable('"analyzer" = "chinese"')
    insert(1, ["tablet_schema.to_schema_pb"])
    filter("not recorded")
    score("not recorded")
    insert(4, [])
    filter("not recorded and recorded")
    score("not recorded and recorded")
}
