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

suite("test_search_analyzer_builtin_defaults", "p0") {
    sql "SET enable_common_expr_pushdown = true"
    sql "SET enable_inverted_index_query = true"
    sql "SET enable_match_without_inverted_index = false"

    for (String format in ["V2", "V3", "SNII"]) {
        sql "DROP TABLE IF EXISTS search_analyzer_builtin_defaults"
        sql """
            CREATE TABLE search_analyzer_builtin_defaults (
                id INT NOT NULL,
                by_analyzer STRING,
                by_parser STRING,
                ik_analyzer STRING,
                INDEX idx_analyzer (by_analyzer) USING INVERTED PROPERTIES("analyzer"="chinese"),
                INDEX idx_parser (by_parser) USING INVERTED
                    PROPERTIES("parser"="chinese", "lower_case"="true"),
                INDEX idx_ik (ik_analyzer) USING INVERTED PROPERTIES("analyzer"="ik")
            ) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num"="1", "inverted_index_storage_format"="${format}",
                        "disable_auto_compaction"="true")
        """
        sql """
            INSERT INTO search_analyzer_builtin_defaults VALUES
                (1, 'APP crash', 'APP crash', '中华人民共和国'),
                (2, 'app start', 'app start', '中华人民'),
                (3, 'banana',    'banana',    '人民共和国'),
                (4, 'cherry',    'cherry',    '苹果')
        """
        sql "SYNC"

        // Naming the analyzer of the index as the query analyzer must not change the result.
        for (def entry in [["by_analyzer", "APP", "chinese"], ["by_parser", "APP", "chinese"],
                           ["ik_analyzer", "中华人民共和国", "ik"]]) {
            def (column, text, analyzer) = entry
            def options = """{"search_analyzer":"${analyzer}"}"""
            quickTest("${format}_${column}_match_inherited", """
                SELECT id FROM search_analyzer_builtin_defaults WHERE ${column} MATCH_ANY '${text}'
            """, true)
            quickTest("${format}_${column}_match", """
                SELECT id FROM search_analyzer_builtin_defaults
                WHERE MATCH_ANY(${column}, '${text}', '${options}')
            """, true)
            quickTest("${format}_${column}_search", """
                SELECT id FROM search_analyzer_builtin_defaults
                WHERE SEARCH('${column}:ANY(${text})', '${options}')
            """, true)
        }
    }
}
