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

suite("test_search_builtin_analyzer_lowercase", "p0") {
    // SEARCH needs index execution even when CI fuzzes these session defaults.
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_inverted_index_query = true"

    // An index on a builtin analyzer stores lowercase terms unless lower_case is "false".
    for (def storageFormat : ["V2", "V3", "SNII"]) {
        for (def analyzer : ["chinese", "standard", "english", "ik"]) {
            sql "DROP TABLE IF EXISTS test_search_builtin_analyzer_lowercase"
            sql """
                CREATE TABLE test_search_builtin_analyzer_lowercase (
                    id INT NOT NULL,
                    txt STRING NULL,
                    INDEX idx_txt(txt) USING INVERTED
                        PROPERTIES("analyzer" = "${analyzer}", "support_phrase" = "true")
                ) ENGINE=OLAP
                DUPLICATE KEY(id)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES (
                    "replication_allocation" = "tag.location.default:1",
                    "inverted_index_storage_format" = "${storageFormat}"
                )
            """
            sql """INSERT INTO test_search_builtin_analyzer_lowercase VALUES
                (1, 'APP crash'), (2, 'app start'), (3, 'banana'), (4, NULL)
            """
            sql "sync"
            for (def query : [["term", "txt:APP"], ["phrase", "txt:\"APP CRASH\""],
                              ["prefix", "txt:AP*"], ["wildcard", "txt:A?P"],
                              ["lowercase", "txt:app"]]) {
                order_qt_filter """
                    SELECT '${storageFormat}', '${analyzer}', '${query[0]}', id
                    FROM test_search_builtin_analyzer_lowercase WHERE SEARCH('${query[1]}')
                """
                // Scores depend on statistics, so only their sign is compared.
                order_qt_score """
                    SELECT '${storageFormat}', '${analyzer}', '${query[0]}', id, s > 0
                    FROM (SELECT id, score() AS s FROM test_search_builtin_analyzer_lowercase
                          WHERE SEARCH('${query[1]}') ORDER BY s DESC LIMIT 10) hits
                """
            }
        }
    }
}
