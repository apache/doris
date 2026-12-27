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

suite("test_match_query_cache_key", "p0") {
    sql """CREATE INVERTED INDEX TOKENIZER IF NOT EXISTS match_cache_key_tokenizer
           PROPERTIES ("type"="char_group", "tokenize_on_chars"="[,]")"""
    sql """CREATE INVERTED INDEX ANALYZER IF NOT EXISTS match_cache_key_analyzer
           PROPERTIES ("tokenizer"="match_cache_key_tokenizer")"""

    sql "DROP TABLE IF EXISTS test_match_query_cache_key"
    sql """
        CREATE TABLE test_match_query_cache_key (
            id INT,
            txt STRING,
            INDEX idx_txt (txt) USING INVERTED PROPERTIES("analyzer"="match_cache_key_analyzer")
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    // The BE may not have the analyzer yet.
    for (int i = 0; ; i++) {
        try {
            sql "INSERT INTO test_match_query_cache_key VALUES (1, 'a,b1 c'), (2, 'a1 b,c')"
            break
        } catch (Exception e) {
            if (i == 30 || !e.message.contains("Policy not found")) {
                throw e
            }
            sleep(1000)
        }
    }
    sql "SYNC"

    sql "SET enable_common_expr_pushdown = true"
    sql "SET enable_match_without_inverted_index = false"
    sql "SET enable_sql_cache = false"
    // The two queries differ only in where one term ends and the next one starts.
    for (boolean cache : [true, false]) {
        sql "SET enable_inverted_index_query_cache = ${cache}"
        order_qt_or """SELECT id FROM test_match_query_cache_key
                       WHERE txt MATCH 'a,b1 c' OR txt MATCH 'a1 b,c'"""
        order_qt_and """SELECT id FROM test_match_query_cache_key
                        WHERE txt MATCH 'a,b1 c' AND txt MATCH 'a1 b,c'"""
        order_qt_first "SELECT id FROM test_match_query_cache_key WHERE txt MATCH_ALL 'a,b1 c'"
        order_qt_second "SELECT id FROM test_match_query_cache_key WHERE txt MATCH_ALL 'a1 b,c'"
        order_qt_phrase_first "SELECT id FROM test_match_query_cache_key WHERE txt MATCH_PHRASE_EDGE 'a,b1 c'"
        order_qt_phrase_second "SELECT id FROM test_match_query_cache_key WHERE txt MATCH_PHRASE_EDGE 'a1 b,c'"
    }

    // All suites share the limit of 100 index policies, so give these back.
    sql "DROP TABLE test_match_query_cache_key"
    sql "DROP INVERTED INDEX ANALYZER match_cache_key_analyzer"
    sql "DROP INVERTED INDEX TOKENIZER match_cache_key_tokenizer"
}
