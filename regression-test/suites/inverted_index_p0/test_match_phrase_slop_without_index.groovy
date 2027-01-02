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

suite("test_match_phrase_slop_without_index", "p0") {
    sql "DROP TABLE IF EXISTS test_match_phrase_slop_without_index"
    // body and plain hold the same text, and only body has an index.
    sql """
        CREATE TABLE test_match_phrase_slop_without_index (
            id INT,
            body STRING,
            plain STRING,
            tags ARRAY<STRING>,
            INDEX idx_body (body) USING INVERTED PROPERTIES("parser"="english", "support_phrase"="true")
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql """INSERT INTO test_match_phrase_slop_without_index VALUES
        (1, 'quick fox', 'quick fox', ['quick fox']),
        (2, 'Quick brown fox', 'Quick brown fox', ['tail', 'Quick brown fox']),
        (3, 'fox quick', 'fox quick', ['fox quick']),
        (4, 'quick big brown fox', 'quick big brown fox', ['quick', 'fox']),
        (5, 'quick fox 1', 'quick fox 1', ['quick', NULL, 'fox']),
        (6, 'quick red quick', 'quick red quick', ['quick red', 'quick']),
        (7, 'fox', 'fox', []),
        (8, NULL, NULL, NULL)"""
    sql "SYNC"

    def phrases = [none: "quick fox", zero: "quick fox ~0", one: "quick fox ~1", two: "quick fox ~2",
                   ordered: "quick fox ~2+", repeated: "quick quick ~1", one_word: "fox ~1",
                   no_space: "quick fox~1"]
    phrases.each { name, phrase ->
        // Fail instead of comparing rows without the index.
        sql "SET enable_match_without_inverted_index = false"
        "order_qt_index_${name}" """
            SELECT id FROM test_match_phrase_slop_without_index WHERE body MATCH_PHRASE '${phrase}'"""
        // The same phrase without an index: CONCAT takes the analyzer of the index on body, and the
        // words of an array have to be in one element.
        sql "SET enable_match_without_inverted_index = true"
        "order_qt_rows_${name}" """
            SELECT id, CONCAT(body, '') MATCH_PHRASE '${phrase}', plain MATCH_PHRASE '${phrase}',
                tags MATCH_PHRASE '${phrase}'
            FROM test_match_phrase_slop_without_index"""
    }
    order_qt_where_plain "SELECT id FROM test_match_phrase_slop_without_index WHERE plain MATCH_PHRASE 'quick fox ~1'"
    order_qt_where_not "SELECT id FROM test_match_phrase_slop_without_index WHERE NOT plain MATCH_PHRASE 'quick fox ~1'"
    order_qt_where_array "SELECT id FROM test_match_phrase_slop_without_index WHERE tags MATCH_PHRASE 'quick fox ~1'"
}
