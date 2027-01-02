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


// MATCH on an ARRAY<STRING> column without an index, which reads the rows.
suite("test_array_match_without_index") {
    sql "SET enable_match_without_inverted_index = true"
    sql "DROP TABLE IF EXISTS test_array_match_without_index"
    sql """
        CREATE TABLE test_array_match_without_index (
            id INT,
            tags ARRAY<STRING>
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO test_array_match_without_index VALUES
        (1, ['hello world', 'tail']),
        (2, ['hello', 'world']),
        (3, ['hello', NULL, 'world']),
        (4, [NULL, 'say Hello World']),
        (5, ['world hello']),
        (6, []),
        (7, NULL)
    """
    sql "sync"

    // These see the words of all elements. Rows 2 and 3 have the word of MATCH_REGEXP in a later element.
    order_qt_terms """
        SELECT id, tags MATCH_ANY 'tail say', tags MATCH_ALL 'hello world', tags MATCH_REGEXP '^wor'
        FROM test_array_match_without_index"""
    // A phrase has to be inside one element. Rows 2 and 3 have the words in different elements.
    order_qt_phrase """
        SELECT id, tags MATCH_PHRASE 'hello world', tags MATCH_PHRASE_PREFIX 'hello wor',
               tags MATCH_PHRASE_EDGE 'llo wor'
        FROM test_array_match_without_index"""

    order_qt_where """
        SELECT id FROM test_array_match_without_index WHERE tags MATCH_PHRASE 'hello world'"""
    // The NULL array is in neither result.
    order_qt_where_not """
        SELECT id FROM test_array_match_without_index WHERE NOT (tags MATCH_PHRASE 'hello world')"""
}
