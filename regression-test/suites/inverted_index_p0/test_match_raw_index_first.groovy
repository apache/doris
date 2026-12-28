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

suite("test_match_raw_index_first", "p0") {
    // SEARCH needs its predicate pushed down to the index.
    sql "SET enable_common_expr_pushdown = true"

    sql "DROP TABLE IF EXISTS test_match_raw_index_first"
    // y and z hold the same text and have the same two indexes in a different order.
    sql """
        CREATE TABLE test_match_raw_index_first (
            id INT,
            x STRING,
            y STRING,
            z STRING,
            INDEX idx_x (x) USING INVERTED PROPERTIES("parser"="standard"),
            INDEX idx_y_raw (y) USING INVERTED PROPERTIES("parser"="none"),
            INDEX idx_y (y) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_z (z) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_z_raw (z) USING INVERTED PROPERTIES("parser"="none")
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql """INSERT INTO test_match_raw_index_first VALUES
        (1, 'red', 'foo', 'foo'), (2, 'red', 'bar', 'bar'), (3, 'red', 'foo.bar', 'foo.bar'),
        (4, 'blue', 'foo', 'foo'), (5, 'blue', 'Baz', 'Baz')"""
    sql "SYNC"

    def queries = [any: "MATCH_ANY 'foo.bar'", all: "MATCH_ALL 'foo.bar'", phrase: "MATCH_PHRASE 'foo.bar'",
                   upper: "MATCH_ANY 'BAZ'"]
    // Fail instead of comparing rows without the index.
    sql "SET enable_match_without_inverted_index = false"
    queries.each { name, match ->
        "order_qt_index_${name}_y" "SELECT id FROM test_match_raw_index_first WHERE y ${match}"
        "order_qt_index_${name}_z" "SELECT id FROM test_match_raw_index_first WHERE z ${match}"
    }
    // The index without a parser can still be named.
    order_qt_named_raw "SELECT id FROM test_match_raw_index_first WHERE y MATCH_ANY 'foo.bar' USING ANALYZER none"

    // SEARCH reads the same index as MATCH, and EXACT reads the index without a parser.
    ["y", "z"].each { column ->
        ["foo.bar", "BA*", "BA?", "EXACT(foo.bar)"].eachWithIndex { text, i ->
            "order_qt_search_${column}_${i}" """
                SELECT id FROM test_match_raw_index_first WHERE SEARCH('${column}:${text}')"""
        }
    }
    order_qt_search_two_fields "SELECT id FROM test_match_raw_index_first WHERE SEARCH('x:red AND y:foo.bar')"
    order_qt_search_not "SELECT id FROM test_match_raw_index_first WHERE SEARCH('x:red AND NOT y:foo.bar')"

    // CONCAT cannot use the index, so each row is split with the settings of the chosen index.
    sql "SET enable_match_without_inverted_index = true"
    queries.each { name, match ->
        "order_qt_rows_${name}" "SELECT id, CONCAT(y, '') ${match} FROM test_match_raw_index_first"
    }
}
