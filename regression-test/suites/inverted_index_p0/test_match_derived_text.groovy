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

suite("test_match_derived_text", "p0") {
    sql "DROP TABLE IF EXISTS test_match_derived_text"
    // english splits foo.bar into two terms. standard and an index without a parser keep it as one.
    sql """
        CREATE TABLE test_match_derived_text (
            id INT,
            a STRING,
            b STRING,
            c STRING,
            d STRING,
            e STRING,
            texts ARRAY<STRING>,
            INDEX idx_a (a) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_b (b) USING INVERTED PROPERTIES("parser"="standard"),
            INDEX idx_c (c) USING INVERTED,
            INDEX idx_d (d) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_e (e) USING INVERTED PROPERTIES("parser"="english", "lower_case"="false"),
            INDEX idx_texts (texts) USING INVERTED
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql """INSERT INTO test_match_derived_text VALUES
        (1, NULL, 'foo.bar', NULL, 'unused', 'FOO', ['foo.bar']),
        (2, 'foo.bar', 'foo', NULL, 'unused', 'FOO', ['foo']),
        (3, NULL, 'foo', NULL, 'unused', 'FOO', ['foo'])"""
    sql "SYNC"

    // The condition reads a, but the matched text is b.
    order_qt_direct "SELECT id, a MATCH 'foo', b MATCH 'foo' FROM test_match_derived_text"
    order_qt_if """
        SELECT id, v, v MATCH 'foo', v MATCH 'foo.bar'
        FROM (SELECT id, IF(a IS NULL, b, NULL) AS v FROM test_match_derived_text) t"""
    order_qt_case """
        SELECT id, v, v MATCH 'foo', v MATCH 'foo.bar'
        FROM (SELECT id, CASE WHEN a = 'foo.bar' THEN NULL ELSE b END AS v FROM test_match_derived_text) t"""
    order_qt_nested """
        SELECT id, IF(a IS NULL, CASE WHEN c IS NULL THEN CAST(b AS VARCHAR(20)) END, 'foo.bar') MATCH 'foo'
        FROM test_match_derived_text"""
    order_qt_array "SELECT id, IF(a IS NULL, texts, NULL) MATCH 'foo' FROM test_match_derived_text"

    // Other branches keep the first column. NULLIF only compares with c.
    order_qt_nullif """
        SELECT id, IF(a IS NULL, NULLIF('foo bar', c), NULL) MATCH 'foo' FROM test_match_derived_text"""
    // The repeated CONCAT is computed once and has no column of its own, so c decides and not d.
    order_qt_repeated """
        SELECT id, CONCAT(b, ' bar'), CAST((IF(c IS NULL, CONCAT(b, ' bar'), d) MATCH 'foo') AS INT)
        FROM test_match_derived_text"""

    // A named analyzer comes from the first column if that column has it. e would not match in lower case.
    order_qt_named """
        SELECT id, (IF(a IS NULL, e, NULL)) MATCH 'foo' USING ANALYZER english,
               (IF(a IS NULL, b, NULL)) MATCH 'foo' USING ANALYZER standard
        FROM test_match_derived_text"""
}
