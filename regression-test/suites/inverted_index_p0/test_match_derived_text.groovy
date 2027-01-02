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
            b VARCHAR(20),
            c STRING,
            d STRING,
            e STRING,
            texts ARRAY<STRING>,
            v VARIANT,
            INDEX idx_a (a) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_b (b) USING INVERTED PROPERTIES("parser"="standard"),
            INDEX idx_c (c) USING INVERTED,
            INDEX idx_d (d) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_e (e) USING INVERTED PROPERTIES("parser"="english", "lower_case"="false"),
            INDEX idx_texts (texts) USING INVERTED,
            INDEX idx_v (v) USING INVERTED
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql """INSERT INTO test_match_derived_text VALUES
        (1, NULL, 'foo.bar', NULL, 'unused', 'FOO', ['foo.bar'], CAST('{"text": "foo.bar"}' AS JSON)),
        (2, 'foo.bar', 'foo', NULL, 'unused', 'FOO', ['foo'], CAST('{"text": "foo"}' AS JSON)),
        (3, NULL, 'foo', NULL, 'unused', 'FOO', ['foo'], CAST('{"text": "foo"}' AS JSON))"""
    sql "SYNC"

    // The condition reads a, but the matched text is b.
    order_qt_direct "SELECT id, a MATCH 'foo', b MATCH 'foo' FROM test_match_derived_text"
    order_qt_if """
        SELECT id, v, v MATCH 'foo', v MATCH 'foo.bar'
        FROM (SELECT id, IF(a IS NULL, b, NULL) AS v FROM test_match_derived_text) t"""
    order_qt_case """
        SELECT id, v, v MATCH 'foo', v MATCH 'foo.bar'
        FROM (SELECT id, CASE WHEN a = 'foo.bar' THEN NULL WHEN d = 'unused' THEN b ELSE 'unused' END AS v
              FROM test_match_derived_text) t"""
    // CASE casts the inner IF from VARCHAR to STRING.
    order_qt_nested """
        SELECT id, CASE WHEN a IS NULL THEN IF(c IS NULL, b, NULL) ELSE CAST('unused' AS STRING) END MATCH 'foo'
        FROM test_match_derived_text"""
    // The limit and the second text keep the IF in the filter. foo.bar in row 1 is one term in the index of b.
    order_qt_where """
        SELECT id FROM (SELECT id, a, b FROM test_match_derived_text ORDER BY id LIMIT 3) t
        WHERE NOT (IF(a IS NULL, b, 'unused') MATCH 'foo')"""
    // The index of e keeps upper case.
    order_qt_settings """
        SELECT id, IF(a IS NULL, e, NULL) MATCH 'foo', IF(a IS NULL, e, NULL) MATCH 'FOO'
        FROM test_match_derived_text"""
    order_qt_array "SELECT id, IF(a IS NULL, texts, NULL) MATCH 'foo' FROM test_match_derived_text"

    // A view keeps the settings of the session that created it. Other settings of the reader change nothing.
    sql "SET enable_decimal256 = false"
    sql "DROP VIEW IF EXISTS test_match_derived_text_view"
    sql """CREATE VIEW test_match_derived_text_view AS
        SELECT id, CAST((IF(a IS NULL, b, NULL) MATCH 'foo') AS INT) AS m FROM test_match_derived_text"""
    order_qt_view "SELECT * FROM test_match_derived_text_view"
    sql "SET enable_decimal256 = true"
    order_qt_view_other_settings "SELECT * FROM test_match_derived_text_view"

    // Two columns can be returned, so nothing changes, also when the condition is computed once.
    order_qt_two_columns """
        SELECT id, CAST((IF(a IS NULL, b, a) MATCH 'foo') AS INT) FROM test_match_derived_text"""
    order_qt_two_columns_repeated """
        SELECT id, a IS NULL, CAST((IF(a IS NULL, b, a) MATCH 'foo') AS INT) FROM test_match_derived_text"""

    // Other branches keep the first column. NULLIF only compares with c.
    order_qt_nullif """
        SELECT id, IF(a IS NULL, NULLIF('foo bar', c), NULL) MATCH 'foo' FROM test_match_derived_text"""
    // The array becomes one text, and each path of a VARIANT can have other indexes.
    order_qt_array_as_text """
        SELECT id, IF(a IS NULL, CAST(texts AS STRING), NULL) MATCH 'foo' FROM test_match_derived_text"""
    order_qt_variant """
        SELECT id, IF(a IS NULL, CAST(v['text'] AS STRING), NULL) MATCH 'foo' FROM test_match_derived_text"""
    // The repeated CONCAT is computed once and has no column of its own, so c decides and not d.
    order_qt_repeated """
        SELECT id, CONCAT(b, ' bar'), CAST((IF(c IS NULL, CONCAT(b, ' bar'), d) MATCH 'foo') AS INT)
        FROM test_match_derived_text"""

    // The condition is computed once, so its column is unknown and the settings of e still do not apply.
    order_qt_named_repeated """
        SELECT id, a IS NULL, CAST((IF(a IS NULL, e, NULL) MATCH 'foo' USING ANALYZER english) AS INT)
        FROM test_match_derived_text"""

    // A named analyzer comes from the first column if that column has it. e would not match in lower case.
    order_qt_named """
        SELECT id, (IF(a IS NULL, e, NULL)) MATCH 'foo' USING ANALYZER english,
               (IF(a IS NULL, b, NULL)) MATCH 'foo' USING ANALYZER standard
        FROM test_match_derived_text"""
}
