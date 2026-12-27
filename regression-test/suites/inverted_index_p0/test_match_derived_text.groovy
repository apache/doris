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
    // english splits foo.bar into two terms. standard and the array index keep it as one.
    // A column without an index uses english.
    sql """
        CREATE TABLE test_match_derived_text (
            id INT,
            a STRING,
            b STRING,
            c STRING,
            k INT,
            flag BOOLEAN,
            labels ARRAY<STRING>,
            texts ARRAY<STRING>,
            INDEX idx_a (a) USING INVERTED PROPERTIES("parser"="english"),
            INDEX idx_b (b) USING INVERTED PROPERTIES("parser"="standard"),
            INDEX idx_c (c) USING INVERTED PROPERTIES("parser"="standard"),
            INDEX idx_texts (texts) USING INVERTED
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    sql """INSERT INTO test_match_derived_text VALUES
        (1, NULL, 'foo.bar', NULL, 1, true, ['go'], ['foo.bar']),
        (2, 'foo.bar', 'foo', NULL, 1, true, ['go'], ['foo']),
        (3, NULL, 'foo', NULL, 1, true, ['go'], ['foo'])"""
    sql "SYNC"

    // The condition reads a, but the matched text is b.
    order_qt_if """
        SELECT id, v, v MATCH 'foo', v MATCH 'foo.bar'
        FROM (SELECT id, IF(a IS NULL, b, NULL) AS v FROM test_match_derived_text) t"""
    order_qt_case """
        SELECT id, v, v MATCH 'foo', v MATCH 'foo.bar'
        FROM (SELECT id, CASE WHEN a = 'foo.bar' THEN NULL ELSE b END AS v FROM test_match_derived_text) t"""
    order_qt_direct "SELECT id, a MATCH 'foo', b MATCH 'foo' FROM test_match_derived_text"
    // k has no text, so b decides. A lambda keeps the first column.
    order_qt_elt "SELECT id, IF(a IS NULL, ELT(k, b), NULL) MATCH 'foo' FROM test_match_derived_text"
    order_qt_lambda """
        SELECT id, ARRAY_MAP((p, x) -> IF(a IS NULL AND p = 'go', x, ''), labels, texts) MATCH 'foo'
        FROM test_match_derived_text"""
    // flag provides text, so the default analyzer stays.
    order_qt_boolean """
        SELECT id, COALESCE(CONCAT(CAST(flag AS STRING), ' foo.bar'), b) MATCH 'foo'
        FROM test_match_derived_text"""
    // The repeated CONCAT is computed once and has no column of its own, so c still decides.
    order_qt_repeated """
        SELECT id, CONCAT(b, '.bar'), CAST((IF(c IS NULL, CONCAT(b, '.bar'), NULL) MATCH 'foo') AS INT)
        FROM test_match_derived_text"""
    // The analyzer of either column can be named.
    order_qt_named """
        SELECT id, (IF(a IS NULL, b, NULL)) MATCH 'foo' USING ANALYZER english,
               (IF(a IS NULL, b, NULL)) MATCH 'foo' USING ANALYZER standard
        FROM test_match_derived_text"""
}
