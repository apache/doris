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

suite("test_null_safe_hash") {
    qt_same_as_xxhash "SELECT nn_hash('hello') = xxhash_64('hello'), nn_hash('hello', 'world') = xxhash_64('hello', 'world');"

    qt_null_single "SELECT nn_hash(NULL), nn_hash(NULL) IS NULL;"
    qt_null_positions "SELECT nn_hash(NULL, 'b', 'c'), nn_hash('a', NULL, 'c'), nn_hash('a', 'b', NULL), nn_hash(NULL, NULL, NULL);"

    qt_order_sensitive "SELECT nn_hash('a', NULL) = nn_hash(NULL, 'a'), nn_hash('a', 'b') = nn_hash('b', 'a');"
    qt_null_vs_empty "SELECT nn_hash(NULL) = nn_hash(''), nn_hash('a', NULL) = nn_hash('a', '');"

    qt_other_types "SELECT nn_hash(1, CAST('2026-05-28' AS DATE), CAST(1.50 AS DECIMAL(9, 2))) = nn_hash('1', '2026-05-28', '1.50');"

    qt_non_negative "SELECT bitand(nn_hash('a', NULL), 9223372036854775807) >= 0;"

    sql "DROP TABLE IF EXISTS test_null_safe_hash_tbl;"
    sql """
        CREATE TABLE test_null_safe_hash_tbl (
            id INT,
            a VARCHAR(20),
            b VARCHAR(20),
            c STRING
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
    """
    sql """
        INSERT INTO test_null_safe_hash_tbl VALUES
        (1, 'a', 'b', 'c'),
        (2, NULL, 'b', 'c'),
        (3, 'a', NULL, 'c'),
        (4, 'a', 'b', NULL),
        (5, NULL, NULL, NULL),
        (6, '', '', ''),
        (7, '你好', 'アパッチ', '🤣');
    """

    order_qt_table_all_columns "SELECT id, nn_hash(a, b, c) FROM test_null_safe_hash_tbl;"
    order_qt_table_mixed_const "SELECT id, nn_hash(a, NULL, 'x'), nn_hash('x', a), nn_hash(NULL, c) FROM test_null_safe_hash_tbl;"
    order_qt_table_vs_literal """
        SELECT id, nn_hash(a, b, c) = nn_hash('a', NULL, 'c')
        FROM test_null_safe_hash_tbl WHERE id = 3;
    """
    order_qt_table_not_null "SELECT count(*) FROM test_null_safe_hash_tbl WHERE nn_hash(a, b, c) IS NULL;"
    order_qt_table_distinct "SELECT count(DISTINCT nn_hash(a, b, c)) FROM test_null_safe_hash_tbl;"

    test {
        sql "SELECT nn_hash();"
        exception "0 arity"
    }
}
