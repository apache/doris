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

// Rollup r1 does not have the indexed column v, so ADD INDEX must not give it the index. Otherwise the
// index is built on r1's first column s, and MATCH on s uses it.
suite("test_add_index_on_table_with_rollup") {
    sql "SET enable_match_without_inverted_index = true"
    sql "DROP TABLE IF EXISTS test_add_index_on_table_with_rollup"
    sql """
        CREATE TABLE test_add_index_on_table_with_rollup (k INT, s VARCHAR(50), v VARCHAR(50))
        DUPLICATE KEY(k, s) DISTRIBUTED BY HASH(k) BUCKETS 1
        ROLLUP (r1 (s, k))
        PROPERTIES ("replication_num" = "1")
    """
    sql "ALTER TABLE test_add_index_on_table_with_rollup ADD INDEX idx_v (v) USING INVERTED"
    wait_for_last_col_change_finish("test_add_index_on_table_with_rollup", 60000)
    sql """
        INSERT INTO test_add_index_on_table_with_rollup VALUES
        (1, 'Apple pie', 'x'), (2, 'apple', 'y'), (3, 'banana', 'z'), (4, 'the apple', 'w')
    """

    // Both queries must return the same rows. The first one needs v, so it cannot use r1.
    order_qt_base "SELECT k, v FROM test_add_index_on_table_with_rollup WHERE s MATCH 'apple'"
    order_qt_rollup "SELECT k FROM test_add_index_on_table_with_rollup INDEX r1 WHERE s MATCH 'apple'"
}
