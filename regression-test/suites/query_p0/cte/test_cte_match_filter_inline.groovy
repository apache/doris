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

suite("test_cte_match_filter_inline") {
    sql "SET enable_cte_materialize = true"
    sql "SET inline_cte_referenced_threshold = 1"
    sql "DROP TABLE IF EXISTS cte_match_filter_inline_tbl"
    sql """
        CREATE TABLE cte_match_filter_inline_tbl (
            k1 INT,
            msg VARCHAR(100),
            INDEX idx_msg (msg) USING INVERTED PROPERTIES ("parser" = "english")
        ) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO cte_match_filter_inline_tbl VALUES (1, 'hello world'), (2, 'other text')"

    order_qt_direct_match """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
    """

    order_qt_renamed_match """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, msg AS renamed_msg FROM c) s
        WHERE renamed_msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
    """

    order_qt_transitive_match """
        WITH base AS (SELECT * FROM cte_match_filter_inline_tbl),
             c AS (SELECT k1, msg AS renamed_msg FROM base)
        SELECT k1 FROM c WHERE renamed_msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
        UNION ALL
        SELECT k1 FROM base WHERE k1 = 1
    """

    order_qt_union_all_duplicates """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 1
    """

    order_qt_match_on_other_scan """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE k1 = 1
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
        UNION ALL
        SELECT k1 FROM cte_match_filter_inline_tbl WHERE msg MATCH_PHRASE 'hello world'
    """

    order_qt_computed_operand """
        WITH c AS (
            SELECT k1, CONCAT(msg, ' suffix') AS derived_msg FROM cte_match_filter_inline_tbl
        )
        SELECT k1 FROM c WHERE derived_msg MATCH 'hello suffix' OR k1 = 1
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
    """

    // An unused producer must not change the materialization of its dependencies.
    explain {
        sql """
            shape plan
            WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl TABLESAMPLE(1 ROWS)),
                 unused AS (SELECT k1 FROM c WHERE msg MATCH 'hello')
            SELECT COUNT(*) FROM c l JOIN c r ON l.k1 = r.k1
        """
        contains("PhysicalCteProducer")
    }

    order_qt_reachable_producer """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl),
             used AS (SELECT k1 FROM c WHERE msg MATCH 'hello')
        SELECT k1 FROM used
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
    """

    order_qt_set_output_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, msg FROM c UNION ALL SELECT k1, msg FROM c) u
        WHERE u.msg MATCH 'hello'
    """

    order_qt_cast_alias_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, CAST(msg AS STRING) AS renamed_msg FROM c) s
        WHERE renamed_msg MATCH 'hello'
        UNION ALL
        SELECT k1 FROM c WHERE k1 = 2
    """

    order_qt_join_condition_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT l.k1 FROM c l JOIN c r ON l.k1 = r.k1 AND l.msg MATCH 'hello'
    """

    order_qt_nonpushable_join_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT l.k1 FROM c l LEFT JOIN c r
        ON l.k1 = r.k1 AND (l.msg MATCH 'hello' OR l.k1 = 1)
    """
}
