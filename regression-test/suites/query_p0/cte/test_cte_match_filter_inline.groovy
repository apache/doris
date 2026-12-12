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
    sql "SET cte_inline_mode = -1"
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

    def directMatchQuery = """
        WITH c AS (SELECT * FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM c WHERE msg MATCH_PHRASE 'hello world'
        UNION ALL
        SELECT k1 FROM c WHERE k1 > 1
    """
    explain {
        sql "shape plan ${directMatchQuery}"
        multiContains("PhysicalCteProducer", 1)
        multiContains("PhysicalCteConsumer", 2)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
        contains("filter(c.__DORIS_CTE_MATCH_")
    }
    order_qt_direct_match directMatchQuery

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

    order_qt_mixed_match_consumers """
        WITH c AS (
            SELECT k1, msg, CONCAT(msg, ' suffix') AS derived_msg FROM cte_match_filter_inline_tbl
        )
        SELECT k1 FROM c WHERE msg MATCH 'hello' OR k1 = 1
        UNION ALL SELECT k1 FROM c WHERE derived_msg MATCH 'hello suffix' OR k1 = 2
        UNION ALL SELECT k1 FROM c
    """

    def topnMatchQuery = """
        WITH c AS (
            SELECT k1, msg FROM cte_match_filter_inline_tbl ORDER BY ABS(k1) DESC, k1 LIMIT 1
        )
        SELECT k1 FROM c WHERE msg MATCH 'hello' OR k1 = 2
        UNION ALL SELECT k1 FROM c
    """
    explain {
        sql "shape plan ${topnMatchQuery}"
        contains("PhysicalCteProducer")
        contains("PhysicalTopN")
        // Count both the regular and the lazy-materializing OLAP scan.
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_match_above_topn topnMatchQuery

    sql "DROP TABLE IF EXISTS cte_match_filter_sample_tbl"
    sql """
        CREATE TABLE cte_match_filter_sample_tbl (
            p INT,
            id INT,
            msg VARCHAR(100)
        ) DUPLICATE KEY(p, id)
        PARTITION BY LIST(p) (
            PARTITION p1 VALUES IN (1),
            PARTITION p2 VALUES IN (2)
        )
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO cte_match_filter_sample_tbl VALUES
        (1, 1, 'hello world'), (1, 2, 'other text'), (2, 3, 'hello world'), (2, 4, 'other text')
    """
    // Sampling must see both tablets' row counts to stop after the first one.
    waitRowCountReady(context.dbName, "cte_match_filter_sample_tbl", 4)
    def seededSampleQuery = """
        WITH c AS (
            SELECT p, id, msg FROM cte_match_filter_sample_tbl TABLESAMPLE(1 ROWS) REPEATABLE 0
        )
        SELECT COUNT(DISTINCT IF(branch IN (1, 2), branch, NULL)), COUNT(*)
        FROM (
            SELECT 0 AS branch, id FROM c WHERE msg MATCH 'hello' OR id = -1
            UNION ALL SELECT 1, id FROM c WHERE p = 1
            UNION ALL SELECT 2, id FROM c WHERE p = 2
            UNION ALL SELECT 3, id FROM c
        ) u
    """
    explain {
        sql "shape plan ${seededSampleQuery}"
        contains("PhysicalCteProducer")
        multiContains("PhysicalOlapScan[cte_match_filter_sample_tbl]", 1)
    }
    order_qt_seeded_sample seededSampleQuery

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
        WHERE u.msg MATCH 'hello' OR u.k1 = -1
    """

    order_qt_cast_alias_match """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT k1 FROM (SELECT k1, CAST(msg AS STRING) AS renamed_msg FROM c) s
        WHERE renamed_msg MATCH 'hello' OR k1 = -1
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

    def windowMatchQuery = """
        WITH c AS (
            SELECT k1, msg, ROW_NUMBER() OVER (ORDER BY k1) AS rn FROM cte_match_filter_inline_tbl
        )
        SELECT k1, rn FROM c WHERE msg MATCH 'hello'
        UNION ALL SELECT k1, rn FROM c
    """
    explain {
        sql "shape plan ${windowMatchQuery}"
        contains("PhysicalCteProducer")
        multiContains("PhysicalWindow", 1)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_match_with_shared_window windowMatchQuery

    def guardedMatchQuery = """
        WITH b AS (SELECT k1, msg FROM cte_match_filter_inline_tbl),
             c AS (SELECT k1, msg, RAND() AS r FROM b)
        SELECT k1, COUNT(DISTINCT IF(branch IN (0, 1), r, NULL))
        FROM (
            SELECT 0 AS branch, k1, r FROM c WHERE msg MATCH 'hello'
            UNION ALL SELECT 1, k1, r FROM c
            UNION ALL SELECT 2, k1, CAST(0 AS DOUBLE) FROM b
        ) u
        GROUP BY k1
    """
    explain {
        sql "shape plan ${guardedMatchQuery}"
        multiContains("PhysicalCteProducer", 2)
        multiContains("OlapScan[cte_match_filter_inline_tbl", 1)
    }
    order_qt_match_with_shared_nondeterministic_dependency guardedMatchQuery

    sql "INSERT INTO cte_match_filter_inline_tbl VALUES (3, NULL)"
    order_qt_shared_nulls_and_visible_schema """
        WITH c AS (SELECT k1, msg FROM cte_match_filter_inline_tbl)
        SELECT * FROM c WHERE NOT (msg MATCH 'hello')
        UNION ALL SELECT * FROM c WHERE msg IS NULL
        UNION ALL SELECT * FROM c WHERE msg MATCH 'hello' OR k1 = 3
    """

    sql "DROP TABLE IF EXISTS cte_match_filter_keyword_tbl"
    sql """
        CREATE TABLE cte_match_filter_keyword_tbl (
            k1 INT,
            msg VARCHAR(100),
            INDEX idx_keyword (msg) USING INVERTED PROPERTIES ("parser" = "none")
        ) DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO cte_match_filter_keyword_tbl VALUES (1, 'hello world'), (2, 'hello')"
    sql "SET enable_inverted_index_query = false"
    try {
        order_qt_keyword_direct_match """
            WITH c AS (SELECT k1, msg FROM cte_match_filter_keyword_tbl)
            SELECT k1 FROM c WHERE msg MATCH 'hello'
            UNION ALL SELECT k1 FROM c
        """
        order_qt_keyword_cast_keeps_consumer_analyzer """
            WITH c AS (SELECT k1, CAST(msg AS STRING) AS s FROM cte_match_filter_keyword_tbl)
            SELECT k1 FROM c WHERE s MATCH 'hello' OR k1 = -1
            UNION ALL SELECT k1 FROM c
        """
        order_qt_unindexed_cast_preserves_explicit_analyzer """
            WITH c AS (SELECT id, CAST(msg AS STRING) AS s FROM cte_match_filter_sample_tbl)
            SELECT id FROM c WHERE s MATCH 'hello' USING ANALYZER english OR id = -1
            UNION ALL SELECT id FROM c
        """
    } finally {
        sql "SET enable_inverted_index_query = true"
    }
}
