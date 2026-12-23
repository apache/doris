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

suite("test_grouping_key_semantics") {
    sql "DROP TABLE IF EXISTS test_grouping_key_semantics"
    sql """
        CREATE TABLE test_grouping_key_semantics (
            id INT NOT NULL, x DOUBLE NOT NULL, y FLOAT, a ARRAY<DOUBLE>
        )
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """INSERT INTO test_grouping_key_semantics VALUES
           (1, CAST('-0.0' AS DOUBLE), CAST('-0.0' AS FLOAT), ARRAY(CAST('-0.0' AS DOUBLE))),
           (2, 0, 0, ARRAY(CAST('0.0' AS DOUBLE)))"""

    // The group representative is positive zero. The aggregate still sees one negative input.
    sql "SET enable_query_cache = false"
    sql "SET enable_sql_cache = false"
    qt_signs "SELECT id, SIGNBIT(x), SIGNBIT(y) FROM test_grouping_key_semantics ORDER BY id"
    order_qt_arguments """SELECT SIGNBIT(x), COUNT(*), SUM(IF(SIGNBIT(x), 1, 0))
                          FROM test_grouping_key_semantics GROUP BY x"""

    // Equality of x does not imply equality of expressions that observe x's sign.
    order_qt_derived """SELECT COUNT(*) FROM test_grouping_key_semantics GROUP BY x, SIGNBIT(x)"""
    order_qt_nested """SELECT SIGNBIT(a[1]), COUNT(*) FROM test_grouping_key_semantics
                       GROUP BY a, SIGNBIT(a[1])"""
    order_qt_filtered """SELECT SIGNBIT(x), COUNT(*) FROM test_grouping_key_semantics
                         WHERE x = 0 GROUP BY SIGNBIT(x)"""
    order_qt_conjunction """SELECT id FROM test_grouping_key_semantics WHERE x = 0 AND SIGNBIT(x)"""

    // Equality, IN and range intersection must all accept either zero.
    order_qt_signed_intersection """SELECT id, SIGNBIT(x) FROM test_grouping_key_semantics
                                   WHERE x = 0 AND x = CAST('-0.0' AS DOUBLE)"""
    order_qt_signed_in """SELECT id FROM test_grouping_key_semantics
                         WHERE y = 0 AND y IN (CAST('-0.0' AS FLOAT), 2) AND SIGNBIT(y)"""
    order_qt_signed_range """SELECT id FROM test_grouping_key_semantics
                            WHERE x >= 0 AND x <= CAST('-0.0' AS DOUBLE)"""

    // A predicate over the group representative must see both input rows.
    order_qt_group_having """SELECT COUNT(*) FROM test_grouping_key_semantics
                             GROUP BY x HAVING NOT SIGNBIT(x)"""
    order_qt_nullable_uniform """SELECT SIGNBIT(y), COUNT(*) FROM test_grouping_key_semantics
                                 WHERE y = 0 GROUP BY id"""
    order_qt_uniform_output """SELECT SIGNBIT(x), COUNT(*) FROM test_grouping_key_semantics
                               WHERE x = 0 GROUP BY id, x"""

    // The legacy CRCs of the two zeros have the same low five bits. Three targets
    // distinguish them. Exercise distribution before grouping, including reuse of
    // an existing shuffle join's distribution.
    sql "SET enable_bucketed_hash_agg = false"
    sql "SET enable_local_shuffle_planner = true"
    sql "SET experimental_use_serial_exchange = true"
    sql "SET ignore_storage_data_distribution = true"
    sql "SET parallel_pipeline_task_num = 3"
    sql "SET enable_local_shuffle = true"
    sql "SET agg_phase = 1"
    for (newHash in [false, true]) {
        sql "SET enable_new_shuffle_hash_method = ${newHash}"
        def method = newHash ? "crc32c" : "crc32"
        "order_qt_groups_${method}"("SELECT SIGNBIT(x), COUNT(*) FROM test_grouping_key_semantics GROUP BY x")
        "order_qt_distinct_${method}"("""
            SELECT COUNT(*) FROM (SELECT DISTINCT y FROM test_grouping_key_semantics) d
        """)
        // Matching only like signs also puts both inputs in one output group.
        // Count the cross matches and check both original signs.
        "order_qt_join_${method}"("""
            SELECT COUNT(*), SUM(SIGNBIT(a.x)), SUM(SIGNBIT(b.x))
            FROM test_grouping_key_semantics a
            INNER JOIN [shuffle] test_grouping_key_semantics b ON a.x = b.x
            GROUP BY a.x
        """)
    }

    // Keep one build key so a directly addressed table can be selected.
    // Predicates on array keys are not supported by the runtime filter factory.
    sql "SET runtime_filter_mode = 'OFF'"
    for (key in ["x", "y", "a"]) {
        "qt_join_single_${key}"("""
            SELECT COUNT(*), SUM(SIGNBIT(l.x)), SUM(SIGNBIT(r.x))
            FROM test_grouping_key_semantics l
            JOIN [broadcast] test_grouping_key_semantics r ON l.${key} = r.${key}
            WHERE l.id = 1 AND r.id = 2
        """)
    }
    qt_join_packed """
        SELECT COUNT(*), SUM(SIGNBIT(l.x)), SUM(SIGNBIT(r.y))
        FROM test_grouping_key_semantics l
        JOIN [broadcast] test_grouping_key_semantics r ON l.x = r.x AND l.y <=> r.y
    """
    // The right slot is a known zero. The matching left rows still have different signs.
    qt_join_constant_zero """
        SELECT l.id, SIGNBIT(l.x)
        FROM test_grouping_key_semantics l
        JOIN (SELECT CAST(0 AS DOUBLE) z) r ON l.x = r.z
        ORDER BY l.id
    """
    // IF can leave different arrays underneath the two outer NULLs.
    qt_join_nullable_array """
        SELECT l.id, r.id
        FROM (SELECT number id, IF(number = 0, NULL, ARRAY(CAST(number AS INT))) k
              FROM numbers("number" = "3")) l
        JOIN [broadcast]
             (SELECT number id, IF(number = 1, NULL, ARRAY(CAST(number + 1 AS INT))) k
              FROM numbers("number" = "3")) r ON l.k <=> r.k
        ORDER BY l.id, r.id
    """
    // Construct NaNs at runtime so both signs reach the BE.
    qt_join_nan """
        WITH t AS (
            SELECT CAST(CONCAT(REPEAT('-', CAST(number % 2 AS INT)), 'NaN') AS DOUBLE) x
            FROM numbers("number" = "8")
        )
        SELECT COUNT(*), SUM(SIGNBIT(l.x)), SUM(SIGNBIT(r.x))
        FROM t l JOIN [shuffle] t r ON l.x = r.x
    """
    sql "SET runtime_filter_mode = 'GLOBAL'"

    // First fill the TopN heap with (NaN, small integers). A later batch
    // contains (2.0, 99), which wins on the first key regardless of the second.
    sql "SET parallel_pipeline_task_num = 1"
    sql "SET batch_size = 128"
    sql "SET enable_spill = false"
    sql "SET push_topn_to_agg = true"
    def boundary = """
        SELECT x, y, SUM(v) FROM (
            SELECT IF(number < 4096, CAST('NaN' AS DOUBLE), CAST(2 AS DOUBLE)) x,
                   IF(number < 4096, number % 32, 99) y, CAST(1 AS INT) v
            FROM numbers("number" = "8192")
        ) t GROUP BY x, y ORDER BY x, y LIMIT 1
    """
    explain {
        sql boundary
        contains "sortByGroupKey:true"
    }
    qt_nan_boundary boundary

    // Build the two NaNs at runtime so constant folding cannot erase the sign.
    // SIGNBIT must see one negative input, while all three containers keep one key.
    for (type in ["float", "double"]) {
        "order_qt_nan_keys_${type}"("""
            SELECT COUNT(*), SUM(IF(SIGNBIT(x), 1, 0)), COUNT(DISTINCT x),
                   SIZE(COLLECT_SET(x)), SIZE(TOPN_ARRAY(x, 2)), SIZE(TOPN_WEIGHTED(x, w, 2))
            FROM (
                SELECT CAST(CONCAT(REPEAT('-', CAST(number AS INT)), 'NaN') AS ${type}) x,
                       number + 1 w
                FROM numbers("number" = "2")
            ) t
            GROUP BY x
        """)
    }

    // Build both spellings at runtime. The grouping key, the map key and the
    // array element read the same value, but only SIGNBIT distinguishes them.
    for (type in ["float", "double"]) {
        for (value in ["0.0", "NaN"]) {
            def tag = value == "0.0" ? "zero_${type}" : "nan_${type}"
            def positive = "CAST('${value}' AS ${type})"
            def source = """(
                SELECT CAST(CONCAT(REPEAT('-', CAST(number AS INT)), '${value}') AS ${type}) x,
                       number AS i FROM numbers("number" = "2")
            ) t"""
            "order_qt_map_${tag}"("""
                SELECT COUNT(*), SUM(IF(SIGNBIT(x), 1, 0)), MAP_SIZE(MAP_AGG(x, i)),
                       SUM(SIZE(ARRAY_EXCEPT_ALL(ARRAY(x), ARRAY(${positive}))))
                FROM ${source} GROUP BY x
            """)
            // ARRAYS_OVERLAP keeps its no-match rule for NaN, even when the
            // constant argument is prepared once and reused for both rows.
            "order_qt_array_${tag}"("""
                SELECT SIGNBIT(x),
                       ARRAY_ENUMERATE_UNIQ(ARRAY(x, ${positive}, x)),
                       ARRAY_ENUMERATE_UNIQ(ARRAY(x, ${positive}, x), ARRAY(1, 1, 1)),
                       SIZE(ARRAY_DISTINCT(ARRAY(x, ${positive}, x))),
                       SIZE(ARRAY_UNION(ARRAY(x), ARRAY(${positive}))),
                       SIZE(ARRAY_INTERSECT(ARRAY(x), ARRAY(${positive}))),
                       SIZE(ARRAY_EXCEPT(ARRAY(x), ARRAY(${positive}))),
                       ARRAYS_OVERLAP(ARRAY(x), ARRAY(${positive}))
                FROM ${source}
            """)
        }
    }

    // Both sides must match for single keys, packed fields and serialized arrays.
    // The optimizer can choose either side of INTERSECT as the build input.
    for (key in ["x", "y", "a"]) {
        "order_qt_intersect_${key}"("""
            SELECT COUNT(*) FROM (
                SELECT ${key} FROM test_grouping_key_semantics WHERE id = 1
                INTERSECT
                SELECT ${key} FROM test_grouping_key_semantics WHERE id = 2
            ) t
        """)
    }
    qt_packed_except """
        SELECT COUNT(*) FROM (
            SELECT x, y FROM test_grouping_key_semantics WHERE id = 1
            EXCEPT
            SELECT x, y FROM test_grouping_key_semantics WHERE id = 2
        ) t
    """
    qt_recursive_distinct """
        WITH RECURSIVE seq(x) AS (
            SELECT x FROM test_grouping_key_semantics WHERE id = 1
            UNION DISTINCT
            SELECT CAST('0.0' AS DOUBLE) FROM seq WHERE SIGNBIT(x)
        )
        SELECT COUNT(*), SUM(IF(SIGNBIT(x), 1, 0)) FROM seq
    """

    // The grouping key and both aggregates read the same slot. A plan using
    // MULTI_DISTINCT_COUNT must agree with the two-level GROUP BY plan.
    for (phase in [1, 2, 4]) {
        sql "SET agg_phase = ${phase}"
        for (key in ["x", "y"]) {
            "order_qt_shared_${key}_${phase}"("""
                SELECT COUNT(DISTINCT ${key}), SUM(IF(SIGNBIT(${key}), 1, 0)), COUNT(*)
                FROM test_grouping_key_semantics GROUP BY ${key}
            """)
        }
    }

    // A runtime filter on the scan must not discard a matching probe row
    // before EXCEPT compares its key. Exercise both zeros and a NaN.
    sql """INSERT INTO test_grouping_key_semantics (id, x) VALUES
           (3, CAST('NaN' AS DOUBLE)), (4, CAST('NaN' AS DOUBLE))"""
    sql "SET runtime_filter_mode = 'GLOBAL'"
    sql "SET enable_runtime_filter_prune = false"
    sql "SET runtime_filter_max_in_num = 1"
    def difference = """
        SELECT COUNT(*) FROM (
            SELECT x FROM test_grouping_key_semantics WHERE id IN (1, 3)
            EXCEPT
            SELECT x FROM test_grouping_key_semantics WHERE id IN (2, 4)
        ) t
    """
    for (filter in ["BLOOM_FILTER", "MIN_MAX", "IN_OR_BLOOM_FILTER"]) {
        sql "SET runtime_filter_type = '${filter}'"
        explain {
            sql difference
            contains "runtime filters:"
        }
        "qt_filter_${filter.toLowerCase()}"(difference)
    }
}
