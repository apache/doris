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

// Regression tests for nested column pruning with LogicalGenerate ON conjuncts:
// multi-argument UNNEST array length and inner OFFSET paths, numeric struct selectors,
// ARRAY_SORT comparators, map_contains_key under IS NULL, strict composite CAST, and IF branches.

suite("unnest_conjuncts_nested_pruning") {
    sql "set enable_sql_cache = false"
    sql "set enable_prune_nested_column = true"

    sql "DROP TABLE IF EXISTS unnest_conjuncts_pruning_tbl"
    sql """
        CREATE TABLE unnest_conjuncts_pruning_tbl (
            id INT,
            a  ARRAY<STRUCT<v: INT, w: INT, z: INT>>,
            s  STRUCT<f1: INT, f2: INT, f3: INT>,
            m  MAP<INT, STRUCT<v: INT, w: INT, z: INT>>
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_conjuncts_pruning_tbl VALUES
            (1,
             array(named_struct('v', 101, 'w', 11, 'z', 2),
                   named_struct('v', 102, 'w', 12, 'z', 9),
                   named_struct('v', 103, 'w', 13, 'z', 2)),
             named_struct('f1', 10, 'f2', 20, 'f3', 30),
             map(1, named_struct('v', 110, 'w', 2, 'z', 90),
                 2, named_struct('v', 120, 'w', 5, 'z', 91))),
            (2,
             array(named_struct('v', 201, 'w', 21, 'z', 5),
                   named_struct('v', 202, 'w', 22, 'z', 6)),
             named_struct('f1', 40, 'f2', 50, 'f3', 60),
             map(1, named_struct('v', 210, 'w', 7, 'z', 92))),
            (3, array(), named_struct('f1', 70, 'f2', 20, 'f3', 90), map()),
            (4, NULL, NULL, NULL)
    """

    sql "DROP TABLE IF EXISTS unnest_multi_array_pruning_tbl"
    sql """
        CREATE TABLE unnest_multi_array_pruning_tbl (
            id INT,
            a  ARRAY<INT> NULL,
            b  ARRAY<INT> NULL
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_multi_array_pruning_tbl VALUES
            (1, [1], [2, 3]),
            (2, [10, 20], [30]),
            (3, [40], NULL),
            (4, [], [50, 60])
    """

    sql "DROP TABLE IF EXISTS unnest_ordinal_selector_pruning_tbl"
    sql """
        CREATE TABLE unnest_ordinal_selector_pruning_tbl (
            id INT,
            a  ARRAY<STRUCT<v: INT, w: INT, z: INT>>,
            s  STRUCT<f1: INT, f2: INT, f3: INT>
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_ordinal_selector_pruning_tbl VALUES
            (1, array(named_struct('v', 0, 'w', 7, 'z', 9)), named_struct('f1', 0, 'f2', 7, 'f3', 9)),
            (2, array(named_struct('v', 0, 'w', 9, 'z', 7)), named_struct('f1', 0, 'f2', 9, 'f3', 7))
    """

    sql "DROP TABLE IF EXISTS unnest_array_sort_pruning_tbl"
    sql """
        CREATE TABLE unnest_array_sort_pruning_tbl (
            id INT,
            a  ARRAY<ARRAY<INT>>,
            b  ARRAY<INT>
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_array_sort_pruning_tbl VALUES
            (1, [[-1, 1], NULL], [1]),
            (2, [[5, 6], [7, 8]], [1])
    """

    sql "DROP TABLE IF EXISTS unnest_map_contains_pruning_tbl"
    sql """
        CREATE TABLE unnest_map_contains_pruning_tbl (
            id      INT,
            a       ARRAY<STRUCT<v: INT, w: INT, z: INT>>,
            arr_int ARRAY<INT>,
            m       MAP<INT, STRUCT<v: INT, w: INT, z: INT>> NULL
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_map_contains_pruning_tbl VALUES
            (1,
             array(named_struct('v', 10, 'w', 1, 'z', 2),
                   named_struct('v', 20, 'w', 2, 'z', 9)),
             [100],
             NULL),
            (2,
             array(named_struct('v', 30, 'w', 1, 'z', 2)),
             [200, 300],
             map(1, named_struct('v', 1, 'w', 2, 'z', 3))),
            (3,
             array(named_struct('v', 40, 'w', 9, 'z', 5)),
             [400],
             NULL),
            (4,
             array(named_struct('v', 50, 'w', 1, 'z', 2),
                   named_struct('v', 60, 'w', 2, 'z', 2)),
             [500],
             NULL)
    """

    sql "DROP TABLE IF EXISTS unnest_if_struct_pruning_tbl"
    sql """
        CREATE TABLE unnest_if_struct_pruning_tbl (
            id INT,
            a  ARRAY<STRUCT<v: INT, w: INT, z: INT>>,
            b  ARRAY<STRUCT<v: INT, w: INT, z: INT>>
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_if_struct_pruning_tbl VALUES
            (1,
             array(named_struct('v', 1, 'w', 10, 'z', 2),
                   named_struct('v', 2, 'w', 20, 'z', 2)),
             array(named_struct('v', 9, 'w', 90, 'z', 9))),
            (2,
             array(named_struct('v', 3, 'w', 30, 'z', 2),
                   named_struct('v', 4, 'w', 40, 'z', 2),
                   named_struct('v', 5, 'w', 50, 'z', 2)),
             array(named_struct('v', 8, 'w', 80, 'z', 8))),
            (3,
             array(named_struct('v', 6, 'w', 60, 'z', 2)),
             NULL)
    """

    sql "DROP TABLE IF EXISTS unnest_inner_offset_pruning_tbl"
    sql """
        CREATE TABLE unnest_inner_offset_pruning_tbl (
            id INT,
            a  ARRAY<INT>,
            b  ARRAY<ARRAY<INT>>
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_inner_offset_pruning_tbl VALUES
            (1, [10], [[2], [3, 4]]),
            (2, [20, 30], [[], [5]]),
            (3, [40], [[]])
    """

    sql "DROP TABLE IF EXISTS unnest_nested_cast_ordinal_tbl"
    sql """
        CREATE TABLE unnest_nested_cast_ordinal_tbl (
            id INT,
            n  STRUCT<skip: INT, payload: STRUCT<discard: INT, v: INT>>
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO unnest_nested_cast_ordinal_tbl VALUES
            (1, named_struct('skip', 100, 'payload', named_struct('discard', 200, 'v', 42))),
            (2, named_struct('skip', 300, 'payload', named_struct('discard', 400, 'v', 99))),
            (3, named_struct('skip', 500, 'payload', NULL)),
            (4, NULL)
    """

    try {
        // 1. Inner and left JOIN UNNEST dropping leading field `v`
        explain {
            sql "SELECT id, x.w FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON x.z = 2"
            contains "all access paths: [a.*.w, a.*.z]"
            notContains "a.*.v"
        }
        explain {
            sql "SELECT id, x.w FROM unnest_conjuncts_pruning_tbl LEFT JOIN UNNEST(a) u(x) ON x.z = 2"
            contains "all access paths: [a.*.w, a.*.z]"
            notContains "a.*.v"
        }
        explain {
            sql "SELECT id, x.v FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON id = 2"
            contains "all access paths: [a.*.v]"
        }
        explain {
            sql "SELECT id, v.v FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(m) u(k, v) ON k = 1 AND v.w = 2"
            contains "all access paths: [m.KEYS, m.VALUES.v, m.VALUES.w]"
        }

        order_qt_inner_drop_leading_prune_on """
            SELECT id, x.w
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON x.z = 2
            ORDER BY id, x.w
        """
        order_qt_left_drop_leading_prune_on """
            SELECT id, x.w
            FROM unnest_conjuncts_pruning_tbl LEFT JOIN UNNEST(a) u(x) ON x.z = 2
            ORDER BY id, x.w
        """
        order_qt_inner_child_pred_prune_on """
            SELECT id, x.v
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON id = 2
            ORDER BY id, x.v
        """
        order_qt_inner_map_pred_prune_on """
            SELECT id, v.v
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(m) u(k, v) ON k = 1 AND v.w = 2
            ORDER BY id, v.v
        """
        order_qt_inner_child_struct_pred_prune_on """
            SELECT id, s.f1, x.v
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON s.f2 = 20
            ORDER BY id, s.f1, x.v
        """

        // 2. Multi-argument UNNEST with unequal array lengths and ON b IS NOT NULL
        explain {
            sql "SELECT id, x FROM unnest_multi_array_pruning_tbl JOIN UNNEST(a, b) u(x, y) ON b IS NOT NULL"
            contains "all access paths: [b]"
            notContains "b.NULL"
        }
        explain {
            sql "SELECT id, x FROM unnest_multi_array_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y) ON b IS NOT NULL"
            contains "all access paths: [b]"
            notContains "b.NULL"
        }

        order_qt_multi_array_inner_prune_on """
            SELECT id, x
            FROM unnest_multi_array_pruning_tbl JOIN UNNEST(a, b) u(x, y) ON b IS NOT NULL
            ORDER BY id, x
        """
        order_qt_multi_array_left_prune_on """
            SELECT id, x
            FROM unnest_multi_array_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y) ON b IS NOT NULL
            ORDER BY id, x
        """

        // 3. Numeric struct selectors with NORMALIZE_ELEMENT_AT disabled
        sql "set disable_nereids_expression_rules = 'NORMALIZE_ELEMENT_AT'"
        explain {
            sql """
                SELECT id
                FROM unnest_ordinal_selector_pruning_tbl JOIN UNNEST(a) u(x)
                ON element_at(x, 2) = 7 AND x.z > 0
            """
            contains "all access paths: [a.*.w, a.*.z]"
            notContains "a.*.v"
        }
        explain {
            sql "SELECT id FROM unnest_ordinal_selector_pruning_tbl WHERE element_at(s, 2) = 7 AND s.f3 > 0"
            contains "all access paths: [s.f2, s.f3]"
            notContains "s.f1"
        }
        explain {
            sql "SELECT id, element_at(s, 3) FROM unnest_ordinal_selector_pruning_tbl"
            contains "all access paths: [s.f3]"
        }

        order_qt_ordinal_on_prune_on """
            SELECT id
            FROM unnest_ordinal_selector_pruning_tbl JOIN UNNEST(a) u(x)
            ON element_at(x, 2) = 7 AND x.z > 0
            ORDER BY id
        """
        order_qt_ordinal_where_prune_on """
            SELECT id
            FROM unnest_ordinal_selector_pruning_tbl
            WHERE element_at(s, 2) = 7 AND s.f3 > 0
            ORDER BY id
        """
        order_qt_ordinal_select_prune_on """
            SELECT id, element_at(s, 2) AS f2_val, s.f3
            FROM unnest_ordinal_selector_pruning_tbl
            ORDER BY id
        """
        order_qt_ordinal_trailing_prune_on """
            SELECT id, element_at(s, 3) AS f3_val
            FROM unnest_ordinal_selector_pruning_tbl
            ORDER BY id
        """

        explain {
            sql """
                SELECT id, element_at(element_at(CAST(n AS STRUCT<a: INT, b: STRUCT<c: INT, d: INT>>), 2), 2)
                FROM unnest_nested_cast_ordinal_tbl
            """
            contains "all access paths: [n.payload.v]"
            notContains "n.skip"
            notContains "n.payload.discard"
        }
        order_qt_nested_cast_ordinal_prune_on """
            SELECT id, element_at(element_at(CAST(n AS STRUCT<a: INT, b: STRUCT<c: INT, d: INT>>), 2), 2) AS v_val
            FROM unnest_nested_cast_ordinal_tbl
            ORDER BY id
        """

        // 4. Surviving map_contains_key search argument under IS NULL (with NORMALIZE_ELEMENT_AT disabled)
        explain {
            sql """
                SELECT id
                FROM unnest_map_contains_pruning_tbl
                LEFT JOIN UNNEST(a, arr_int) u(x, y)
                ON x.z = 2 AND map_contains_key(m, element_at(x, 2)) IS NULL
            """
            contains "a.*.w"
            contains "a.*.z"
            notContains "a.*.v"
            contains "m.NULL"
        }
        order_qt_map_contains_key_is_null_prune_on """
            SELECT id
            FROM unnest_map_contains_pruning_tbl
            LEFT JOIN UNNEST(a, arr_int) u(x, y)
            ON x.z = 2 AND map_contains_key(m, element_at(x, 2)) IS NULL
            ORDER BY id
        """

        // 5. Strict composite CAST in ON retains potentially failing conversions
        sql "set enable_strict_cast = true"
        test {
            sql """
                SELECT id
                FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x)
                ON element_at(CAST(x AS STRUCT<v: TINYINT, w: INT, z: INT>), 2) > 0
            """
            exception "out of range"
        }
        sql "set enable_strict_cast = false"
        explain {
            sql """
                SELECT id
                FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x)
                ON element_at(CAST(x AS STRUCT<v: TINYINT, w: INT, z: INT>), 2) > 0
            """
            contains "all access paths: [a.*.w]"
            notContains "a.*.v"
        }
        order_qt_loose_cast_on_prune_on """
            SELECT id
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x)
            ON element_at(CAST(x AS STRUCT<v: TINYINT, w: INT, z: INT>), 2) > 0
            ORDER BY id
        """

        // 6. ARRAY_SORT comparator values, IF composite branch compatibility, and inner OFFSET path
        sql "set disable_nereids_expression_rules = ''"
        sql "set short_circuit_evaluation = false"
        explain {
            sql """
                SELECT id FROM unnest_array_sort_pruning_tbl JOIN UNNEST(b) u(x)
                ON element_at(array_sort(
                    (l, r) -> IF(l IS NULL,
                                 IF(r IS NULL, 0, element_at(r, 1)),
                                 IF(r IS NULL, element_at(l, 2), 0)), a), 1) IS NULL
            """
            contains "a.*.*"
            notContains "a.*.*.NULL"
        }
        order_qt_array_sort_comparator_prune_on """
            SELECT id FROM unnest_array_sort_pruning_tbl JOIN UNNEST(b) u(x)
            ON element_at(array_sort(
                (l, r) -> IF(l IS NULL,
                             IF(r IS NULL, 0, element_at(r, 1)),
                             IF(r IS NULL, element_at(l, 2), 0)), a), 1) IS NULL
            ORDER BY id
        """

        order_qt_if_struct_branches_prune_on """
            SELECT id
            FROM unnest_if_struct_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y)
            ON x.z = 2 AND IF(id = 1, x, y) IS NULL
            ORDER BY id
        """

        explain {
            sql """
                SELECT id, x
                FROM unnest_inner_offset_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y)
                ON cardinality(y) > 0
            """
            contains "all access paths: [a.*]"
            contains "all access paths: [b.*.OFFSET]"
            notContains "all access paths: [b.OFFSET]"
        }
        order_qt_second_array_inner_offset_prune_on """
            SELECT id, x
            FROM unnest_inner_offset_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y)
            ON cardinality(y) > 0
            ORDER BY id, x
        """

        // 7. Toggling nested column pruning off must yield identical results (and same strict error)
        sql "set enable_prune_nested_column = false"
        sql "set disable_nereids_expression_rules = 'NORMALIZE_ELEMENT_AT'"
        order_qt_ordinal_on_prune_off """
            SELECT id
            FROM unnest_ordinal_selector_pruning_tbl JOIN UNNEST(a) u(x)
            ON element_at(x, 2) = 7 AND x.z > 0
            ORDER BY id
        """
        order_qt_ordinal_where_prune_off """
            SELECT id
            FROM unnest_ordinal_selector_pruning_tbl
            WHERE element_at(s, 2) = 7 AND s.f3 > 0
            ORDER BY id
        """
        order_qt_ordinal_select_prune_off """
            SELECT id, element_at(s, 2) AS f2_val, s.f3
            FROM unnest_ordinal_selector_pruning_tbl
            ORDER BY id
        """
        order_qt_ordinal_trailing_prune_off """
            SELECT id, element_at(s, 3) AS f3_val
            FROM unnest_ordinal_selector_pruning_tbl
            ORDER BY id
        """
        order_qt_nested_cast_ordinal_prune_off """
            SELECT id, element_at(element_at(CAST(n AS STRUCT<a: INT, b: STRUCT<c: INT, d: INT>>), 2), 2) AS v_val
            FROM unnest_nested_cast_ordinal_tbl
            ORDER BY id
        """
        order_qt_map_contains_key_is_null_prune_off """
            SELECT id
            FROM unnest_map_contains_pruning_tbl
            LEFT JOIN UNNEST(a, arr_int) u(x, y)
            ON x.z = 2 AND map_contains_key(m, element_at(x, 2)) IS NULL
            ORDER BY id
        """
        sql "set enable_strict_cast = true"
        test {
            sql """
                SELECT id
                FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x)
                ON element_at(CAST(x AS STRUCT<v: TINYINT, w: INT, z: INT>), 2) > 0
            """
            exception "out of range"
        }
        sql "set enable_strict_cast = false"
        order_qt_loose_cast_on_prune_off """
            SELECT id
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x)
            ON element_at(CAST(x AS STRUCT<v: TINYINT, w: INT, z: INT>), 2) > 0
            ORDER BY id
        """

        sql "set disable_nereids_expression_rules = ''"
        order_qt_array_sort_comparator_prune_off """
            SELECT id FROM unnest_array_sort_pruning_tbl JOIN UNNEST(b) u(x)
            ON element_at(array_sort(
                (l, r) -> IF(l IS NULL,
                             IF(r IS NULL, 0, element_at(r, 1)),
                             IF(r IS NULL, element_at(l, 2), 0)), a), 1) IS NULL
            ORDER BY id
        """
        order_qt_if_struct_branches_prune_off """
            SELECT id
            FROM unnest_if_struct_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y)
            ON x.z = 2 AND IF(id = 1, x, y) IS NULL
            ORDER BY id
        """
        order_qt_second_array_inner_offset_prune_off """
            SELECT id, x
            FROM unnest_inner_offset_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y)
            ON cardinality(y) > 0
            ORDER BY id, x
        """
        order_qt_inner_drop_leading_prune_off """
            SELECT id, x.w
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON x.z = 2
            ORDER BY id, x.w
        """
        order_qt_left_drop_leading_prune_off """
            SELECT id, x.w
            FROM unnest_conjuncts_pruning_tbl LEFT JOIN UNNEST(a) u(x) ON x.z = 2
            ORDER BY id, x.w
        """
        order_qt_inner_child_pred_prune_off """
            SELECT id, x.v
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON id = 2
            ORDER BY id, x.v
        """
        order_qt_inner_map_pred_prune_off """
            SELECT id, v.v
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(m) u(k, v) ON k = 1 AND v.w = 2
            ORDER BY id, v.v
        """
        order_qt_inner_child_struct_pred_prune_off """
            SELECT id, s.f1, x.v
            FROM unnest_conjuncts_pruning_tbl JOIN UNNEST(a) u(x) ON s.f2 = 20
            ORDER BY id, s.f1, x.v
        """
        order_qt_multi_array_inner_prune_off """
            SELECT id, x
            FROM unnest_multi_array_pruning_tbl JOIN UNNEST(a, b) u(x, y) ON b IS NOT NULL
            ORDER BY id, x
        """
        order_qt_multi_array_left_prune_off """
            SELECT id, x
            FROM unnest_multi_array_pruning_tbl LEFT JOIN UNNEST(a, b) u(x, y) ON b IS NOT NULL
            ORDER BY id, x
        """
    } finally {
        sql "set enable_strict_cast = false"
        sql "set short_circuit_evaluation = false"
        sql "set disable_nereids_expression_rules = ''"
        sql "set enable_prune_nested_column = true"
        sql "set enable_sql_cache = true"
    }
}
