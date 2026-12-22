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

// Regression tests for LogicalGenerate ON conjuncts, multi-argument UNNEST array length
// preservation, and numeric struct selectors under nested column pruning.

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

        // 4. Toggling nested column pruning off must yield identical results
        sql "set enable_prune_nested_column = false"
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

        sql "set disable_nereids_expression_rules = ''"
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
        sql "set disable_nereids_expression_rules = ''"
        sql "set enable_prune_nested_column = true"
        sql "set enable_sql_cache = true"
    }
}
