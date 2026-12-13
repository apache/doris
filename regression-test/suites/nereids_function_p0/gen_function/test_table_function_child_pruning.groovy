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

suite("test_table_function_child_pruning", "unnest") {
    sql "DROP TABLE IF EXISTS tf_child_pruning"
    sql """
        CREATE TABLE tf_child_pruning (
            id INT, arr ARRAY<INT>, k INT
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO tf_child_pruning VALUES
            (100, [1,2], 0), (101, [10,NULL,20], 15),
            (102, [], 22), (103, NULL, 33), (104, [30,40], 50)
    """

    // After id > 100, the two nonempty arrays produce five rows. The NULL element
    // contributes to COUNT(*) but leaves COUNT(x) at four.
    qt_generated_only """
        SELECT count(x) FROM tf_child_pruning t, unnest(t.arr) u(x) WHERE t.id > 100
    """
    qt_count_star """
        SELECT count(*) FROM tf_child_pruning t, unnest(t.arr) u(x) WHERE t.id > 100
    """
    qt_child_only """
        SELECT sum(k) FROM tf_child_pruning t, unnest(t.arr) u(x) WHERE t.id > 100
    """
    qt_predicate_only """
        SELECT count(*) FROM tf_child_pruning t, unnest(t.arr) u(x) WHERE x > t.k
    """
    order_qt_outer """
        SELECT t.k, x FROM tf_child_pruning t LEFT JOIN LATERAL unnest(t.arr) u(x) ON x > t.k
    """
    qt_outer_constant """
        SELECT count(*) FROM tf_child_pruning t LEFT JOIN LATERAL unnest(t.arr) u(x) ON FALSE
    """
    qt_outer_generated_only """
        SELECT count(*), count(x) FROM tf_child_pruning t LEFT JOIN LATERAL unnest(t.arr) u(x) ON x > 15
    """
    qt_explode_numbers """
        SELECT sum(n), count(*) FROM tf_child_pruning t LATERAL VIEW explode_numbers(t.k) v AS n
    """
    qt_posexplode """
        SELECT sum(pos), sum(element), count(*)
        FROM tf_child_pruning t LATERAL VIEW posexplode(t.arr) v AS pos, element
    """
    order_qt_common_expr """
        SELECT k, (x + k) * (x + k), x + k, 2 * (x + k)
        FROM tf_child_pruning t, unnest(t.arr) u(x)
    """
    order_qt_multi_array """
        SELECT k, x, y FROM tf_child_pruning t, unnest(t.arr, [3,4]) u(x,y)
    """
    order_qt_ordinality """
        SELECT k, x, pos FROM tf_child_pruning t, unnest(t.arr) WITH ORDINALITY u(x,pos)
    """
    qt_nested """
        SELECT count(*) FROM tf_child_pruning t, unnest(t.arr) u(x), unnest(t.arr) v(y)
    """
    order_qt_keep_all """
        SELECT t.id, t.arr, t.k, x FROM tf_child_pruning t, unnest(t.arr) u(x)
    """
    // Removing arr from [id, arr, k] must move k next to id without swapping their values.
    order_qt_two_retained """
        SELECT t.id, t.k, x FROM tf_child_pruning t, unnest(t.arr) u(x)
    """
    // The two sinks project disjoint columns from one producer. Only id 101 generates
    // rows here, so the first sink returns 1..15 and the second returns 116 fifteen times.
    order_qt_shared_producer """
        WITH c AS (
            SELECT id, k, x FROM tf_child_pruning
            LATERAL VIEW explode_numbers(k) v AS x WHERE k <= 15
        )
        SELECT x + 1 FROM c UNION ALL SELECT id + k FROM c
    """

    sql "INSERT INTO tf_child_pruning VALUES (105, array_range(0, 10001), 10002)"
    qt_multiple_batches """
        SELECT count(x), sum(k), sum(x) FROM tf_child_pruning t, unnest(t.arr) u(x) WHERE id = 105
    """
    // All 10001 elements fail x > k. Across all batches the join must preserve
    // k = 10002 exactly once and return NULL for x.
    qt_outer_no_match """
        SELECT count(*), count(x), sum(k)
        FROM tf_child_pruning t LEFT JOIN LATERAL unnest(t.arr) u(x) ON x > t.k WHERE id = 105
    """
}
