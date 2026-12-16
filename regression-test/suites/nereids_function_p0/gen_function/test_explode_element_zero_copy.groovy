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

suite("test_explode_element_zero_copy", "unnest") {
    sql "DROP TABLE IF EXISTS tf_element_zero_copy"
    sql """
        CREATE TABLE tf_element_zero_copy (
            id INT, a ARRAY<INT>, s ARRAY<STRING>
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO tf_element_zero_copy VALUES
            (1, [10, NULL, 20], ['aa', NULL, 'b']),
            (2, [], []), (3, NULL, NULL), (4, [30], ['']), (5, [NULL], [NULL])
    """

    // NULL arrays and empty arrays do not generate rows. NULL elements do.
    order_qt_unnest "SELECT x FROM tf_element_zero_copy t, unnest(t.a) u(x)"
    qt_counts """
        SELECT count(*), count(x), sum(x) FROM tf_element_zero_copy t, unnest(t.a) u(x)
    """
    order_qt_strings """
        SELECT x, length(x) FROM tf_element_zero_copy t LATERAL VIEW explode(t.s) v AS x
    """
    qt_empty """
        SELECT count(*), count(x) FROM tf_element_zero_copy t, unnest(t.a) u(x)
        WHERE id IN (2, 3)
    """
    qt_limit """
        SELECT count(*) FROM (SELECT x FROM tf_element_zero_copy t, unnest(t.a) u(x) LIMIT 2) q
    """
    order_qt_predicate """
        SELECT x FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE x > 10
    """
    order_qt_outer """
        SELECT x FROM tf_element_zero_copy t LATERAL VIEW explode_outer(t.a) v AS x
    """
    order_qt_positions """
        SELECT pos, x FROM tf_element_zero_copy t LATERAL VIEW posexplode(t.a) v AS pos, x
    """
    order_qt_child_output """
        SELECT id, x FROM tf_element_zero_copy t, unnest(t.a) u(x)
    """

    // The final partial batch must not re-emit the full array.
    sql "INSERT INTO tf_element_zero_copy VALUES (6, array_range(0, 10001), NULL)"
    qt_split """
        SELECT /*+ SET_VAR(batch_size=1024) */ count(*), count(x), sum(x), min(x), max(x)
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 6
    """

    // A single update COUNT can consume the entire column. COUNT(x) must still
    // skip the NULL at the end, even though it falls in a different normal batch.
    sql "INSERT INTO tf_element_zero_copy VALUES (7, array_concat(array_range(0, 65536), [NULL]), NULL)"
    qt_large_count_rows """
        SELECT /*+ SET_VAR(agg_phase=2, batch_size=1024) */ count(*)
        FROM tf_element_zero_copy t LATERAL VIEW explode(t.a) u AS x WHERE id = 7
    """
    qt_large_count_column """
        SELECT /*+ SET_VAR(agg_phase=2, batch_size=1024) */ count(x)
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 7
    """
    // The sink needs per-row work for a computed argument or a grouping key.
    qt_large_expression """
        SELECT /*+ SET_VAR(agg_phase=2, batch_size=1024) */ count(nullif(x, 1024))
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 7
    """
    order_qt_large_grouped """
        SELECT /*+ SET_VAR(batch_size=1024) */ x % 2, count(*)
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 7 GROUP BY x % 2
    """
}
