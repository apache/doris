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

suite("test_explode_nested_array_pruning", "unnest") {
    sql "DROP TABLE IF EXISTS tf_explode_nested"
    sql """
        CREATE TABLE tf_explode_nested (id INT, s STRUCT<a:ARRAY<ARRAY<INT>>>)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    // One row supplies a NULL array and one nonempty array. The sign of the
    // only integer determines whether the nonempty array sorts before NULL.
    sql "INSERT INTO tf_explode_nested VALUES (1, NAMED_STRUCT('a', [NULL, [-1]]))"

    // A second consumer that reads the entire struct would hide a missing null path.
    explain {
        sql """verbose SELECT x IS NULL
               FROM tf_explode_nested LATERAL VIEW explode(element_at(s, 'a')) u AS x"""
        contains("all access paths: [s.a.*.NULL]")
    }

    // Both references must read one producer, even when the session permits inlining.
    sql "set enable_cte_materialize = true"
    sql "set inline_cte_referenced_threshold = 0"

    // The first branch needs only the inner null flags. The second branch
    // returns the original struct and must still see [-1] instead of [].
    def sharedStructNull = """
        WITH c AS (SELECT s FROM tf_explode_nested)
        SELECT CAST(NULL AS STRUCT<a:ARRAY<ARRAY<INT>>>) AS s
        FROM c LATERAL VIEW explode(element_at(s, 'a')) u AS x
        WHERE x IS NULL
        UNION ALL
        SELECT s FROM c
    """
    explain {
        sql "verbose ${sharedStructNull}"
        contains("MultiCastDataSinks")
    }
    order_qt_shared_struct_null sharedStructNull

    // Only [-1] contributes a row to the second expansion. Reading its length
    // alone would replace -1 with a placeholder in the other CTE consumer.
    def sharedStructOffset = """
        WITH c AS (SELECT s FROM tf_explode_nested)
        SELECT CAST(NULL AS STRUCT<a:ARRAY<ARRAY<INT>>>) AS s
        FROM c LATERAL VIEW explode(element_at(s, 'a')) u AS x
               LATERAL VIEW explode(x) v AS y
        UNION ALL
        SELECT s FROM c
    """
    explain {
        sql "verbose ${sharedStructOffset}"
        contains("MultiCastDataSinks")
    }
    order_qt_shared_struct_offset sharedStructOffset

    // The comparator reads -1 to move [-1] ahead of NULL. Keep only the
    // first sorted item and replace the second with NULL. If the comparator
    // receives 0 in place of -1, both results can be NULL.
    order_qt_sort_input """
        SELECT x IS NULL
        FROM tf_explode_nested LATERAL VIEW explode(array_map(
            (item, keep) -> IF(keep, item, CAST(NULL AS ARRAY<INT>)),
            array_sort((l, r) -> IF(l IS NULL, IF(r IS NULL, 0, 1),
                                    IF(r IS NULL, element_at(l, 1), 0)), element_at(s, 'a')),
            [TRUE, FALSE])) u AS x
    """
}
