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

import org.apache.doris.regression.action.ProfileAction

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

    // GROUP BY makes the child project a computed ARRAY slot for EXPLODE.
    // With one group per batch, the two groups produce [1, 2] and [1].
    // SUM cannot consume oversized blocks, so [1, 2] needs two range copies.
    // Both groups must contribute even when the child slot is cleared and reused.
    qt_copy_computed_arrays """
        SELECT /*+ SET_VAR(batch_size=1, parallel_pipeline_task_num=1) */ sum(x)
        FROM (
            SELECT number, array_range(1, cast(3 - number as int)) AS a
            FROM numbers("number" = "2")
            GROUP BY number
        ) g LATERAL VIEW explode(g.a) u AS x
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
    // Result counts alone cannot detect a broken Pipeline::prepare handoff.
    // Give each query a unique alias so getProfileBySql can wait for its
    // completed profile even if a short query finishes before publication.
    sql "set enable_profile = true"
    sql "set profile_level = 2"
    def profiles = new ProfileAction(context)
    def token = UUID.randomUUID().toString().replace("-", "")
    // Generate two one-row batches. ARRAY_DISTINCT reserves for all 2,041
    // copies of 1 before returning [1]. This is the first nullable INT input
    // above 16 KiB (16 KiB of values plus 4 KiB of null flags after rounding).
    // The second array is just [2]. SUM must see both values, but only [2]
    // should be shared. The result alone would also pass if both were shared.
    qt_deduplicated_arrays """
        SELECT /*+ SET_VAR(batch_size=1, parallel_pipeline_task_num=1) */ sum(x) AS dedup_${token}
        FROM (SELECT number FROM numbers("number" = "2")) t
        LATERAL VIEW explode(array_distinct(array_repeat(
            cast(t.number + 1 as int), if(t.number = 0, 2041, 1)))) u AS x
    """
    // Match the ordinary counter exactly. LargeZeroCopyBlocks is always zero
    // here because each array produces exactly one visible element.
    def profile = profiles.getProfileBySql("dedup_${token}", [" ZeroCopyBlocks:"])
    def shared = (profile =~ / ZeroCopyBlocks: (\d+)/).collect { it[1].toLong() }
    assertFalse(shared.isEmpty(), "Missing ZeroCopyBlocks")
    assertEquals(1L, shared.max(), "Expected sharing only for [2], got ${shared}")

    def checkLargeBlocks = { String marker, boolean expectSharing ->
        def text = profiles.getProfileBySql(marker, ["LargeZeroCopyBlocks:"])
        def counts = (text =~ /LargeZeroCopyBlocks: (\d+)/).collect { it[1].toLong() }
        // Idle instances can contribute zeros even when another instance shared the column.
        assertFalse(counts.isEmpty(), "Missing LargeZeroCopyBlocks for ${marker}")
        assertEquals(expectSharing, counts.any { it > 0 }, "Large blocks for ${marker}: ${counts}")
    }
    qt_large_count_rows """
        SELECT /*+ SET_VAR(agg_phase=2, batch_size=1024) */ count(*) AS rows_${token}
        FROM tf_element_zero_copy t LATERAL VIEW explode(t.a) u AS x WHERE id = 7
    """
    checkLargeBlocks("rows_${token}", true)
    qt_large_count_column """
        SELECT /*+ SET_VAR(agg_phase=2, batch_size=1024) */ count(x) AS col_${token}
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 7
    """
    checkLargeBlocks("col_${token}", true)
    // The sink needs per-row work for a computed argument or a grouping key.
    qt_large_expression """
        SELECT /*+ SET_VAR(agg_phase=2, batch_size=1024) */ count(nullif(x, 1024)) AS expr_${token}
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 7
    """
    checkLargeBlocks("expr_${token}", false)
    order_qt_large_grouped """
        SELECT /*+ SET_VAR(batch_size=1024) */ x % 2, count(*)
        FROM tf_element_zero_copy t, unnest(t.a) u(x) WHERE id = 7 GROUP BY x % 2
    """
}
