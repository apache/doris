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

suite("test_segment_prefix_key_pruning", "nonConcurrent") {
    // A tiny single-tablet fixture needs no partitions or secondary indexes. MOW preserves
    // per-segment bounds; one sink task and forced memtable flushes produce one multi-segment rowset.
    sql "DROP TABLE IF EXISTS test_segment_prefix_key_pruning"
    sql """
        CREATE TABLE test_segment_prefix_key_pruning (
            tenant_id INT NULL,
            order_id BIGINT NOT NULL,
            v INT
        ) UNIQUE KEY(tenant_id, order_id)
        DISTRIBUTED BY HASH(order_id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "disable_auto_compaction" = "true")
    """
    try {
        GetDebugPoint().enableDebugPointForAllBEs("MemTable.need_flush")
        sql "SET parallel_pipeline_task_num = 1"
        sql "SET batch_size = 8192"
        sql """
            INSERT INTO test_segment_prefix_key_pruning
            SELECT IF(number < 8192, NULL, IF(number < 16384, 1, 3)), number, number
            FROM numbers("number" = "24576")
        """
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs("MemTable.need_flush")
    }
    sql "sync"
    def tablet = sql_return_maparray("SHOW TABLETS FROM test_segment_prefix_key_pruning")[0]
    def rowset
    if (isCloudMode()) {
        rowset = syncAndWaitCloudRowsetMeta(tablet, 2)
    } else {
        def (code, out, err) = curl("GET", tablet.MetaUrl)
        assertEquals(0, code)
        rowset = parseJson(out.trim()).rs_metas.find { meta -> meta.num_rows == 24576 }
    }
    assertNotNull(rowset, "expected all inserted rows in one rowset")
    assertTrue(rowset.num_segments > 1, "fixture must reach pre-open segment pruning")
    assertEquals(rowset.num_segments as int, rowset.segments_key_bounds.size())
    assertFalse(rowset.segments_key_bounds_aggregated ?: false)
    logger.info("Segment fixture: segments=${rowset.num_segments}, bounds=${rowset.segments_key_bounds.size()}")

    sql "SET enable_parallel_scan = false"
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql "SET enable_sql_cache = false"
    def queries = [
        eq: "tenant_id = 1",
        in_list: "tenant_id IN (1, 3)",
        closed: "tenant_id >= 1 AND tenant_id <= 3",
        open: "tenant_id > 1 AND tenant_id < 3",
        lower_open: "tenant_id > 1",
        upper_open: "tenant_id < 1",
        composite: "tenant_id = 1 AND order_id > 9000 AND order_id <= 9010",
        null_key: "tenant_id IS NULL",
        all_match: "tenant_id IS NULL OR tenant_id >= 1",
        no_match: "tenant_id = 9"
    ]
    def profileAction = new ProfileAction(context)
    [false, true].each { enabled ->
        setBeConfigTemporary([enable_segment_key_range_pruning: enabled]) {
            queries.each { name, predicate ->
                // quickTest is the qt/order_qt implementation; tags distinguish the OFF/ON outputs.
                quickTest("${enabled ? 'on' : 'off'}_${name}", """
                    SELECT tenant_id, count(*), min(order_id), max(order_id)
                    FROM test_segment_prefix_key_pruning WHERE ${predicate}
                    GROUP BY tenant_id ORDER BY tenant_id
                """, true)
            }
            String token = "segment_key_pruning_${enabled}_${UUID.randomUUID().toString().replace('-', '')}"
            sql """ SELECT /* ${token} */ sum(order_id) FROM test_segment_prefix_key_pruning
                    WHERE tenant_id = 1 """
            String profile = profileAction.getProfileBySql(token, ["NumSegmentPrunedByKeyBounds"])
            def values = (profile =~ /NumSegmentPrunedByKeyBounds:\s*([0-9,]+)/).collect {
                Long.parseLong(it[1].replace(",", ""))
            }
            assertFalse(values.isEmpty(), "missing pruning counter in ${profile}")
            long pruned = values.sum() as long
            logger.info("Segment pruning profile: enabled=${enabled}, pruned=${pruned}")
            if (enabled) {
                assertTrue(pruned > 0, "multi-segment fixture did not prune before open: ${profile}")
            } else {
                assertEquals(0L, pruned)
            }
            // Segment cache may be warm here. Cold-open savings are asserted in the BE UT,
            // not inferred from a warm profile's open count.
        }
    }
}
