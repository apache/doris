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

// Exercise local linked schema change followed by both compaction reader paths.
suite("test_linked_schema_change_key_bounds_compaction", "nonConcurrent") {
    if (isCloudMode()) {
        return
    }
    for (boolean ordered : [true, false]) {
        setBeConfigTemporary([
            enable_ordered_data_compaction: ordered,
            ordered_data_compaction_min_segment_size: 0,
            enable_vertical_compaction: false
        ]) {
            sql "DROP TABLE IF EXISTS linked_key_bounds_mor_compaction"
            sql """
                CREATE TABLE linked_key_bounds_mor_compaction (
                    k1 INT NOT NULL, k2 INT NOT NULL, k3 INT NOT NULL,
                    k4 VARCHAR(32) NOT NULL, v INT NOT NULL
                ) UNIQUE KEY(k1,k2,k3,k4)
                DISTRIBUTED BY HASH(k1) BUCKETS 1
                PROPERTIES (
                    "replication_num"="1", "short_key"="3",
                    "enable_unique_key_merge_on_write"="false",
                    "disable_auto_compaction"="true", "light_schema_change"="false"
                )
            """
            // Make two non-singleton ranges so publish-time hidden columns do not
            // independently prevent ordered linking. Logical key order is B < A.
            def compactRange = { long start, long end ->
                def tabletId = sql_return_maparray("SHOW TABLETS FROM linked_key_bounds_mor_compaction")[0].TabletId
                def selector = "SizeBasedCumulativeCompactionPolicy::pick_input_rowsets.set_input_rowsets"
                GetDebugPoint().enableDebugPointForAllBEs(selector,
                    [tablet_id: tabletId, start_version: start, end_version: end])
                try {
                    trigger_and_wait_compaction("linked_key_bounds_mor_compaction", "cumulative")
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs(selector)
                }
            }
            sql "INSERT INTO linked_key_bounds_mor_compaction VALUES (1,1,1,unhex('61017A'),0)"
            sql "INSERT INTO linked_key_bounds_mor_compaction VALUES (1,1,1,unhex('61017A'),1)"
            compactRange(2, 3)
            sql "INSERT INTO linked_key_bounds_mor_compaction VALUES (1,1,1,'a',0)"
            sql "INSERT INTO linked_key_bounds_mor_compaction VALUES (1,1,1,'a',2)"
            compactRange(4, 5)
            def metaUrl = sql_return_maparray("SHOW TABLETS FROM linked_key_bounds_mor_compaction")[0].MetaUrl
            def (code, out, err) = curl("GET", metaUrl)
            assertEquals(0, code)
            def rangeSources = parseJson(out.trim()).rs_metas.count {
                (it.num_rows as long) > 0 && (it.start_version as long) < (it.end_version as long)
            }
            "qt_range_sources_${ordered}"("SELECT ${rangeSources}")

            sql 'ALTER TABLE linked_key_bounds_mor_compaction ADD COLUMN k5 INT KEY NOT NULL DEFAULT "0" AFTER k4'
            waitForSchemaChangeDone {
                sql "SHOW ALTER TABLE COLUMN WHERE TableName='linked_key_bounds_mor_compaction' ORDER BY createtime DESC LIMIT 1"
                time 600
            }
            // The appended marker reverses A/B byte order, not VARCHAR logical order.
            // Neither ordered linking nor horizontal compaction may concatenate A then B.
            compactRange(2, 5)
            metaUrl = sql_return_maparray("SHOW TABLETS FROM linked_key_bounds_mor_compaction")[0].MetaUrl
            (code, out, err) = curl("GET", metaUrl)
            assertEquals(0, code)
            def outputRanges = parseJson(out.trim()).rs_metas.count {
                (it.start_version as long) == 2 && (it.end_version as long) == 5
            }
            "qt_output_range_${ordered}"("SELECT ${outputRanges}")
            "order_qt_compacted_${ordered}"(
                "SELECT k1,k2,k3,hex(k4),k5,v FROM linked_key_bounds_mor_compaction")
            sql "INSERT INTO linked_key_bounds_mor_compaction VALUES (1,1,1,'a',0,3)"
            "order_qt_updated_${ordered}"(
                "SELECT k1,k2,k3,hex(k4),k5,v FROM linked_key_bounds_mor_compaction")
            "order_qt_unique_${ordered}"(
                "SELECT hex(k4),COUNT(*),SUM(v) FROM linked_key_bounds_mor_compaction GROUP BY k4")
        }
    }
}
