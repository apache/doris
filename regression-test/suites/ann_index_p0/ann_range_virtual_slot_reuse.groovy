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

suite("ann_range_virtual_slot_reuse") {
    sql "set experimental_enable_virtual_slot_for_cse = true"
    // Force an index search even on a segment with only two vectors.
    sql "set ann_index_max_distance_computations = 0"
    sql "set enable_ann_index_result_cache = false"
    sql "set ivf_nprobe = 1"
    sql "set enable_condition_cache = false"
    sql "set enable_sql_cache = false"
    sql "set enable_query_cache = false"
    sql "drop table if exists ann_range_virtual_slot_reuse"
    sql """
        CREATE TABLE ann_range_virtual_slot_reuse (
            id INT NOT NULL,
            v ARRAY<FLOAT> NOT NULL,
            min_dist FLOAT NOT NULL,
            INDEX iv (v) USING ANN PROPERTIES (
                "index_type"="ivf", "metric_type"="l2_distance",
                "nlist"="1", "dim"="2", "quantizer"="sq4"
            )
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")
    """
    // Two distinct values give SQ4 a nonzero range on the first axis.
    // For row 0 the raw distance is zero. The index reports about 0.0333.
    sql "INSERT INTO ann_range_virtual_slot_reuse VALUES (0, [0, 0], -1), (1, [1, 0], 2)"
    def distance = "l2_distance_approximate(v, [0.0, 0.0])"
    // Compare integers so the regression runner cannot round 0.0333 to zero
    // when the other value has fewer decimal places.
    def rangeQuery = """
        SELECT id, CAST(round(${distance} * 10000) AS INT) FROM ann_range_virtual_slot_reuse
        WHERE ${distance} < 0.5
    """
    qt_range "${rangeQuery} ORDER BY id"

    // The row-dependent bound uses the raw vector. Compare with the same query
    // without virtual slots. Both paths project the distance used by the residual.
    def residual = "${rangeQuery} AND ${distance} > min_dist ORDER BY id"
    sql "set experimental_enable_virtual_slot_for_cse = false"
    qt_scalar_residual residual
    sql "set experimental_enable_virtual_slot_for_cse = true"
    explain {
        sql residual
        verbose true
        contains "virtualColumn=l2_distance_approximate("
    }
    qt_residual residual

    // The new lower bound is 0.01 for row 0. Using the index distance to
    // evaluate the residual would incorrectly keep that row.
    qt_reject "${rangeQuery} AND ${distance} > min_dist + 1.01 ORDER BY id"

    // A range cache hit must give the same result as a cold scan with this residual.
    sql "set enable_ann_index_result_cache = true"
    sql "set enable_profile = true"
    sql "set profile_level = 2"
    sql residual
    def token = UUID.randomUUID().toString()
    qt_warm_residual "/* ${token} */ ${residual}"
    def profile = new ProfileAction(context).getProfileBySql(token, ["AnnIndexRangeCacheHitCnt"])
    assertTrue((profile =~ /AnnIndexRangeCacheHitCnt:\s*[1-9]\d*/).find(),
            "Expected an ANN range cache hit for the second scan.\n${profile}")
}
