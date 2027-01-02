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


suite("test_ivm_extreme_only_delete") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_extreme_max"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_extreme_both"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_extreme_double"
    sql "DROP TABLE IF EXISTS ivm_extreme_src"
    sql """CREATE TABLE ivm_extreme_src (id INT NOT NULL, grp INT NOT NULL, score BIGINT)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true", "changelog.need_historical_value" = "true")"""
    sql "INSERT INTO ivm_extreme_src VALUES (1,1,10), (2,1,20), (3,1,30)"
    def refresh = { mv, mode ->
        refreshIvm(mv, "REFRESH MATERIALIZED VIEW ${mv} ${mode}")
        return latestIvmTask(mv)
    }
    def views = [ivm_extreme_max: "MAX(score) AS mx",
                 ivm_extreme_both: "MIN(score) AS mn, MAX(score) AS mx",
                 ivm_extreme_double: "MAX(CAST(score AS DOUBLE)) AS mx"]
    views.each { mv, columns ->
        sql """CREATE MATERIALIZED VIEW ${mv}
            BUILD DEFERRED REFRESH INCREMENTAL FALLBACK ON MANUAL
            KEY(grp) DISTRIBUTED BY HASH(grp) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "ivm_minmax_top_k" = "0")
            AS SELECT grp, ${columns}, COUNT(*) AS cnt FROM ivm_extreme_src GROUP BY grp"""
        refresh(mv, "COMPLETE")
    }
    order_qt_initial "SELECT grp, mx, cnt FROM ivm_extreme_max"

    sql "DELETE FROM ivm_extreme_src WHERE id = 1"
    def deleted = refresh("ivm_extreme_max", "INCREMENTAL")
    order_qt_deleted "SELECT '${deleted.Status}', grp, mx, cnt FROM ivm_extreme_max"
    def minimum = refresh("ivm_extreme_both", "INCREMENTAL FALLBACK")
    order_qt_min_hit "SELECT '${minimum.IvmFallbackReason}', grp, mn, mx, cnt FROM ivm_extreme_both"
    def floating = refresh("ivm_extreme_double", "INCREMENTAL FALLBACK")
    order_qt_double "SELECT '${floating.IvmFallbackReason}', grp, mx, cnt FROM ivm_extreme_double"

    sql "INSERT INTO ivm_extreme_src VALUES (4,1,40)"
    def inserted = refresh("ivm_extreme_max", "INCREMENTAL")
    order_qt_inserted "SELECT '${inserted.Status}', grp, mx, cnt FROM ivm_extreme_max"
    sql "DELETE FROM ivm_extreme_src WHERE id = 4"
    def maximum = refresh("ivm_extreme_max", "INCREMENTAL FALLBACK")
    order_qt_max_hit "SELECT '${maximum.IvmFallbackReason}', grp, mx, cnt FROM ivm_extreme_max"

    sql "INSERT INTO ivm_extreme_src VALUES (5,1,25), (6,1,30), (7,2,NULL)"
    refresh("ivm_extreme_max", "COMPLETE")
    refresh("ivm_extreme_both", "COMPLETE")
    sql "INSERT INTO ivm_extreme_src VALUES (5,1,27), (7,2,50), (8,3,60)"
    def mixed = refresh("ivm_extreme_both", "INCREMENTAL")
    order_qt_mixed "SELECT '${mixed.Status}', grp, mn, mx, cnt FROM ivm_extreme_both"
    sql "DELETE FROM ivm_extreme_src WHERE id = 3"
    def duplicate = refresh("ivm_extreme_max", "INCREMENTAL FALLBACK")
    order_qt_duplicate "SELECT '${duplicate.IvmFallbackReason}', grp, mx, cnt FROM ivm_extreme_max"
}
