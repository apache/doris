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

suite("local_broadcast_rf_direct_publish") {
    sql "DROP TABLE IF EXISTS rf_bb_probe"
    sql "DROP TABLE IF EXISTS rf_bb_probe_parallel"
    sql "DROP TABLE IF EXISTS rf_bb_build"
    sql "DROP TABLE IF EXISTS rf_bb_empty"
    sql """
        CREATE TABLE rf_bb_probe (k INT, tag INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE TABLE rf_bb_probe_parallel (k INT, tag INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 16
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        CREATE TABLE rf_bb_build (k INT, tag INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 4
        PROPERTIES ("replication_num" = "1")
    """
    sql "CREATE TABLE rf_bb_empty LIKE rf_bb_build"
    sql "INSERT INTO rf_bb_probe VALUES (1,10),(2,20),(2,21),(3,30),(NULL,40),(99,90)"
    sql "INSERT INTO rf_bb_probe_parallel SELECT * FROM rf_bb_probe"
    sql "INSERT INTO rf_bb_build VALUES (2,200),(2,201),(3,300),(NULL,400)"

    sql "SET parallel_pipeline_task_num=4"
    sql "SET parallel_prepare_threshold=1"
    sql "SET disable_join_reorder=true"
    sql "SET ignore_storage_data_distribution=true"
    sql "SET enable_local_shuffle=true"
    sql "SET enable_sql_cache=false"
    sql "SET enable_runtime_filter_prune=false"
    sql "SET runtime_filter_wait_time_ms=10000"
    sql "SET enable_left_semi_direct_return_opt=true"

    for (def planner : [true, false]) {
        sql "SET enable_local_shuffle_planner=${planner}"
        for (def shared : [true, false]) {
            sql "SET enable_share_hash_table_for_broadcast_join=${shared}"
            for (def serial : [true, false]) {
                sql "SET force_to_local_shuffle=${serial}"
                def probe = serial ? "rf_bb_probe" : "rf_bb_probe_parallel"
                for (def rf : [0, 1, 2]) {
                    sql "SET runtime_filter_mode=${rf == 0 ? 'OFF' : 'LOCAL'}"
                    if (rf != 0) {
                        sql "SET runtime_filter_type=${rf}"
                    }
                    def tag = "${planner}_${shared}_${serial}_${rf}"
                    "order_qt_equal_${tag}" """
                        SELECT p.k,p.tag,b.tag FROM ${probe} p
                        JOIN [broadcast] rf_bb_build b ON p.k=b.k
                    """
                    "order_qt_null_safe_${tag}" """
                        SELECT p.k,p.tag,b.tag FROM ${probe} p
                        JOIN [broadcast] rf_bb_build b ON p.k <=> b.k
                    """
                    "order_qt_semi_${tag}" """
                        SELECT p.k,p.tag FROM ${probe} p
                        LEFT SEMI JOIN [broadcast] rf_bb_build b ON p.k=b.k
                    """
                    "order_qt_empty_${tag}" """
                        SELECT p.k,p.tag,b.tag FROM ${probe} p
                        JOIN [broadcast] rf_bb_empty b ON p.k=b.k
                    """
                }
            }
        }
    }
    sql "SET runtime_filter_mode=GLOBAL"
    order_qt_shuffle """
        SELECT p.k,p.tag,b.tag FROM rf_bb_probe_parallel p
        JOIN [shuffle] rf_bb_build b ON p.k=b.k
    """
    // NLJ descriptors are broadcast for both replicated and Gather build plans.
    sql "SET runtime_filter_type=4"
    for (def planner : [true, false]) {
        sql "SET enable_local_shuffle_planner=${planner}"
        for (def mode : ["OFF", "LOCAL", "GLOBAL"]) {
            sql "SET runtime_filter_mode=${mode}"
            "order_qt_nlj_max_${planner}_${mode}" """
                SELECT p.k,p.tag,b.k,b.tag FROM rf_bb_probe_parallel p
                JOIN rf_bb_build b ON p.k < b.k
            """
            "order_qt_nlj_min_${planner}_${mode}" """
                SELECT p.k,p.tag,b.k,b.tag FROM rf_bb_probe_parallel p
                JOIN rf_bb_build b ON p.k > b.k
            """
            "order_qt_gather_nlj_max_${planner}_${mode}" """
                SELECT p.k,p.tag FROM rf_bb_probe_parallel p
                LEFT SEMI JOIN rf_bb_build b ON p.k < b.k
            """
            "order_qt_gather_nlj_min_${planner}_${mode}" """
                SELECT p.k,p.tag FROM rf_bb_probe_parallel p
                LEFT SEMI JOIN rf_bb_build b ON p.k > b.k
            """
        }
    }

    // The constant UNION branch is not filtered at the regular scan's RF target.
    sql "SET runtime_filter_type=1"
    for (def planner : [true, false]) {
        sql "SET enable_local_shuffle_planner=${planner}"
        for (def shared : [true, false]) {
            sql "SET enable_share_hash_table_for_broadcast_join=${shared}"
            for (def passthrough : [true, false]) {
                sql "SET enable_broadcast_join_force_passthrough=${passthrough}"
                for (def serial : [true, false]) {
                    sql "SET force_to_local_shuffle=${serial}"
                    for (def mode : ["OFF", "LOCAL"]) {
                        sql "SET runtime_filter_mode=${mode}"
                        "order_qt_union_semi_${planner}_${shared}_${passthrough}_${serial}_${mode}" """
                            SELECT p.k FROM (SELECT k FROM rf_bb_probe UNION ALL SELECT 99) p
                            LEFT SEMI JOIN [broadcast] rf_bb_build b ON p.k=b.k
                        """
                    }
                }
            }
        }
    }

}
