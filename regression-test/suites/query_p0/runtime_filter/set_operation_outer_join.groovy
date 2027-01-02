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

suite("set_operation_outer_join") {
    sql "DROP TABLE IF EXISTS rf_set_op_outer_join"
    sql """
        CREATE TABLE rf_set_op_outer_join (id INT, k INT NULL)
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO rf_set_op_outer_join VALUES (1, NULL), (1, 7), (2, 8)"
    sql "SYNC"

    sql "SET enable_spill = false"
    sql "SET enable_runtime_filter_prune = false"
    sql "SET runtime_filter_wait_infinitely = true"
    sql "SET runtime_filter_type = 'IN'"
    // Keep the outer join on the probe side even if statistics favor building on it.
    sql "SET disable_nereids_rules = 'REORDER_INTERSECT'"

    // Removing the only match (2, 8) would make the join emit NULL, which both set operations match.
    def exceptHashJoin = """
        SELECT k FROM rf_set_op_outer_join WHERE id = 1
        EXCEPT DISTINCT
        SELECT b.k FROM rf_set_op_outer_join a LEFT JOIN rf_set_op_outer_join b ON a.id = b.id
        WHERE a.id = 2
    """
    def intersectNestedLoopJoin = """
        SELECT k FROM rf_set_op_outer_join WHERE id = 1
        INTERSECT DISTINCT
        SELECT b.k FROM rf_set_op_outer_join a LEFT JOIN rf_set_op_outer_join b ON a.id <= b.id
        WHERE a.id = 2
    """

    sql "SET runtime_filter_mode = 'OFF'"
    order_qt_except_off exceptHashJoin
    order_qt_intersect_off intersectNestedLoopJoin

    sql "SET runtime_filter_mode = 'GLOBAL'"
    order_qt_except_global exceptHashJoin
    order_qt_intersect_global intersectNestedLoopJoin
}
