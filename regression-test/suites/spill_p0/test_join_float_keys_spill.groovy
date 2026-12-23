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

suite("test_join_float_keys_spill") {
    sql "SET enable_spill = true"
    sql "SET enable_force_spill = true"
    sql "SET spill_min_revocable_mem = 1"
    sql "SET parallel_pipeline_task_num = 1"
    sql "SET runtime_filter_mode = 'OFF'"

    // Opposite zero signs land in different partitions with 16 partitions.
    // With 4 they first land together, but the next level mixes the bits again.
    sql "SET spill_buffer_size_bytes = 1048576"
    sql "SET spill_repartition_max_depth = 2"
    for (partitions in [16, 4]) {
        sql "SET spill_hash_join_partition_count = ${partitions}"
        def rows = partitions == 16 ? 262144 : 2097152
        "qt_float_join_${partitions}"("""
            SELECT COUNT(*), SUM(SIGNBIT(l.x)), SUM(SIGNBIT(r.x))
            FROM (
                SELECT IF(number = 0, CAST('-0.0' AS DOUBLE), CAST(number AS DOUBLE)) x
                FROM numbers("number" = "${rows}")
            ) l
            JOIN [shuffle] (
                SELECT CAST(number AS DOUBLE) x FROM numbers("number" = "${rows}")
            ) r ON l.x = r.x
        """)
    }
}
