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

suite("test_agg_state_merge_empty_input") {
    sql "set enable_agg_state=true"

    for (def phase : [1, 2]) {
        // The scan produces no rows at runtime, even though number is NOT NULL.
        "order_qt_empty_${phase}"("""
            SELECT /*+ SET_VAR(agg_phase=${phase}) */
                sum(number), sum_merge(sum_state(number)), sum_merge(sum_state(nullable(number))),
                min_merge(min_state(number)), max_merge(max_state(number)), avg_merge(avg_state(number)),
                count_merge(count_state(number)), sum0_merge(sum0_state(number))
            FROM numbers("number" = "10")
            WHERE number * number = 2
        """)
        "order_qt_zero_${phase}"("""
            SELECT /*+ SET_VAR(agg_phase=${phase}) */
                sum_merge(sum_state(number)), count_merge(count_state(number))
            FROM numbers("number" = "10")
            WHERE number = 0
        """)
    }

    // DISTINCT adds keyed deduplication stages before the final scalar MERGE.
    order_qt_distinct """
        SELECT /*+ SET_VAR(agg_phase=4) */
            count(distinct number % 2), sum_merge(sum_state(number))
        FROM numbers("number" = "4")
    """
    order_qt_distinct_empty """
        SELECT /*+ SET_VAR(agg_phase=4) */
            count(distinct number % 2), sum_merge(sum_state(number))
        FROM numbers("number" = "4")
        WHERE number * number = 2
    """

    order_qt_grouped """
        SELECT number % 2, sum_merge(sum_state(number)), count_merge(count_state(number))
        FROM numbers("number" = "4")
        GROUP BY number % 2
    """
    order_qt_grouped_empty """
        SELECT number, sum_merge(sum_state(number))
        FROM numbers("number" = "10")
        WHERE number * number = 2
        GROUP BY number
    """
    order_qt_empty_having """
        SELECT sum_merge(sum_state(number))
        FROM numbers("number" = "10")
        WHERE number * number = 2
        HAVING sum_merge(sum_state(number)) IS NULL
        ORDER BY sum_merge(sum_state(number))
    """

    // A stored state carries the producer's NOT NULL input type across the scan.
    sql "DROP TABLE IF EXISTS test_agg_state_merge_empty_input"
    sql """
        CREATE TABLE test_agg_state_merge_empty_input (
            k BIGINT,
            s AGG_STATE<sum(BIGINT NOT NULL)> GENERIC
        ) AGGREGATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_agg_state_merge_empty_input
        SELECT number, sum_state(number) FROM numbers("number" = "4")
    """
    order_qt_empty_state_slot """
        SELECT sum_merge(s) IS NULL, coalesce(sum_merge(s), -1)
        FROM test_agg_state_merge_empty_input WHERE k * k = 2
    """
    order_qt_nonempty_state_slot """
        SELECT sum_merge(s) FROM test_agg_state_merge_empty_input
    """
}
