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

import groovy.json.JsonSlurper

// approx_top_k / approx_top_sum with constant keys, computed keys and parallel merge
suite("test_approx_top_params", "p0") {
    def tableName = "test_approx_top_params"
    sql "DROP TABLE IF EXISTS ${tableName}"
    sql """
        CREATE TABLE ${tableName} (
          `id` int NULL,
          `s` varchar(32) NULL,
          `i` int NULL
        ) DUPLICATE KEY(`id`)
        DISTRIBUTED BY HASH(`id`) BUCKETS 8
        PROPERTIES ("replication_allocation" = "tag.location.default: 1");
    """
    sql """
        INSERT INTO ${tableName} VALUES
          (1, 'A', 1), (2, 'A', 1), (3, 'A', 1),
          (4, 'B', 2), (5, 'B', 2),
          (6, 'C', 3),
          (7, NULL, NULL);
    """

    def topk = { String query ->
        def res = sql query
        return new JsonSlurper().parseText(res[0][0] as String)
    }

    // plain columns
    def r = topk("select approx_top_k(s, 3, 10) from ${tableName}")
    assertEquals([["A", "3"], ["B", "2"], ["C", "1"]], r.collect { [it.s, it.count] })

    r = topk("select approx_top_k(s, i, 3, 10) from ${tableName}")
    assertEquals([["A", "1", "3"], ["B", "2", "2"], ["C", "3", "1"]], r.collect { [it.s, it.i, it.count] })

    // constant keys at any position
    r = topk("select approx_top_k(s, 'x', 3, 10) from ${tableName}")
    assertEquals([["A", "x", "3"], ["B", "x", "2"], ["C", "x", "1"]], r.collect { [it.s, it.col_1, it.count] })

    r = topk("select approx_top_k('x', s, 2, 10) from ${tableName}")
    assertEquals([["x", "A", "3"], ["x", "B", "2"]], r.collect { [it.col_0, it.s, it.count] })

    r = topk("select approx_top_k(1, i, 3, 10) from ${tableName}")
    assertEquals([["1", "1", "3"], ["1", "2", "2"], ["1", "3", "1"]], r.collect { [it.col_0, it.i, it.count] })

    // computed keys and subquery aliases
    r = topk("select approx_top_k(lower(s), 3, 10) from ${tableName}")
    assertEquals([["a", "3"], ["b", "2"], ["c", "1"]], r.collect { [it["lower(s)"], it.count] })

    r = topk("select approx_top_k(lower(s), i, 3, 10) from ${tableName}")
    assertEquals([["a", "1", "3"], ["b", "2", "2"], ["c", "3", "1"]],
            r.collect { [it["lower(s)"], it.i, it.count] })

    r = topk("select approx_top_k(x, i, 3, 10) from (select concat(s, '_') x, i from ${tableName}) t")
    assertEquals([["A_", "1", "3"], ["B_", "2", "2"], ["C_", "3", "1"]], r.collect { [it.x, it.i, it.count] })

    // integer parameters wider than INT
    r = topk("select approx_top_k(s, cast(2 as bigint), cast(10 as bigint)) from ${tableName}")
    assertEquals([["A", "3"], ["B", "2"]], r.collect { [it.s, it.count] })

    // approx_top_sum: the last key is the value to sum
    r = topk("select approx_top_sum(lower(s), i, 3, 10) from ${tableName}")
    assertEquals(["b", "2", "4"], [r[0]["lower(s)"], r[0].i, r[0].sum])
    assertEquals([["a", "1", "3"], ["c", "3", "3"]] as Set,
            r.drop(1).collect { [it["lower(s)"], it.i, it.sum] } as Set)

    r = topk("select approx_top_sum('x', s, i, 3, 10) from ${tableName}")
    assertEquals(["x", "x", "x"], r.collect { it.col_0 })
    assertEquals(["4", "3", "3"], r.collect { it.sum })

    test {
        sql "select approx_top_k(s, 0, 10) from ${tableName}"
        exception "The parameter cannot be less than or equal to 0"
    }

    // group by: many pipeline tasks merge the states of one function object
    sql "set parallel_pipeline_task_num = 16"
    for (int round = 0; round < 20; round++) {
        def rows = sql """
            select id % 4, approx_top_k(s, 3, 10), approx_top_k(lower(s), 'x', 3, 10),
                   approx_top_sum(s, i, 3, 10)
            from ${tableName} group by id % 4 order by 1
        """
        assertEquals(4, rows.size())
    }
}
