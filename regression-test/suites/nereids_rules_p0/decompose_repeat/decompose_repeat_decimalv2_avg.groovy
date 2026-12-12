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

suite("decompose_repeat_decimalv2_avg") {
    sql "set agg_phase=1"
    sql "set parallel_pipeline_task_num=1"

    // The negative row cancels the first positive row in the subtotal. Grouping by c first
    // puts all eleven positive rows in one partial sum, which saturates before the merge.
    def groups = """
        FROM (
            SELECT number DIV 100 AS a, number DIV 50 AS b, IF(number = 0, 2, 1) AS c,
                   CAST(IF(number = 0, -900000000000000000, 900000000000000000) AS DECIMALV2(27,9)) AS v
            FROM numbers("number" = "12")
        ) t
        GROUP BY ROLLUP(a, b, c)
    """
    def legacyAvg = "SELECT a, b, c, AVG(v) $groups"
    order_qt_subtotal "$legacyAvg HAVING GROUPING_ID(a, b, c) = 1"
    explain {
        sql legacyAvg
        contains "VREPEAT_NODE"
        notContains "avg_combine"
    }
    explain {
        sql "SELECT a, b, c, AVG(CAST(v AS DECIMALV3(27,9))) $groups"
        contains "avg_combine"
        contains "avg_merge"
        contains "avg_finalize"
    }
}
