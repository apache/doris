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

suite("test_variant_count_distinct", "p0,nonConcurrent") {
    def variantV2Function = "parse_to_variant"
    qt_count_distinct_array_subcolumn """
        SELECT COUNT(DISTINCT v['arr']), multi_distinct_count(v['arr'])
        FROM (
            SELECT ${variantV2Function}('{"arr":[1,2,3]}') v
            UNION ALL
            SELECT ${variantV2Function}('{"arr":[4,5]}')
            UNION ALL
            SELECT ${variantV2Function}('{"arr":[1,2,3]}')
        ) t
    """

    // The 128-row frame fits in 32 MiB. Retaining 41,024 keys across all frames does not.
    qt_sliding_variant_distinct """
        SELECT /*+ SET_VAR(exec_mem_limit=33554432, enable_reserve_memory=false) */
               COUNT(*), SUM(n), MAX(n), SUM(IF(n = LEAST(id + 1, 128), 0, 1))
        FROM (
            SELECT id, COUNT(DISTINCT v['s']) OVER (
                ORDER BY id ROWS BETWEEN 127 PRECEDING AND CURRENT ROW) AS n
            FROM (
                SELECT number AS id, ${variantV2Function}(CONCAT(
                    '{"s":"', REPEAT('a', 2048), CAST(number AS STRING), '"}')) AS v
                FROM numbers("number"="384")
            ) src
        ) win
    """
}
