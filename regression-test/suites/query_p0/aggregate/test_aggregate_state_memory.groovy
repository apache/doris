/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

suite("test_aggregate_state_memory") {
    order_qt_collect_set_and_list """
        SELECT g, array_sort(collect_set(s)), array_sort(collect_list(s)),
               array_sort(collect_list(s, 2))
        FROM (
            SELECT 1 AS g, 'repeated' AS s UNION ALL
            SELECT 1, 'repeated' UNION ALL
            SELECT 2, 'single'
        ) t GROUP BY g ORDER BY g
    """

    order_qt_array_agg """
        SELECT g, array_sort(array_agg(v))
        FROM (
            SELECT 1 AS g, 7 AS v UNION ALL
            SELECT 1, 8 UNION ALL
            SELECT 2, 9
        ) t GROUP BY g ORDER BY g
    """

    order_qt_map_agg """
        SELECT g, m['a'], m['b'] FROM (
            SELECT g, map_agg(k, v) AS m FROM (
                SELECT 1 AS g, 'a' AS k, 7 AS v UNION ALL
                SELECT 1, 'b', 8 UNION ALL
                SELECT 2, 'a', 9
            ) t GROUP BY g
        ) x ORDER BY g
    """

    qt_group_concat_distinct """
        SELECT group_concat(DISTINCT s ORDER BY n)
        FROM (
            SELECT 'b' AS s, 2 AS n UNION ALL
            SELECT 'a', 1 UNION ALL
            SELECT 'b', 2
        ) t
    """
}
