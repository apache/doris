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

suite("test_array_agg_collect_list") {
    order_qt_small_string_groups """
        SELECT g, array_sort(array_agg(s)), array_sort(collect_list(s)),
               array_sort(collect_list(s, 2))
        FROM (
            SELECT 1 AS g, 'repeated' AS s UNION ALL
            SELECT 1, 'repeated' UNION ALL
            SELECT 1, 'repeated' UNION ALL
            SELECT 2, '' UNION ALL
            SELECT 2, NULL
        ) t GROUP BY g ORDER BY g
    """

    order_qt_small_numeric_groups """
        SELECT g, array_sort(array_agg(v)), array_sort(collect_list(v))
        FROM (
            SELECT 1 AS g, CAST(7 AS BIGINT) AS v UNION ALL
            SELECT 1, 8 UNION ALL
            SELECT 1, NULL UNION ALL
            SELECT 2, 9
        ) t GROUP BY g ORDER BY g
    """
}
