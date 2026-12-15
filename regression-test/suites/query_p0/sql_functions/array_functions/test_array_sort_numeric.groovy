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

suite("test_array_sort_numeric") {
    qt_mixed """
        SELECT number, a, array_sort(a), array_reverse_sort(a)
        FROM (
            SELECT number, CASE number
                WHEN 0 THEN []
                WHEN 1 THEN [NULL, NULL]
                WHEN 2 THEN [3, NULL, -1, 0, NULL, 3]
                WHEN 3 THEN [9]
                WHEN 4 THEN [NULL]
                WHEN 5 THEN [2, -1, 2]
                WHEN 6 THEN [NULL, 5, NULL, 0]
                ELSE NULL END AS a
            FROM numbers("number" = "8")
        ) t ORDER BY number
    """

    qt_numeric """
        SELECT number, array_sort(a), array_reverse_sort(a),
               array_sort(cast(a AS ARRAY<DECIMAL(20, 3)>)),
               array_reverse_sort(cast(a AS ARRAY<LARGEINT>))
        FROM (
            SELECT number, array(number, -number, 2, -3, number) AS a
            FROM numbers("number" = "4")
        ) t ORDER BY number
    """

    qt_float """
        SELECT number, array_sort(a), array_reverse_sort(a)
        FROM (
            SELECT number, array(cast('NaN' AS DOUBLE), cast(number AS DOUBLE), NULL,
                                 cast('-Infinity' AS DOUBLE), cast('Infinity' AS DOUBLE)) AS a
            FROM numbers("number" = "2")
        ) t ORDER BY number
    """
}
