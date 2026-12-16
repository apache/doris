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

suite("test_array_sort_types") {
    qt_no_nulls """
        SELECT number, array_sort(a), array_reverse_sort(a)
        FROM (
            SELECT number, array(concat('a', cast(number as string)), 'a', '', 'a1', 'A') AS a
            FROM numbers("number" = "3")
        ) t ORDER BY number
    """

    qt_mixed """
        SELECT number, a, array_sort(a), array_reverse_sort(a)
        FROM (
            SELECT number, CASE number
                WHEN 0 THEN []
                WHEN 1 THEN [NULL, NULL]
                WHEN 2 THEN ['abc', NULL, '', 'ab', NULL, 'abc']
                WHEN 3 THEN ['b', 'a', 'B']
                WHEN 4 THEN [NULL]
                WHEN 5 THEN ['only']
                ELSE NULL END AS a
            FROM numbers("number" = "7")
        ) t ORDER BY number
    """

    qt_date_time """
        SELECT number, array_sort(d), array_reverse_sort(d), array_sort(dt), array_reverse_sort(dt)
        FROM (
            SELECT number,
                   array(cast('2024-01-02' AS DATE), NULL,
                         cast(concat('2024-01-0', number) AS DATE)) AS d,
                   array(cast('2024-01-01 00:00:00.000002' AS DATETIME(6)), NULL,
                         cast(concat('2024-01-01 00:00:00.00000', number) AS DATETIME(6))) AS dt
            FROM numbers("number" = "4") WHERE number > 0
        ) t ORDER BY number
    """

    qt_ip_uuid """
        SELECT number, array_sort(v4), array_reverse_sort(v6), array_sort(u), array_reverse_sort(u)
        FROM (
            SELECT number,
                   array(cast('255.255.255.255' AS IPV4), cast(concat('0.0.0.', number) AS IPV4)) AS v4,
                   array(cast(concat('::', number) AS IPV6), NULL, cast('ffff::' AS IPV6)) AS v6,
                   array(cast('80000000000000000000000000000000' AS UUID), NULL,
                         cast(md5(cast(number AS STRING)) AS UUID)) AS u
            FROM numbers("number" = "5")
        ) t ORDER BY number
    """

    qt_nested """
        SELECT number, array_sort(a), array_reverse_sort(a)
        FROM (
            SELECT number, array(array(number), NULL, array(1), array(1, 2)) AS a
            FROM numbers("number" = "3")
        ) t ORDER BY number
    """
}
