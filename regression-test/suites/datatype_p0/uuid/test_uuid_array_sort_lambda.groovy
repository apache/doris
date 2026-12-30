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

suite("test_uuid_array_sort_lambda", "p0") {
    def first = "CAST('00000000-0000-0000-0000-000000000001' AS UUID)"
    def second = "CAST('00000000-0000-0000-0000-000000000002' AS UUID)"
    def comparator = "(a, b) -> CASE WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END"

    // The comparator form must accept the same UUID array as the two controls.
    order_qt_lambda_ascending "SELECT array_sort(${comparator}, ARRAY(${second}, ${first}))"
    order_qt_default_sort "SELECT array_sort(ARRAY(${second}, ${first}))"
    order_qt_sortby "SELECT array_sortby(x -> x, ARRAY(${second}, ${first}))"

    order_qt_lambda_descending """SELECT array_sort(
        (a, b) -> CASE WHEN a > b THEN -1 WHEN a < b THEN 1 ELSE 0 END,
        ARRAY(${first}, ${second}))"""
    order_qt_nulls_and_duplicates """SELECT array_sort(
        (a, b) -> CASE WHEN a IS NULL AND b IS NULL THEN 0
                      WHEN a IS NULL THEN -1 WHEN b IS NULL THEN 1
                      WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END,
        ARRAY(${second}, NULL, ${first}, ${second}, NULL))"""
    order_qt_empty "SELECT array_sort(${comparator}, CAST([] AS ARRAY<UUID>))"
    order_qt_null_array "SELECT array_sort(${comparator}, CAST(NULL AS ARRAY<UUID>))"

    order_qt_column_arrays """SELECT id, array_sort(${comparator}, items)
        FROM (SELECT 1 AS id, ARRAY(${second}, ${first}) AS items
              UNION ALL SELECT 2, CAST([] AS ARRAY<UUID>)) t"""
}
