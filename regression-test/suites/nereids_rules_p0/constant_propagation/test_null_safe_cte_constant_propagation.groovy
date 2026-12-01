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

suite("test_null_safe_cte_constant_propagation") {
    sql "SET enable_cte_materialize = true"
    sql "SET inline_cte_referenced_threshold = 1"

    // The extra reference materializes k while b is inlined.
    def ctes = """
        WITH s AS (
            SELECT id, NULL AS r FROM (SELECT 1 AS id UNION ALL SELECT 2) t
        ),
        k AS (SELECT id, r FROM s),
        b AS (
            SELECT id, NULL AS r FROM (SELECT 1 AS id UNION ALL SELECT 2) t
        ),
        unused AS (SELECT id FROM k)
    """

    order_qt_null_safe_equality """
        ${ctes}
        SELECT a.id FROM k a JOIN b ON b.id = a.id AND b.r <=> a.r
    """

    order_qt_ordinary_equality """
        ${ctes}
        SELECT a.id FROM k a JOIN b ON b.id = a.id AND b.r = a.r
    """
}
