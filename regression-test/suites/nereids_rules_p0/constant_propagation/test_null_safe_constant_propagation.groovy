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

suite("test_null_safe_constant_propagation") {
    // b.r is uniformly NULL, so the conjunction lets constant propagation infer NULL for a.r.
    def joinInputs = """
        FROM (
            SELECT 1 AS id, CAST(NULL AS INT) AS r
            UNION ALL
            SELECT 2, 7
        ) a
        JOIN (SELECT 1 AS id, CAST(NULL AS INT) AS r) b ON a.id = b.id
    """

    order_qt_null_safe_equality "SELECT a.id ${joinInputs} AND a.r <=> b.r"
    order_qt_ordinary_equality "SELECT a.id ${joinInputs} AND a.r = b.r"
}
