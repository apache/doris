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

suite("test_lambda_subquery_scope") {
    // The outer s.v is visible only for detecting captures. Here s is a local STRUCT.
    order_qt_local_field """
        SELECT array_map(x -> (SELECT s.v FROM (SELECT named_struct('v', 3) AS s) q), [1, 2])
        FROM (SELECT 9 AS v) s
    """

    // A table alias in the subquery still takes precedence over a local field.
    order_qt_local_qualifier """
        SELECT array_map(x -> (SELECT s.v FROM (SELECT named_struct('v', 3) AS s, 5 AS v) s), [1, 2])
        FROM (SELECT 9 AS v) s
    """

    test {
        sql """
            SELECT array_map(x -> (SELECT s.v FROM (SELECT 3 AS k) q), [1, 2])
            FROM (SELECT 9 AS v) s
        """
        exception "Correlated subqueries are not supported in lambda expressions"
    }
}
