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

suite("test_lambda_subquery_rejected") {
    def dependentIn = [
        "SELECT array_exists(x -> x IN (SELECT 1), [1, 2])",
        "SELECT array_exists(x -> x NOT IN (SELECT 1), [1, 2])",
        "SELECT array_filter(x -> x IN (SELECT 'evil.com'), ['evil.com', 'ok.com'])",
        "SELECT array_filter(x -> abs(x) IN (SELECT 1), [1, 2])",
        "SELECT array_map(x -> array_map(y -> x IN (SELECT 1), [1]), [1])",
        "SELECT array_map(x -> array_sum(array_map(y -> x + y, [1])) IN (SELECT 1), [1, 2])",
        "SELECT 1 WHERE array_exists(x -> x IN (SELECT 1), [1, 2])"
    ]
    dependentIn.each { query ->
        test {
            sql query
            exception "IN subqueries cannot compare lambda arguments"
        }
    }

    def correlated = [
        "SELECT array_exists(x -> EXISTS (SELECT 1 WHERE x = 1), [1, 2])",
        "SELECT array_exists(x -> NOT EXISTS (SELECT 1 WHERE x = 1), [1, 2])",
        "SELECT array_map(x -> (SELECT x), [1, 2])",
        "SELECT array_map(x -> (SELECT 1 WHERE t.s > 0), a) FROM (SELECT 1 AS s, [1, 2] AS a) t",
        "SELECT array_map(x -> array_map(y -> (SELECT x), [1]), [1])",
        "SELECT array_filter(x -> 1 IN (SELECT x), [1, 2])",
        "SELECT map_filter((k, v) -> EXISTS (SELECT 1 WHERE k = v), map(1, 2))"
    ]
    correlated.each { query ->
        test {
            sql query
            exception "Correlated subqueries are not supported in lambda expressions"
        }
    }

    // Independent subqueries are evaluated by the enclosing query.
    qt_map "SELECT map_filter((k, v) -> EXISTS (SELECT 1), map(1, 2))"
    qt_scalar "SELECT array_map(x -> (SELECT 1), [1, 2])"
    qt_exists "SELECT array_filter(x -> EXISTS (SELECT 1), [1, 2])"
    qt_not_exists "SELECT array_filter(x -> NOT EXISTS (SELECT 1 WHERE false), [1, 2])"
    qt_false "SELECT array_filter(x -> EXISTS (SELECT 1 WHERE false), [1, 2])"
    qt_empty "SELECT array_map(x -> (SELECT 1 WHERE false), [1, 2])"
    qt_shadow "SELECT array_map(x -> (SELECT x FROM (SELECT 3 AS x) t), [1, 2])"
    qt_agg "SELECT array_map(x -> x + (SELECT max(k) FROM (SELECT 2 k UNION ALL SELECT 5) t), [1, 2])"
    qt_constant_in "SELECT array_filter(x -> 1 IN (SELECT 1), [1, 2])"
    // A nested lambda may bind its own parameters without capturing x.
    qt_independent_in "SELECT array_map(x -> array_sum(array_map(y -> y, [1])) IN (SELECT 1), [1, 2])"
    qt_nested "SELECT array_map(x -> array_map(y -> y + (SELECT 2), [1]), [1, 2])"
    qt_inner_input "SELECT array_map(x -> array_map(y -> y, (SELECT [1])), [1, 2])"
    qt_concat "SELECT array_map(x -> concat(x, (SELECT 'suffix')), ['a', 'b'])"

    // A subquery outside the body may still supply the array or contain a lambda.
    explain {
        sql "SELECT array_map(x -> x + 1, (SELECT [1, 2]))"
        contains "PLAN FRAGMENT"
    }
    explain {
        sql "SELECT array_filter(x -> x IN (1, 2), (SELECT [1, 2, 3]))"
        contains "PLAN FRAGMENT"
    }
    explain {
        sql "SELECT (SELECT array_map(x -> x + 1, [1, 2]))"
        contains "PLAN FRAGMENT"
    }
}
