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

suite("test_lambda_non_scalar_functions") {
    def windowQueries = [
        "SELECT array_map(x -> row_number() OVER (ORDER BY x), [1, 2])",
        "SELECT array_filter(x -> row_number() OVER (ORDER BY x) > 0, [1, 2])",
        "SELECT array_exists(x -> row_number() OVER (ORDER BY x) > 0, [1, 2])",
        "SELECT array_sort((x, y) -> row_number() OVER (ORDER BY x) - row_number() OVER (ORDER BY y), [2, 1])"
    ]
    windowQueries.each { query ->
        test {
            sql "EXPLAIN ${query}"
            exception "Window functions are not supported in lambda expressions"
        }
    }

    def aggregateQueries = [
        "SELECT array_map(x -> sum(x), [1, 2])",
        "SELECT array_filter(x -> sum(x) > 0, [1, 2])",
        "SELECT array_exists(x -> count(*) > 0, [1, 2])"
    ]
    aggregateQueries.each { query ->
        test {
            sql "EXPLAIN ${query}"
            exception "Aggregate functions are not supported in lambda expressions"
        }
    }

    // The array input is evaluated outside the lambda.
    def results = sql """
        SELECT array_sum(array_map(x -> abs(x) + 1, array_agg(k)))
        FROM (SELECT -1 AS k UNION ALL SELECT 2) t
    """
    assertEquals(5, results[0][0])
    explain {
        sql "SELECT array_map(x -> x + 1, array_agg(k) OVER ()) FROM (SELECT 1 AS k UNION ALL SELECT 2) t"
        contains "PLAN FRAGMENT"
    }
}
