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

suite("test_cte_filter_with_lambda") {
    sql "SET enable_cte_materialize = true"
    sql "SET inline_cte_referenced_threshold = 1"

    test {
        sql """
            WITH shared AS (SELECT '1' AS id),
                 f0 AS (SELECT id, array_size(array_map(x -> trim(x), split_by_string('a;b', ';'))) AS c FROM shared),
                 f1 AS (SELECT id FROM shared)
            SELECT count(*) FROM f0, f1 WHERE f0.c > 0
        """

        result([[1L]])
    }

    test {
        sql """
            WITH shared AS (SELECT '1' AS id),
                 f0 AS (SELECT id FROM shared WHERE array_contains(array_map(x -> concat(x, id), ['a', 'b']), 'a1')),
                 f1 AS (SELECT id FROM shared)
            SELECT count(*) FROM f0, f1
        """

        result([[1L]])
    }
}
