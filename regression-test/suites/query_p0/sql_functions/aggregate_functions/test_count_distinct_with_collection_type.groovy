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

suite("test_count_distinct_with_collection_type", "p0") {
    sql "DROP TABLE IF EXISTS test_collection_type"
    sql """CREATE TABLE test_collection_type (
        id INT NULL,
        a ARRAY<STRING> NULL,
        m MAP<STRING, ARRAY<INT>> NULL,
        s STRUCT<f1:INT, f2:ARRAY<INT>> NULL
    ) DUPLICATE KEY(id)
    DISTRIBUTED BY HASH(id) BUCKETS 3
    PROPERTIES ("replication_num" = "1")"""
    sql """INSERT INTO test_collection_type VALUES
        (1, [NULL,'a'], {'k':[1,NULL]}, named_struct('f1',1,'f2',[1,NULL])),
        (1, [NULL,'a'], {'k':[1,NULL]}, named_struct('f1',1,'f2',[1,NULL])),
        (2, ['a',NULL], {'k':[NULL,1]}, named_struct('f1',1,'f2',[NULL,1])),
        (NULL, ['a',NULL], NULL, NULL),
        (2, NULL, NULL, NULL),
        (3, [], NULL, NULL),
        (3, ['0'], NULL, NULL),
        (4, [NULL,'a'], NULL, NULL)"""

    // [] and ['0'] collapse to one value only in the expression. NULL elements keep their position.
    qt_expression "SELECT COUNT(DISTINCT IF(ARRAY_SIZE(a) = 0, ['0'], a)) FROM test_collection_type"
    qt_tuple "SELECT COUNT(DISTINCT a, id), COUNT(DISTINCT a, a, id) FROM test_collection_type"
    qt_multi "SELECT MULTI_DISTINCT_COUNT(a), MULTI_DISTINCT_COUNT(m), MULTI_DISTINCT_COUNT(s) FROM test_collection_type"
    qt_state """SELECT MULTI_DISTINCT_COUNT_MERGE(MULTI_DISTINCT_COUNT_STATE(a)),
                       MULTI_DISTINCT_COUNT_MERGE(MULTI_DISTINCT_COUNT_STATE(m)),
                       MULTI_DISTINCT_COUNT_MERGE(MULTI_DISTINCT_COUNT_STATE(s))
                FROM test_collection_type"""
    // The concatenated characters match, but the element boundaries differ.
    qt_string_boundaries """SELECT MULTI_DISTINCT_COUNT(IF(id = 1, ['ab','c'], ['a','bc']))
                            FROM test_collection_type"""
    def reorderedMaps = """SELECT IF(id = 1, MAP('a',1,'b',2), MAP('b',2,'a',1)) AS m
                           FROM test_collection_type"""
    qt_map_order """SELECT MULTI_DISTINCT_COUNT(m) FROM (${reorderedMaps}) t"""
    qt_map_order_group """SELECT COUNT(*) FROM (SELECT m FROM (${reorderedMaps}) t GROUP BY m) g"""
    qt_foreach """SELECT MULTI_DISTINCT_COUNT_FOREACH(items)
                  FROM (SELECT IF(id = 1, [[1]], [[2], [3]]) AS items FROM test_collection_type) t"""
    qt_window """SELECT id, COUNT(DISTINCT a) OVER (PARTITION BY id) AS n
                 FROM test_collection_type ORDER BY id NULLS FIRST, n"""
    // A frame containing [0], [1] must forget [0] when the next [1] arrives.
    qt_sliding """SELECT number, COUNT(DISTINCT ARRAY(number DIV 2)) OVER (
                         ORDER BY number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
                  FROM numbers("number" = "5") ORDER BY number"""
    qt_empty "SELECT COUNT(DISTINCT s) FROM test_collection_type WHERE id = 3"
    qt_bitmap "SELECT COUNT(DISTINCT TO_BITMAP(id)) FROM test_collection_type WHERE id IS NOT NULL"
    // Preserve the distinct JSON admission rules of the two SQL entry points.
    qt_json "SELECT MULTI_DISTINCT_COUNT(JSON_OBJECT('k', id % 2)) FROM test_collection_type WHERE id IS NOT NULL"
    test {
        sql "SELECT COUNT(DISTINCT JSON_OBJECT('k', id % 2)) FROM test_collection_type"
        exception "COUNT DISTINCT could not process type"
    }

    // Different argument groups allow both the multi-distinct and CTE strategies.
    def counts = """SELECT COUNT(DISTINCT a), COUNT(DISTINCT m), COUNT(DISTINCT s)
                    FROM test_collection_type"""
    sql "SET enable_sql_cache=false"
    for (strategy in [1, 2]) {
        sql "SET multi_distinct_strategy=${strategy}"
        explain {
            sql counts
            contains(strategy == 1 ? "multi_distinct_count" : "CROSS JOIN")
        }
        qt_counts counts
        qt_group """SELECT id, COUNT(DISTINCT a), COUNT(DISTINCT m) FROM test_collection_type
                    GROUP BY id ORDER BY id NULLS FIRST"""
        qt_nested """SELECT COUNT(DISTINCT IF(id = 1, [[1],[2,3]], [[1,2],[3]])),
                            COUNT(DISTINCT IF(id = 1, [1,2], [2,1])) FROM test_collection_type"""
    }
    sql "SET multi_distinct_strategy=0"

    sql "SET agg_phase=4"
    for (newHash in [false, true]) {
        sql "SET enable_new_shuffle_hash_method=${newHash}"
        qt_array "SELECT COUNT(DISTINCT a) FROM test_collection_type"
        qt_zeros """SELECT COUNT(DISTINCT ARRAY(IF(id = 1, CAST('-0.0' AS DOUBLE), CAST('0.0' AS DOUBLE))))
                    FROM test_collection_type"""
    }

    test {
        sql "SELECT COUNT(DISTINCT STRUCT(TO_BITMAP(id))) FROM test_collection_type"
        exception "COUNT DISTINCT could not process type"
    }
    test {
        sql "SELECT MULTI_DISTINCT_COUNT(STRUCT(TO_BITMAP(id))) FROM test_collection_type"
        exception "Can not find the compatibility function signature: multi_distinct_count("
    }
    test {
        sql """SELECT MULTI_DISTINCT_COUNT_FOREACH(items)
               FROM (SELECT ARRAY(STRUCT(TO_BITMAP(id))) AS items FROM test_collection_type) t"""
        exception "Can not find the compatibility function signature: multi_distinct_count_foreach("
    }
}
