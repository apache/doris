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

suite("test_variant_subpath_alias_comparison", "p0,nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "DROP TABLE IF EXISTS variant_subpath_alias_comparison"
        sql """
            CREATE TABLE variant_subpath_alias_comparison (id INT, v VARIANT)
            DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 3
            PROPERTIES("replication_num" = "1")
        """
        sql """INSERT INTO variant_subpath_alias_comparison VALUES
            (1, json_parse('{"a":1}')), (2, json_parse('{"a":2}')), (3, json_parse('{"b":1}')), (4, NULL),
            (5, json_parse('2')), (6, json_parse('"2"')), (7, json_parse('"2.0000001"')),
            (8, json_parse('"abc"')), (9, json_parse('"999999999999999999999999999999"')),
            (10, json_parse('[2]'))
        """

        order_qt_direct "SELECT id FROM variant_subpath_alias_comparison WHERE v['a'] = 1"
        order_qt_alias """SELECT id
            FROM (SELECT id, v['a'] AS x FROM variant_subpath_alias_comparison) t
            WHERE x = 1
        """
        order_qt_nested_alias """SELECT id FROM (
            SELECT id, x AS y FROM (SELECT id, v['a'] AS x FROM variant_subpath_alias_comparison) t
            ) u WHERE 1 = y
        """
        order_qt_alias_after_limit """SELECT id FROM (
            SELECT id, v['a'] AS x FROM variant_subpath_alias_comparison ORDER BY id LIMIT 2
            ) t WHERE x > 1
        """
        order_qt_cte_alias """WITH paths AS (SELECT id, v['a'] AS x FROM variant_subpath_alias_comparison)
            SELECT id FROM paths WHERE x = 1
        """

        // The mixed comparison uses VARIANT casts, including for JSON strings, objects and arrays.
        qt_root_comparison """
            SELECT id, v = 2, v > 2, 2 < v, v <=> 2
            FROM variant_subpath_alias_comparison ORDER BY id
        """
        qt_root_alias_filter """
            SELECT id FROM (SELECT id, v AS x FROM variant_subpath_alias_comparison) t
            WHERE x = 2 ORDER BY id
        """
        test {
            sql """SELECT id FROM (SELECT id, v['a'] AS x, v['b'] AS y FROM variant_subpath_alias_comparison) t
                WHERE x > y
            """
            exception "Variant does not support ordering/comparison"
        }
    }
}
