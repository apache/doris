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

suite("test_variant_v2_year_zero_date", "p0,nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "DROP TABLE IF EXISTS test_variant_v2_year_zero_date"
        sql """
            CREATE TABLE test_variant_v2_year_zero_date (
                id INT,
                v VARIANT<'d': DATE, 'a': ARRAY<DATE>, PROPERTIES ("variant_enable_doc_mode" = "false")>
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
        """
        sql """
            INSERT INTO test_variant_v2_year_zero_date VALUES
                (1, JSON_PARSE('{"d":"0000-01-01","a":["0000-01-01"]}')),
                (2, JSON_PARSE('{"d":"0000-02-28","a":["0000-02-28",null,"0000-03-01","1970-01-01"]}')),
                (3, JSON_PARSE('{"d":"0000-12-31","a":["0000-12-31","0001-01-01"]}')),
                (4, JSON_PARSE('{"d":"1970-01-01","a":["1970-01-01"]}'))
        """
        qt_typed_date_paths """
            SELECT id, v, CAST(CAST(v['d'] AS DATE) AS STRING),
                   CAST(v['a'] AS ARRAY<DATE>)
            FROM test_variant_v2_year_zero_date
            ORDER BY id
        """

        // Read the same typed document into two segments. Only the second has a non-DATEV2 day.
        sql "DROP TABLE IF EXISTS test_variant_v2_year_zero_groups"
        sql """
            CREATE TABLE test_variant_v2_year_zero_groups (
                id INT, v VARIANT<PROPERTIES ("variant_enable_doc_mode" = "false")>
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
        """
        sql """
            INSERT INTO test_variant_v2_year_zero_groups
            SELECT id, v FROM test_variant_v2_year_zero_date WHERE id = 2
        """
        sql """
            INSERT INTO test_variant_v2_year_zero_groups
            SELECT id, v FROM test_variant_v2_year_zero_date WHERE id = 2
            UNION ALL SELECT 3, JSON_PARSE('{"d":"0000-02-29"}')
        """
        qt_group_year_zero """
            SELECT v, COUNT(*) FROM test_variant_v2_year_zero_groups
            GROUP BY v ORDER BY MIN(id)
        """
    }
}
