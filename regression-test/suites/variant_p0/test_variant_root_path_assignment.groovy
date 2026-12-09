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

suite("test_variant_root_path_assignment", "p0,nonConcurrent") {
    sql "set group_commit='off_mode'"
    sql "set enable_sql_cache=false"
    sql "set enable_query_cache=false"
    sql "set debug_variant_enable_nested_group=false"
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "drop table if exists variant_root_path_assignment"
        sql """
            create table variant_root_path_assignment (
                id int, v variant<properties("variant_max_subcolumns_count"="0")>
            ) duplicate key(id) distributed by hash(id) buckets 1
            properties("replication_num"="1", "disable_auto_compaction"="true")
        """
        sql """INSERT INTO variant_root_path_assignment VALUES
(53, parse_to_variant('{"x":{"UPPER":[false],"b":{"c":{"c":1}}}}')),
(30, parse_to_variant('{"x":{"UPPER":{"c":1.25,"d":{"e":"value"},"f":{"d":1,"f":1,"g":"value"}},"g":"value"}}')),
(49, parse_to_variant('{"x":{"UPPER":{"h":["value"],"c":{"g":1,"f":"value"}},"b":{"d":"value","f":{"b":"value","c":1},"h":{"h":true,"d":true}}}}')),
(43, parse_to_variant('{"x":1.25}'))"""
        def decode = { rows -> rows.collect { row ->
            [row[0], new groovy.json.JsonSlurper().parseText(row[1])]
        } }
        def expected = decode(sql("select id, cast(v as json) from variant_root_path_assignment order by id")).collect { row -> [row[0], row[1].x] }
        assertEquals(4, expected.size())
        assertEquals(expected, decode(sql("select id, v['x'] from variant_root_path_assignment order by id")))
        sql "drop table variant_root_path_assignment"
    }
}
