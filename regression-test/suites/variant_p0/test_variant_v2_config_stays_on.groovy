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

// Once set, enable_variant_v2 must stay true: a VARIANT column of serialize type V2 is created only while it is
// true, and only the V2 execution reads and writes it. While the config is false, BE refuses to read such a
// column, and FE refuses to write it, to alter its table or to create a materialized view on it; a table with V1
// columns only executes as V1.
suite("test_variant_v2_config_stays_on", "p0,nonConcurrent") {
    def v1 = "variant_config_stays_on_v1"
    def v2 = "variant_config_stays_on_v2"
    def props = """DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "variant_escape_dots_in_keys"="false")"""
    def error = "requires enable_variant_v2=true"
    sql "SET group_commit = 'off_mode'"
    sql "SET enable_sql_cache = false"
    sql "SET debug_variant_enable_nested_group = false"
    def dropAll = { [v1, v2].each { sql "DROP TABLE IF EXISTS ${it}" } }

    dropAll()
    try {
        setFeConfigTemporary([enable_variant_v2: true]) {
            sql "CREATE TABLE ${v2}(id INT, v VARIANT) ${props}"
            sql """INSERT INTO ${v2} VALUES (1, parse_to_variant('{"a":1}'))"""
        }
        setFeConfigTemporary([enable_variant_v2: false]) {
            sql "CREATE TABLE ${v1}(id INT, v VARIANT) ${props}"
            sql """INSERT INTO ${v1} VALUES (1, '{"a":1}')"""
            assertEquals([[1, 1]], sql("SELECT id, CAST(v['a'] AS INT) FROM ${v1}"))

            // BE reads the V2 column as V2 only, so a V1 read fails
            for (String query : ["SELECT v FROM ${v2}",
                                 "SELECT v['a'] FROM ${v2}",
                                 "SELECT t2.v FROM ${v1} t1 JOIN ${v2} t2 ON t1.id = t2.id"]) {
                test {
                    sql query
                    exception "requires V2 execution"
                }
            }
            assertEquals([[1]], sql("SELECT id FROM ${v2}"))
            for (String statement : ["""INSERT INTO ${v2} VALUES (2, '{"a":2}')""",
                                     "ALTER TABLE ${v2} ADD COLUMN c INT",
                                     "CREATE MATERIALIZED VIEW ${v2}_mv AS SELECT id AS i, element_at(v, 'a') AS w FROM ${v2}"]) {
                test {
                    sql statement
                    exception error
                }
            }
            streamLoad {
                table v2
                set "format", "json"
                set "read_json_by_line", "true"
                set "group_commit", "off_mode"
                inputStream new ByteArrayInputStream('{"id":3,"v":{"a":3}}\n'.getBytes("UTF-8"))
                time 10000
                check { response, ex, start, end ->
                    assertNull(ex)
                    def result = parseJson(response)
                    assertEquals("Fail", result.Status)
                    assertTrue(result.Message.contains(error), response)
                }
            }
        }

        // set again, the config reads and writes both tables as V2
        setFeConfigTemporary([enable_variant_v2: true]) {
            assertEquals([[1, 1]], sql("SELECT id, CAST(v['a'] AS INT) FROM ${v2} ORDER BY id"))
            sql "INSERT INTO ${v1} SELECT id + 10, v FROM ${v2}"
            assertEquals([[1, 1], [11, 1]], sql("SELECT id, CAST(v['a'] AS INT) FROM ${v1} ORDER BY id"))
        }
    } finally {
        dropAll()
    }
}
