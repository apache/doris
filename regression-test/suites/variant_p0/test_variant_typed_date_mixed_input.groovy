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

import org.apache.doris.regression.action.ProfileAction

suite("test_variant_typed_date_mixed_input", "nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "set group_commit = 'off_mode'"
        def debugPointsEnabled = getFeConfig("enable_debug_points").toBoolean()
        if (debugPointsEnabled) {
            sql "set debug_variant_enable_doc_mode = false"
        }
        sql "set time_zone = '+00:00'"
        sql "set enable_sql_cache = false"
        sql "set enable_profile = true"
        sql "set profile_level = 2"

        def layouts = debugPointsEnabled ? [false, true] : [false]
        layouts.each { typedToSparse ->
            def tableName = "variant_typed_date_mixed_input"
            sql "drop table if exists ${tableName}"
            if (debugPointsEnabled) {
                sql "set debug_variant_enable_typed_paths_to_sparse = ${typedToSparse}"
            }
            sql """
                CREATE TABLE ${tableName} (
                    id INT,
                    v VARIANT<'d': DATEV2, 'dt': DATETIMEV2(3),
                              'ip4': IPV4, 'ip6': IPV6, 'a': ARRAY<DATETIMEV2(3)>,
                              'n': BIGINT, 's': STRING, 'sa': ARRAY<STRING>, 'ia': ARRAY<BIGINT>,
                        PROPERTIES("variant_max_subcolumns_count" = "1")>
                ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
            """
            if (debugPointsEnabled) {
                sql "set debug_variant_enable_typed_paths_to_sparse = false"
            }

            def numbers = /{"hot":1,"d":20240229.0,"dt":20240229123456,"ip4":2130706433,"ip6":1,"a":[20240229123456],"n":9007199254740993,"s":9007199254740993,"sa":[2,null,"null"],"ia":[1,[2],3]}/
            def strings = /{"hot":1,"d":"2024-02-29","dt":"2024-02-29 12:34:56","ip4":"127.0.0.1","ip6":"::1","a":["2024-02-29 12:34:56","bad"],"n":1.5e0,"s":"12","sa":["abc",null,"null"],"ia":[4,null,6]}/
            sql "insert into ${tableName} values (1, parse_to_variant('${numbers}'))"
            sql "insert into ${tableName} values (2, parse_to_variant('${strings}'))"
            sql """
                insert into ${tableName} values
                    (3, parse_to_variant('${numbers}')), (4, parse_to_variant('${strings}')),
                    (5, parse_to_variant('${strings}')), (6, parse_to_variant('${numbers}')),
                    (7, parse_to_variant('{"hot":1}'))
            """

            def layoutToken = "variant_typed_layout_${UUID.randomUUID()}"
            assertEquals([[9007199254740993L]], sql("""
                SELECT /* ${layoutToken} */ CAST(v['n'] AS BIGINT) FROM ${tableName} WHERE id = 3
            """))
            def sparseCounter = "VariantScanSparseColumnTimer"
            def profile = new ProfileAction(context).getProfileBySql(layoutToken, [sparseCounter])
            def sparseTimes = (profile =~ /VariantScanSparseColumnTimer:[ \t]*([^\r\n]+)/).collect { it[1] }
            assertFalse(sparseTimes.isEmpty(), profile)
            assertEquals(typedToSparse, sparseTimes.any { (it =~ /[1-9]/).find() }, sparseTimes.toString())

            def date = "2024-02-29"
            def datetime = "2024-02-29 12:34:56.000"
            def expected = (1..6).collect { id ->
                def stringInput = id in [2, 4, 5]
                [id, date, datetime, stringInput ? "127.0.0.1" : null,
                 stringInput ? "::1" : null, stringInput ? 2 : 1, datetime, null,
                 stringInput ? 1L : 9007199254740993L,
                 stringInput ? "12" : "9007199254740993", stringInput ? "abc" : "2"]
            }
            expected.add([7, null, null, null, null, null, null, null, null, null, null])
            assertEquals(expected, sql("""
                SELECT id, CAST(CAST(v['d'] AS DATEV2) AS STRING),
                    CAST(CAST(v['dt'] AS DATETIMEV2(3)) AS STRING),
                    CAST(CAST(v['ip4'] AS IPV4) AS STRING), CAST(CAST(v['ip6'] AS IPV6) AS STRING),
                    CAST(size(CAST(v['a'] AS ARRAY<DATETIMEV2(3)>)) AS INT),
                    CAST(element_at(CAST(v['a'] AS ARRAY<DATETIMEV2(3)>), 1) AS STRING),
                    CAST(element_at(CAST(v['a'] AS ARRAY<DATETIMEV2(3)>), 2) AS STRING),
                    CAST(v['n'] AS BIGINT), CAST(v['s'] AS STRING),
                    element_at(CAST(v['sa'] AS ARRAY<STRING>), 1)
                FROM ${tableName} ORDER BY id
            """))
            def arrays = sql("SELECT id, CAST(v AS STRING) FROM ${tableName} WHERE id <= 4 ORDER BY id").collect { row ->
                def doc = parseJson(row[1])
                [row[0], doc.ia, doc.sa]
            }
            assertEquals([
                [1, [1, null, 3], ["2", null, "null"]],
                [2, [4, null, 6], ["abc", null, "null"]],
                [3, [1, null, 3], ["2", null, "null"]],
                [4, [4, null, 6], ["abc", null, "null"]],
            ], arrays)
            test {
                sql """SELECT CAST(parse_to_variant(CAST(id AS STRING)) AS IPV4)
                    FROM ${tableName} WHERE id = 1"""
                exception "not support  NonStrictMode: from BIGINT cast to IPv4"
            }
            sql "drop table ${tableName}"
        }
    }
}
