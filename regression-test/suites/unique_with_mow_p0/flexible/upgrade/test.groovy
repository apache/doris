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

suite('test_flexible_partial_update_upgrade', 'p0,restart_fe') {

    def verifyPersisted = { tableName ->
        check_sqls_result_equal(
            "select k,v1,v2,v3,v4,v5 from ${tableName} order by k",
            """select 0 as k, 0 as v1, 0 as v2, 0 as v3, 0 as v4, 0 as v5
                union all select 1, 999, 111, 999, 1, 999
                union all select 2, 888, 20, 888, 222, 888
                union all select 3, 10, 10, 10, 10, 10
                union all select 4, 12, 12, 12, 12, 12
                union all select 7, 7, 7, 7, 7, 7
                union all select 8, 8, 8, 8, 8, 8
                union all select 9, 9, 9, 9, 9, 9
                union all select 20, 555, 9876, 555, 1234, 555
                union all select 30, 11, 11, 11, 11, 11 order by k""")
        def persistedSchema = sql "show create table ${tableName}"
        assertTrue(persistedSchema.toString().contains('"enable_unique_key_skip_bitmap_column" = "true"'))
    }

    for (def use_row_store : [false, true]) {
        logger.info("current params: use_row_store: ${use_row_store}")
        def tableName = "test_f_upgrade_${use_row_store}"
        // Only a completed mutation stage has inserted key 30.
        // A load-only source still needs every target-version write and its golden checks.
        if (!sql("select k from ${tableName} where k = 30").isEmpty()) {
            verifyPersisted(tableName)
            if (context.config.withOutLoadData) {
                continue
            }
            // load.groovy prepared a fresh table for the full write sequence.
            tableName = "${tableName}_replay"
        }
        sql """alter table ${tableName} enable feature "UPDATE_FLEXIBLE_COLUMNS"; """
        def show_res = sql "show create table ${tableName}"
        assertTrue(show_res.toString().contains('"enable_unique_key_skip_bitmap_column" = "true"'))
        qt_sql "select k,v1,v2,v3,v4,v5 from ${tableName} order by k;"

        streamLoad {
            table "${tableName}"
            set 'format', 'json'
            set 'read_json_by_line', 'true'
            set 'strict_mode', 'false'
            set 'unique_key_update_mode', 'UPDATE_FLEXIBLE_COLUMNS'
            file "test1.json"
            time 20000
        }
        qt_sql "select k,v1,v2,v3,v4,v5,BITMAP_TO_STRING(__DORIS_SKIP_BITMAP_COL__) from ${tableName} order by k;"

        sql "set enable_unique_key_partial_update=true;"
        sql "set enable_insert_strict=false;"
        sql "sync;"
        sql "insert into ${tableName}(k,v1,v3,v5) values(1,999,999,999),(2,888,888,888),(5,777,777,777),(20,555,555,555);"
        sql "set enable_unique_key_partial_update=false;"
        sql "set enable_insert_strict=true;"
        sql "sync;"
        qt_sql "select k,v1,v2,v3,v4,v5 from ${tableName} order by k;"

        sql "delete from ${tableName} where k>=3 and k<=6;"
        qt_sql "select k,v1,v2,v3,v4,v5 from ${tableName} order by k;"

        sql "insert into ${tableName} values(3,10,10,10,10,10),(30,11,11,11,11,11),(4,12,12,12,12,12);"
        qt_sql "select k,v1,v2,v3,v4,v5 from ${tableName} order by k;"
    }
}