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

import org.codehaus.groovy.runtime.IOGroovyMethods
import org.awaitility.Awaitility

suite("test_compaction_variant_with_sparse_limit", "nonConcurrent") {
    def backendId_to_backendIP = [:]
    def backendId_to_backendHttpPort = [:]
    getBackendIpHttpPort(backendId_to_backendIP, backendId_to_backendHttpPort);

    // The baseline .out expects V1 JSON-string inserts (including nested array [[[1]]]).
    // Run the legacy V1 assertions with enable_variant_v2=false, then cover V2 count=0 below.
    setFeConfigTemporary([enable_variant_v2: false]) {
    try {
        String backend_id = backendId_to_backendIP.keySet()[0]
        def (code, out, err) = show_be_config(backendId_to_backendIP.get(backend_id), backendId_to_backendHttpPort.get(backend_id))
        logger.info("Show config: code=" + code + ", out=" + out + ", err=" + err)
        assertEquals(code, 0)
        def configList = parseJson(out.trim())
        assert configList instanceof List

        boolean disableAutoCompaction = true
        for (Object ele in (List) configList) {
            assert ele instanceof List<String>
            if (((List<String>) ele)[0] == "disable_auto_compaction") {
                disableAutoCompaction = Boolean.parseBoolean(((List<String>) ele)[2])
            }
        }


        int max_subcolumns_count = Math.floor(Math.random() * 5)
        int max_sparse_column_statistics_size = 2
        if (max_subcolumns_count == 1) {
            max_subcolumns_count = 20
        }
        sql """ set debug_variant_enable_doc_mode = false """
        sql """ set debug_variant_doc_materialization_min_rows = 0 """
        sql """ set debug_variant_enable_nested_group = false """
        def create_table = { tableName, buckets="auto", key_type="DUPLICATE" ->
            sql "DROP TABLE IF EXISTS ${tableName}"
            def var_def = "variant <properties(\"variant_max_subcolumns_count\" = \"${max_subcolumns_count}\", \"variant_max_sparse_column_statistics_size\" = \"${max_sparse_column_statistics_size}\")>"
            if (key_type == "AGGREGATE") {
                var_def = "variant <properties(\"variant_max_subcolumns_count\" = \"${max_subcolumns_count}\", \"variant_max_sparse_column_statistics_size\" = \"${max_sparse_column_statistics_size}\")> replace"
            }
            sql """
                CREATE TABLE IF NOT EXISTS ${tableName} (
                    k bigint,
                    v ${var_def} 
                )
                ${key_type} KEY(`k`)
                DISTRIBUTED BY HASH(k) BUCKETS ${buckets}
                properties("replication_num" = "1", "disable_auto_compaction" = "true");
            """
        }
        // Under enable_variant_v2=false (V1), count=0 extracts all paths as subcolumns, same as budget >= 20;
        // budgets 2..4 exceed max_sparse_column_statistics_size=2 once segments hold >= budget+2 paths.
        def check_sparse_column_must_not_be_read = { tableName, boolean compacted ->
            if (max_subcolumns_count == 0 || max_subcolumns_count >= 20) {
                try {
                    GetDebugPoint().enableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
                    sql """ select v['a'], v['b'], v['c'], v['x'], v['y'], v['z'], v['m'], v['l'], v['g'], v['z'], v['sala'], v['dddd'] from ${tableName}"""
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
                }
            } else if (compacted || max_subcolumns_count == 2) {
                try {
                    GetDebugPoint().enableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
                    test {
                        sql """ select v['mmm'] from ${tableName}"""
                        exception "exceeded_sparse_column_limit_must_be_false"
                    }
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
                }
            }
        }
        def key_types = ["DUPLICATE", "UNIQUE", "AGGREGATE"]
        // def key_types = ["AGGREGATE"]
        for (int i = 0; i < key_types.size(); i++) {
            def tableName = "simple_variant_${key_types[i]}"
            // 1. simple cases
            create_table.call(tableName, "1", key_types[i])
            def insert = {
                sql """insert into ${tableName} values (1,  '{"x" : [1]}'),(13,  '{"a" : 1}');"""
                sql """insert into ${tableName} values (2,  '{"a" : "1"}'),(14,  '{"a" : [[[1]]]}');"""
                sql """insert into ${tableName} values (3,  '{"x" : [3]}'),(15,  '{"a" : 1}')"""
                sql """insert into ${tableName} values (4,  '{"y": 1}'),(16,  '{"a" : "1223"}');"""
                sql """insert into ${tableName} values (5,  '{"z" : 2.0}'),(17,  '{"a" : [1]}');"""
                sql """insert into ${tableName} values (6,  '{"x" : 111}'),(18,  '{"a" : ["1", 2, 1.1]}');"""
                sql """insert into ${tableName} values (7,  '{"m" : 1}'),(19,  '{"a" : 1, "b" : {"c" : 1}}');"""
                sql """insert into ${tableName} values (8,  '{"l" : 2}'),(20,  '{"a" : 1, "b" : {"c" : [{"a" : 1}]}}');"""
                sql """insert into ${tableName} values (9,  '{"g" : 1.11}'),(21,  '{"a" : 1, "b" : {"c" : [{"a" : 1}]}}');"""
                sql """insert into ${tableName} values (10, '{"z" : 1.1111}'),(22,  '{"a" : 1, "b" : {"c" : [{"a" : 1}]}}');"""
                sql """insert into ${tableName} values (11, '{"sala" : 0}'),(1999,  '{"a" : 1, "b" : {"c" : 1}}'),(19921,  '{"a" : 1, "b" : 10}');"""
                sql """insert into ${tableName} values (12, '{"dddd" : 0.1}'),(1022,  '{"a" : 1, "b" : 10}'),(1029,  '{"a" : 1, "b" : {"c" : 1}}');"""
            }
            insert.call();
            insert.call();
            check_sparse_column_must_not_be_read.call(tableName, false)
            qt_sql_1 "SELECT * FROM ${tableName} ORDER BY k, cast(v as string); "
            qt_sql_2 "select k, cast(v['a'] as array<int>) from  ${tableName} where  size(cast(v['a'] as array<int>)) > 0 order by k"
            qt_sql_3 "select k, v['a'], cast(v['b'] as string) from  ${tableName} where  length(cast(v['b'] as string)) > 4 order  by k"
            qt_sql_5 "select cast(v['b'] as string), cast(v['b']['c'] as string) from  ${tableName} where cast(v['b'] as string) != 'null' and cast(v['b'] as string) != '{}' order by k desc, 1, 2 limit 10;"


            //TabletId,ReplicaId,BackendId,SchemaHash,Version,LstSuccessVersion,LstFailedVersion,LstFailedTime,LocalDataSize,RemoteDataSize,RowCount,State,LstConsistencyCheckTime,CheckVersion,VersionCount,QueryHits,PathHash,MetaUrl,CompactionStatus
            def tablets = sql_return_maparray """ show tablets from ${tableName}; """

            // trigger compactions for all tablets in ${tableName}
            trigger_and_wait_compaction(tableName, "cumulative")

            int rowCount = 0
            for (def tablet in tablets) {
                String tablet_id = tablet.TabletId
                (code, out, err) = curl("GET", tablet.CompactionStatus)
                logger.info("Show tablets status: code=" + code + ", out=" + out + ", err=" + err)
                assertEquals(code, 0)
                def tabletJson = parseJson(out.trim())
                assert tabletJson.rowsets instanceof List
                for (String rowset in (List<String>) tabletJson.rowsets) {
                    rowCount += Integer.parseInt(rowset.split(" ")[1])
                }
            }
            check_sparse_column_must_not_be_read.call(tableName, true)
            // assert (rowCount < 8)
            qt_sql_11 "SELECT * FROM ${tableName} ORDER BY k, cast(v as string); "
            qt_sql_22 "select k, cast(v['a'] as array<int>) from  ${tableName} where  size(cast(v['a'] as array<int>)) > 0 order by k"
            qt_sql_33 "select k, v['a'], cast(v['b'] as string) from  ${tableName} where  length(cast(v['b'] as string)) > 4 order  by k"
            qt_sql_55 "select cast(v['b'] as string), cast(v['b']['c'] as string) from  ${tableName} where cast(v['b'] as string) != 'null' and cast(v['b'] as string) != '{}' order by k desc limit 10;"
        }

    } finally {
        sql "DROP TABLE IF EXISTS simple_variant_DUPLICATE"
        sql "DROP TABLE IF EXISTS simple_variant_UNIQUE"
        sql "DROP TABLE IF EXISTS simple_variant_AGGREGATE"
    }

    // test  variant_max_sparse_column_statistics_size debug error case
    sql "DROP TABLE IF EXISTS tn_simple_variant_DUPLICATE"
    sql """
        CREATE TABLE IF NOT EXISTS tn_simple_variant_DUPLICATE (
            k bigint,
            v variant <properties(\"variant_max_subcolumns_count\" = \"2\", \"variant_max_sparse_column_statistics_size\" = \"1\")>
        )
        DUPLICATE KEY(`k`)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        properties("replication_num" = "1", "disable_auto_compaction" = "true");
    """
    // here will always true
    sql """insert into tn_simple_variant_DUPLICATE values (1, '{"a" : 1, "b" : 2}');"""
    GetDebugPoint().enableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
    test {
        sql """ select v['a'] from tn_simple_variant_DUPLICATE where k = 1"""
        exception null
    }

    // here will always false
    sql """ truncate table tn_simple_variant_DUPLICATE --force ; """
    sql """insert into tn_simple_variant_DUPLICATE values (1, '{"d" : "ddd",  "s" : "fff", "da": "ddd", "m": 111}');"""
    test {
        sql """ select v['m'] from tn_simple_variant_DUPLICATE"""
        exception "exceeded_sparse_column_limit_must_be_false"
    }

    GetDebugPoint().disableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
    }

    // Cover V2 count=0 keeping dynamic paths in the sparse column with parse_to_variant.
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "SET debug_variant_enable_doc_mode = false"
        sql "SET debug_variant_doc_materialization_min_rows = 0"
        sql "SET debug_variant_enable_nested_group = false"
        sql "DROP TABLE IF EXISTS v2_count_zero_sparse_limit"
        sql """
            CREATE TABLE v2_count_zero_sparse_limit (
                k bigint,
                v variant <properties("variant_max_subcolumns_count" = "0", "variant_max_sparse_column_statistics_size" = "2")>
            )
            DUPLICATE KEY(`k`)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            properties("replication_num" = "1", "disable_auto_compaction" = "true");
        """
        try {
            sql """insert into v2_count_zero_sparse_limit values
                (1, parse_to_variant('{"a": 1, "b": 2, "c": 3}')),
                (2, parse_to_variant('{"d": 4, "e": 5, "f": 6}'));"""
            GetDebugPoint().enableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
            test {
                sql """ select v['a'], v['b'], v['c'], v['d'] from v2_count_zero_sparse_limit"""
                exception "exist_in_sparse_column_must_be_false"
            }
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
            sql "DROP TABLE IF EXISTS v2_count_zero_sparse_limit"
        }
    }
}
