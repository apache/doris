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
    def variantV2Function = "parse_to_variant"
    def backendId_to_backendIP = [:]
    def backendId_to_backendHttpPort = [:]
    getBackendIpHttpPort(backendId_to_backendIP, backendId_to_backendHttpPort);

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


        int max_subcolumns_count = 2
        int max_sparse_column_statistics_size = 2
        // Compaction changes physical statistics without changing the query result.
        sql "set enable_sql_cache = false"
        sql "set debug_variant_doc_hash_shard_count = 1"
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
        // V2 count=0 keeps all dynamic paths in sparse; a budget >= all paths keeps sparse empty;
        // With budgets 2..4 each insert has at most two sparse keys, both counted.
        // Compaction combines enough paths to exceed the single shard's two-key limit.
        def check_sparse_column_must_not_be_read = { tableName, boolean compacted ->
            if (max_subcolumns_count == 0) {
                try {
                    GetDebugPoint().enableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
                    test {
                        sql """ select v['a'], v['b'], v['c'], v['x'], v['y'], v['z'], v['m'], v['l'], v['g'], v['z'], v['sala'], v['dddd'] from ${tableName}"""
                        exception "exist_in_sparse_column_must_be_false"
                    }
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
                }
            } else if (max_subcolumns_count >= 20) {
                try {
                    GetDebugPoint().enableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
                    sql """ select v['a'], v['b'], v['c'], v['x'], v['y'], v['z'], v['m'], v['l'], v['g'], v['z'], v['sala'], v['dddd'] from ${tableName}"""
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs("exist_in_sparse_column_must_be_false")
                }
            } else {
                try {
                    GetDebugPoint().enableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
                    test {
                        sql """ select v['mmm'] from ${tableName}"""
                        exception(compacted ? "exceeded_sparse_column_limit_must_be_false" : null)
                    }
                } finally {
                    GetDebugPoint().disableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
                }
            }
        }
        def key_types = ["DUPLICATE", "UNIQUE", "AGGREGATE"]
        // Always exercise a complete shard at the limit on DUPLICATE. Vary the other layouts.
        def otherBudgets = [0, 3, 4, 20]
        Collections.shuffle(otherBudgets)
        for (int i = 0; i < key_types.size(); i++) {
            def tableName = "simple_variant_${key_types[i]}"
            if (i > 0) {
                max_subcolumns_count = otherBudgets.pop()
            }
            create_table.call(tableName, "1", key_types[i])
            def insert = {
                sql """insert into ${tableName} values (1,  ${variantV2Function}('{"x" : [1]}')),(13,  ${variantV2Function}('{"a" : 1}'));"""
                sql """insert into ${tableName} values (2,  ${variantV2Function}('{"a" : "1"}')),(14,  ${variantV2Function}('{"a" : [[[1]]]}'));"""
                sql """insert into ${tableName} values (3,  ${variantV2Function}('{"x" : [3]}')),(15,  ${variantV2Function}('{"a" : 1}'))"""
                sql """insert into ${tableName} values (4,  ${variantV2Function}('{"y": 1}')),(16,  ${variantV2Function}('{"a" : "1223"}'));"""
                sql """insert into ${tableName} values (5,  ${variantV2Function}('{"z" : 2.0}')),(17,  ${variantV2Function}('{"a" : [1]}'));"""
                sql """insert into ${tableName} values (6,  ${variantV2Function}('{"x" : 111}')),(18,  ${variantV2Function}('{"a" : ["1", 2, 1.1]}'));"""
                sql """insert into ${tableName} values (7,  ${variantV2Function}('{"m" : 1}')),(19,  ${variantV2Function}('{"a" : 1, "b" : {"c" : 1}}'));"""
                sql """insert into ${tableName} values (8,  ${variantV2Function}('{"l" : 2}')),(20,  ${variantV2Function}('{"a" : 1, "b" : {"c" : [{"a" : 1}]}}'));"""
                sql """insert into ${tableName} values (9,  ${variantV2Function}('{"g" : 1.11}')),(21,  ${variantV2Function}('{"a" : 1, "b" : {"c" : [{"a" : 1}]}}'));"""
                sql """insert into ${tableName} values (10, ${variantV2Function}('{"z" : 1.1111}')),(22,  ${variantV2Function}('{"a" : 1, "b" : {"c" : [{"a" : 1}]}}'));"""
                sql """insert into ${tableName} values (11, ${variantV2Function}('{"sala" : 0}')),(1999,  ${variantV2Function}('{"a" : 1, "b" : {"c" : 1}}')),(19921,  ${variantV2Function}('{"a" : 1, "b" : 10}'));"""
                sql """insert into ${tableName} values (12, ${variantV2Function}('{"dddd" : 0.1}')),(1022,  ${variantV2Function}('{"a" : 1, "b" : 10}')),(1029,  ${variantV2Function}('{"a" : 1, "b" : {"c" : 1}}'));"""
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
    sql """insert into tn_simple_variant_DUPLICATE values (1, ${variantV2Function}('{"a" : 1, "b" : 2}'));"""
    GetDebugPoint().enableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")
    test {
        sql """ select v['a'] from tn_simple_variant_DUPLICATE where k = 1"""
        exception null
    }

    // here will always false
    sql """ truncate table tn_simple_variant_DUPLICATE --force ; """
    sql """insert into tn_simple_variant_DUPLICATE values (1, ${variantV2Function}('{"d" : "ddd",  "s" : "fff", "da": "ddd", "m": 111}'));"""
    test {
        sql """ select v['m'] from tn_simple_variant_DUPLICATE"""
        exception "exceeded_sparse_column_limit_must_be_false"
    }

    GetDebugPoint().disableDebugPointForAllBEs("exceeded_sparse_column_limit_must_be_false")

}
