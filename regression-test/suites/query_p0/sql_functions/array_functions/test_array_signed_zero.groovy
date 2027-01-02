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

suite("test_array_signed_zero", "nonConcurrent") {
    sql "set enable_sql_cache=false"
    sql "set enable_query_cache=false"
    sql "set enable_condition_cache=false"
    sql "DROP TABLE IF EXISTS test_array_signed_zero"
    sql """CREATE TABLE test_array_signed_zero (
            id INT NOT NULL, f ARRAY<FLOAT> NULL, d ARRAY<DOUBLE> NULL, flag BOOLEAN NOT NULL,
            INDEX inv_f(f) USING INVERTED, INDEX inv_d(d) USING INVERTED
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")"""
    sql """INSERT INTO test_array_signed_zero VALUES
             (1,array(cast('-0.0' AS FLOAT)),array(cast('-0.0' AS DOUBLE)),true),
             (2,array(cast('0.0' AS FLOAT)),array(cast('0.0' AS DOUBLE)),true),
             (3,array(1.0),array(1.0),true),(4,NULL,NULL,true),
             (5,array(NULL,2.0),array(NULL,2.0),true),(6,[],[],true)"""
    sql "SYNC"
    qt_signs """SELECT id, cast(signbit(element_at(f,1)) as int),
                            cast(signbit(element_at(d,1)) as int)
                FROM test_array_signed_zero WHERE id IN (1,2) ORDER BY id"""

    for (def pair in [["f", "FLOAT"], ["d", "DOUBLE"]]) {
        def (col, type) = pair
        for (def indexed : [false, true]) {
            sql "set enable_inverted_index_query=${indexed}"
            sql "set experimental_enable_virtual_slot_for_cse=false"
            for (def probe : ["-0.0", "0.0"]) {
                def pred = "array_contains(${col},cast('${probe}' AS ${type}))"
                qt_match "SELECT id FROM test_array_signed_zero WHERE ${pred} ORDER BY id"
                qt_other "SELECT id FROM test_array_signed_zero WHERE NOT ${pred} ORDER BY id"
            }

            sql "set experimental_enable_virtual_slot_for_cse=true"
            def expr = "array_contains(${col},cast(0.0 AS ${type}))"
            def repeated = """SELECT id, cast(${expr} as int) FROM test_array_signed_zero
                              WHERE ${expr} = flag ORDER BY id"""
            explain {
                sql repeated
                verbose true
                contains "virtualColumn=array_contains("
            }
            qt_repeated repeated
            qt_contradiction """SELECT count(*) FROM test_array_signed_zero
                                WHERE ${expr} = flag AND NOT ${expr}"""
        }

        // A scalar fallback for every probe would also pass the zero queries.
        sql "set enable_inverted_index_query=true"
        sql "set profile_level=2"
        sql "set enable_profile=true"
        try {
            def tag = "signed_zero_${col}_${System.nanoTime()}"
            qt_nonzero """SELECT /* ${tag} */ id FROM test_array_signed_zero
                          WHERE array_contains(${col},cast(1.0 AS ${type})) ORDER BY id"""
            def profile = new ProfileAction(context).getProfileBySql(tag, ["RowsInvertedIndexFiltered"])
            assertTrue((profile =~ /RowsInvertedIndexFiltered:(?:&nbsp;|\s)*[1-9]\d*/).find(), profile)
        } finally {
            sql "set enable_profile=false"
        }
    }
}
