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
suite("test_array_signed_zero") {
    sql "set enable_sql_cache=false"
    sql "set enable_query_cache=false"
    sql "set enable_condition_cache=false"
    for (def type : ["FLOAT", "DOUBLE"]) {
        def tbl = "test_array_signed_zero_" + type.toLowerCase()
        sql "DROP TABLE IF EXISTS ${tbl}"
        sql """CREATE TABLE ${tbl} (
            id INT NOT NULL, a ARRAY<${type}> NULL, INDEX inv(a) USING INVERTED
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")"""
        sql """INSERT INTO ${tbl} VALUES
             (1,array(cast('-0.0' AS ${type}))), (2,array(cast('0.0' AS ${type}))),
             (3,array(cast('1.0' AS ${type}))), (4,NULL)"""
        sql "SYNC"
        for (def reuse : [false, true]) {
            sql "set experimental_enable_virtual_slot_for_cse=${reuse}"
            for (def indexed : [false, true]) {
                sql "set enable_inverted_index_query=${indexed}"
                for (def probe : ["-0.0", "0.0"]) {
                    def pred = "array_contains(a,cast('${probe}' AS ${type}))"
                    def matched = sql "SELECT id FROM ${tbl} WHERE ${pred} ORDER BY id"
                    assertEquals([[1], [2]], matched)
                    def other = sql "SELECT id FROM ${tbl} WHERE NOT ${pred} ORDER BY id"
                    assertEquals([[3]], other)
                }
            }
        }
        sql "DROP TABLE ${tbl}"
    }
}
