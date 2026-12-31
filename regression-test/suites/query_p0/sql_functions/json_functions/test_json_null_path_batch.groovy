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
suite("test_json_null_path_batch") {
    sql "set enable_sql_cache=false"
    sql "set experimental_enable_virtual_slot_for_cse=false"
    sql "set short_circuit_evaluation=false"
    sql "DROP TABLE IF EXISTS test_json_null_path_batch"
    sql """CREATE TABLE test_json_null_path_batch (
            id INT NOT NULL, j JSON NULL, f BOOLEAN NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")"""
    sql """INSERT INTO test_json_null_path_batch VALUES
           (1,NULL,TRUE),(2,'{"k":1}',FALSE),(3,'null',TRUE)"""
    sql "SYNC"

    // A uniform IF may forward the invalid path as a constant after filtering.
    def path = "if(f,'bad','\$')"
    for (def expr : ["json_length(j,${path})", "json_contains(j,j,${path})",
                     "size(json_keys(j,${path}))", "length(json_extract_string(j,${path}))"]) {
        def mixed = sql "SELECT ${expr} FROM test_json_null_path_batch WHERE id <= 2 ORDER BY id"
        assertEquals(2, mixed.size())
        assertNull(mixed[0][0])
        assertNotNull(mixed[1][0])
        def single = sql "SELECT ${expr} FROM test_json_null_path_batch WHERE id = 1"
        assertEquals([[null]], single)

        // Neither a preceding SQL NULL nor a JSON literal null suppresses a real error.
        def invalid = expr.replace(path, "'bad'")
        for (def condition : ["id <= 2", "id = 3"]) {
            test {
                sql "SELECT ${invalid} FROM test_json_null_path_batch WHERE ${condition}"
                exception "Invalid Json Path"
            }
        }
    }
    for (def args : ["j,json_parse('1')", "json_parse('1'),j"]) {
        def result = sql "SELECT json_contains(${args},'bad') FROM test_json_null_path_batch WHERE id=1"
        assertEquals([[null]], result)
    }
    sql "DROP TABLE test_json_null_path_batch"
}
