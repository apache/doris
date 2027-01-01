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
            id INT NOT NULL, j JSON NULL, p STRING NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1")"""
    sql """INSERT INTO test_json_null_path_batch VALUES
           (1,NULL,'bad'),(2,'{"k":1}',NULL),(3,'null','bad'),(4,'{"k":2}','\$.k')"""
    sql "SYNC"

    // Keep both the document and the nullable path in a scan to avoid FE folding.
    def path = "if(id=1,'bad','\$.k')"
    def exprs = ["json_length(j,${path})", "cast(json_contains(j,json_parse('1'),${path}) as int)",
                 "size(json_keys(j,if(id=1,'bad','\$')))", "json_extract_string(j,${path})",
                 "cast(json_extract_isnull(j,${path}) as int)"]
    def query = "SELECT ${exprs.join(', ')} FROM test_json_null_path_batch"
    qt_mixed "${query} WHERE id <= 2 ORDER BY id"
    qt_single "${query} WHERE id = 1"
    qt_contains """SELECT json_contains(j,json_parse('1'),'bad'),json_contains(json_parse('1'),j,'bad')
                   FROM test_json_null_path_batch WHERE id=1"""

    qt_cached """SELECT id, json_extract_string(j,'\$.k'), cast(json_extract_isnull(j,'\$.k') as int),
                        json_extract_int(json_extract(j,'\$.k','\$.k'),'\$[1]')
                 FROM test_json_null_path_batch WHERE id IN (1,2,4) ORDER BY id"""
    qt_modify """SELECT id, json_extract_int(json_set(j,p,7),'\$.k')
                 FROM test_json_null_path_batch WHERE id IN (1,4) ORDER BY id"""

    def invalid = ["json_length(j,'bad')", "json_contains(j,j,'bad')", "json_keys(j,'bad')",
                   "json_extract_string(j,'bad')", "json_extract(j,p,'bad')", "json_extract(j,'bad',p)"]
    for (def prefix : ["json", "jsonb"]) {
        invalid.add("${prefix}_extract_isnull(j,'bad')")
        for (def op : ["insert", "set", "replace"]) {
            invalid.add("${prefix}_${op}(j,'bad',1)")
        }
    }
    for (def expr : invalid) {
        qt_null_doc "SELECT ${expr} FROM test_json_null_path_batch WHERE id=1"
        // Row 2 has a real document and a NULL path. Row 3 is JSON null, not SQL NULL.
        for (def condition : ["id <= 2", "id = 3"]) {
            test {
                sql "SELECT ${expr} FROM test_json_null_path_batch WHERE ${condition}"
                exception "Invalid Json Path"
            }
        }
    }
    for (def restricted : ['$.*', '$[*]', '$**.k', '$[last to last]']) {
        qt_skip "SELECT json_keys(j,'${restricted}') FROM test_json_null_path_batch WHERE id=1"
        test {
            sql "SELECT json_keys(j,'${restricted}') FROM test_json_null_path_batch WHERE id <= 2"
            exception (restricted == '$[last to last]' ? "Invalid Json Path" : "path expressions may not contain")
        }
    }
}
