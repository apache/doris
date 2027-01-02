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

suite("test_variant_values_path_score") {
    sql "set group_commit='off_mode'"
    def valuesIndex = 'INDEX vi(v) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english")'
    def pathIndex = 'INDEX ip(v) USING INVERTED PROPERTIES("parser"="english", "lower_case"="true", "support_phrase"="true", "norms"="true")'
    for (indexes in [[valuesIndex, pathIndex], [pathIndex, valuesIndex]]) {
        sql "DROP TABLE IF EXISTS test_variant_values_path_score"
        sql """
            CREATE TABLE test_variant_values_path_score (
                id INT, v VARIANT<PROPERTIES(
                    "variant_max_subcolumns_count"="2",
                    "variant_doc_materialization_min_rows"="0"
                )>, ${indexes.join(", ")}
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII")
        """
        // Row 3 matches the root values index only.
        sql """INSERT INTO test_variant_values_path_score VALUES
            (1, parse_to_variant('{"s":"HELLO"}')),
            (2, parse_to_variant('{"s":"hello"}')),
            (3, parse_to_variant('{"extra":"hello"}'))"""
        qt_root """SELECT id FROM test_variant_values_path_score
                   WHERE v MATCH 'hello' USING ANALYZER english ORDER BY id"""
        qt_match """SELECT id, CAST(score() > 0 AS INT) FROM test_variant_values_path_score
                    WHERE v['s'] MATCH 'hello' USING ANALYZER english ORDER BY score() DESC, id LIMIT 10"""
        qt_search """SELECT id, CAST(score() > 0 AS INT) FROM test_variant_values_path_score
                     WHERE SEARCH('v.s:hello') ORDER BY score() DESC, id LIMIT 10"""
    }
}
