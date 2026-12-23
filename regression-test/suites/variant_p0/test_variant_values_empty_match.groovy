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

suite("test_variant_values_empty_match") {
    sql "DROP TABLE IF EXISTS test_variant_values_empty_match"
    sql """
        CREATE TABLE test_variant_values_empty_match (
            id INT, v VARIANT, plain VARIANT,
            INDEX vi(v) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english"),
            INDEX pi(plain) USING INVERTED PROPERTIES("parser"="english")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII")
    """
    def checkPredicates = {
        test {
            sql "SELECT id FROM test_variant_values_empty_match WHERE CAST(v AS STRING) MATCH 'abc'"
            exception "VARIANT root column does not support MATCH predicates"
        }
        test {
            sql "SELECT id FROM test_variant_values_empty_match WHERE v MATCH 'abc' USING ANALYZER unicode"
            exception "VARIANT root MATCH requires a values index matching its analyzer 'unicode'"
        }
        test {
            sql "SELECT id FROM test_variant_values_empty_match WHERE plain MATCH 'abc'"
            exception "VARIANT root column does not support MATCH predicates"
        }
        qt_root """SELECT id FROM test_variant_values_empty_match
                   WHERE v MATCH 'abc' USING ANALYZER english ORDER BY id"""
        qt_path """SELECT id FROM test_variant_values_empty_match WHERE plain['k'] MATCH 'abc' ORDER BY id"""
        qt_alias """SELECT id FROM (SELECT id, plain['k'] AS x FROM test_variant_values_empty_match) a
                    WHERE x MATCH 'abc' ORDER BY id"""
        qt_projection """SELECT id, CAST(plain AS STRING) MATCH 'abc'
                         FROM test_variant_values_empty_match ORDER BY id"""
    }

    checkPredicates()
    sql """INSERT INTO test_variant_values_empty_match VALUES
           (1, parse_to_variant('{"k":"abc"}'), parse_to_variant('{"k":"abc"}'))"""
    checkPredicates()
}
