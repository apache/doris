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

suite("test_multi_match_variant") {
    sql "DROP TABLE IF EXISTS test_multi_match_variant"
    sql """
        CREATE TABLE test_multi_match_variant (
            id INT, v VARIANT, s STRING, t STRING,
            INDEX vi(v) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english"),
            INDEX si(s) USING INVERTED PROPERTIES("parser"="english"),
            INDEX ti(t) USING INVERTED PROPERTIES("parser"="english")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII")
    """
    sql """INSERT INTO test_multi_match_variant VALUES
        (1, parse_to_variant('{"x":"alpha"}'), 'beta', 'alpha'),
        (2, parse_to_variant('{"x":"beta"}'), 'alpha', 'beta')"""

    // Each column contributes a different row. Skipping either one loses a hit.
    qt_strings """SELECT id FROM test_multi_match_variant
                  WHERE multi_match(t, s, 'any', 'alpha') ORDER BY id"""
    qt_values """SELECT id FROM test_multi_match_variant
                 WHERE v MATCH 'alpha' USING ANALYZER english OR s MATCH 'alpha' ORDER BY id"""
    for (cols in ["v, s", "s, v", "CAST(v AS STRING), s", "v"]) {
        test {
            sql "SELECT id FROM test_multi_match_variant WHERE multi_match(${cols}, 'any', 'alpha')"
            exception "multi_match does not support VARIANT columns"
        }
    }
}
