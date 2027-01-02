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

suite("test_insert_string_literals") {
    sql "DROP TABLE IF EXISTS test_insert_string_literals"
    sql """
        CREATE TABLE test_insert_string_literals (id INT, s STRING, d STRING)
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    sql "SET sql_mode = ''"
    sql """
        INSERT INTO test_insert_string_literals VALUES
        (1, 'it''s', "a""b"),
        (2, 'a''b\\nc''d', "a""b\\tc""d"),
        (3, 'a\\'b', "a\\"b")
    """

    sql "SET sql_mode = 'NO_BACKSLASH_ESCAPES'"
    sql """
        INSERT INTO test_insert_string_literals VALUES
        (4, 'it''s', "a""b"),
        (5, 'a''b\\nc''d', "a""b\\tc""d"),
        (6, 'tail\\', "tail\\")
    """
    sql "SET sql_mode = DEFAULT"

    // Keep control characters and literal backslashes unambiguous in the result.
    qt_literals "SELECT id, hex(s), hex(d) FROM test_insert_string_literals ORDER BY id"
}
