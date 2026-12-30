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

suite("test_insert_unicode_string_literals") {
    sql "DROP TABLE IF EXISTS test_insert_unicode_string_literals"
    sql """
        CREATE TABLE test_insert_unicode_string_literals (id INT, s STRING, d STRING)
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    sql "SET sql_mode = ''"
    sql """
        INSERT INTO test_insert_unicode_string_literals VALUES
        (1, '中文', "中文😀"),
        (2, '甲''乙\\n丙', "甲""乙\\t丙"),
        (3, '前\\汉后', "前\\😀后")
    """

    sql "SET sql_mode = 'NO_BACKSLASH_ESCAPES'"
    sql """
        INSERT INTO test_insert_unicode_string_literals VALUES
        (4, '甲''乙\\n丙', "甲""乙\\t丙"),
        (5, '前\\汉后', "前\\😀后")
    """
    sql "SET sql_mode = DEFAULT"

    qt_values "SELECT id, hex(s), hex(d) FROM test_insert_unicode_string_literals ORDER BY id"
}
