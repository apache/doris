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

suite("test_utf8_varchar_truncation", "p0") {
    sql "DROP TABLE IF EXISTS test_utf8_varchar_truncation"
    sql """
        CREATE TABLE test_utf8_varchar_truncation (
            id INT,
            name VARCHAR(10)
        )
        ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    // Non-strict mode truncates over-limit rows at a valid UTF-8 boundary.
    streamLoad {
        table "test_utf8_varchar_truncation"
        file "test_utf8_varchar_truncation.csv"
        set 'column_separator', '|'
        set 'columns', 'id, name'
        set 'strict_mode', 'false'
        set 'max_filter_ratio', '0'

        check { result, exception, startTime, endTime ->
            if (exception != null) {
                throw exception
            }
            def json = parseJson(result)
            assertEquals("success", json.Status.toLowerCase())
            assertEquals(10, json.NumberTotalRows)
            assertEquals(10, json.NumberLoadedRows)
            assertEquals(0, json.NumberFilteredRows)
        }
    }
    order_qt_non_strict "SELECT id, name FROM test_utf8_varchar_truncation ORDER BY id"

    // Strict mode still rejects over-limit rows.
    sql "DROP TABLE IF EXISTS test_utf8_varchar_truncation"
    sql """
        CREATE TABLE test_utf8_varchar_truncation (
            id INT,
            name VARCHAR(10)
        )
        ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    streamLoad {
        table "test_utf8_varchar_truncation"
        file "test_utf8_varchar_truncation.csv"
        set 'column_separator', '|'
        set 'columns', 'id, name'
        set 'strict_mode', 'true'
        set 'max_filter_ratio', '0.6'

        check { result, exception, startTime, endTime ->
            if (exception != null) {
                throw exception
            }
            def json = parseJson(result)
            assertEquals("success", json.Status.toLowerCase())
            assertEquals(10, json.NumberTotalRows)
            assertEquals(4, json.NumberLoadedRows)
            assertEquals(6, json.NumberFilteredRows)
            assertTrue(result.contains("ErrorURL"))
        }
    }
    order_qt_strict "SELECT id, name FROM test_utf8_varchar_truncation ORDER BY id"
}
