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

suite("test_regexp_position") {
    // Trino AbstractTestRegexpFunctions.testRegexpPosition cases
    qt_two_args_1 "SELECT regexp_position('a.b:c;d', '[.:;]');"
    qt_two_args_2 "SELECT regexp_position('a.b:c;d', '\\\\.');"
    qt_two_args_3 "SELECT regexp_position('a.b:c;d', ':');"
    qt_two_args_4 "SELECT regexp_position('a,b,c', ',');"
    qt_two_args_5 "SELECT regexp_position('a1b2c3d', '[0-9]');"
    qt_two_args_6 "SELECT regexp_position('a1b2c3d', '');"
    qt_two_args_7 "SELECT regexp_position('9102, say good bye', '\\\\s*[a-z]+\\\\s*');"
    qt_two_args_8 "SELECT regexp_position('', ', ');"
    qt_two_args_9 "SELECT regexp_position('abc', '^a');"
    qt_two_args_10 "SELECT regexp_position('abc', 'z');"
    qt_two_args_11 "SELECT regexp_position('行成于思str而毁123于随', '于');"

    qt_three_args_1 "SELECT regexp_position('a,b,c', ',', 3);"
    qt_three_args_2 "SELECT regexp_position('a1b2c3d', '[0-9]', 5);"
    qt_three_args_3 "SELECT regexp_position('scatter cat', '\\\\bcat', 2);"
    qt_three_args_4 "SELECT regexp_position('abc', '^b', 2);"
    qt_three_args_5 "SELECT regexp_position('a1b2c3d', '', 2);"
    qt_three_args_6 "SELECT regexp_position('行成于思str而毁123于随', '于', 3);"
    qt_three_args_7 "SELECT regexp_position('', ', ', 4);"
    qt_three_args_8 "SELECT regexp_position('a,b,c', ',', 1000);"
    qt_three_args_9 "SELECT regexp_position('a,b,c', ',', 8);"
    qt_three_args_10 "SELECT regexp_position('a,b,c', ',', 2);"
    qt_three_args_11 "SELECT regexp_position('有朋\$%X自9远方来', '[0-9]', 7);"
    qt_three_args_12 "SELECT regexp_position('有朋\$%X自9远方9来', '来', 999);"
    qt_three_args_13 "SELECT regexp_position('natasha, 9102, miss you', '\\\\s*[a-z]+\\\\s*', 10);"

    qt_four_args_1 "SELECT regexp_position('a1b2c3d4e', '[0-9]', 4, 2);"
    qt_four_args_2 "SELECT regexp_position('a1b2c3d', '[0-9]', 4, 3);"
    qt_four_args_3 "SELECT regexp_position('a1b2c3d', '', 2, 2);"
    qt_four_args_4 "SELECT regexp_position('a1b2c3d', '', 2, 6);"
    qt_four_args_5 "SELECT regexp_position('a1b2c3d', '', 2, 7);"
    qt_four_args_6 "SELECT regexp_position('a1b2c3d', '', 2, 8);"
    qt_four_args_7 "SELECT regexp_position('行成于思str而毁123于随', '于', 3, 2);"
    qt_four_args_8 "SELECT regexp_position('行成于思str而毁123于随', '', 3, 2);"
    qt_four_args_9 "SELECT regexp_position('行成于思str而毁123于随', '', 3, 1);"
    qt_four_args_10 "SELECT regexp_position('', ', ', 4, 2);"
    qt_four_args_11 "SELECT regexp_position('有朋\$%X自9远方9来', '[0-9]', 10, 1);"
    qt_four_args_12 "SELECT regexp_position('有朋\$%X自9远方9来', '[0-9]', 10, 2);"
    qt_four_args_13 "SELECT regexp_position('natasha, 9102, miss you', '\\\\s', 10, 2);"

    // NULL propagation
    qt_null_source "SELECT regexp_position(CAST(NULL AS VARCHAR), '[0-9]');"
    qt_null_pattern "SELECT regexp_position('a1b2c3d', CAST(NULL AS VARCHAR));"
    qt_null_start "SELECT regexp_position('a1b2c3d', '[0-9]', CAST(NULL AS INT));"
    qt_null_occurrence "SELECT regexp_position('a1b2c3d', '[0-9]', 1, CAST(NULL AS INT));"
    qt_null_pattern_three_args "SELECT regexp_position('a1b2c3d', CAST(NULL AS VARCHAR), 2);"

    sql """DROP TABLE IF EXISTS `test_table_for_regexp_position`;"""
    sql """CREATE TABLE test_table_for_regexp_position (
        id INT,
        source VARCHAR(100),
        pattern VARCHAR(100),
        start_col INT,
        occ_col INT
    ) PROPERTIES ("replication_num"="1");"""

    sql """INSERT INTO test_table_for_regexp_position VALUES
    (1, 'a1b2c3d', '[0-9]', 1, 1),
    (2, 'a1b2c3d', '[0-9]', 4, 2),
    (3, 'a1b2c3d', '', 2, 2),
    (4, '行成于思str而毁123于随', '于', 3, 2),
    (5, NULL, '[0-9]', 1, 1),
    (6, 'abc', NULL, 1, 1),
    (7, 'abc', 'z', 1, 1),
    (8, 'abc', '[0-9]', 999, 1),
    (9, 'scatter cat', '\\\\bcat', 2, 1);
    """

    order_qt_table_two_args "SELECT id, regexp_position(source, pattern) AS pos FROM test_table_for_regexp_position ORDER BY id;"
    order_qt_table_three_args "SELECT id, regexp_position(source, pattern, start_col) AS pos FROM test_table_for_regexp_position ORDER BY id;"
    order_qt_table_four_args "SELECT id, regexp_position(source, pattern, start_col, occ_col) AS pos FROM test_table_for_regexp_position ORDER BY id;"
    order_qt_table_const_pattern "SELECT id, regexp_position(source, '[0-9]') AS pos FROM test_table_for_regexp_position ORDER BY id;"
    order_qt_table_const_pattern_start "SELECT id, regexp_position(source, '[0-9]', 4) AS pos FROM test_table_for_regexp_position ORDER BY id;"

    // `.` does not match a newline by default, matching Trino's RE2J defaults.
    qt_newline_const_dot "SELECT regexp_position('\na', '.');"
    qt_newline_const_dot_occ2 "SELECT regexp_position('\na', '.', 1, 2);"
    qt_newline_const_dot_all "SELECT regexp_position('\na', '(?s).');"
    qt_newline_const_dot_all_occ2 "SELECT regexp_position('\na', '(?s).', 1, 2);"
    qt_newline_const_no_dot_all "SELECT regexp_position('\na', '(?-s).');"

    sql """DROP TABLE IF EXISTS `test_table_for_regexp_position_newline`;"""
    sql """CREATE TABLE test_table_for_regexp_position_newline (
        id INT,
        source VARCHAR(100),
        pattern VARCHAR(100)
    ) PROPERTIES ("replication_num"="1");"""

    sql """INSERT INTO test_table_for_regexp_position_newline VALUES
    (1, '\na', '.'),
    (2, '\na', '(?s).'),
    (3, '\na', '(?-s).');
    """

    order_qt_newline_table "SELECT id, regexp_position(source, pattern) AS pos FROM test_table_for_regexp_position_newline ORDER BY id;"
    order_qt_newline_table_occ2 "SELECT id, regexp_position(source, pattern, 1, 2) AS pos FROM test_table_for_regexp_position_newline ORDER BY id;"
    order_qt_newline_table_const_dot "SELECT id, regexp_position(source, '.') AS pos FROM test_table_for_regexp_position_newline ORDER BY id;"

    test {
        sql """SELECT regexp_position('abc', 'b', 0);"""
        check { result, exception, startTime, endTime ->
            assertTrue(exception != null)
            assertTrue(exception.message.contains("start position cannot be smaller than 1"), exception.message)
        }
    }
    test {
        sql """SELECT regexp_position('abc', 'b', -1);"""
        check { result, exception, startTime, endTime ->
            assertTrue(exception != null)
            assertTrue(exception.message.contains("start position cannot be smaller than 1"), exception.message)
        }
    }
    test {
        sql """SELECT regexp_position('abc', 'b', 1, 0);"""
        check { result, exception, startTime, endTime ->
            assertTrue(exception != null)
            assertTrue(exception.message.contains("occurrence cannot be smaller than 1"), exception.message)
        }
    }
    test {
        sql """SELECT regexp_position('abc', 'b', 1, -1);"""
        check { result, exception, startTime, endTime ->
            assertTrue(exception != null)
            assertTrue(exception.message.contains("occurrence cannot be smaller than 1"), exception.message)
        }
    }
    test {
        sql """SELECT regexp_position('abc', '(');"""
        check { result, exception, startTime, endTime ->
            assertTrue(exception != null)
            assertTrue(exception.message.contains("Could not compile regexp pattern"), exception.message)
        }
    }
}
