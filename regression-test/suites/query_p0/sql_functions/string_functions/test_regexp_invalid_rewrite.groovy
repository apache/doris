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

// Both replacement functions reject invalid rewrites in strict mode, whether
// the arguments are constants or columns.
suite("test_regexp_invalid_rewrite", "p0") {
    def functions = ["regexp_replace", "regexp_replace_one"]
    def originalFold = sql("select @@enable_fold_constant_by_be")[0][0]
    try {
        [false, true].each { fold ->
            sql "set enable_fold_constant_by_be = ${fold}"
            functions.each { function ->
                test {
                    sql "SELECT ${function}('abc', '(b)', CONCAT('X', CHAR(92), 'xY'))"
                    exception "Invalid regexp replacement string"
                }
                test {
                    sql "SELECT ${function}('abc', '(b)', CONCAT('X', CHAR(92), 'xY'), 'none')"
                    exception "Invalid regexp replacement string"
                }
                // Invalid rewrite arguments must not depend on whether the source matches.
                test {
                    sql "SELECT ${function}('zzz', '(b)', CONCAT('X', CHAR(92), 'xY'))"
                    exception "Invalid regexp replacement string"
                }
            }
            "order_qt_constants_${fold}" """SELECT
                regexp_replace('abc', '(b)', CONCAT('X', CHAR(92), '1Y')),
                regexp_replace_one('abc', '(b)', CONCAT('X', CHAR(92), '1Y')),
                regexp_replace('abc', '(b)', CONCAT('X', CHAR(92), 'xY'), 'IGNORE_INVALID_ESCAPE'),
                regexp_replace_one('abc', '(b)', CONCAT('X', CHAR(92), 'xY'), 'IGNORE_INVALID_ESCAPE')"""
        }
    } finally {
        sql "set enable_fold_constant_by_be = ${originalFold}"
    }

    sql "DROP TABLE IF EXISTS test_regexp_invalid_rewrite"
    sql """CREATE TABLE test_regexp_invalid_rewrite (
        id INT, s STRING, p STRING, r STRING
    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num" = "1")"""
    sql """INSERT INTO test_regexp_invalid_rewrite VALUES
        (1, 'abc', '(b)', CONCAT('X', CHAR(92), '1Y')),
        (2, 'abc', '(b)', CONCAT('X', CHAR(92), 'xY')),
        (3, NULL, '(b)', CONCAT('X', CHAR(92), 'xY')),
        (4, 'abc', '(b)', NULL),
        (5, 'abc', NULL, CONCAT('X', CHAR(92), 'xY'))"""
    functions.each { function ->
        ["s, p, r", "s, '(b)', r", "'abc', p, r", "'abc', '(b)', r"].each { arguments ->
            test {
                sql "SELECT ${function}(${arguments}) FROM test_regexp_invalid_rewrite WHERE id = 2"
                exception "Invalid regexp replacement string"
            }
        }
    }
    // NULL rows skip rewrite validation, even when a non-NULL replacement is invalid.
    order_qt_nullable """SELECT id, regexp_replace(s, p, r), regexp_replace_one(s, p, r)
        FROM test_regexp_invalid_rewrite WHERE id <> 2"""
    order_qt_ignore_invalid_escape """SELECT id,
        regexp_replace(s, p, r, 'IGNORE_INVALID_ESCAPE'),
        regexp_replace_one(s, p, r, 'IGNORE_INVALID_ESCAPE') FROM test_regexp_invalid_rewrite"""
}
