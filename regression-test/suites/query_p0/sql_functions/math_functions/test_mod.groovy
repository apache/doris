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

suite("test_mod") {
    def tableName = "test_mod"
    sql "set enable_fold_constant_by_be = false;"
    sql """DROP TABLE IF EXISTS `test_mod`"""
    sql """ CREATE TABLE `test_mod` (
        `k1` int NULL COMMENT "用户id",
        `k2` bigint COMMENT "数据灌入日期时间",
        `k3` int COMMENT "数据灌入日期时间")
        DUPLICATE KEY(`k1`) DISTRIBUTED BY HASH(`k1`)
        PROPERTIES ( "replication_num" = "1" ); """

    sql """ insert into `test_mod` values(1,2,3); """
    sql """ insert into `test_mod` values(-2147483648,4,-1); """
    sql """ insert into `test_mod` values(5,-9223372036854775808,-1); """

    qt_sql """
        SELECT * from test_mod order by 1;
    """

    sql "set enable_fold_constant_by_be = true"
    def foldedBounds = """
        SELECT pmod(1, 9223372036854775807), pmod(-1, -9223372036854775808)
    """
    qt_pmod_bigint_bounds foldedBounds
    // Keep both 1 and 5 so constant propagation cannot replace the input column.
    check_sqls_result_equal("""
        SELECT pmod(k1, 9223372036854775807), pmod(-k1, -9223372036854775808)
        FROM test_mod WHERE k1 > 0 ORDER BY k1
    """, """
        ${foldedBounds}
        UNION ALL
        SELECT pmod(5, 9223372036854775807), pmod(-5, -9223372036854775808)
        ORDER BY 1
    """)
    sql "set enable_fold_constant_by_be = false"

    qt_nullable_double_mod """
        SELECT k1, mod(x, CAST(2.0 AS DOUBLE)), pmod(x, -2.0), mod(x, y), pmod(x, y)
        FROM (
            SELECT k1, CAST(IF(k1 = 1, NULL, IF(k1 < 0, -5.5, 5.5)) AS DOUBLE) AS x,
                   CAST(IF(k1 = 5, 0, -2 * k3) AS DOUBLE) AS y
            FROM test_mod
        ) t ORDER BY k1;
    """

    test {
        sql "select mod(-9223372036854775808,-1); "
        exception "Division of minimal signed number by minus one is an undefined"
    }
    test {
        sql "select pmod(-9223372036854775808,-1); "
        exception "Division of minimal signed number by minus one is an undefined"
    }

    // Opening the fragment must not evaluate width_bucket before IF selects rows.
    // The bucket count must be a literal on 4.1, so keep DIV in the first argument.
    sql "set short_circuit_evaluation = true"
    qt_div_short_circuit """
        SELECT IF(k1 = 0, width_bucket(1 DIV 2, 0, 4, 0), 7)
        FROM test_mod ORDER BY k1
    """
    test {
        sql "SELECT IF(k1 = 1, width_bucket(1 DIV 2, 0, 4, 0), 7) FROM test_mod"
        exception "The desired number(0) of buckets must be a positive integer value."
    }
}
