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

suite("test_decimal_max_scale_compare_zero", "p0") {
    def savedDecimal256 = sql("SELECT @@enable_decimal256")[0][0]
    sql "SET enable_decimal256 = false"
    try {
        sql "DROP TABLE IF EXISTS decimal_max_scale_zero"
        sql """
            CREATE TABLE decimal_max_scale_zero (id INT, v DECIMAL(38,38)) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
        """
        sql """
            INSERT INTO decimal_max_scale_zero VALUES
            (1, '-0.00000000000000000000000000000000000001'),
            (2, '0'), (3, '0.00000000000000000000000000000000000001'), (4, NULL)
        """
        order_qt_lt_zero "SELECT id FROM decimal_max_scale_zero WHERE v < 0 ORDER BY id"
        order_qt_eq_zero "SELECT id FROM decimal_max_scale_zero WHERE v = 0 ORDER BY id"
        order_qt_zero_gt "SELECT id FROM decimal_max_scale_zero WHERE 0 > v ORDER BY id"
        order_qt_zero_eq "SELECT id FROM decimal_max_scale_zero WHERE 0 = v ORDER BY id"
        order_qt_all_signs """SELECT id, CAST(v < 0 AS INT), CAST(v = 0 AS INT)
                              FROM decimal_max_scale_zero ORDER BY id"""
        order_qt_folded_zero """
            SELECT v < 0, v = 0, v < CAST(0 AS DECIMAL(38,38)), v = CAST(0 AS DECIMAL(38,38))
            FROM (SELECT CAST('-0.00000000000000000000000000000000000001' AS DECIMAL(38,38)) AS v) t
        """
        order_qt_divide_by_zero """SELECT id FROM
                                    (SELECT id, v / 0 AS q FROM decimal_max_scale_zero) t
                                  WHERE q = 0 ORDER BY id"""
    } finally {
        sql "SET enable_decimal256 = ${savedDecimal256}"
    }
}
