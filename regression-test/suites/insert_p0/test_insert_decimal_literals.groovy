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

suite("test_insert_decimal_literals") {
    sql "DROP TABLE IF EXISTS test_insert_decimal_literals"
    sql """
        CREATE TABLE test_insert_decimal_literals (
            id INT,
            amount DECIMAL(18, 7),
            precise_value DECIMAL(38, 18)
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        INSERT INTO test_insert_decimal_literals VALUES
        (1, 12345.1234567, 12345678901234567890.123456789012345678),
        (2, -.125, .000000000000000001),
        (3, 42., 1.e-6),
        (4, 1.20E+03, -7.654321000000000000),
        (5, .25e-2, 9.87654321e+10)
    """

    qt_values "SELECT id, amount, precise_value FROM test_insert_decimal_literals ORDER BY id"
}
