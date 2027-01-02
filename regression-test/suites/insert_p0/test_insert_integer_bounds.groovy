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

suite("test_insert_integer_bounds") {
    sql "DROP TABLE IF EXISTS test_insert_integer_bounds"
    sql """
        CREATE TABLE test_insert_integer_bounds (id INT, v LARGEINT)
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO test_insert_integer_bounds VALUES
        (1, 999999999999999999),
        (2, 1000000000000000000),
        (3, 9223372036854775807),
        (4, 9223372036854775808),
        (5, -9223372036854775808),
        (6, -9223372036854775809),
        (7, 170141183460469231731687303715884105727),
        (8, -170141183460469231731687303715884105728)
    """
    qt_bounds """
        SELECT id, CAST(v AS STRING), v IN (9223372036854775808, -9223372036854775809)
        FROM test_insert_integer_bounds ORDER BY id
    """
}
