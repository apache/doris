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

suite("test_decimal_multiply_rounding") {
    sql "set check_overflow_for_decimal = false"
    sql "set enable_decimal256 = false"
    sql "set decimal_overflow_scale = 6"
    sql "set short_circuit_evaluation = false"

    sql "drop table if exists test_decimal_multiply_rounding"
    sql """
        create table test_decimal_multiply_rounding (
            id int not null,
            x decimal(20, 4) not null,
            f boolean not null,
            y decimal(20, 4) not null
        ) duplicate key(id) distributed by hash(id) buckets 1
        properties("replication_num" = "1")
    """
    sql "insert into test_decimal_multiply_rounding values (1, 0.0001, true, 1), (2, -1, false, 1)"
    sql "sync"

    // IF can return a vector for mixed conditions and a constant when all rows take the true branch.
    qt_mixed """
        select id, x * if(f, cast(0.0001 as decimal(20, 4)), y)
        from test_decimal_multiply_rounding order by id
    """
    qt_all_true """
        select id, x * if(f, cast(0.0001 as decimal(20, 4)), y)
        from test_decimal_multiply_rounding where id = 1 order by id
    """

    sql "set enable_decimal256 = true"
    qt_decimal256 """
        select id, cast(x as decimal(39, 4)) * cast(x as decimal(39, 4))
        from test_decimal_multiply_rounding order by id
    """
}
