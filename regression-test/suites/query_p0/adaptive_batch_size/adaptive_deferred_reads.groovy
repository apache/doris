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

suite("adaptive_deferred_reads") {
    sql "DROP TABLE IF EXISTS adaptive_deferred_reads"
    sql """
        CREATE TABLE adaptive_deferred_reads (
            id INT NOT NULL,
            flag INT NOT NULL,
            measure INT NULL,
            payload BIGINT NULL,
            token STRING NOT NULL
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO adaptive_deferred_reads
        SELECT number, number % 97, IF(number % 103 = 0, NULL, number % 101),
               IF(number % 13 = 0, NULL, 10000000000 + number), UUID()
        FROM numbers("number" = "8193")
    """
    sql "SET enable_common_expr_pushdown = true"
    sql "SET batch_size = 1024"

    // Match nullable numeric outputs and unique string tokens to the same physical
    // rows as an unfiltered scan, independently of the predicate pushdown decision.
    def input = sql "SELECT id, flag, measure, payload, token FROM adaptive_deferred_reads ORDER BY id"
    def compareRows = { String predicate, Closure keep ->
        def expected = input.findAll(keep).collect { [it[0], it[3], it[4]] }
        def actual = sql """SELECT id, payload, token FROM adaptive_deferred_reads
                            WHERE ${predicate} ORDER BY id"""
        assertEquals(expected, actual)
    }
    compareRows("flag != 0") { it[1] != 0 }
    compareRows("measure % 101 != 1") { it[2] != null && it[2] != 1 }
    compareRows("flag != 0 AND measure % 101 = 1") {
        it[1] != 0 && it[2] != null && it[2] == 1
    }
    compareRows("flag = 1 AND measure % 101 != 1") {
        it[1] == 1 && it[2] != null && it[2] != 1
    }
}
