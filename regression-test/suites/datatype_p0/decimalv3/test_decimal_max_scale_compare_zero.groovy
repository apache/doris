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
    String name = "decimal_max_scale_zero"
    try {
        sql "DROP TABLE IF EXISTS ${name}"
        sql """
            CREATE TABLE ${name} (id INT, v DECIMAL(38,38)) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ("replication_num" = "1")
        """
        sql """
            INSERT INTO ${name} VALUES
            (1, '-0.00000000000000000000000000000000000001'),
            (2, '0'), (3, '0.00000000000000000000000000000000000001'), (4, NULL)
        """
        assertEquals([[1]], sql("SELECT id FROM ${name} WHERE v < 0 ORDER BY id"))
        assertEquals([[2]], sql("SELECT id FROM ${name} WHERE v = 0 ORDER BY id"))
        assertEquals([[1]], sql("SELECT id FROM ${name} WHERE 0 > v ORDER BY id"))
        assertEquals([[2]], sql("SELECT id FROM ${name} WHERE 0 = v ORDER BY id"))
        assertEquals([[1, 1, 0], [2, 0, 1], [3, 0, 0], [4, null, null]],
                sql("SELECT id, CAST(v < 0 AS INT), CAST(v = 0 AS INT) FROM ${name} ORDER BY id"))
    } finally {
        sql "DROP TABLE IF EXISTS ${name}"
        sql "SET enable_decimal256 = ${savedDecimal256}"
    }
}
