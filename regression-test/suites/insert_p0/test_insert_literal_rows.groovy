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

suite("test_insert_literal_rows") {
    sql "DROP TABLE IF EXISTS test_insert_literal_rows"
    sql """
        CREATE TABLE test_insert_literal_rows (
            id INT,
            amount DECIMAL(12, 2) DEFAULT "1.25",
            enabled BOOLEAN,
            label_text VARCHAR(40)
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """

    sql """
        INSERT INTO test_insert_literal_rows VALUES
        (1, 1.20, true, '甲''乙'),
        (2, DEFAULT, false, 'default'),
        (3, NULL, NULL, NULL),
        (4, -1.25, true, concat('a', 'b')),
        (5, 1.25e2, false, 'last')
    """

    qt_rows "SELECT id, amount, enabled, label_text FROM test_insert_literal_rows ORDER BY id"
}
