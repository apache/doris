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

suite("test_left_truncated_utf8") {
    sql "DROP TABLE IF EXISTS test_left_truncated_utf8"
    sql """
        CREATE TABLE test_left_truncated_utf8 (
            id INT,
            s VARCHAR(100)
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES('replication_num'='1')
    """
    sql """
        INSERT INTO test_left_truncated_utf8 VALUES
        (1, unhex('E4BDA0E5')),
        (2, unhex('414243444546')),
        (3, unhex('E4BDA0E5A5BD'))
    """
    order_qt_left_truncated_utf8 """
        SELECT id,
               hex(s),
               hex(left(s, 2)),
               length(left(s, 2))
        FROM test_left_truncated_utf8
        ORDER BY id
    """
}
