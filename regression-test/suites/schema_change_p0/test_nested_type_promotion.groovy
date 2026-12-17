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

suite("test_nested_type_promotion") {
    def tableName = "test_nested_type_promotion"
    sql """ DROP TABLE IF EXISTS ${tableName} """
    sql """
        CREATE TABLE ${tableName} (
            k INT,
            a ARRAY<INT>,
            fa ARRAY<FLOAT>,
            m MAP<INT, INT>,
            s STRUCT<f1: INT, f2: VARCHAR(10)>
        ) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """ INSERT INTO ${tableName} VALUES
            (1, [1, 2, 3], [1.5, 2.5], {1: 10, 2: 20}, STRUCT(1, 'a')),
            (2, [100, -1, 2147483647], [3.5], {3: 30}, STRUCT(3, 'b')),
            (3, NULL, [], {}, NULL) """

    // A complex-column type change rewrites no data, so a nested promotion would make BE decode the old
    // segments with the new type and return wrong values. Every such change is rejected.
    def rejectedChanges = [
            "a ARRAY<BIGINT>",
            "a ARRAY<LARGEINT>",
            "fa ARRAY<DOUBLE>",
            "m MAP<INT, BIGINT>",
            "m MAP<BIGINT, INT>",
            "s STRUCT<f1: BIGINT, f2: VARCHAR(10)>",
    ]
    for (String change : rejectedChanges) {
        test {
            sql """ ALTER TABLE ${tableName} MODIFY COLUMN ${change} """
            exception "in nested types"
        }
    }

    // Growing a nested VARCHAR keeps the stored values readable, so it is still allowed.
    sql """ ALTER TABLE ${tableName} MODIFY COLUMN s STRUCT<f1: INT, f2: VARCHAR(20)> """

    qt_desc """ DESC ${tableName} """
    order_qt_select """ SELECT * FROM ${tableName} """
}
