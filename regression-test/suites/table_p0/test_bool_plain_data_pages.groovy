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

suite("test_bool_plain_data_pages") {
    sql "DROP TABLE IF EXISTS test_bool_plain_pages_v2"
    sql """
        CREATE TABLE test_bool_plain_pages_v2 (
            id INT NOT NULL,
            b BOOLEAN NULL,
            b_nn BOOLEAN NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "storage_format" = "V2",
            "compression" = "ZSTD",
            "storage_page_size" = "4096"
        )
    """
    sql """
        INSERT INTO test_bool_plain_pages_v2
        SELECT number,
               IF(MOD(number, 7) = 3 OR number BETWEEN 2000 AND 2060,
                  NULL, MOD(number, 11) = 0),
               MOD(number, 2) = 1
        FROM numbers("number" = "5125") WHERE number < 2048
    """
    sql """
        INSERT INTO test_bool_plain_pages_v2
        SELECT number,
               IF(MOD(number, 7) = 3 OR number BETWEEN 2000 AND 2060,
                  NULL, MOD(number, 11) = 0),
               MOD(number, 2) = 1
        FROM numbers("number" = "5125") WHERE number >= 2048
    """
    qt_counts_v2 """
        SELECT COUNT(*), COUNT(b), SUM(IF(b, 1, 0)), SUM(IF(b_nn, 1, 0))
        FROM test_bool_plain_pages_v2
    """
    qt_boundaries_v2 """
        SELECT * FROM test_bool_plain_pages_v2
        WHERE id BETWEEN 1996 AND 2005 OR id BETWEEN 2046 AND 2064
           OR id BETWEEN 4092 AND 4101 ORDER BY id
    """
    qt_filtered_v2 """
        SELECT * FROM test_bool_plain_pages_v2
        WHERE id BETWEEN 1980 AND 2080 AND (b OR b IS NULL) ORDER BY id
    """
    sql "DROP TABLE IF EXISTS test_bool_plain_pages_v3"
    sql """
        CREATE TABLE test_bool_plain_pages_v3 (
            id INT NOT NULL,
            b BOOLEAN NULL,
            b_nn BOOLEAN NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "storage_format" = "V3",
            "compression" = "ZSTD",
            "storage_page_size" = "4096"
        )
    """
    sql """
        INSERT INTO test_bool_plain_pages_v3
        SELECT number,
               IF(MOD(number, 7) = 3 OR number BETWEEN 2000 AND 2060,
                  NULL, MOD(number, 11) = 0),
               MOD(number, 2) = 1
        FROM numbers("number" = "5125") WHERE number < 2048
    """
    sql """
        INSERT INTO test_bool_plain_pages_v3
        SELECT number,
               IF(MOD(number, 7) = 3 OR number BETWEEN 2000 AND 2060,
                  NULL, MOD(number, 11) = 0),
               MOD(number, 2) = 1
        FROM numbers("number" = "5125") WHERE number >= 2048
    """
    qt_counts_v3 """
        SELECT COUNT(*), COUNT(b), SUM(IF(b, 1, 0)), SUM(IF(b_nn, 1, 0))
        FROM test_bool_plain_pages_v3
    """
    qt_boundaries_v3 """
        SELECT * FROM test_bool_plain_pages_v3
        WHERE id BETWEEN 1996 AND 2005 OR id BETWEEN 2046 AND 2064
           OR id BETWEEN 4092 AND 4101 ORDER BY id
    """
    qt_filtered_v3 """
        SELECT * FROM test_bool_plain_pages_v3
        WHERE id BETWEEN 1980 AND 2080 AND (b OR b IS NULL) ORDER BY id
    """
}
