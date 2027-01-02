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

suite("test_hash_128") {
    // 1. Scalar literals: NULL semantics, non-null output, position sensitivity, string boundaries.
    qt_scalar_null_and_basic """
        SELECT
            hash_128(NULL),
            hash_128(NULL, NULL),
            hash_128(''),
            hash_128('hello'),
            hash_128(42),
            hash_128(-5),
            hash_128(42, 'world', NULL);
    """

    qt_scalar_null_positions """
        SELECT
            hash_128(NULL, 'x') != hash_128('x', NULL),
            hash_128(NULL, '') != hash_128('', NULL),
            hash_128(NULL, 'x') != hash_128('', 'x'),
            hash_128(NULL) != hash_128(NULL, NULL),
            hash_128(NULL) != hash_128(''),
            hash_128(NULL) != hash_128(0),
            hash_128(NULL) != hash_128(false),
            hash_128('ab', 'c') != hash_128('a', 'bc'),
            hash_128('', 'a') != hash_128('a', '');
    """

    // 2. Integer width equivalence and cross-type domain separation.
    qt_scalar_width_and_domain """
        SELECT
            hash_128(CAST(-5 AS TINYINT)) = hash_128(CAST(-5 AS SMALLINT)),
            hash_128(CAST(-5 AS SMALLINT)) = hash_128(CAST(-5 AS INT)),
            hash_128(CAST(-5 AS INT)) = hash_128(CAST(-5 AS BIGINT)),
            hash_128(CAST(-5 AS BIGINT)) = hash_128(CAST(-5 AS LARGEINT)),
            hash_128(CAST(1.23 AS DECIMAL(9, 2))) = hash_128(CAST(1.23 AS DECIMAL(18, 2))),
            hash_128(CAST(1.23 AS DECIMAL(18, 2))) = hash_128(CAST(1.23 AS DECIMAL(38, 2))),
            hash_128(0) != hash_128(false),
            hash_128(0) != hash_128(CAST(0.0 AS DOUBLE)),
            hash_128(0) != hash_128(CAST(0.0 AS FLOAT)),
            hash_128(0) != hash_128(CAST(0 AS DECIMAL(9, 2)));
    """

    // 3. Table-based end-to-end test across all native types + Nullable vs Non-Nullable parity.
    sql "DROP TABLE IF EXISTS test_hash_128_tbl;"
    sql """
        CREATE TABLE test_hash_128_tbl (
            id INT NOT NULL,
            c_bool BOOLEAN NULL,
            c_tiny TINYINT NULL,
            c_small SMALLINT NULL,
            c_int INT NULL,
            c_big BIGINT NULL,
            c_large LARGEINT NULL,
            c_flt FLOAT NULL,
            c_dbl DOUBLE NULL,
            c_dec32 DECIMAL(9, 2) NULL,
            c_dec64 DECIMAL(18, 2) NULL,
            c_dec128 DECIMAL(38, 2) NULL,
            c_date DATEV2 NULL,
            c_dt DATETIMEV2(6) NULL,
            c_ipv4 IPV4 NULL,
            c_ipv6 IPV6 NULL,
            c_char CHAR(10) NULL,
            c_varchar VARCHAR(64) NULL,
            c_str STRING NULL,
            nn_int INT NOT NULL,
            nn_str VARCHAR(64) NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
    """

    sql """
        INSERT INTO test_hash_128_tbl VALUES
        (1, true, 1, 1, 1, 1, 1, 1.5, 2.5, 12.34, 12.34, 12.34, '2026-05-28', '2026-05-28 12:30:45.123456', '127.0.0.1', '2001:db8::1', 'abc', 'hello', 'world', 1, 'hello'),
        (2, false, -5, -5, -5, -5, -5, -0.0, -0.0, -99.99, -99.99, -99.99, '2026-05-29', '2026-05-29 00:00:00.000000', '10.0.0.1', '::1', '', '', '', -5, ''),
        (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 7, 'non_null'),
        (4, true, 0, 0, 0, 0, 0, 0.0, 0.0, 0.00, 0.00, 0.00, '2026-05-28', '2026-05-28 12:30:45.123456', '0.0.0.0', '::', '你好🤣', 'hello', 'doris', 0, 'hello');
    """

    order_qt_table_all_types """
        SELECT
            id,
            hash_128(c_bool, c_tiny, c_small, c_int, c_big, c_large, c_flt, c_dbl,
                     c_dec32, c_dec64, c_dec128, c_date, c_dt, c_ipv4, c_ipv6,
                     c_char, c_varchar, c_str) AS h_all,
            hash_128(c_int, c_varchar) = hash_128(nn_int, nn_str) AS nullable_eq_non_null,
            hash_128(c_int, 'const_s', NULL) AS h_with_const_and_null,
            hash_128(c_char) = hash_128(CAST(c_char AS VARCHAR)) AS char_eq_varchar
        FROM test_hash_128_tbl;
    """

    // Verify runtime -0.0 vs +0.0 raw IEEE-754 bit distinction (matching Doris GROUP BY).
    qt_table_float_neg_zero """
        SELECT
            hash_128(c_dbl) != hash_128(-1.0 * c_dbl) AS dbl_neg_zero_diff,
            hash_128(c_flt) != hash_128(CAST(-1.0 AS FLOAT) * c_flt) AS flt_neg_zero_diff
        FROM test_hash_128_tbl
        WHERE id = 4;
    """

    // 4. Error cases: 0 arguments and unsupported complex types.
    test {
        sql "SELECT hash_128();"
        exception "hash_128"
    }

    test {
        sql "SELECT hash_128(ARRAY(1, 2));"
        exception "hash_128 does not support argument type"
    }

    test {
        sql "SELECT hash_128(CAST('{\"a\":1}' AS JSON));"
        exception "hash_128 does not support argument type"
    }
}
