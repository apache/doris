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

suite("test_sparse_scalar_pages", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_sparse_scalar_pages"
    sql """
        CREATE TABLE test_sparse_scalar_pages (
            k BIGINT NOT NULL,
            generation TINYINT NOT NULL,
            b BOOLEAN NOT NULL,
            nb BOOLEAN NULL,
            i BIGINT NULL,
            f FLOAT NULL,
            d DOUBLE NULL,
            dec_value DECIMAL(20, 4) NULL,
            s STRING NULL
        )
        DUPLICATE KEY(k, generation)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "storage_format" = "V3",
            "disable_auto_compaction" = "true",
            "compression" = "lz4"
        )
    """

    def insertRows = { generation ->
        // Keep the first two segments small and make the third span three blocks.
        def rows = generation == 2 ? 131073 : 32768
        sql """
            INSERT INTO test_sparse_scalar_pages
            SELECT number, ${generation}, crc32(cast(number AS STRING)) % 128 = 0,
                   IF(crc32(cast(number AS STRING)) % 128 = 0, number % 2 = 0, NULL),
                   IF(crc32(cast(number AS STRING)) % 128 = 0, number, NULL),
                   IF(crc32(cast(number AS STRING)) % 128 = 0, number / 7.0, NULL),
                   IF(crc32(cast(number AS STRING)) % 128 = 0, number / 13.0, NULL),
                   IF(crc32(cast(number AS STRING)) % 128 = 0, number / 17.0, NULL),
                   IF(crc32(cast(number AS STRING)) % 128 = 0,
                      concat('value-', cast(number % 17 AS STRING)), NULL)
            FROM numbers("number" = "${rows}")
        """
    }
    def summary = """
        SELECT generation, count(*), sum(cast(b AS BIGINT)), count(nb),
               sum(IF(nb, 1, 0)), count(i), sum(i),
               sum(cast(f AS DECIMAL(30, 4))),
               sum(cast(d AS DECIMAL(30, 4))),
               sum(dec_value), count(s), sum(length(s))
        FROM test_sparse_scalar_pages GROUP BY generation ORDER BY generation
    """
    def selected = """
        SELECT k, generation, b, nb, i, cast(f AS DECIMAL(20, 4)),
               cast(d AS DECIMAL(20, 4)), dec_value, s
        FROM test_sparse_scalar_pages
        WHERE b OR k IN (0, 1, 137, 4095, 4096, 32767)
        ORDER BY k, generation LIMIT 30
    """

    def boundaries = """
        SELECT k, b, nb, i, s FROM test_sparse_scalar_pages
        WHERE generation = 2 AND k IN (65343, 65535, 65536, 65631, 131036, 131071, 131072)
        ORDER BY k
    """

    setBeConfigTemporary([enable_sparse_page_encoding: false]) {
        insertRows(0)
        qt_legacy summary
        setBeConfigTemporary([enable_sparse_page_encoding: true]) {
            insertRows(1)
            insertRows(2)
            qt_mixed summary
            qt_selected selected
            qt_boundaries boundaries
            qt_nulls """
                SELECT generation, count(*) FROM test_sparse_scalar_pages
                WHERE nb IS NULL AND i IS NULL AND s IS NULL
                GROUP BY generation ORDER BY generation
            """
            trigger_and_wait_compaction("test_sparse_scalar_pages", "full")
            qt_compacted summary
            qt_compacted_selected selected
            qt_compacted_boundaries boundaries
        }
        qt_read_with_writes_disabled summary
        qt_selected_with_writes_disabled selected
    }
}
