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

suite("test_sparse_smallint", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_sparse_smallint"
    sql """
        CREATE TABLE test_sparse_smallint (
            k BIGINT NOT NULL,
            generation TINYINT NOT NULL,
            v SMALLINT NOT NULL,
            payload BIGINT NOT NULL
        )
        DUPLICATE KEY(k, generation)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "storage_format" = "V3",
            "disable_auto_compaction" = "true"
        )
    """
    def insertRows = { generation ->
        sql """
            INSERT INTO test_sparse_smallint
            SELECT number, ${generation},
                   CASE WHEN number = 65535 THEN -32768
                        WHEN number = 65536 THEN 32767
                        WHEN number % 8193 = 0 THEN -7
                        WHEN number BETWEEN 70000 AND 110000 THEN 256
                        ELSE 0 END,
                   number * 13 + ${generation}
            FROM numbers("number" = "196613")
        """
    }
    def nonzero = """
        SELECT generation, v, count(*), sum(payload), min(k), max(k)
        FROM test_sparse_smallint WHERE v <> 0
        GROUP BY generation, v ORDER BY generation, v
    """
    def selected = """
        SELECT k, generation, v, payload FROM test_sparse_smallint
        WHERE v <> 0 AND k IN (0, 1, 8193, 65534, 65535, 65536, 70002, 110001, 196612)
        ORDER BY k, generation
    """
    setBeConfigTemporary([enable_sparse_smallint_encoding: false]) {
        insertRows(0)
        setBeConfigTemporary([enable_sparse_page_encoding: true, enable_sparse_smallint_encoding: true]) {
            insertRows(1)
            qt_mixed nonzero
            qt_ranges selected
            qt_dense """
                SELECT generation, count(*), sum(v), min(v), max(v)
                FROM test_sparse_smallint GROUP BY generation ORDER BY generation
            """
            qt_zero """
                SELECT generation, count(*), sum(payload)
                FROM test_sparse_smallint WHERE v = 0 GROUP BY generation ORDER BY generation
            """
            qt_other """
                SELECT generation, count(*), sum(payload)
                FROM test_sparse_smallint WHERE v <> -7 AND payload > 100000
                GROUP BY generation ORDER BY generation
            """
            trigger_and_wait_compaction("test_sparse_smallint", "full")
            qt_compacted nonzero
            qt_compacted_ranges selected
        }
        qt_disabled nonzero
    }
}
