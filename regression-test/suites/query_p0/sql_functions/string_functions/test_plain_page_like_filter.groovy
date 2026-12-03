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

suite("test_plain_page_like_filter", "nonConcurrent") {
    sql "SET enable_function_pushdown = true"
    sql "DROP TABLE IF EXISTS test_plain_page_like_filter"
    sql """
        CREATE TABLE test_plain_page_like_filter (
            id BIGINT NOT NULL,
            message VARCHAR(512) NULL,
            payload BIGINT
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num" = "1", "storage_dict_page_size" = "4096")
    """
    sql """
        INSERT INTO test_plain_page_like_filter
        SELECT number,
               CASE WHEN number % 23 = 0 THEN NULL
                    WHEN number % 29 = 0 THEN ''
                    ELSE CONCAT(IF(number % 97 = 0, 'needle', 'other_'),
                                REPEAT(SHA2(CAST(number AS STRING), 256), 4)) END,
               number * 3
        FROM numbers("number" = "4096")
    """

    def positive = """
        SELECT COUNT(*), SUM(id), SUM(LENGTH(message)), SUM(payload)
        FROM test_plain_page_like_filter
        WHERE message LIKE '%needle%'
    """
    def projection = """
        SELECT id, LEFT(message, 6), LENGTH(message), payload
        FROM test_plain_page_like_filter
        WHERE id BETWEEN 1000 AND 2000 AND message LIKE '%needle%' AND payload % 2 = 0
        ORDER BY id
    """
    def noMatch = """
        SELECT COUNT(*) FROM test_plain_page_like_filter WHERE message LIKE '%unmatchable%'
    """
    def negative = """
        SELECT COUNT(*) FROM test_plain_page_like_filter WHERE message NOT LIKE '%needle%'
    """
    setBeConfigTemporary([enable_plain_page_like_filter: false]) {
        qt_baseline_positive positive
        qt_baseline_projection projection
        qt_baseline_no_match noMatch
        qt_baseline_negative negative
    }
    setBeConfigTemporary([enable_plain_page_like_filter: true]) {
        qt_filtered_positive positive
        qt_filtered_projection projection
        qt_filtered_no_match noMatch
        qt_filtered_negative negative
    }
}
