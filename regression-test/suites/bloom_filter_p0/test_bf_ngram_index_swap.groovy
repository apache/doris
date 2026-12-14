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

import java.util.regex.Pattern

// Replacing a BLOOMFILTER index with an NGRAM_BF index on the same column, or the other way round, in one
// ALTER must build the new index for the existing data too.
suite("test_bf_ngram_index_swap", "p0") {
    // A large count prints as "3.072K (3072)"; the exact count is the one in parentheses.
    def getRowsBloomFilterFiltered = { profileString ->
        def matcher = Pattern.compile("RowsBloomFilterFiltered:\\s+(\\d+(?:\\.\\d+)?[KMG]?)(?:\\s+\\((\\d+)\\))?")
                .matcher(profileString)
        assertTrue(matcher.find(), "RowsBloomFilterFiltered is missing from profile: ${profileString}")
        return (matcher.group(2) ?: matcher.group(1)).toLong()
    }

    def alterAndWait = { tableName, statement ->
        sql statement
        waitForSchemaChangeDone {
            sql """SHOW ALTER TABLE COLUMN WHERE TableName = "${tableName}" ORDER BY CreateTime DESC LIMIT 1"""
            time 120
        }
    }

    sql "SET enable_add_index_for_new_data = false"
    // LIKE reaches the NGRAM_BF index only when it is pushed down to the storage layer.
    sql "SET enable_function_pushdown = true"
    sql "SET enable_condition_cache = false"
    sql "SET enable_sql_cache = false"
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql "SET parallel_pipeline_task_num = 1"
    sql "SET parallel_scan_min_rows_per_scanner = 2097152"

    sql "DROP TABLE IF EXISTS test_bf_ngram_index_swap_to_ngram"
    sql """
        CREATE TABLE test_bf_ngram_index_swap_to_ngram (
            k1 INT,
            v1 VARCHAR(32),
            INDEX idx_v1_bf (v1) USING BLOOMFILTER
        )
        DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true"
        )
    """
    sql """INSERT INTO test_bf_ngram_index_swap_to_ngram VALUES (1, 'alpha'), (2, 'bravo'), (3, 'charlie')"""
    sql "SYNC"

    alterAndWait("test_bf_ngram_index_swap_to_ngram", """
        ALTER TABLE test_bf_ngram_index_swap_to_ngram DROP INDEX idx_v1_bf,
            ADD INDEX idx_v1_ngram (v1) USING NGRAM_BF PROPERTIES ("gram_size" = "3", "bf_size" = "256")
    """)
    order_qt_to_ngram_like "SELECT * FROM test_bf_ngram_index_swap_to_ngram WHERE v1 LIKE '%rav%' ORDER BY k1"

    profile("bf_ngram_index_swap_to_ngram_filters_existing_rows") {
        run {
            sql """/* bf_ngram_index_swap_to_ngram_filters_existing_rows */
                    SELECT * FROM test_bf_ngram_index_swap_to_ngram WHERE v1 LIKE '%xyz%'"""
            sleep(1000)
        }
        check { profileString, exception ->
            if (exception != null) {
                throw exception
            }
            assertEquals(3L, getRowsBloomFilterFiltered(profileString))
        }
    }

    // An equality probe reaches the page bloom filters only when its value is in the segment dictionary.
    // With 4 KB pages these rows span several pages, and 'v1' is only in the first one.
    sql "DROP TABLE IF EXISTS test_bf_ngram_index_swap_to_bf"
    sql """
        CREATE TABLE test_bf_ngram_index_swap_to_bf (
            k1 INT,
            v1 VARCHAR(32),
            INDEX idx_v1_ngram (v1) USING NGRAM_BF PROPERTIES ("gram_size" = "3", "bf_size" = "256")
        )
        DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "storage_page_size" = "4096"
        )
    """
    sql """INSERT INTO test_bf_ngram_index_swap_to_bf SELECT number, concat('v', number) FROM numbers("number" = "4096")"""
    sql "SYNC"

    alterAndWait("test_bf_ngram_index_swap_to_bf", """
        ALTER TABLE test_bf_ngram_index_swap_to_bf DROP INDEX idx_v1_ngram,
            ADD INDEX idx_v1_bf (v1) USING BLOOMFILTER
    """)
    order_qt_to_bf_eq "SELECT * FROM test_bf_ngram_index_swap_to_bf WHERE v1 = 'v1' ORDER BY k1"

    profile("bf_ngram_index_swap_to_bf_filters_existing_rows") {
        run {
            sql """/* bf_ngram_index_swap_to_bf_filters_existing_rows */
                    SELECT * FROM test_bf_ngram_index_swap_to_bf WHERE v1 = 'v1'"""
            sleep(1000)
        }
        check { profileString, exception ->
            if (exception != null) {
                throw exception
            }
            assertTrue(getRowsBloomFilterFiltered(profileString) > 0,
                    "the BLOOMFILTER index skipped no page of the existing rows")
        }
    }
}
