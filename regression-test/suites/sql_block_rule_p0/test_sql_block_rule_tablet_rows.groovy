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

import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_sql_block_rule_tablet_rows", "nonConcurrent") {
    sql "DROP SQL_BLOCK_RULE IF EXISTS block_tablet_rows"
    sql "DROP TABLE IF EXISTS block_tablet_rows_tbl"
    sql """
        CREATE TABLE block_tablet_rows_tbl (k INT NOT NULL, v INT NOT NULL)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 4
        PROPERTIES ("replication_num" = "1")
    """
    // These four INT keys hash to distinct buckets with deliberately unequal row counts.
    sql """
        INSERT INTO block_tablet_rows_tbl VALUES
        (0,1),(0,2),(0,3),(1,1),(2,1),(2,2),(3,1),(3,2),(3,3),(3,4)
    """
    sql "DROP TABLE IF EXISTS block_point_sample"
    sql """
        CREATE TABLE block_point_sample (k INT NOT NULL, id INT NOT NULL, v INT)
        UNIQUE KEY(k, id)
        DISTRIBUTED BY HASH(k) BUCKETS 4
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "store_row_column" = "true")
    """
    // Each possible initial sample has one row, so the check is independent of the random seed.
    sql "INSERT INTO block_point_sample VALUES (0,1,0),(1,1,1),(2,1,2),(3,1,3)"
    sql "SYNC"
    Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until({
        def stats = sql_return_maparray "SHOW INDEX STATS block_tablet_rows_tbl block_tablet_rows_tbl"
        def pointStats = sql_return_maparray "SHOW INDEX STATS block_point_sample block_point_sample"
        (stats[0]["report_row_count_for_nereids"] as long) == 10 &&
                (pointStats[0]["report_row_count_for_nereids"] as long) == 4
    })

    try {
        sql """
            CREATE SQL_BLOCK_RULE block_tablet_rows
            PROPERTIES ("cardinality" = "3", "global" = "true", "enable" = "true")
        """
        qt_single "SELECT count(*) FROM block_tablet_rows_tbl WHERE k = 1"
        // Short-circuit dispatch rebuilds the scan ranges and can sample a different tablet.
        explain {
            sql "SELECT v FROM block_point_sample TABLESAMPLE(1 ROWS) WHERE k = 3 AND id = 1"
            contains "SHORT-CIRCUIT"
            contains "tablets=1/4"
            contains "cardinality=4,"
            contains "estimatedScanRows=4\n"
        }
        test {
            sql "SELECT v FROM block_point_sample TABLESAMPLE(1 ROWS) WHERE k = 3 AND id = 1"
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        // Both recovery modes keep the original ten-row scan estimate for the same lookup.
        test {
            sql "SELECT /*+ SET_VAR(skip_bad_tablet=true) */ count(*) FROM block_tablet_rows_tbl WHERE k = 1"
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        test {
            sql """SELECT /*+ SET_VAR(skip_missing_version=true, enable_query_cache=true) */ count(*)
                   FROM block_tablet_rows_tbl WHERE k = 1"""
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        // Equality with the threshold is allowed, even when two buckets are selected.
        qt_boundary "SELECT count(*) FROM block_tablet_rows_tbl WHERE k IN (1, 2)"
        test {
            sql "SELECT count(*) FROM block_tablet_rows_tbl WHERE k IN (0, 1)"
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        // A selective filter on v does not reduce the four rows of the selected bucket.
        test {
            sql "SELECT count(*) FROM block_tablet_rows_tbl WHERE k = 3 AND v = 1"
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        // LIMIT applies after the residual predicate, which matches none of the four input rows.
        test {
            sql """SELECT v FROM block_tablet_rows_tbl
                   WHERE k = 3 AND reverse(CAST(v AS STRING)) = 'needle' LIMIT 1"""
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        // A bare count(*) can be folded to a constant without a scan.
        test {
            sql "SELECT k, v FROM block_tablet_rows_tbl"
            exception "sql hits sql block rule: block_tablet_rows, reach cardinality : 3"
        }
        explain {
            sql "SELECT count(*) FROM block_tablet_rows_tbl WHERE k = 3 AND v = 1"
            contains "tablets=1/4"
            contains "cardinality=10,"
            contains "estimatedScanRows=4\n"
        }
        explain {
            sql "SELECT k, v FROM block_tablet_rows_tbl"
            contains "tablets=4/4"
            notContains "estimatedScanRows="
        }
        explain {
            sql "SELECT k, v FROM block_tablet_rows_tbl WHERE v > 1"
            contains "tablets=4/4"
            notContains "estimatedScanRows="
        }
    } finally {
        sql "DROP SQL_BLOCK_RULE IF EXISTS block_tablet_rows"
    }
}
