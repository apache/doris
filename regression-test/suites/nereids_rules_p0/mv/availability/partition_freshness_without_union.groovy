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

suite("partition_freshness_without_union") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_materialized_view_rewrite = true"
    sql "SET enable_materialized_view_union_rewrite = false"

    sql "DROP MATERIALIZED VIEW IF EXISTS mv_partition_freshness_without_union"
    sql "DROP TABLE IF EXISTS partition_freshness_base"
    sql """
        CREATE TABLE partition_freshness_base (k INT NOT NULL)
        DUPLICATE KEY(k)
        PARTITION BY RANGE(k) (
            PARTITION p1 VALUES LESS THAN (10),
            PARTITION p2 VALUES LESS THAN (20)
        )
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
    """
    sql "INSERT INTO partition_freshness_base VALUES (1), (10)"
    sql """
        CREATE MATERIALIZED VIEW mv_partition_freshness_without_union
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL
        PARTITION BY (k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1', 'grace_period' = '0')
        AS SELECT k FROM partition_freshness_base
    """
    waitingMTMVTaskFinishedByMvName("mv_partition_freshness_without_union")

    // Keep p1 fresh and make p2 stale without refreshing the view.
    sql "INSERT INTO partition_freshness_base VALUES (11)"
    sql "SYNC"

    // Prefer the MV when it is eligible so plan assertions do not depend on small-table cost estimates.
    def allQuery = """
        SELECT /*+ USE_MV(mv_partition_freshness_without_union) */ SUM(k)
        FROM partition_freshness_base
    """
    explain {
        sql allQuery
        contains "partition_freshness_base(partition_freshness_base)"
        notContains "mv_partition_freshness_without_union(mv_partition_freshness_without_union)"
    }
    order_qt_all_partitions allQuery

    def freshQuery = "${allQuery} WHERE k < 10"
    explain {
        sql freshQuery
        contains "mv_partition_freshness_without_union(mv_partition_freshness_without_union)"
        contains "partitions=1/2"
    }
    order_qt_fresh_partition freshQuery

    def staleQuery = "${allQuery} WHERE k >= 10"
    explain {
        sql staleQuery
        contains "partition_freshness_base(partition_freshness_base)"
        notContains "mv_partition_freshness_without_union(mv_partition_freshness_without_union)"
    }
    order_qt_stale_partition staleQuery
}
