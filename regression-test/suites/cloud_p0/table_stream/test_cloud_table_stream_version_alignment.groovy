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

import org.apache.doris.regression.suite.ClusterOptions

suite("test_cloud_table_stream_version_alignment", "docker") {
    if (!isCloudMode()) {
        return
    }

    def options = new ClusterOptions()
    options.feConfigs.add("cloud_enable_version_syncer=false")
    options.feConfigs.add("enable_table_stream=true")
    options.feConfigs.add("enable_feature_changelog=true")
    options.setFeNum(2)
    options.setBeNum(1)
    options.cloudMode = true
    options.connectToFollower = true

    docker(options) {
        def assertStreamAndTableAligned = { String tableName, String streamName ->
            def diff = sql """
                (SELECT k, v FROM ${streamName} EXCEPT SELECT k, v FROM ${tableName})
                UNION ALL
                (SELECT k, v FROM ${tableName} EXCEPT SELECT k, v FROM ${streamName})
                UNION ALL
                (SELECT k, v FROM ${streamName} EXCEPT SELECT k, v FROM ${streamName}@reset())
                UNION ALL
                (SELECT k, v FROM ${streamName}@reset() EXCEPT SELECT k, v FROM ${streamName})
            """
            assertEquals(0, diff.size())
        }

        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 10000000"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 10000000"

        // Unconsumed dup table + append_only stream with stale follower FE version cache.
        sql "DROP TABLE IF EXISTS t_probe"
        sql "DROP TABLE IF EXISTS t_sink"
        sql """
            CREATE TABLE t_probe (
                k INT,
                v INT
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "changelog.enable" = "true"
            )
        """
        sql """
            CREATE TABLE t_sink (
                k INT,
                v INT
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        sql """
            CREATE STREAM s_probe ON TABLE t_probe
            PROPERTIES (
                "type" = "append_only",
                "show_initial_rows" = "true"
            )
        """

        // 1. Warm follower cache at empty v1, then insert (7, 100) on master (MS moves to v2).
        assertEquals(0, sql("SELECT k, v FROM t_probe").size())
        sql "INSERT INTO t_probe VALUES (7, 100)"

        // Follower still caches empty v1: base table, stream, and stream@reset() must all see 0 rows.
        assertEquals(0, sql("SELECT k, v FROM t_probe").size())
        assertEquals(0, sql("SELECT k, v FROM s_probe").size())
        assertEquals(0, sql("SELECT k, v FROM s_probe@reset()").size())
        assertStreamAndTableAligned("t_probe", "s_probe")

        // 2. Refresh follower cache to v2, then keep cache alive while inserting v3 on master.
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 0"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 0"
        assertEquals([[7, 100]], sql("SELECT k, v FROM t_probe ORDER BY k"))

        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 10000000"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 10000000"
        assertEquals([[7, 100]], sql("SELECT k, v FROM t_probe ORDER BY k"))

        // Insert (8, 200) commits v3 on master; follower still caches v2.
        sql "INSERT INTO t_probe VALUES (8, 200)"
        assertEquals([[7, 100]], sql("SELECT k, v FROM t_probe ORDER BY k"))
        assertEquals([[7, 100]], sql("SELECT k, v FROM s_probe ORDER BY k"))
        assertEquals([[7, 100]], sql("SELECT k, v FROM s_probe@reset() ORDER BY k"))
        assertStreamAndTableAligned("t_probe", "s_probe")

        // 3. Expire cache so follower sees v3: table, stream, and stream@reset() all see both rows.
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 0"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 0"
        assertEquals([[7, 100], [8, 200]], sql("SELECT k, v FROM t_probe ORDER BY k"))
        assertEquals([[7, 100], [8, 200]], sql("SELECT k, v FROM s_probe ORDER BY k"))
        assertEquals([[7, 100], [8, 200]], sql("SELECT k, v FROM s_probe@reset() ORDER BY k"))
        assertStreamAndTableAligned("t_probe", "s_probe")

        // 4. Consume stream into t_sink; subsequent stream read must be empty.
        sql "INSERT INTO t_sink SELECT k, v FROM s_probe"
        assertEquals([[7, 100], [8, 200]], sql("SELECT k, v FROM t_sink ORDER BY k"))
        assertEquals(0, sql("SELECT k, v FROM s_probe").size())

        // 5. IVM Join incremental & full refresh (exercises deltaL JOIN R_pre U L_post JOIN deltaR and @reset()).
        sql "DROP MATERIALIZED VIEW IF EXISTS ivm_join_mv"
        sql "DROP TABLE IF EXISTS ivm_l"
        sql "DROP TABLE IF EXISTS ivm_r"
        sql """
            CREATE TABLE ivm_l (
                id INT,
                k INT
            )
            UNIQUE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "changelog.enable" = "true",
                "changelog.need_historical_value" = "true",
                "enable_unique_key_merge_on_write" = "true"
            )
        """
        sql """
            CREATE TABLE ivm_r (
                id INT,
                k INT,
                v INT
            )
            UNIQUE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "changelog.enable" = "true",
                "changelog.need_historical_value" = "true",
                "enable_unique_key_merge_on_write" = "true"
            )
        """
        sql "INSERT INTO ivm_l VALUES (1, 10), (2, 20)"
        sql "INSERT INTO ivm_r VALUES (1, 10, 100), (2, 20, 200)"

        sql """
            CREATE MATERIALIZED VIEW ivm_join_mv
            BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
            DISTRIBUTED BY RANDOM BUCKETS 1
            PROPERTIES ("replication_num" = "1")
            AS
            SELECT ivm_l.k AS k, COUNT(*) AS cnt, SUM(ivm_r.v) AS sum_v
            FROM ivm_l
            INNER JOIN ivm_r ON ivm_l.k = ivm_r.k
            GROUP BY ivm_l.k
        """

        def assertIvmMatchesBase = {
            def expected = sql """
                SELECT ivm_l.k AS k, COUNT(*) AS cnt, SUM(ivm_r.v) AS sum_v
                FROM ivm_l
                INNER JOIN ivm_r ON ivm_l.k = ivm_r.k
                GROUP BY ivm_l.k
                ORDER BY k
            """
            def actual = sql "SELECT k, cnt, sum_v FROM ivm_join_mv ORDER BY k"
            assertEquals(expected, actual)
        }

        // Complete refresh establishes baseline (via stream@reset()).
        sql "REFRESH MATERIALIZED VIEW ivm_join_mv COMPLETE"
        waitingMTMVTaskFinishedByMvName("ivm_join_mv")
        assertIvmMatchesBase()

        // Both sides receive matching rows simultaneously -> non-empty cross term (deltaL JOIN deltaR).
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 10000000"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 10000000"
        sql "INSERT INTO ivm_l VALUES (3, 10), (4, 30)"
        sql "INSERT INTO ivm_r VALUES (3, 10, 50), (4, 30, 300)"

        sql "REFRESH MATERIALIZED VIEW ivm_join_mv INCREMENTAL"
        waitingMTMVTaskFinishedByMvName("ivm_join_mv")
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 0"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 0"
        assertIvmMatchesBase()

        // Second incremental round with updates and deletes on both sides.
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 10000000"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 10000000"
        sql "INSERT INTO ivm_r VALUES (3, 10, 80)"
        sql "DELETE FROM ivm_l WHERE id = 2"
        sql "INSERT INTO ivm_l VALUES (5, 30)"

        sql "REFRESH MATERIALIZED VIEW ivm_join_mv INCREMENTAL"
        waitingMTMVTaskFinishedByMvName("ivm_join_mv")
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 0"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 0"
        assertIvmMatchesBase()

        // Full refresh again (COMPLETE via @reset()) must match base join query.
        sql "REFRESH MATERIALIZED VIEW ivm_join_mv COMPLETE"
        waitingMTMVTaskFinishedByMvName("ivm_join_mv")
        assertIvmMatchesBase()

        // 6. Stale v1 follower cache with consumed stream offset ahead in MS:
        //    stream scan must not be pruned to empty, and consuming it must not lose rows.
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 10000000"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 10000000"
        sql "DROP TABLE IF EXISTS t_stream_stale_v1"
        sql "DROP TABLE IF EXISTS t_stream_stale_v1_sink"
        sql """
            CREATE TABLE t_stream_stale_v1 (
                k INT,
                v VARCHAR(32)
            )
            UNIQUE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "enable_unique_key_merge_on_write" = "true",
                "changelog.enable" = "true",
                "changelog.need_historical_value" = "true"
            )
        """
        sql """
            CREATE TABLE t_stream_stale_v1_sink (
                k INT,
                v VARCHAR(32)
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES ("replication_num" = "1")
        """
        sql "CREATE STREAM s_stream_stale_v1 ON TABLE t_stream_stale_v1"

        // Warm follower cache at empty v1.
        assertEquals(0, sql("SELECT k, v FROM t_stream_stale_v1").size())

        // Master writes v2, consumes stream (advancing offset_tso past v1), and writes v3 while follower stays at v1.
        def curDb = sql("SELECT DATABASE()")[0][0].toString()
        def masterFe = cluster.getMasterFe()
        connect(context.config.jdbcUser, context.config.jdbcPassword,
                "jdbc:mysql://${masterFe.host}:${masterFe.queryPort}/${curDb}") {
            sql "INSERT INTO t_stream_stale_v1 VALUES (1, 'a1')"
            sql "INSERT INTO t_stream_stale_v1_sink SELECT k, v FROM s_stream_stale_v1"
            sql "INSERT INTO t_stream_stale_v1 VALUES (2, 'a2')"
        }

        // Follower cache is still stale at v1, but stream read state adopts MS v3:
        // stream scan must NOT be pruned to empty and consuming it must NOT lose (2, 'a2').
        assertEquals([[2, "a2"]], sql("SELECT k, v FROM s_stream_stale_v1 ORDER BY k"))
        sql "INSERT INTO t_stream_stale_v1_sink SELECT k, v FROM s_stream_stale_v1"
        assertEquals(0, sql("SELECT k, v FROM s_stream_stale_v1").size())
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 0"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 0"
        assertEquals([[1, "a1"], [2, "a2"]], sql("SELECT k, v FROM t_stream_stale_v1_sink ORDER BY k"))

        // 7. MoW and DUP FOR TIME AS OF when follower FE partition version cache is stale at empty v1:
        //    unchanged surviving base-table rows must not be silently pruned.
        sql "SET GLOBAL cloud_table_version_cache_ttl_ms = 10000000"
        sql "SET GLOBAL cloud_partition_version_cache_ttl_ms = 10000000"
        sql "DROP TABLE IF EXISTS t_tt_mow"
        sql "DROP TABLE IF EXISTS t_tt_dup"
        sql """
            CREATE TABLE t_tt_mow (
                k INT,
                v VARCHAR(32)
            )
            UNIQUE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "enable_unique_key_merge_on_write" = "true",
                "changelog.enable" = "true",
                "changelog.need_historical_value" = "true"
            )
        """
        sql """
            CREATE TABLE t_tt_dup (
                k INT,
                v VARCHAR(32)
            )
            DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "changelog.enable" = "true"
            )
        """

        // Warm follower cache at empty v1 for both tables.
        assertEquals(0, sql("SELECT k, v FROM t_tt_mow").size())
        assertEquals(0, sql("SELECT k, v FROM t_tt_dup").size())

        // Insert initial rows on master (v2), record T1, then mutate only k=2 on MoW / insert k=3 on DUP (v3).
        sql "INSERT INTO t_tt_mow VALUES (1, 'keep1'), (2, 'old2')"
        sql "INSERT INTO t_tt_dup VALUES (1, 'keep1'), (2, 'old2')"
        sleep(2000)
        def t1 = sql("SELECT DATE_FORMAT(NOW(), '%Y-%m-%d %H:%i:%s')")[0][0].toString()
        sleep(2000)
        sql "INSERT INTO t_tt_mow VALUES (2, 'new2')"
        sql "INSERT INTO t_tt_dup VALUES (3, 'after3')"

        // Follower cache is still stale at v1: FOR TIME AS OF must return both (1, 'keep1') and (2, 'old2').
        assertEquals([[1, "keep1"], [2, "old2"]],
                sql("SELECT k, v FROM t_tt_mow FOR TIME AS OF '${t1}' ORDER BY k"))
        assertEquals([[1, "keep1"], [2, "old2"]],
                sql("SELECT k, v FROM t_tt_dup FOR TIME AS OF '${t1}' ORDER BY k"))

        // 8. Same-statement join of a Table Stream and MoW FOR TIME AS OF on the same base table:
        //    time-travel must still return the full historical snapshot (not downgraded by stream pinning).
        sql "CREATE STREAM s_tt_mow ON TABLE t_tt_mow"
        assertEquals([[1, "keep1"], [2, "old2"]], sql("""
            SELECT t.k, t.v
            FROM t_tt_mow FOR TIME AS OF '${t1}' t
            LEFT JOIN (SELECT DISTINCT k FROM s_tt_mow) s ON t.k = s.k
            ORDER BY t.k
        """))
    }
}
