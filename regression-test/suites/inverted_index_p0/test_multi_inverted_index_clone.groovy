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

import java.util.concurrent.TimeUnit
import org.awaitility.Awaitility

suite("test_multi_inverted_index_clone", "p0,nonConcurrent") {
    if (isCloudMode()) {
        return
    }

    def aliveBackends = sql_return_maparray("SHOW BACKENDS").findAll { it.Alive.toString() == "true" }
    if (aliveBackends.size() < 2) {
        logger.info("Skip test_multi_inverted_index_clone because alive backend num is ${aliveBackends.size()}")
        return
    }
    int replicaNum = Math.min(aliveBackends.size(), 3)

    sql """ DROP TABLE IF EXISTS test_multi_inverted_index_clone """
    sql """
        CREATE INVERTED INDEX CHAR_FILTER IF NOT EXISTS cf_71271_nfkc
        PROPERTIES ('type' = 'icu_normalizer', 'name' = 'nfkc_cf')
    """
    sql """
        CREATE INVERTED INDEX ANALYZER IF NOT EXISTS analyzer_71271_icu
        PROPERTIES ('char_filter' = 'cf_71271_nfkc', 'tokenizer' = 'icu', 'token_filter' = 'lowercase')
    """
    sql """
        CREATE INVERTED INDEX TOKENIZER IF NOT EXISTS bigram_tok
        PROPERTIES ('type' = 'ngram', 'min_gram' = '2', 'max_gram' = '2', 'token_chars' = 'letter,digit')
    """
    sql """
        CREATE INVERTED INDEX ANALYZER IF NOT EXISTS analyzer_71271_bigram
        PROPERTIES ('tokenizer' = 'bigram_tok', 'token_filter' = 'lowercase')
    """

    sql """
        CREATE TABLE test_multi_inverted_index_clone (
            k1 BIGINT NOT NULL,
            k2 BIGINT NOT NULL,
            txt TEXT,
            updated_at DATETIME NOT NULL,
            INDEX idx_icu (txt) USING INVERTED PROPERTIES("analyzer" = "analyzer_71271_icu", "support_phrase" = "true"),
            INDEX idx_bigram (txt) USING INVERTED PROPERTIES("analyzer" = "analyzer_71271_bigram", "support_phrase" = "true")
        )
        UNIQUE KEY(k1, k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "${replicaNum}",
            "min_load_replica_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "inverted_index_storage_format" = "V3",
            "function_column.sequence_col" = "updated_at",
            "disable_auto_compaction" = "true"
        )
    """

    // Analyzer policies are pushed to BEs via heartbeat; wait until all replicas accept the first load.
    Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until {
        try {
            sql """
                INSERT INTO test_multi_inverted_index_clone
                SELECT number % 10, number, concat('営業職を募集 Sales engineer ', number), '2026-01-01 00:00:00'
                FROM numbers("number" = "20")
            """
            return true
        } catch (Exception e) {
            logger.info("Waiting for analyzer policy sync to all BEs: ${e.message}")
            return false
        }
    }
    sql """
        INSERT INTO test_multi_inverted_index_clone
        SELECT number % 10, 20 + number, concat('営業職を募集 Marketing lead ', number), '2026-01-01 00:01:00'
        FROM numbers("number" = "20")
    """

    def getRowsetVersions = { String metaUrl ->
        def (code, out, err) = curl("GET", metaUrl)
        assertEquals(0, code)
        return parseJson(out.trim()).rs_metas.collect { [it.start_version as long, it.end_version as long] }
    }

    // With min_load_replica_num = 1, wait until every replica has published both warm-up loads (version 3)
    // on disk before building the clone gap.
    long warmUpVersion = 3L
    Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until {
        def curReplicas = sql_return_maparray("SHOW TABLETS FROM test_multi_inverted_index_clone")
        curReplicas.size() == replicaNum && curReplicas.every {
            (it.Version as long) == warmUpVersion && it.LstFailedVersion.toString() == "-1"
                    && getRowsetVersions(it.MetaUrl).collect { v -> v[1] }.max() == warmUpVersion
        }
    }

    def replicas = sql_return_maparray("SHOW TABLETS FROM test_multi_inverted_index_clone")
            .sort { a, b -> (a.ReplicaId as long) <=> (b.ReplicaId as long) }
    assertEquals(replicaNum, replicas.size())
    def targetReplica = replicas.last()
    String tabletId = targetReplica.TabletId
    String targetBeId = targetReplica.BackendId
    int targetReplicaIdx = replicas.size() - 1
    String targetReplicaId = targetReplica.ReplicaId
    long baseVersion = targetReplica.Version as long
    long expectedVersion = baseVersion + 2

    // A BAD replica on a table whose replicas cover every alive BE is FORCE_REDUNDANT, so the scheduler
    // could drop and recreate it with a full clone. Keep the scheduler off while the version gap is built,
    // so that repair can only be an incremental clone onto the existing replica.
    setFeConfigTemporary([disable_tablet_scheduler: true]) {
        // Mark the target replica bad so subsequent loads skip it on disk.
        sql """
            ADMIN SET REPLICA STATUS PROPERTIES(
                "tablet_id" = "${tabletId}",
                "backend_id" = "${targetBeId}",
                "status" = "bad"
            )
        """

        sql """
            INSERT INTO test_multi_inverted_index_clone
            SELECT number % 10, 40 + number, concat('営業職を募集 Sales engineer ', 40 + number), '2026-01-01 00:02:00'
            FROM numbers("number" = "20")
        """
        sql """
            INSERT INTO test_multi_inverted_index_clone
            SELECT number % 10, 60 + number, concat('開発職を募集 Backend developer ', 60 + number), '2026-01-01 00:03:00'
            FROM numbers("number" = "20")
        """

        // The target replica must be the original one and must miss the two new versions on disk.
        def gapReplica = sql_return_maparray("SHOW TABLETS FROM test_multi_inverted_index_clone")
                .find { it.BackendId.toString() == targetBeId }
        assertNotNull(gapReplica)
        assertEquals(targetReplicaId, gapReplica.ReplicaId.toString())
        assertEquals(baseVersion, getRowsetVersions(gapReplica.MetaUrl).collect { it[1] }.max())

        // Restore status to ok with last_failed_version set so TabletScheduler repairs it via incremental clone.
        sql """
            ADMIN SET REPLICA STATUS PROPERTIES(
                "tablet_id" = "${tabletId}",
                "backend_id" = "${targetBeId}",
                "status" = "ok"
            )
        """
        sql """
            ADMIN SET REPLICA VERSION PROPERTIES(
                "tablet_id" = "${tabletId}",
                "backend_id" = "${targetBeId}",
                "version" = "${baseVersion}",
                "last_failed_version" = "${expectedVersion}"
            )
        """
    }
    sql """ ADMIN REPAIR TABLE test_multi_inverted_index_clone """

    Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until {
        def curReplicas = sql_return_maparray("SHOW TABLETS FROM test_multi_inverted_index_clone")
        curReplicas.size() == replicaNum && curReplicas.every {
            (it.Version as long) == expectedVersion && it.LstFailedVersion.toString() == "-1"
        }
    }

    def repairedReplica = sql_return_maparray("SHOW TABLETS FROM test_multi_inverted_index_clone")
            .find { it.BackendId.toString() == targetBeId }
    assertNotNull(repairedReplica)
    // The original replica was repaired in place by incremental clone, not dropped and recreated.
    assertEquals(targetReplicaId, repairedReplica.ReplicaId.toString())
    def (code, out, err) = curl("GET", repairedReplica.MetaUrl)
    assertEquals(0, code)
    def jsonMeta = parseJson(out.trim())
    def topIndexIds = jsonMeta.schema.index.collect { it.index_id as long } as Set
    assertEquals(2, topIndexIds.size())
    for (def rsMeta : jsonMeta.rs_metas) {
        if (rsMeta.tablet_schema?.index != null && rsMeta.tablet_schema.index.size() > 0) {
            def rsIndexIds = rsMeta.tablet_schema.index.collect { it.index_id as long } as Set
            assertEquals(topIndexIds, rsIndexIds)
        }
    }

    sql """ SET use_fix_replica = ${targetReplicaIdx} """
    sql """ SET enable_match_without_inverted_index = false """
    sql """ SET enable_fallback_on_missing_inverted_index = false """
    order_qt_icu """
        SELECT k1, k2 FROM test_multi_inverted_index_clone
        WHERE txt MATCH_PHRASE '営業職' USING ANALYZER analyzer_71271_icu
        ORDER BY k1, k2 LIMIT 10
    """
    order_qt_bigram """
        SELECT k1, k2 FROM test_multi_inverted_index_clone
        WHERE txt MATCH_PHRASE 'Sales' USING ANALYZER analyzer_71271_bigram
        ORDER BY k1, k2 LIMIT 10
    """

    // Full compaction merges the cloned rowsets regardless of the cumulative compaction thresholds.
    trigger_and_wait_compaction("test_multi_inverted_index_clone", "full")
    def compactedVersions = getRowsetVersions(repairedReplica.MetaUrl)
    assertTrue(compactedVersions.any { it[0] < it[1] && it[0] <= baseVersion + 1 && it[1] >= expectedVersion },
            "repaired replica did not merge the cloned versions: ${compactedVersions}")

    order_qt_after_compact_icu """
        SELECT count(*) FROM test_multi_inverted_index_clone
        WHERE txt MATCH_PHRASE '営業職' USING ANALYZER analyzer_71271_icu
    """
    order_qt_after_compact_bigram """
        SELECT count(*) FROM test_multi_inverted_index_clone
        WHERE txt MATCH_PHRASE 'Sales' USING ANALYZER analyzer_71271_bigram
    """
}
