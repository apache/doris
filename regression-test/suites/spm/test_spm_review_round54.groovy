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

suite("test_spm_review_round54", "spm") {

    // An explicit INDEX is part of the user query's semantics, not an optimizer hint.
    // Capture preserves its per-scan provenance while the ordinary selected index remains unpinned.
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"

    def ownBaselines = {
        sql("""SHOW BASELINE PLANS""").findAll { it[1].toString().contains("spm_r54_agg") }
    }
    def dropOwnBaselines = {
        ownBaselines().each { row ->
            sql """DROP BASELINE PLAN ${row[0]}"""
        }
    }
    dropOwnBaselines()

    def explainOf = { String query -> sql("""EXPLAIN ${query}""").toString() }
    def createBaseline = { String bind, String plan ->
        (sql('CREATE GLOBAL BASELINE PLAN "' + bind + '" WITH "' + plan + '"')[0][0] as Long)
    }

    // ==================== setup: an aggregate-key table with a COARSER rollup ====================
    sql """DROP TABLE IF EXISTS spm_r54_agg"""
    sql """
        CREATE TABLE spm_r54_agg (
            k1 INT,
            k2 INT,
            v INT SUM
        )
        AGGREGATE KEY(k1, k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql """INSERT INTO spm_r54_agg VALUES (1, 1, 10), (1, 2, 20), (2, 1, 5)"""
    sql """ALTER TABLE spm_r54_agg ADD ROLLUP mv(k1, v)"""
    String rollupState = "NOT_FINISHED"
    Awaitility.await().atMost(60, TimeUnit.SECONDS).with().pollDelay(100, TimeUnit.MILLISECONDS).until(() -> {
        rollupState = sql("""SHOW ALTER TABLE ROLLUP WHERE TableName = 'spm_r54_agg'
                ORDER BY CreateTime DESC LIMIT 1""")[0][8]
        return rollupState == "FINISHED" || rollupState == "CANCELLED"
    })
    assertEquals("FINISHED", rollupState, "the rollup must be built before it is queried")

    String pinned = "SELECT k1, v FROM spm_r54_agg INDEX mv"
    String unpinned = "SELECT k1, v FROM spm_r54_agg"
    // precondition: the rollup really is COARSER - the forced index scan aggregates k2 away
    assertEquals([[1, 30], [2, 5]], sql(pinned).sort(),
            "the forced INDEX scan must read the coarser rollup")
    assertEquals([[1, 10], [1, 20], [2, 5]], sql(unpinned).sort(),
            "without the pin the base table keeps one row per (k1, k2)")

    // ==================== #2: the INDEX pin is never frozen away ====================
    long pinnedId = createBaseline(pinned, pinned)
    def stored = sql("""SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'), plan_sql FROM __internal_schema.spm_baselines
            WHERE id = ${pinnedId}""")
    assertTrue(stored[0][0].toString() in ["1", "true"])
    assertTrue(stored[0][1].toString().contains("INDEX mv"), stored[0][1].toString())
    assertTrue(explainOf(pinned).contains("SPM baseline hit: id=${pinnedId},"))
    order_qt_pinned pinned
    order_qt_unpinned unpinned

    // a caller WITHOUT the pin never matches the pinned baseline (the digest carries INDEX)
    String unpinnedExplain = explainOf(unpinned)
    assertTrue(!unpinnedExplain.contains("SPM baseline hit: id=${pinnedId}"),
            "an unpinned caller must not reuse a pinned baseline: " + unpinnedExplain)
    assertEquals([[1, 10], [1, 20], [2, 5]], sql(unpinned).sort(),
            "the unpinned caller keeps reading the base table")

    String joined = "SELECT a.k1,a.v,b.v FROM spm_r54_agg INDEX mv a " +
            "JOIN spm_r54_agg b ON a.k1=b.k1 WHERE a.k1>=1 ORDER BY a.k1,a.v,b.v"
    long joinedId = createBaseline(joined, joined)
    def joinStored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${joinedId}")[0]
    assertTrue(joinStored[0].toString() in ["1", "true"], joinStored.toString())
    assertEquals(1, joinStored[1].toString().count("INDEX mv"))
    String joinedVariant = joined.replace(">=1", ">=2")
    assertTrue(explainOf(joinedVariant).contains("SPM baseline hit: id=${joinedId},"))
    def replayed = sql(joined)
    def replayedVariant = sql(joinedVariant)
    order_qt_index_join joined
    order_qt_index_join_variant joinedVariant
    sql "SET enable_spm_rewrite=false"
    assertEquals(sql(joined), replayed)
    assertEquals(sql(joinedVariant), replayedVariant)
    order_qt_index_join_native joined
    order_qt_index_join_variant_native joinedVariant
    sql "SET enable_spm_rewrite=true"

    // ... and the guard is specific to the pin: a statement WITHOUT an INDEX clause on the
    // same table is still frozen (the normal decompile path is untouched)
    String control = "SELECT k1 FROM spm_r54_agg"
    long controlId = createBaseline(control, control)
    def controlStored = sql("""SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines
            WHERE id = ${controlId}""")
    assertEquals("true", controlStored[0][0].toString(),
            "a statement without an INDEX pin must keep the normal frozen replay")
    String controlExplain = explainOf(control)
    assertTrue(controlExplain.contains("SPM baseline hit: id=${controlId}"),
            "the control baseline must be hit: " + controlExplain)

    // A new rollup with the same name must not reuse the captured index identity.
    sql "ALTER TABLE spm_r54_agg DROP ROLLUP mv"
    sql "ALTER TABLE spm_r54_agg ADD ROLLUP mv(k1, v)"
    rollupState = "NOT_FINISHED"
    Awaitility.await().atMost(60, TimeUnit.SECONDS).with().pollDelay(100, TimeUnit.MILLISECONDS).until(() -> {
        rollupState = sql("""SHOW ALTER TABLE ROLLUP WHERE TableName = 'spm_r54_agg'
                ORDER BY CreateTime DESC LIMIT 1""")[0][8]
        return rollupState == "FINISHED" || rollupState == "CANCELLED"
    })
    assertEquals("FINISHED", rollupState)
    assertFalse(explainOf(pinned).contains("SPM baseline hit: id=${pinnedId},"))
    order_qt_index_recreated pinned
}
