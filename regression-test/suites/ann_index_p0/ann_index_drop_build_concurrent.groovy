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

import java.sql.SQLException

// A replacement BUILD must not race the pending DROP on the same vector column.
// On an unfixed BE, BUILD can see the old ANN ID first and write through a missing writer.
suite("ann_index_drop_build_concurrent", "nonConcurrent") {
    if (isCloudMode()) {
        return
    }

    def buildIndexJobs = {
        sql """SHOW BUILD INDEX WHERE TableName = "ann_index_drop_build_concurrent" """
    }

    def isFinalState = { row ->
        def state = row[7].toString()
        return state == "FINISHED" || state == "CANCELLED"
    }

    def anyBackendAlive = {
        sql("SHOW BACKENDS").any { it[9].toString() == "true" }
    }

    def describeJobs = { rows ->
        rows.collect { "${it[0]}:${it[7]}" }.join(", ")
    }

    def waitJobsFinal = { int timeoutMs, long sinceJobId ->
        long deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            def rows = buildIndexJobs().findAll { it[0].toString().toLong() > sinceJobId }
            if (!rows.isEmpty() && rows.every { isFinalState(it) }) {
                return rows
            }
            sleep(200)
        }
        assertTrue(false, "timeout waiting for all build index jobs to finish")
    }

    sql "DROP TABLE IF EXISTS ann_index_drop_build_concurrent"
    // A failed earlier run may have left historical CANCELLED jobs with the same
    // table name in SHOW BUILD INDEX; ignore anything not created by this run.
    def previousJobs = buildIndexJobs()
    long previousJobId = previousJobs.isEmpty()
            ? 0L : previousJobs.collect { it[0].toString().toLong() }.max()
    sql """
        CREATE TABLE ann_index_drop_build_concurrent (
            id INT NOT NULL,
            embedding ARRAY<FLOAT> NOT NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    sql """
        INSERT INTO ann_index_drop_build_concurrent
        SELECT number, array(CAST(number AS FLOAT), 1.0, 2.0)
        FROM numbers("number" = "1000")
    """
    sql """
        CREATE INDEX idx_v0 ON ann_index_drop_build_concurrent(embedding) USING ANN
        PROPERTIES("dim" = "3", "index_type" = "hnsw", "metric_type" = "l2_distance")
    """
    sql "BUILD INDEX idx_v0 ON ann_index_drop_build_concurrent"

    def initialJobs = waitJobsFinal(60000, previousJobId)
    assertTrue(initialJobs.every { it[7].toString() == "FINISHED" }, "initial ANN index build failed")

    // The race window is between DROP INDEX being submitted and its job finishing.
    // Check overlap at the end so an unfixed BE still exercises the race even if
    // DROP happens to win the first few rounds.
    boolean sawOverlap = false
    for (int i = 0; i < 20; i++) {
        def oldIndex = "idx_v${i}"
        def newIndex = "idx_v${i + 1}"
        def metric = (i % 2 == 0) ? "inner_product" : "l2_distance"
        def beforeJobId = buildIndexJobs().collect { it[0].toString().toLong() }.max()

        // Change the metric so that the BE cannot reuse the old definition.
        sql """DROP INDEX ${oldIndex} ON ann_index_drop_build_concurrent"""
        sql """
            CREATE INDEX ${newIndex} ON ann_index_drop_build_concurrent(embedding) USING ANN
            PROPERTIES("dim" = "3", "index_type" = "hnsw", "metric_type" = "${metric}")
        """
        def build = "BUILD INDEX ${newIndex} ON ann_index_drop_build_concurrent"
        try {
            sql build
        } catch (SQLException e) {
            // DROP may already have finished. Only retry an explicit unfinished-job conflict.
            if (!e.message.contains("has an unfinished ANN index change job")) {
                throw e
            }
            def dropJobs = waitJobsFinal(60000, beforeJobId)
            assertEquals(1, dropJobs.size())
            assertEquals("FINISHED", dropJobs[0][7].toString())
            sql build
        }

        long deadline = System.currentTimeMillis() + 60000
        def newJobs = []
        while (System.currentTimeMillis() < deadline) {
            newJobs = buildIndexJobs().findAll { it[0].toString().toLong() > beforeJobId }
            if (newJobs.count { !isFinalState(it) } > 1) {
                sawOverlap = true
            }
            if (newJobs.size() >= 2 && newJobs.every { isFinalState(it) }) {
                break
            }
            sleep(200)
        }
        assertTrue(anyBackendAlive(), "BE died during DROP/BUILD INDEX race; jobs: ${describeJobs(newJobs)}")
        assertEquals(2, newJobs.size(), "expected DROP INDEX and BUILD INDEX jobs")
        assertTrue(newJobs.every { it[7].toString() == "FINISHED" },
                "index change job did not finish: ${describeJobs(newJobs)}")
    }

    assertFalse(sawOverlap, "DROP and replacement BUILD were both unfinished on the same partition")
    def indexes = sql "SHOW INDEX FROM ann_index_drop_build_concurrent"
    assertEquals(["idx_v20"], indexes.collect { it[2].toString() })
    def rows = sql "SELECT count(*) FROM ann_index_drop_build_concurrent"
    assertEquals(rows[0][0].toString().toLong(), 1000L)
    // The last loop iteration creates idx_v20 with l2_distance; id 500 is the
    // unique nearest vector to [500, 1, 2].
    def nearest = sql """
        SELECT id FROM ann_index_drop_build_concurrent
        ORDER BY l2_distance_approximate(embedding, [500.0, 1.0, 2.0]) LIMIT 1
    """
    assertEquals(nearest[0][0].toString().toInteger(), 500)
}
