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

// DROP INDEX of an old ANN index and BUILD INDEX of a new ANN index on the same
// column are separate index change jobs. When both jobs are in flight, the new
// build can append its ANN index to a rowset schema that still contains the old
// ANN index. TabletSchema::ann_index() returns the first ANN index for the
// column, so the writer for the requested (second) index is never created while
// the column is still added to the read projection. The build then looks up a
// missing writer and crashes the BE.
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
    // Repeat to make the race deterministic enough for a regression test: the new
    // build wins the tablet lock in some rounds and exposes the double-ANN schema.
    for (int i = 0; i < 20; i++) {
        def oldIndex = "idx_v${i}"
        def newIndex = "idx_v${i + 1}"
        def metric = (i % 2 == 0) ? "inner_product" : "l2_distance"
        def beforeJobId = buildIndexJobs().collect { it[0].toString().toLong() }.max()

        // Do not wait for the DROP INDEX job here. The new index intentionally has
        // a different metric_type from the old one, so the old ANN index is not
        // removed when the new index is appended.
        sql """DROP INDEX ${oldIndex} ON ann_index_drop_build_concurrent"""
        sql """
            CREATE INDEX ${newIndex} ON ann_index_drop_build_concurrent(embedding) USING ANN
            PROPERTIES("dim" = "3", "index_type" = "hnsw", "metric_type" = "${metric}")
        """
        sql "BUILD INDEX ${newIndex} ON ann_index_drop_build_concurrent"

        long deadline = System.currentTimeMillis() + 60000
        def newJobs = []
        while (System.currentTimeMillis() < deadline) {
            newJobs = buildIndexJobs().findAll { it[0].toString().toLong() > beforeJobId }
            if (newJobs.size() >= 2 && newJobs.every { isFinalState(it) }) {
                break
            }
            sleep(200)
        }
        assertTrue(anyBackendAlive(), "BE died during DROP/BUILD INDEX race; jobs: ${describeJobs(newJobs)}")
        assertTrue(newJobs.size() >= 2, "expected DROP INDEX and BUILD INDEX jobs")
        assertTrue(newJobs.every { it[7].toString() == "FINISHED" },
                "index change job did not finish: ${describeJobs(newJobs)}")
    }

    def rows = sql "SELECT count(*) FROM ann_index_drop_build_concurrent"
    assertEquals(rows[0][0].toString().toLong(), 1000L)
    // The last loop iteration creates idx_v20 with l2_distance; id 500 is the
    // unique nearest vector to [500, 1, 2].
    def nearest = sql """
        SELECT id FROM ann_index_drop_build_concurrent
        ORDER BY l2_distance_approximate(embedding, [500.0, 1.0, 2.0]) LIMIT 1
    """
    assertEquals(nearest[0][0].toString().toInt(), 500)
}
