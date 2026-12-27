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

suite("bucketed_hash_agg_num_buckets") {
    sql "set enable_sql_cache=false"
    // Bucketed aggregation is disabled while spill is enabled, including in fuzzy sessions.
    sql "set enable_spill=false"
    sql "set enable_force_spill=false"
    sql "set enable_bucketed_hash_agg=false"
    sql "set be_number_for_test=1"
    sql "set agg_phase=1"
    sql "set bucketed_agg_min_input_rows=0"
    sql "set bucketed_agg_max_group_keys=0"
    sql "set bucketed_agg_high_card_threshold=1.0"

    sql "DROP TABLE IF EXISTS bucketed_agg_num_buckets_test"
    sql """
        CREATE TABLE bucketed_agg_num_buckets_test (
            id INT NOT NULL,
            distribution_key INT NOT NULL,
            numeric_grp INT NOT NULL,
            nullable_numeric_grp INT,
            non_null_grp VARCHAR(32) NOT NULL,
            grp VARCHAR(32),
            val BIGINT,
            freeze_key INT NOT NULL
        ) DUPLICATE KEY(id, distribution_key)
        DISTRIBUTED BY HASH(distribution_key) BUCKETS 4
        PROPERTIES('replication_num'='1')
    """
    // The distribution key is absent from every GROUP BY, preserving the hash-distribute
    // shape required by bucketed fusion even for the all-distinct id cases.
    // Multiple input batches exercise both local table growth and merging across sink instances.
    sql """
        INSERT INTO bucketed_agg_num_buckets_test
        SELECT number, number % 13, number % 11, IF(number % 8 = 0, NULL, number % 11),
               CAST(number % 7 AS VARCHAR(32)),
               IF(number % 8 = 0, NULL, CAST(number % 7 AS VARCHAR(32))),
               IF(number % 5 = 0, NULL, number), number DIV 4
        FROM numbers('number'='32768')
    """

    def queryCases = [
        string: """
            SELECT grp, COUNT(*), COUNT(val), SUM(val), MIN(val), MAX(val)
            FROM bucketed_agg_num_buckets_test GROUP BY grp
        """,
        numeric: """
            SELECT numeric_grp, COUNT(*), SUM(val)
            FROM bucketed_agg_num_buckets_test GROUP BY numeric_grp
        """,
        composite: """
            SELECT id % 3 AS k, grp, COUNT(*), SUM(val)
            FROM bucketed_agg_num_buckets_test GROUP BY k, grp
        """,
        // COUNT(*) alone selects the inline-count path for supported key types.
        count_numeric: """
            SELECT numeric_grp, COUNT(*)
            FROM bucketed_agg_num_buckets_test GROUP BY numeric_grp
        """,
        count_numeric_nullable: """
            SELECT nullable_numeric_grp, COUNT(*)
            FROM bucketed_agg_num_buckets_test GROUP BY nullable_numeric_grp
        """,
        count_string: """
            SELECT non_null_grp, COUNT(*)
            FROM bucketed_agg_num_buckets_test GROUP BY non_null_grp
        """,
        count_string_nullable: """
            SELECT grp, COUNT(*)
            FROM bucketed_agg_num_buckets_test GROUP BY grp
        """,
        // Keep 32768 distinct keys in the tested inner aggregate. The outer scalar
        // aggregate reduces expected output to one row and cannot itself be bucketed.
        distinct_numeric: """
            SELECT COUNT(*), SUM(k), SUM(cnt), MIN(cnt), MAX(cnt)
            FROM (
                SELECT id AS k, COUNT(*) AS cnt
                FROM bucketed_agg_num_buckets_test GROUP BY id
            ) t
        """,
        distinct_composite: """
            SELECT COUNT(*), SUM(k), SUM(cnt), SUM(total),
                   SUM(IF(grp IS NULL, cnt, 0))
            FROM (
                SELECT id AS k, grp, COUNT(*) AS cnt, SUM(val) AS total
                FROM bucketed_agg_num_buckets_test GROUP BY id, grp
            ) t
        """,
        // Avoid a constant/range predicate that could remove the aggregate from the plan.
        empty: """
            SELECT grp, COUNT(*), SUM(val) FROM bucketed_agg_num_buckets_test
            WHERE MD5(CAST(id AS STRING)) = 'bucketed-empty' GROUP BY grp
        """
    ]

    // Compute independent expected rows through regular aggregation once. Golden generation
    // must not accept a shared bucketed-aggregation bug as the expected result.
    sql "set parallel_pipeline_task_num=1"
    def referenceResults = [:]
    queryCases.each { kind, query ->
        explain {
            sql query
            notContains "BUCKETED AGGREGATE"
        }
        referenceResults[kind] = order_sql(query)
    }
    String unlimitedCountQuery = """
        SELECT id, COUNT(*) FROM bucketed_agg_num_buckets_test GROUP BY id
    """
    explain {
        sql unlimitedCountQuery
        notContains "BUCKETED AGGREGATE"
    }
    def limitReference = order_sql(unlimitedCountQuery).collectEntries { row ->
        [(row[0]): row[1]]
    }
    sql "set enable_bucketed_hash_agg=true"

    for (def parallelism : [1, 4]) {
        sql "set parallel_pipeline_task_num=${parallelism}"
        for (def numBuckets : [0, 1, 4, 16, 64, 256]) {
            sql "set bucketed_agg_num_buckets=${numBuckets}"
            String suffix = "${parallelism}_${numBuckets}"
            queryCases.each { kind, query ->
                explain {
                    sql query
                    contains "VBUCKETED AGGREGATE"
                    contains "buckets: ${numBuckets == 0 ? 'auto' : numBuckets}"
                }
                assertEquals(referenceResults[kind], order_sql(query))
                "order_qt_${kind}_${suffix}"(query)
            }

            // LimitAggToTopNAgg also adds TopN to an unordered LIMIT. Disable it only
            // for this query so the bucketed operator exercises early termination.
            // Any three groups are valid here; verify their invariants without a golden key order.
            String limitQuery = """
                SELECT /*+ SET_VAR(push_topn_to_agg=false) */ id, COUNT(*)
                FROM bucketed_agg_num_buckets_test GROUP BY id LIMIT 3
            """
            explain {
                sql limitQuery
                contains "VBUCKETED AGGREGATE"
                contains "buckets: ${numBuckets == 0 ? 'auto' : numBuckets}"
            }
            def limitRows = sql limitQuery
            assertEquals(3, limitRows.size())
            assertEquals(3, limitRows.collect { it[0] }.toSet().size())
            limitRows.each { row ->
                long key = (row[0] as Number).longValue()
                assertTrue(key >= 0 && key < 32768)
                assertEquals(1L, (row[1] as Number).longValue())
                assertEquals(limitReference[row[0]], row[1])
            }
        }
    }
    // Mix new and existing keys during replay. A hit after an insert
    // must update its own state, even across input blocks.
    sql "set parallel_pipeline_task_num=4"
    sql "set bucketed_agg_num_buckets=64"
    sql "set enable_adaptive_bucketed_agg=true"
    sql "set batch_size=257"
    sql "set bucketed_agg_freeze_threshold=1"
    String mixedReplay = """
        SELECT id & 4088 AS g, COUNT(*), SUM(id), AVG(id)
        FROM bucketed_agg_num_buckets_test GROUP BY g
    """
    sql "set enable_bucketed_hash_agg=false"
    def mixedExpected = order_sql(mixedReplay)
    sql "set enable_bucketed_hash_agg=true"
    explain {
        sql mixedReplay
        contains "VBUCKETED AGGREGATE"
        contains "adaptive aggregation: enabled"
    }
    assertEquals(512, mixedExpected.size())
    assertEquals(mixedExpected, order_sql(mixedReplay))
    sql "set batch_size=65535"
    sql "set bucketed_agg_freeze_threshold=0"

    // Adjacent equal INT keys exercise counted runs. Compare every group against regular
    // aggregation, including mixed blocks where only some rows update local states.
    sql "set parallel_pipeline_task_num=4"
    sql "set bucketed_agg_num_buckets=64"
    sql "set enable_adaptive_bucketed_agg=true"
    for (def aggregates : ["COUNT(*)", "COUNT(*), SUM(id), AVG(id)"]) {
        String query = """
            SELECT freeze_key, ${aggregates}
            FROM bucketed_agg_num_buckets_test GROUP BY freeze_key
        """
        sql "set enable_bucketed_hash_agg=false"
        def reference = order_sql(query)
        sql "set enable_bucketed_hash_agg=true"
        for (def threshold : [64, 1, 0]) {
            sql "set bucketed_agg_freeze_threshold=${threshold}"
            explain {
                sql query
                contains "VBUCKETED AGGREGATE"
                contains "adaptive aggregation: enabled"
                if (threshold > 0) {
                    contains "freeze threshold: ${threshold}"
                } else {
                    notContains "freeze threshold:"
                }
            }
            assertEquals(reference, order_sql(query))
        }
    }
    // Interleave packed integer keys across blocks. Force early freezing for the
    // first case. A computed argument in the second case keeps all rows local.
    sql "set batch_size=257"
    sql "set bucketed_agg_freeze_threshold=1"
    for (def query : [
        """SELECT numeric_grp, freeze_key, COUNT(*), SUM(id), AVG(id)
           FROM bucketed_agg_num_buckets_test GROUP BY numeric_grp, freeze_key""",
        """SELECT numeric_grp, AVG(LENGTH(non_null_grp)), COUNT(*)
           FROM bucketed_agg_num_buckets_test GROUP BY numeric_grp"""
    ]) {
        sql "set enable_bucketed_hash_agg=false"
        def expected = order_sql(query)
        sql "set enable_bucketed_hash_agg=true"
        explain {
            sql query
            contains "VBUCKETED AGGREGATE"
        }
        assertEquals(expected, order_sql(query))
    }
    sql "set bucketed_agg_freeze_threshold=0"

    // Sort by id so each scan sees long integer runs. Every 257th row starts a
    // new run, including a short tail. With 64 buckets and threshold 1 some
    // runs stay local and the others must replay every original argument.
    sql "DROP TABLE IF EXISTS bucketed_agg_run_test"
    sql """
        CREATE TABLE bucketed_agg_run_test (
            id INT NOT NULL,
            shard INT NOT NULL,
            k INT NOT NULL,
            sub_key INT NOT NULL,
            v INT
        ) DUPLICATE KEY(id, shard)
        DISTRIBUTED BY HASH(shard) BUCKETS 4
        PROPERTIES('replication_num'='1')
    """
    sql """
        INSERT INTO bucketed_agg_run_test
        SELECT number, number % 4, (number DIV 257) % 389,
               (number DIV 257) % 7, IF(number % 9 = 0, NULL, number)
        FROM numbers('number'='262171')
    """
    sql "set batch_size=8191"
    for (def query : [
        "SELECT k, COUNT(*) FROM bucketed_agg_run_test GROUP BY k",
        "SELECT k, SUM(id), AVG(id), COUNT(*) FROM bucketed_agg_run_test GROUP BY k",
        "SELECT k, sub_key, SUM(id), COUNT(*) FROM bucketed_agg_run_test GROUP BY k, sub_key",
        "SELECT k, COUNT(v), SUM(v), AVG(v) FROM bucketed_agg_run_test GROUP BY k"
    ]) {
        sql "set enable_bucketed_hash_agg=false"
        def expected = order_sql(query)
        sql "set enable_bucketed_hash_agg=true"
        for (def threshold : [1, 64]) {
            sql "set bucketed_agg_freeze_threshold=${threshold}"
            explain {
                sql query
                contains "VBUCKETED AGGREGATE"
            }
            assertEquals(expected, order_sql(query))
        }
    }
    sql "set bucketed_agg_freeze_threshold=0"

    // Rows are ordered by id in each tablet. Start with frequent key changes,
    // then switch to runs so that a suspended task can resume on a later probe.
    sql "set batch_size=1024"
    String changingRuns = """
        SELECT IF(id < 98304, id & 127, k) AS g, COUNT(*), SUM(id), AVG(id)
        FROM bucketed_agg_run_test GROUP BY g
    """
    sql "set enable_bucketed_hash_agg=false"
    def changingExpected = order_sql(changingRuns)
    sql "set enable_bucketed_hash_agg=true"
    for (def threshold : [1, 64]) {
        sql "set bucketed_agg_freeze_threshold=${threshold}"
        explain {
            sql changingRuns
            contains "VBUCKETED AGGREGATE"
        }
        assertEquals(changingExpected, order_sql(changingRuns))
    }
    sql "set bucketed_agg_freeze_threshold=0"

    // One bucket spans a full 4096-row finalization slice and a short tail.
    sql "set batch_size=65535"
    sql "set bucketed_agg_num_buckets=1"
    String sliced = """
        SELECT id, COUNT(*), SUM(numeric_grp), AVG(numeric_grp)
        FROM bucketed_agg_num_buckets_test WHERE id < 4113 GROUP BY id
    """
    sql "set enable_bucketed_hash_agg=false"
    def expectedSlices = order_sql(sliced)
    sql "set enable_bucketed_hash_agg=true"
    explain {
        sql sliced
        contains "VBUCKETED AGGREGATE"
    }
    assertEquals(expectedSlices, order_sql(sliced))

    // Each group occurs twice. With about 256 groups per bucket, output
    // resumes across blocks before the same source reuses its buffers.
    sql "set bucketed_agg_num_buckets=64"
    sql "set batch_size=127"
    sql "set bucketed_agg_freeze_threshold=1"
    String replayReuse = """
        SELECT id & 16383 AS g, COUNT(*), SUM(id), AVG(id)
        FROM bucketed_agg_num_buckets_test GROUP BY g
    """
    sql "set enable_bucketed_hash_agg=false"
    def reuseExpected = order_sql(replayReuse)
    sql "set enable_bucketed_hash_agg=true"
    explain {
        sql replayReuse
        contains "VBUCKETED AGGREGATE"
        contains "adaptive aggregation: enabled"
    }
    assertEquals(16384, reuseExpected.size())
    assertEquals(reuseExpected, order_sql(replayReuse))
    sql "set bucketed_agg_freeze_threshold=0"

    // Interleave variable-length keys across buckets and grow the tables across batches.
    // A 17-row batch exercises both the 16-row lookahead and the unprefetched tail.
    sql "set bucketed_agg_num_buckets=4"
    sql "set batch_size=17"
    String interleavedStrings = """
        SELECT CASE WHEN grp IS NULL THEN NULL
                    WHEN grp = '0' THEN ''
                    ELSE CONCAT(REPEAT('x', numeric_grp * 9), CAST(id % 257 AS STRING)) END AS k,
               COUNT(*), SUM(val), MAX(id)
        FROM bucketed_agg_num_buckets_test GROUP BY k
    """
    sql "set enable_bucketed_hash_agg=false"
    def expectedStrings = order_sql(interleavedStrings)
    sql "set enable_bucketed_hash_agg=true"
    explain {
        sql interleavedStrings
        contains "VBUCKETED AGGREGATE"
    }
    assertEquals(expectedStrings, order_sql(interleavedStrings))
    sql "set batch_size=65535"

    // Give the first 32 groups distinct counts from 5 to 36. The OFFSET and
    // LIMIT boundaries are unambiguous for both inline and stored counts.
    sql """
        INSERT INTO bucketed_agg_num_buckets_test
        SELECT number + 32768, number % 13, number % 11, NULL,
               CONCAT('https://example.test/', CAST(number DIV 32 AS STRING)), NULL, number, number DIV 32
        FROM numbers('number'='1024') WHERE number % 32 <= number DIV 32
    """
    sql "set bucketed_agg_num_buckets=64"
    sql "set bucketed_agg_freeze_threshold=1"
    def rankedCases = [
        ["COUNT(*) AS c", ""],
        ["SUM(id), COUNT(*) AS c, AVG(id)", ""],
        // Filtering out the largest groups must happen before candidate selection.
        ["COUNT(*) AS c", "HAVING COUNT(*) <= 19"]
    ]
    rankedCases.each { aggregates, having ->
        String ranked = """
            SELECT freeze_key, ${aggregates}
            FROM bucketed_agg_num_buckets_test GROUP BY freeze_key
            ${having}
            ORDER BY c DESC LIMIT 10 OFFSET 3
        """
        sql "set enable_bucketed_hash_agg=false"
        def expected = sql(ranked)
        sql "set enable_bucketed_hash_agg=true"
        explain {
            sql ranked
            contains "VBUCKETED AGGREGATE"
        }
        assertEquals(expected, sql(ranked))
    }
    // The second insert alone yields 32 string keys with distinct counts. One bucket
    // forces pruning at LIMIT + OFFSET. A projected key must never be mistaken for c.
    sql "set bucketed_agg_num_buckets=1"
    sql "set enable_adaptive_bucketed_agg=false"
    // Keep the key-ordered case on the bucket path instead of a sorted group aggregate.
    sql "set push_topn_to_agg=false"
    def stringRanks = [
        ["non_null_grp, COUNT(*) AS c", "non_null_grp", "", "c DESC"],
        ["1, non_null_grp, COUNT(*) AS c", "1, non_null_grp", "", "c DESC"],
        ["COUNT(*) AS c, non_null_grp", "non_null_grp", "", "c DESC"],
        ["1, non_null_grp, COUNT(*) AS c", "non_null_grp", "", "non_null_grp DESC"],
        ["non_null_grp, COUNT(*) AS c", "non_null_grp", "HAVING COUNT(*) <= 19", "c DESC"]
    ]
    stringRanks.each { outputs, keys, having, ordering ->
        String ranked = """
            SELECT ${outputs} FROM bucketed_agg_num_buckets_test
            WHERE id >= 32768 GROUP BY ${keys} ${having}
            ORDER BY ${ordering} LIMIT 10 OFFSET 3
        """
        sql "set enable_bucketed_hash_agg=false"
        def expected = sql(ranked)
        sql "set enable_bucketed_hash_agg=true"
        explain {
            sql ranked
            contains "VBUCKETED AGGREGATE"
        }
        assertEquals(expected, sql(ranked))
    }
    test {
        sql "set bucketed_agg_freeze_threshold=-1"
        exception "bucketed_agg_freeze_threshold must be a non-negative integer"
    }
    for (def invalid : [-1, 3, 255, 257, 512]) {
        test {
            sql "set bucketed_agg_num_buckets=${invalid}"
            exception "bucketed_agg_num_buckets must be 0 or a power of two between 1 and 256"
        }
    }
}
