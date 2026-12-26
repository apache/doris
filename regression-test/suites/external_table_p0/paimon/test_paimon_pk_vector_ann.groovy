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

// End-to-end regression for the Paimon PK-vector (ANN) search path: the
// PushDownVectorTopNIntoFileScan rewrite, the shared rust eligibility gate
// and the BE paimon-rust vector reader, compared against the exact brute-force
// answer the same SQL computes with the rust reader disabled.
//
// The fixture (database pk_vector_ann_db, tables ann_l2 / ann_ip) is created
// by the suite itself through the Spark ThriftServer's paimon catalog: 512
// deterministic 16-dim vectors derived from the row id (unique: the generator
// is mod 521, a prime above the row count), an ivf-rq PK-vector index with
// nlist = nprobe = 4 and deterministic reference neighbors. Results are checked
// against a scalar scan. Doris exposes VECTOR as ARRAY<FLOAT> on read; Spark DDL
// declares the physical VECTOR column and builds its index using paimon-vector
// and paimon-vector-index-java (see the Iceberg Docker environment README).
//
// Float precision note: the ANN distances are computed in f32 by paimon-rust
// while the brute-force leg computes in Doris doubles, so near-tied neighbors
// can swap positions between the legs. The assertions therefore compare the
// top-1 exactly (it is the probe row itself, distance 0), the first three in
// order, and the whole top-N as a set.
import org.apache.doris.regression.action.ProfileAction

suite("test_paimon_pk_vector_ann", "p0,external") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalogName = "test_paimon_pk_vector_ann"
    String database = "pk_vector_ann_db"
    int rows = 512
    String dimension = "16"

    // Session overrides are captured for the finally block the way the sibling
    // suites do.
    def originalRustReader = sql("select @@enable_paimon_rust_reader")[0][0]
    def originalV2 = sql("select @@enable_file_scanner_v2")[0][0]
    def originalEnableProfile = sql("select @@enable_profile")[0][0]

    try {
        sql "set enable_profile=true"
        sql "set enable_file_scanner_v2=true"
        sql """DROP CATALOG IF EXISTS ${catalogName}"""
        // The s3.region property is required: paimon-rust's S3 client rejects a
        // missing region, while the JNI reader falls back to the SDK default.
        sql """
            CREATE CATALOG ${catalogName} PROPERTIES (
                'type' = 'paimon',
                'paimon.catalog.type' = 'filesystem',
                'warehouse' = 's3://warehouse/wh',
                's3.endpoint' = 'http://${externalEnvIp}:${minioPort}',
                's3.access_key' = 'admin',
                's3.secret_key' = 'password',
                's3.region' = 'us-east-1',
                'use_path_style' = 'true'
            )"""

        // ------------------------------------------------------------------ fixture
        // Recreated on every run, so the suite is self-contained. The vector
        // column is declared ARRAY<FLOAT> + 'field.embedding.vector-dim': the 2.1
        // connector turns that into a paimon VECTOR<FLOAT, dim> column, which no
        // Doris DDL can express. The write commit builds the ivf-rq index inline
        // through the vindex factory jars loaded on the Spark server.
        String vectorOptions = '{"ivf-rq.nlist":"4","ivf-rq.dimension":"' + dimension + '",' +
                '"ivf-rq.rq.bits":"4","ivf-rq.train.sample-ratio":"1"}'
        String generatedRows = """
            SELECT id, CAST(id % 7 AS INT),
                   transform(sequence(0, 15),
                       i -> CAST(((id * 17 + i * 13) % 521 - 260) AS FLOAT) / 260.0)
            FROM (SELECT explode(sequence(1, ${rows})) AS id)"""
        [["ann_l2", false, 2], ["ann_ip", true, 2], ["ann_l2_single", false, 1]].each { fixture ->
            def table = fixture[0]
            boolean innerProduct = fixture[1]
            def metric = innerProduct ? "inner_product" : "l2"
            spark_paimon_multi """
                CREATE DATABASE IF NOT EXISTS paimon.${database};
                DROP TABLE IF EXISTS paimon.${database}.${table};
                CREATE TABLE paimon.${database}.${table} (
                    id BIGINT, tag INT, embedding ARRAY<FLOAT> NOT NULL
                ) USING paimon TBLPROPERTIES (
                    'primary-key' = 'id', 'bucket' = '${fixture[2]}',
                    'merge-engine' = 'partial-update',
                    'deletion-vectors.enabled' = 'true',
                    'deletion-vectors.merge-on-read' = 'false',
                    'changelog-producer' = 'none',
                    'vector-field' = 'embedding',
                    'field.embedding.vector-dim' = '${dimension}',
                    'pk-vector.index.columns' = 'embedding',
                    'fields.embedding.pk-vector.index.type' = 'ivf-rq',
                    'fields.embedding.pk-vector.distance.metric' = '${metric}',
                    'fields.embedding.pk-vector.index.options' = '${vectorOptions}',
                    'ivf.nprobe' = '4'
                );
                INSERT INTO paimon.${database}.${table} ${generatedRows};
            """
        }
        sql """switch ${catalogName}"""
        sql "use ${database}"
        def fixtureCount = sql("select count(*) from ann_l2")
        assertEquals(rows.toLong(), fixtureCount[0][0], "fixture must have ${rows} rows")

        // Nullable vectors must keep Doris' scalar NULL-distance semantics. Populate before enabling
        // the index so this case includes a stored NULL without requiring an index build.
        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.${database}.ann_nullable;
            CREATE TABLE paimon.${database}.ann_nullable (
                id BIGINT, embedding ARRAY<FLOAT>
            ) USING paimon TBLPROPERTIES (
                'primary-key'='id', 'bucket'='1', 'file.format'='parquet',
                'merge-engine'='partial-update', 'deletion-vectors.enabled'='true',
                'deletion-vectors.merge-on-read'='false',
                'vector-field'='embedding',
                'field.embedding.vector-dim'='${dimension}', 'vector-index.search-mode'='full'
            );
            INSERT INTO paimon.${database}.ann_nullable
                VALUES (1, CAST(NULL AS ARRAY<FLOAT>)), (2, array_repeat(CAST(0 AS FLOAT), 16));
            ALTER TABLE paimon.${database}.ann_nullable SET TBLPROPERTIES (
                'pk-vector.index.columns'='embedding',
                'fields.embedding.pk-vector.index.type'='ivf-rq',
                'fields.embedding.pk-vector.distance.metric'='l2'
            );
        """
        String nullableDistances = """select id,
                l2_distance_approximate(embedding, array_repeat(cast(0 as float), 16)) as distance
                from ann_nullable"""
        String expectedNullableDistances = """select id, distance from (
                select cast(1 as bigint) as id, cast(null as float) as distance
                union all select cast(2 as bigint), cast(0 as float)
                ) expected"""
        for (int rust : [0, 1]) {
            sql "set enable_paimon_rust_reader=${rust}"
            check_sqls_result_equal("${nullableDistances} order by id",
                    "${expectedNullableDistances} order by id")
            for (String nullOrder : ["first", "last"]) {
                String orderAndLimit = "order by distance nulls ${nullOrder}, id limit 1"
                String nullableTopN = "${nullableDistances} ${orderAndLimit}"
                explain {
                    sql nullableTopN
                    notContains "annSortColumnName=embedding"
                }
                check_sqls_result_equal(nullableTopN, "${expectedNullableDistances} ${orderAndLimit}")
            }
        }

        // The probe vector is the embedding of id=7 itself, taken from the data:
        // its top-1 neighbor must be id=7 with distance 0, and every leg below
        // uses the same in-data vector so ANN and brute force are comparable
        // without any golden values.
        def probeRow = sql("select embedding from ann_l2 where id = 7")
        String probe = probeRow[0][0].toString()

        def idsOf = { rowsResult -> rowsResult.collect { it[0] } }
        def compareTopN = { String table, boolean innerProduct, int n ->
            def fn = innerProduct ? "inner_product_approximate" : "l2_distance_approximate"
            def orderClause = innerProduct ? "desc" : ""
            sql "set enable_paimon_rust_reader=0"
            def brute = idsOf(sql("""select id from ${table}
                    order by ${fn}(embedding, ${probe}) ${orderClause} limit ${n}"""))
            sql "set enable_paimon_rust_reader=1"
            def ann = idsOf(sql("""select id from ${table}
                    order by ${fn}(embedding, ${probe}) ${orderClause} limit ${n}"""))
            assertEquals(brute.first(), ann.first(), "top-1 must match exactly")
            assertEquals(brute.take(3), ann.take(3),
                    "top-3 order must match: brute=${brute} ann=${ann}")
            assertEquals(brute.sort(), ann.sort(),
                    "top-${n} sets must match: brute=${brute} ann=${ann}")
        }

        // ------------------------------------------------------------------ l2
        def profileAction = new ProfileAction(context)
        compareTopN("ann_l2", false, 5)
        assertEquals(7L, idsOf(sql("""select id from ann_l2
                order by l2_distance_approximate(embedding, ${probe}) limit 1"""))[0],
                "the probe row itself must be top-1")

        // The ANN leg must actually have executed on the rust vector reader —
        // otherwise the equality above could pass on a silent brute-force scan.
        def annQuery = """select id from ann_l2
                order by l2_distance_approximate(embedding, ${probe}) limit 5"""
        explain {
            sql annQuery
            contains "annSortColumnName=embedding"
            contains "annSortLimit=5"
            contains "annMetric=L2"
        }
        sql annQuery
        def queryId = sql("select last_query_id()")[0][0]
        def profile = profileAction.getProfile(queryId.toString(), ["PaimonRustReader"])
        assertTrue(profile.contains("PaimonRustReader"),
                "ANN query must run through the paimon-rust vector reader")

        // Vector rewriting removes the nondeterministic distance function, allowing late
        // single-consumer CTE inlining. Deep copies must remap the synthesized score slot.
        def expectedCteIds = idsOf(sql(annQuery)).sort(false)
        for (String cteBody : [annQuery, """select id,
                l2_distance_approximate(embedding, ${probe}) as distance
                from ann_l2 order by distance limit 5"""]) {
            for (String cteQuery : ["""with c as (${cteBody}) select id from c order by id""",
                    """with c as (${cteBody}) select id from c
                        union all select id from c where 1 = 0 order by id"""]) {
                explain {
                    sql cteQuery
                    contains "annSortColumnName=embedding"
                }
                assertEquals(expectedCteIds, idsOf(sql(cteQuery)),
                        "CTE inlining must preserve ANN results and score ExprIds")
            }
        }

        // Non-index-only projection: the raw vector column is still readable
        // alongside the distance; tag = id % 7 by the fixture generator.
        def annTagged = sql("""select id, tag from ann_l2
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")
        annTagged.each { row ->
            assertEquals(row[0] % 7, row[1], "tag must be id % 7")
        }

        // Residual filter: the filter rides to BE's vector-search stage and
        // must agree with the filtered brute force (as a set; see the header).
        sql "set enable_paimon_rust_reader=0"
        def bruteFiltered = idsOf(sql("""select id from ann_l2 where tag < 3
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_paimon_rust_reader=1"
        def annFiltered = idsOf(sql("""select id from ann_l2 where tag < 3
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(bruteFiltered, annFiltered, "filtered ANN must match filtered brute force")

        // Rewrite disabled by the scanner switch: still correct, just slower.
        sql "set enable_file_scanner_v2=0"
        def noRewrite = idsOf(sql("""select id from ann_l2
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_file_scanner_v2=1"
        sql "set enable_paimon_rust_reader=0"
        def bruteTop5 = idsOf(sql("""select id from ann_l2
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(bruteTop5, noRewrite, "without FileScannerV2 the query must brute-force")

        // Both SQL entry points share the Paimon reader. The TVF exposes squared L2
        // and negative dot product, while the existing scalar functions keep their values.
        def tvf = { String table, String metric, int topK, String extra, int nprobes = 4 ->
            return """vector_search('table'='${catalogName}.${database}.${table}',
                    'column'='embedding', 'query_vector'='${probe}', 'metric'='${metric}',
                    'top_k'='${topK}', 'nprobes'='${nprobes}' ${extra})"""
        }
        [["ann_l2", false], ["ann_l2_single", false], ["ann_ip", true]].each { fixture ->
            String table = fixture[0]
            boolean innerProduct = fixture[1]
            String metric = innerProduct ? "dot" : "l2"
            String fn = innerProduct ? "inner_product" : "l2_distance"
            String direction = innerProduct ? "desc" : "asc"
            sql "set enable_paimon_rust_reader=0"
            def orderedExpected = idsOf(sql("""select id from ${table}
                    order by ${fn}(embedding, ${probe}) ${direction} limit 5"""))
            def expected = orderedExpected.sort(false)
            sql "set enable_paimon_rust_reader=1"
            def result = sql("""select id, _distance, ${fn}(embedding, ${probe})
                    from ${tvf(table, metric, 5, "")} order by _distance, id""")
            assertEquals(expected, idsOf(result).sort(), "TVF Top-K must match exhaustive search")
            result.each { row ->
                double reference = innerProduct ? -row[2].doubleValue() : Math.pow(row[2].doubleValue(), 2)
                assertTrue(Math.abs(row[1].doubleValue() - reference) < 1e-3,
                        "TVF distance must follow the selected metric")
            }
            // L2 has symmetric equal-distance pairs: retain both neighbors after the
            // exact hit. Dot scores are distinct, so compare their order as well.
            int offsetK = innerProduct ? 3 : 2
            def offsetRows = sql("""select id from ${tvf(table, metric, offsetK, ", 'offset'='1'")}
                    order by _distance, id""")
            def expectedOffset = orderedExpected.drop(1).take(offsetK)
            assertEquals(innerProduct ? expectedOffset : expectedOffset.sort(false),
                    innerProduct ? idsOf(offsetRows) : idsOf(offsetRows).sort(false),
                    "${table}: offset must select the global neighbors, not just the expected row count")
            def flat = idsOf(sql("""select id from ${tvf(table, metric, 5, ", 'use_index'='false'")}
                    order by _distance, id""")).sort()
            assertEquals(expected, flat, "use_index=false must preserve exhaustive Top-K")
        }
        // Candidate bounds above the TVF limit must retain the ordinary scalar scan.
        for (String limitClause : ["limit 100001", "limit 1 offset 100000"]) {
            explain {
                sql """select id from ann_l2
                        order by l2_distance_approximate(embedding, ${probe}) ${limitClause}"""
                notContains "annSortColumnName="
            }
        }
        for (String predicate : ["row_number() over () > 1", "id in (select 1)"]) {
            test {
                sql """select id from ${tvf("ann_l2_single", "l2", 1,
                        ", 'filter'='${predicate}', 'prefilter'='false', 'use_index'='false'")}"""
                exception "filter requires scalar predicates"
            }
        }
        for (String predicate : ["random() > 0.5", "random(0) > 0.5"]) {
            test {
                sql """select id from ${tvf("ann_l2_single", "l2", 1,
                        ", 'filter'='${predicate}', 'prefilter'='true', 'use_index'='false'")}"""
                exception "prefilter requires supported scalar predicates"
            }
        }
        assertTrue(sql("""select id from ${tvf("ann_l2_single", "l2", 3,
                ", 'filter'='id < 0', 'prefilter'='true'")}""").isEmpty(),
                "an all-rejecting prefilter must produce no candidates")
        assertTrue(sql("""select id from ${tvf("ann_l2_single", "l2", 1,
                ", 'offset'='${rows}', 'use_index'='false'")}""").isEmpty(),
                "an offset at the candidate count must return no rows")
        def fewerThanK = idsOf(sql("""select id from ${tvf("ann_l2_single", "l2", rows + 1,
                ", 'use_index'='false'")}""")).sort()
        assertEquals((1L..rows.toLong()).toList(), fewerThanK,
                "exact search must return every available row once when fewer than K exist")
        // Write the data before configuring PK-vector indexing, leaving every data file
        // uncovered. FAST is a positive control: indexed search returns no candidates,
        // while use_index=false must scan the raw files despite the persisted FAST mode.
        // Interleaved writes force a rewrite. A single-file compaction can only raise its
        // level and retain APPEND provenance, which PK vector search does not read.
        // Compact before enabling the index to retain a searchable, unindexed data file.
        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.${database}.ann_l2_unindexed;
            CREATE TABLE paimon.${database}.ann_l2_unindexed (
                id BIGINT, tag INT, embedding ARRAY<FLOAT> NOT NULL
            ) USING paimon TBLPROPERTIES (
                'primary-key'='id', 'bucket'='1', 'merge-engine'='partial-update',
                'deletion-vectors.enabled'='true', 'deletion-vectors.merge-on-read'='false',
                'changelog-producer'='none', 'vector-field'='embedding',
                'field.embedding.vector-dim'='${dimension}', 'vector-index.search-mode'='fast'
            );
            INSERT INTO paimon.${database}.ann_l2_unindexed ${generatedRows} WHERE id % 2 = 0;
            INSERT INTO paimon.${database}.ann_l2_unindexed ${generatedRows} WHERE id % 2 = 1;
            CALL paimon.sys.compact(table => '${database}.ann_l2_unindexed', compact_strategy => 'full');
            ALTER TABLE paimon.${database}.ann_l2_unindexed SET TBLPROPERTIES (
                'pk-vector.index.columns'='embedding',
                'fields.embedding.pk-vector.index.type'='ivf-rq',
                'fields.embedding.pk-vector.distance.metric'='l2',
                'fields.embedding.pk-vector.index.options'='${vectorOptions}'
            );
        """
        sql "set enable_paimon_rust_reader=0"
        def unindexedExpected = idsOf(sql("""select id from ann_l2_unindexed
                order by l2_distance(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_paimon_rust_reader=1"
        assertTrue(sql("""select id from ${tvf("ann_l2_unindexed", "l2", 5,
                ", 'use_index'='true'")}""").isEmpty(), "FAST search must have no indexed candidates")
        // Scans of the same table in one plan must keep independent index coverage and EOF state.
        def coverage = sql("""select 0 as mode_id,count(*),count(distinct id),coalesce(sum(id),0)
                from ${tvf("ann_l2_unindexed", "l2", rows + 1, ", 'use_index'='true'")}
                union all
                select 1,count(*),count(distinct id),coalesce(sum(id),0)
                from ${tvf("ann_l2_unindexed", "l2", rows + 1, ", 'use_index'='false'")}
                order by mode_id""")
        assertEquals([[0L,0L,0L,0L],[1L,rows as long,rows as long,(rows * (rows + 1)).intdiv(2) as long]],
                coverage.collect { row -> row.collect { it as long } })
        def unindexedFlat = idsOf(sql("""select id from ${tvf("ann_l2_unindexed", "l2", 5,
                ", 'use_index'='false'")} order by _distance, id""")).sort()
        assertEquals(unindexedExpected, unindexedFlat, "flat search must include uncovered data files")
        explain {
            sql """select id from ann_l2_unindexed
                order by l2_distance_approximate(embedding, ${probe}) limit 5"""
            notContains "annSortColumnName="
        }
        def unindexedSql = idsOf(sql("""select id from ann_l2_unindexed
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(unindexedExpected, unindexedSql, "SQL must compute distances when no ANN index covers the data")
        def tvfFiltered = idsOf(sql("""select id from ${tvf("ann_l2", "l2", 5,
                ", 'filter'='tag < 3', 'prefilter'='true'")} order by _distance, id""")).sort()
        assertEquals(bruteFiltered, tvfFiltered, "TVF prefilter must restrict candidate generation")

        // Captured prefilters must use the same comparison normalization as ordinary SQL.
        // Six neighbors keep both rows of each equal-distance pair when id=7 is excluded.
        ["id <=> 7", "7 <=> id", "7 < id", "7 >= id"].each { String predicate ->
            sql "set enable_paimon_rust_reader=0"
            def expected = idsOf(sql("""select id from ann_l2 where ${predicate}
                    order by l2_distance(embedding, ${probe}) limit 6""")).sort()
            sql "set enable_paimon_rust_reader=1"
            def actual = idsOf(sql("""select id from ${tvf("ann_l2", "l2", 6,
                    ", 'filter'='${predicate}', 'prefilter'='true'")} order by _distance, id""")).sort()
            assertEquals(expected, actual, "TVF prefilter must preserve ${predicate}")
        }

        // id is a non-nullable PK. Eliminating this tautology must not leave a
        // prefilter referencing a descriptor removed by the distance-only projection.
        def prefilterWithId = sql("""select id, _distance from ${tvf("ann_l2_single", "l2", 1,
                ", 'filter'='id IS NOT NULL', 'prefilter'='true'")} order by _distance, id""")
        def prefilterDistanceOnly = sql("""select _distance from ${tvf("ann_l2_single", "l2", 1,
                ", 'filter'='id IS NOT NULL', 'prefilter'='true'")} order by _distance""")
        assertEquals(prefilterWithId.collect { it[1] }, prefilterDistanceOnly.collect { it[0] },
                "prefilter columns must survive scan projection")

        // A single bucket makes refill observable: its only candidate is the probe row.
        // Moving an outer WHERE into ANN would incorrectly replace that row with another neighbor.
        def postfiltered = sql("""select id from ${tvf("ann_l2_single", "l2", 1, "")}
                where id <> 7""")
        assertEquals(0, postfiltered.size(), "outer WHERE must not refill ANN candidates")
        assertEquals(0, sql("""select id from ${tvf("ann_l2_single", "l2", 1,
                ", 'filter'='id <> 7', 'prefilter'='false'")}""").size())
        def prefiltered = sql("""select id from ${tvf("ann_l2_single", "l2", 1,
                ", 'filter'='id <> 7', 'prefilter'='true'")}""")
        assertEquals(1, prefiltered.size(), "explicit prefilter searches among matching rows")
        assertTrue(prefiltered[0][0] != 7L)

        // With two buckets, moving a postfilter below the merge can refill from the other bucket
        // even when neither native search refills. The exact probe is uniquely id=7.
        qt_global_outer_postfilter """select count(*) from ${tvf("ann_l2", "l2", 1,
                ", 'use_index'='false'")} where id <> 7"""
        qt_global_explicit_postfilter """select count(*) from ${tvf("ann_l2", "l2", 1,
                ", 'use_index'='false', 'filter'='id <> 7', 'prefilter'='false'")}"""
        qt_global_prefilter """select count(*) from ${tvf("ann_l2", "l2", 1,
                ", 'use_index'='false', 'filter'='id <> 7', 'prefilter'='true'")}"""

        // ------------------------------------------------------------------
        // Bounded-search soundness (review feedback on the rewrite):
        // A predicate that cannot ride into the BE vector search must not be
        // answered from a top-(LIMIT) fetch, so the rewrite declines for these
        // shapes and the query runs with the distance computed in Doris. Every
        // leg is a differential against the rust-disabled brute force.

        // A predicate on the distance itself: the synthetic distance column is
        // outside the paimon-rust predicate converter's field registry, and a
        // residual applied after the bounded fetch would return the wrong rows
        // (with candidate distances 0/2/3, `dis > 1 LIMIT 1` must return the
        // distance-2 row, not an empty result).
        def distanceLowerBound = {
            // Six rows keep all three equal-distance pairs above the bound. An odd limit
            // would split the boundary pair and leave the selected ID unspecified.
            String distancePredicateQuery = """select id from ann_l2
                    where l2_distance_approximate(embedding, ${probe}) > 1
                    order by l2_distance_approximate(embedding, ${probe}) limit 6"""
            sql "set enable_paimon_rust_reader=0"
            def brute = idsOf(sql(distancePredicateQuery)).sort()
            sql "set enable_paimon_rust_reader=1"
            explain {
                sql distancePredicateQuery
                notContains "annSortColumnName="
            }
            def ann = idsOf(sql(distancePredicateQuery)).sort()
            assertEquals(brute, ann, "a distance predicate must not be served by a bounded fetch")
        }
        distanceLowerBound()

        // An unconvertible data predicate (the ARRAY<FLOAT> vector column is not
        // a paimon-rust predicate type): same soundness rule.
        sql "set enable_paimon_rust_reader=0"
        def bruteArrayPred = idsOf(sql("""select id from ann_l2
                where embedding is not null
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_paimon_rust_reader=1"
        def annArrayPred = idsOf(sql("""select id from ann_l2
                where embedding is not null
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(bruteArrayPred, annArrayPred,
                "an unconvertible predicate must not be served by a bounded fetch")

        // A pinned file-creation-time read state: the ordinary path drops manifest
        // entries older than the bound, but a PK-vector search plans its own splits
        // and never consults the bound -- so the rewrite declines and both legs
        // must agree on the file-visible rows. A bound of 1 keeps every file; a
        // far-future bound keeps none.
        sql "set enable_paimon_rust_reader=0"
        def bruteOld = idsOf(sql("""select id from ann_l2@options(
                'scan.file-creation-time-millis'='1')
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        String futureBoundQuery = """select id from ann_l2@options(
                'scan.file-creation-time-millis'='1791821967062000')
                order by l2_distance_approximate(embedding, ${probe}) limit 5"""
        def bruteNone = idsOf(sql(futureBoundQuery))
        sql "set enable_paimon_rust_reader=1"
        def annOld = idsOf(sql("""select id from ann_l2@options(
                'scan.file-creation-time-millis'='1')
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        def annNone = idsOf(sql(futureBoundQuery))
        explain {
            sql futureBoundQuery
            notContains "annSortColumnName="
        }
        assertEquals(bruteOld, annOld, "a file-creation-time bound must be honored on the vector path")
        assertEquals(bruteNone, annNone, "a far-future file bound must exclude all files on both paths")
        assertTrue(annNone.isEmpty(), "the ANN-shaped query must preserve an empty file selection")

        // -------------------------------------------------------- more fixtures
        // Two additional shapes the bounded rewrite must handle: a PK-vector table
        // whose merge engine permits the index WITHOUT deletion vectors (first-row,
        // allowed since paimon 2.1), and a partitioned PK-vector table (whose vector
        // splits must carry the derived partition values or every scan fails with
        // "Missing partition values").
        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.${database}.ann_l2_nodv;
            CREATE TABLE paimon.${database}.ann_l2_nodv (
                id BIGINT, tag INT, embedding ARRAY<FLOAT> NOT NULL
            ) USING paimon TBLPROPERTIES (
                'primary-key' = 'id', 'bucket' = '2',
                'merge-engine' = 'first-row',
                'changelog-producer' = 'none',
                'vector-field' = 'embedding',
                'field.embedding.vector-dim' = '${dimension}',
                'pk-vector.index.columns' = 'embedding',
                'fields.embedding.pk-vector.index.type' = 'ivf-rq',
                'fields.embedding.pk-vector.distance.metric' = 'l2',
                'fields.embedding.pk-vector.index.options' = '${vectorOptions}',
                'ivf.nprobe' = '4'
            );
            INSERT INTO paimon.${database}.ann_l2_nodv ${generatedRows};
        """
        spark_paimon_multi """
            CREATE DATABASE IF NOT EXISTS paimon.${database};
            DROP TABLE IF EXISTS paimon.${database}.ann_l2_part;
            CREATE TABLE paimon.${database}.ann_l2_part (
                id BIGINT, dt STRING, tag INT, embedding ARRAY<FLOAT> NOT NULL
            ) USING paimon PARTITIONED BY (dt) TBLPROPERTIES (
                'primary-key' = 'id', 'bucket' = '2',
                'merge-engine' = 'partial-update',
                'deletion-vectors.enabled' = 'true',
                'deletion-vectors.merge-on-read' = 'false',
                'changelog-producer' = 'none',
                'vector-field' = 'embedding',
                'field.embedding.vector-dim' = '${dimension}',
                'pk-vector.index.columns' = 'embedding',
                'fields.embedding.pk-vector.index.type' = 'ivf-rq',
                'fields.embedding.pk-vector.distance.metric' = 'l2',
                'fields.embedding.pk-vector.index.options' = '${vectorOptions}',
                'ivf.nprobe' = '4'
            );
            INSERT INTO paimon.${database}.ann_l2_part
                SELECT id, IF(id % 2 = 0, '2026-01-01', '2026-01-02'), CAST(id % 7 AS INT),
                       transform(sequence(0, 15),
                           i -> CAST(((id * 17 + i * 13) % 521 - 260) AS FLOAT) / 260.0)
                FROM (SELECT explode(sequence(1, ${rows})) AS id);
        """
        assertEquals(rows.toLong(), sql("select count(*) from ann_l2_nodv")[0][0])
        assertEquals(rows.toLong(), sql("select count(*) from ann_l2_part")[0][0])

        // ------------------------------------------------ no-deletion-vector shape
        // Unfiltered: paimon-rust's vector search has no data predicate, so the
        // rewrite stays sound on the no-DV table.
        sql "set enable_paimon_rust_reader=0"
        def bruteNoDv = idsOf(sql("""select id from ann_l2_nodv
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        // Filtered: the rust PkVectorSearchParams rejects every data predicate
        // unless deletion vectors are enabled without merge-on-read, so the rewrite
        // must decline here and both legs agree through the ordinary path.
        def bruteNoDvFilter = idsOf(sql("""select id from ann_l2_nodv where tag < 3
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_paimon_rust_reader=1"
        def annNoDv = idsOf(sql("""select id from ann_l2_nodv
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        def annNoDvFilter = idsOf(sql("""select id from ann_l2_nodv where tag < 3
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(bruteNoDv, annNoDv, "unfiltered ANN must match brute force on the no-DV table")
        assertEquals(bruteNoDvFilter, annNoDvFilter,
                "a data predicate on a no-deletion-vector table must not run as a bounded ANN")

        // ------------------------------------------------------------ partitioned
        // The vector splits of a partitioned table must carry the derived partition
        // values (setPaimonParams throws "Missing partition values" otherwise), and
        // the ANN result must still match the ordinary brute-force answer.
        sql "set enable_paimon_rust_reader=0"
        def brutePart = idsOf(sql("""select id from ann_l2_part
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_paimon_rust_reader=1"
        def annPart = idsOf(sql("""select id from ann_l2_part
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(brutePart, annPart, "partitioned ANN must match brute force")
        qt_partition_prefilter """select count(*), min(dt), max(dt)
                from ${tvf("ann_l2_part", "l2", 5,
                ", 'filter'='dt = \"2026-01-01\"', 'prefilter'='true'")}"""

        qt_partition_prefilter_empty """select count(*)
                from ${tvf("ann_l2_part", "l2", 5,
                ", 'filter'='dt = \"2027-01-01\"', 'prefilter'='true'")}"""
        qt_partition_data_prefilter """select count(*), min(dt), max(dt), min(id), max(id)
                from ${tvf("ann_l2_part", "l2", 5,
                ", 'filter'='dt = \"2026-01-01\" and id = 8', 'prefilter'='true'")}"""

        // Negated null-safe equality must never become ordinary != while pruning NULL partitions.
        for (String table : ["ann_null_partition", "ann_mixed_partition"]) {
            spark_paimon_multi """
                DROP TABLE IF EXISTS paimon.${database}.${table};
                CREATE TABLE paimon.${database}.${table} (
                    p INT, id INT, embedding ARRAY<FLOAT> NOT NULL
                ) USING paimon PARTITIONED BY (p) TBLPROPERTIES (
                    'primary-key'='p,id', 'primary-key.nullable'='true', 'bucket'='1',
                    'merge-engine'='partial-update', 'changelog-producer'='none',
                    'deletion-vectors.enabled'='true', 'deletion-vectors.merge-on-read'='false',
                    'vector-field'='embedding', 'field.embedding.vector-dim'='${dimension}'
                );
            """
            String partitionValue = table == "ann_null_partition" ? "CAST(NULL AS INT)"
                    : "IF(id % 3 = 0, CAST(NULL AS INT), IF(id % 3 = 1, 7, 8))"
            for (int parity : [0, 1]) {
                spark_paimon_multi """INSERT INTO paimon.${database}.${table}
                    SELECT ${partitionValue}, CAST(id AS INT), array_repeat(CAST(id AS FLOAT), ${dimension})
                    FROM (SELECT explode(sequence(0, 7)) AS id) WHERE id % 2 = ${parity}"""
            }
            spark_paimon_multi """CALL paimon.sys.compact(
                    table => '${database}.${table}', compact_strategy => 'full')"""
            spark_paimon_multi """ALTER TABLE paimon.${database}.${table} SET TBLPROPERTIES (
                    'pk-vector.index.columns'='embedding', 'fields.embedding.pk-vector.index.type'='ivf-rq',
                    'fields.embedding.pk-vector.distance.metric'='l2')"""
        }
        sql "set enable_paimon_rust_reader=false"
        qt_nullable_partition_sources """select 'all_null', count(*) from ann_null_partition where NOT(p <=> 7)
                union all select 'mixed', count(*) from ann_mixed_partition where NOT(p <=> 7) order by 1"""
        sql "set enable_paimon_rust_reader=true"
        for (String table : ["ann_null_partition", "ann_mixed_partition"]) {
            test {
                sql """select id from ${tvf(table, "l2", 1,
                        ", 'filter'='NOT(p <=> 7)', 'prefilter'='true', 'use_index'='false'")}"""
                exception "prefilter requires supported scalar predicates"
            }
        }

        // ---------------------------------------------- NULL query-vector element
        // A NULL element inside the query vector must not become a zero coordinate:
        // the ordinary function rejects it, and the rewrite must decline so both
        // legs raise the same validation error.
        String nullVector = "array(cast(null as float)" +
                (1..(dimension.toInteger() - 1)).collect { ", 0.0" }.join() + ")"
        def queryWithNulls = """select id from ann_l2
                order by l2_distance_approximate(embedding, ${nullVector}) limit 5"""
        def expectValidationError = { String q ->
            try {
                sql q
                return null
            } catch (Throwable t) {
                return t.getMessage()
            }
        }
        sql "set enable_paimon_rust_reader=0"
        def bruteError = expectValidationError(queryWithNulls)
        sql "set enable_paimon_rust_reader=1"
        def annError = expectValidationError(queryWithNulls)
        assertNotNull("the ordinary path must reject a NULL query vector", bruteError)
        assertEquals(bruteError, annError,
                "the ANN path must reject a NULL query vector the same way, not search a zero vector")


        // ------------------------------------------- non-movable project expression
        // assert_true in the projection must keep evaluating below the TopN: the
        // ordinary path raises for the rejected far rows (the fixture has id%7=0
        // tags), while a bounded fetch that truncates before the Project would
        // silently succeed. The rewrite declines, so both legs raise the same error.
        def queryWithAssertTrue = """select id, assert_true(tag > 0, 'bad tag') from ann_l2
                order by l2_distance_approximate(embedding, ${probe}) limit 5"""
        sql "set enable_paimon_rust_reader=0"
        def bruteAssertError = expectValidationError(queryWithAssertTrue)
        sql "set enable_paimon_rust_reader=1"
        def annAssertError = expectValidationError(queryWithAssertTrue)
        assertNotNull("the ordinary path must reject a failing assert_true", bruteAssertError)
        assertEquals(bruteAssertError, annAssertError,
                "a non-movable projection must not be truncated by a bounded fetch")

        // ------------------------------------------- IN predicate with a NULL option
        // tag IN (0, 1, NULL) passes the shape whitelist (every option is a
        // literal) but the BE converter rejects the null option and with it the
        // whole predicate, so the rewrite must decline: the IN stays in the
        // residual and both legs must agree.
        sql "set enable_paimon_rust_reader=0"
        def bruteInNull = idsOf(sql("""select id from ann_l2 where tag in (0, 1, null)
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        sql "set enable_paimon_rust_reader=1"
        def annInNull = idsOf(sql("""select id from ann_l2 where tag in (0, 1, null)
                order by l2_distance_approximate(embedding, ${probe}) limit 5""")).sort()
        assertEquals(bruteInNull, annInNull, "an IN with a NULL option must not run as a bounded ANN")

        // -------------------------------------------------------- inner product
        compareTopN("ann_ip", true, 5)

        // Keep one indexed state pinned while a PK upsert changes the nearest vector on main.
        // Reusing id=7's exact vector for id=8 makes snapshot mistakes observable without ANN ties.
        String historicalSnapshot = spark_paimon("""select max(snapshot_id)
                from paimon.${database}.`ann_l2_single\$snapshots`""")[0][0].toString()
        String historicalTimestamp = spark_paimon("""select unix_millis(cast(
                convert_timezone('UTC', current_timezone(), commit_time) as timestamp))
                from paimon.${database}.`ann_l2_single\$snapshots`
                where snapshot_id = ${historicalSnapshot}""")[0][0].toString()
        // Distinct nearest IDs expose a lost branch name: branch=9, latest main=8, old main=7.
        spark_paimon_multi """
            CALL paimon.sys.create_tag(table => '${database}.ann_l2_single',
                tag => 'vector_before_update', snapshot => ${historicalSnapshot});
            CALL paimon.sys.create_branch('${database}.ann_l2_single',
                'vector_history', 'vector_before_update');
            INSERT INTO paimon.${database}.`ann_l2_single\$branch_vector_history`
            SELECT CAST(7 AS BIGINT), CAST(0 AS INT), array_repeat(CAST(1000 AS FLOAT), 16)
            UNION ALL
            SELECT CAST(9 AS BIGINT), CAST(2 AS INT),
                   transform(sequence(0, 15),
                       i -> CAST(((7 * 17 + i * 13) % 521 - 260) AS FLOAT) / 260.0);
            CALL paimon.sys.compact(table => '${database}.`ann_l2_single\$branch_vector_history`',
                compact_strategy => 'full');
            INSERT INTO paimon.${database}.ann_l2_single
            SELECT CAST(7 AS BIGINT), CAST(0 AS INT), array_repeat(CAST(1000 AS FLOAT), 16)
            UNION ALL
            SELECT CAST(8 AS BIGINT), CAST(1 AS INT),
                   transform(sequence(0, 15),
                       i -> CAST(((7 * 17 + i * 13) % 521 - 260) AS FLOAT) / 260.0);
            CALL paimon.sys.compact(table => '${database}.ann_l2_single', compact_strategy => 'full');
        """
        sql "REFRESH TABLE ann_l2_single"
        [["latest", ""], ["version", ", 'version'='${historicalSnapshot}'"],
         ["timestamp", ", 'timestamp'='${historicalTimestamp}'"],
         ["tag", ", 'tag'='vector_before_update'"],
         ["branch", ", 'branch'='vector_history'"]].each { selector ->
            for (boolean useIndex : [true, false]) {
                String query = """select id from ${tvf("ann_l2_single", "l2", 1,
                        ", 'use_index'='${useIndex}'" + selector[1])} order by _distance, id"""
                "qt_vector_snapshot_${selector[0]}_${useIndex ? 'indexed' : 'exact'}" query
                String snapshotQueryId = sql("select last_query_id()")[0][0].toString()
                profileAction.getProfile(snapshotQueryId, ["PaimonRustReader", "Profile Completion State: COMPLETE"])
            }
            if (selector[0] != "latest") {
                // One IVF probe visits only part of the indexed bucket. Exact search must still
                // read every historical row, so retaining index payloads cannot pass as exact.
                "qt_vector_history_exact_rows_${selector[0]}" """select count(*), count(distinct id), sum(id)
                        from ${tvf("ann_l2_single", "l2", rows + 1,
                                ", 'use_index'='false'" + selector[1], 1)}"""
                "qt_vector_history_indexed_subset_${selector[0]}" """select count(*) > 0 and count(*) < ${rows}
                        from ${tvf("ann_l2_single", "l2", rows + 1,
                                ", 'use_index'='true'" + selector[1], 1)}"""
            }
        }
        qt_updated_exact_source_versions """select count(*), count(distinct id),
                sum(if(id = 7 and _distance < 1000000, 1, 0)),
                sum(if(id = 8 and abs(_distance) < 0.001, 1, 0))
                from ${tvf("ann_l2_single", "l2", rows + 1, ", 'use_index'='false'")}"""
        // Top-1 alone could hide a stale zero-distance posting behind a tie with id=8.
        qt_updated_indexed_source_versions """select count(*),
                sum(if(id = 7, 1, 0)), sum(if(id = 8, 1, 0))
                from ${tvf("ann_l2_single", "l2", 5, ", 'use_index'='true'")}"""
        test {
            sql """select * from full_text_search('table'='${catalogName}.${database}.ann_l2_single',
                    'column'='tag', 'query'='paimon', 'top_k'='1')"""
            exception "Paimon supports only vector_search"
        }

        // Rebuild the indexed source after deleting the exact nearest row. Neither FAST
        // nor exact search may resurrect a row removed from the current snapshot.
        spark_paimon_multi """
            DELETE FROM paimon.${database}.ann_l2 WHERE id = 7;
            CALL paimon.sys.compact(table => '${database}.ann_l2', compact_strategy => 'full');
        """
        sql "REFRESH TABLE ann_l2"
        qt_deleted_source "select count(*) from ann_l2 where id = 7"
        qt_deleted_fast """select count(*), sum(if(id = 7, 1, 0))
                from ${tvf("ann_l2", "l2", 4, "")}"""
        qt_deleted_exact """select count(*), count(distinct id), sum(id)
                from ${tvf("ann_l2", "l2", rows + 1, ", 'use_index'='false'")}"""
    } finally {
        sql "set enable_paimon_rust_reader=${originalRustReader}"
        sql "set enable_file_scanner_v2=${originalV2}"
        sql "set enable_profile=${originalEnableProfile}"
        try {
            sql """DROP CATALOG IF EXISTS ${catalogName}"""
        } catch (Throwable t) {
            logger.info("drop catalog failed: " + t)
        }
    }
}
