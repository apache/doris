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

suite("test_deltalake_optimize", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_optimize", "m6_optimize")

    sql "drop table if exists opt_events"
    sql """create table opt_events (id int, v string, pt string)
           partition by list (pt) ()
           properties (
               'delta.enableDeletionVectors'='true',
               'delta.enableRowTracking'='true',
               'delta.enableChangeDataFeed'='true'
           )"""

    // Create 3 small files in pt='p1', 2 small files in pt='p2', plus a DV deletion in pt='p1'.
    sql "insert into opt_events values (1, 'a', 'p1')"
    sql "insert into opt_events values (2, 'b', 'p1'), (3, 'c', 'p1')"
    sql "insert into opt_events values (4, 'd', 'p1')"
    sql "insert into opt_events values (10, 'x', 'p2')"
    sql "insert into opt_events values (20, 'y', 'p2')"
    sql "delete from opt_events where id = 2"

    // Non-partition WHERE must fail closed.
    test {
        sql "alter table opt_events execute optimize() where id = 1"
        exception "partition columns"
    }

    // Dry run scoped to pt='p1' returns 1 bin-pack candidate group without mutating history.
    long vBeforeDry = sql('select max(version) from `opt_events$history`')[0][0] as long
    def dryRes = sql("""alter table opt_events execute optimize("dry_run"="true") where pt = 'p1'""")
    assertEquals(1, dryRes.size())
    assertEquals(6, dryRes[0].size())
    assertEquals("BIN_PACK", dryRes[0][2])
    assertEquals("3", dryRes[0][3].toString())
    assertEquals("1", dryRes[0][5].toString())
    def p2 = sql("""alter table opt_events execute optimize("dry_run"="true") where pt > 'p1'""")
    assertEquals(1, p2.size())
    assertEquals("{pt=p2}", p2[0][1])
    assertEquals(p2, sql("""alter table opt_events execute optimize("dry_run"="true") where 'p1' < pt"""))
    assertEquals(vBeforeDry, sql('select max(version) from `opt_events$history`')[0][0] as long)

    // Execute OPTIMIZE scoped to pt='p1': compacts 3 files -> 1 file, purges 1 DV (1 deleted row), touches 0 p2 files.
    def optP1 = sql("""alter table opt_events execute optimize() where pt = 'p1'""")
    assertEquals(1, optP1.size())
    assertEquals(8, optP1[0].size())
    assertEquals(1L, optP1[0][1] as long) // num_files_added
    assertEquals(3L, optP1[0][2] as long) // num_files_removed
    assertEquals(1L, optP1[0][5] as long) // partitions_optimized
    assertEquals(1L, optP1[0][6] as long) // num_deletion_vectors_removed
    assertEquals(1L, optP1[0][7] as long) // num_deleted_rows_removed

    // Re-running OPTIMIZE on pt='p1' is idempotent (0 added, 0 removed, no new Delta commit).
    long vAfterP1 = sql('select max(version) from `opt_events$history`')[0][0] as long
    def optP1Again = sql("""alter table opt_events execute optimize() where pt = 'p1'""")
    assertEquals(0L, optP1Again[0][1] as long)
    assertEquals(0L, optP1Again[0][2] as long)
    assertEquals(vAfterP1, sql('select max(version) from `opt_events$history`')[0][0] as long)

    // Full-table OPTIMIZE compacts remaining pt='p2' small files (2 -> 1).
    def optAll = sql("alter table opt_events execute optimize()")
    assertEquals(1L, optAll[0][1] as long)
    assertEquals(2L, optAll[0][2] as long)
    assertEquals(1L, optAll[0][5] as long)

    assertEquals([[1, 'a', 'p1'], [3, 'c', 'p1'], [4, 'd', 'p1'], [10, 'x', 'p2'], [20, 'y', 'p2']],
            sql("select id, v, pt from opt_events order by id"))

    // Verify Spark 4.0.1 reads compacted table, preserved _metadata.row_id / row_commit_version, and unbroken CDF!
    support.withSpark("m6_optimize") { reference, actions ->
        assertSparkDorisResultEquals(
                reference("select id, v, pt from delta.`${support.warehouse}/m6_optimize/opt_events` order by id"),
                sql("select id, v, pt from opt_events order by id"))
        def rowTrackingRows = reference("""
            select id, _metadata.row_id, _metadata.row_commit_version
            from delta.`${support.warehouse}/m6_optimize/opt_events`
            order by id
        """)
        assertEquals(5, rowTrackingRows.size())
        // Row IDs assigned at initial INSERT versions (1..5) remain distinct and strictly below compacted file baseRowId.
        def distinctIds = rowTrackingRows.collect { it[1] as long }.toSet()
        assertEquals(5, distinctIds.size())

        sql "drop table if exists opt_rowid"
        String target = "delta.`${support.warehouse}/m6_optimize/opt_rowid`"
        reference("create table ${target} (id int, `__DORIS_GLOBAL_ROWID_COL__source` string) using delta")
        reference("insert into ${target} values (1, 'west')")
        reference("insert into ${target} values (2, 'east')")
        sql "refresh catalog delta_optimize"
        def before = reference("select * from ${target} order by id")
        def version = sql('select max(version) from `opt_rowid$history`')
        test {
            sql "alter table opt_rowid execute optimize()"
            exception "conflicts with the Doris global row ID"
        }
        assertEquals(version, sql('select max(version) from `opt_rowid$history`'))
        assertEquals(before, reference("select * from ${target} order by id"))
    }

    // Ordinary writes stay supported, but a bin-pack must not rewrite a clustered table.
    sql "drop table if exists opt_clustered"
    sql """create table opt_clustered (id int, region string)
           properties ('delta.clusteringColumns'='region, id', 'delta.columnMapping.mode'='name')"""
    sql "insert into opt_clustered values (1, 'west')"
    sql "insert into opt_clustered values (2, 'east')"
    def beforeRows = sql("select * from opt_clustered order by id")
    def beforeVersion = sql('select max(version) from `opt_clustered$history`')
    test {
        sql "alter table opt_clustered execute optimize()"
        exception "clustering feature"
    }
    test {
        sql """alter table opt_clustered execute optimize("dry_run"="true")"""
        exception "clustering feature"
    }
    assertEquals(beforeVersion, sql('select max(version) from `opt_clustered$history`'))
    assertEquals(beforeRows, sql("select * from opt_clustered order by id"))

    // Two UTC instants have the same 01:30 wall time when Los Angeles leaves daylight saving time.
    // Compare Spark's epoch micros across real file replacements, including nested values and NTZ.
    def originalZone = sql("select @@time_zone")[0][0]
    try {
        sql "set time_zone='America/Los_Angeles'"
        sql "drop table if exists opt_fold"
        support.withSpark("m6_optimize") { reference, actions ->
            String target = "delta.`${support.warehouse}/m6_optimize/opt_fold`"
            reference("set spark.sql.session.timeZone=UTC")
            reference("""create table ${target} (id int, ts timestamp, nested struct<t:timestamp>,
                         times array<timestamp>, events map<string,timestamp>, wall timestamp_ntz)
                         using delta tblproperties ('delta.enableRowTracking'='true')""")
            for (String encoding in ["INT96", "TIMESTAMP_MICROS"]) {
                reference("set spark.sql.parquet.outputTimestampType=${encoding}")
                int offset = encoding == "INT96" ? 0 : 3
                reference("""insert into ${target} select /*+ coalesce(1) */ id+${offset}, ts,
                             named_struct('t',ts), array(ts), map('k',ts),
                             cast('2024-11-03 01:30:00.654321' as timestamp_ntz) from values
                             (1,timestamp_micros(1730617200123456L)),
                             (2,timestamp_micros(1730622600123456L)),
                             (3,timestamp_micros(1730626200123456L)) as src(id,ts)""")
            }
            String projection = """select id,unix_micros(ts),unix_micros(nested.t),unix_micros(times[0]),
                                   unix_micros(events['k']),cast(wall as string),
                                   _metadata.row_id,_metadata.row_commit_version from ${target} order by id"""
            def original = reference(projection)
            sql "alter catalog delta_optimize set properties ('enable.mapping.timestamp_tz'='false')"
            sql "refresh catalog delta_optimize"
            def compacted = sql("alter table opt_fold execute optimize()")
            assertEquals(2L, compacted[0][2] as long)
            assertEquals(original, reference(projection))
        }
    } finally {
        sql "set time_zone='${originalZone}'"
    }
}
