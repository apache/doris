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

import groovy.json.JsonOutput

// Opt in by setting DELTALAKE_CHECKPOINT_FILES to the desired Spark seed partition count.
// Each trial compares adjacent single-row commits to the same table. Include the commit hooks,
// but keep the independent Spark and Doris verification out of the measured interval.
suite("test_deltalake_checkpoint_benchmark", "p2,external,deltalake,external_docker") {
    String count = System.getenv("DELTALAKE_CHECKPOINT_FILES")
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest")) || !count) {
        return
    }
    int files = Integer.parseInt(count)
    assertTrue(files > 0, "DELTALAKE_CHECKPOINT_FILES must be a positive integer")
    long seedRows = 256L * files
    File helper = new File(context.file.parentFile.parentFile.parentFile,
            "external_table_p0/deltalake/fixtures/delete_support.groovy")
    def support = this.evaluate(helper).newInstance(delegate)
    String db = "m8_checkpoint_benchmark"
    support.filesystem("delta_checkpoint_timing", db)
    sql "set enable_sql_cache=false"
    support.withSpark(db) { reference, actions ->
        [false, true].each { parsed ->
            String table = parsed ? "structured_benchmark" : "json_benchmark"
            String root = "${support.warehouse}/${db}/${table}"
            String source = "delta.`${root}`"
            sql "drop table if exists ${table}"
            sql """create table ${table} (id bigint, payload string)
                   properties ('delta.checkpointPolicy'='v2', 'delta.checkpointInterval'='2',
                               'delta.checkpoint.writeStatsAsStruct'='${parsed}',
                               'delta.checkpoint.writeStatsAsJson'='${!parsed}')"""
            reference("""insert into ${source} select /*+ REPARTITION(${files}) */ id, cast(id as string)
                         from range(${seedRows})""")
            sql "refresh table ${table}"
            def seed = sql("select count(*) from `${table}\$files`")[0][0] as long
            assertTrue(seed > 0)
            def measured = [ordinary: [], checkpoint: []]
            for (int version = 2; version <= 9; version++) {
                String kind = version % 2 == 0 ? "checkpoint" : "ordinary"
                long id = seedRows + version - 2
                long started = System.nanoTime()
                sql "insert into ${table} values (${id}, '${id}')"
                double elapsed = (System.nanoTime() - started) / 1_000_000.0
                // Exclude the first pair from the summary, including the initial full replay.
                if (version > 3) {
                    measured[kind].add(elapsed)
                }
                long snapshot = reference("describe history ${source} limit 1")[0][0] as long
                assertEquals(version as long, snapshot)
                long sidecars = 0
                long bytes = 0
                if (kind == "checkpoint") {
                    String ext = parsed ? "parquet" : "json"
                    String pattern = root + "/_delta_log/" + String.format("%020d", version) + ".checkpoint.*." + ext
                    def parts = reference("select count(*), sum(sidecar.sizeInBytes) from ${ext}.`${pattern}` " +
                            "where sidecar.path is not null")[0]
                    sidecars = parts[0] as long
                    bytes = parts[1] as long
                    assertTrue(sidecars > 0 && bytes > 0)
                }
                logger.info("DELTA_CHECKPOINT_SAMPLE " + JsonOutput.toJson([table: table, kind: kind,
                        version: version, seedFiles: seed, commitMillis: elapsed, sidecars: sidecars,
                        sidecarBytes: bytes, warmup: version <= 3]))
            }
            def rows = sql("select count(*), min(id), max(id), sum(id) from ${table}")
            assertEquals(seedRows + 8L, rows[0][0] as long)
            assertEquals(0L, rows[0][1] as long)
            assertEquals(seedRows + 7L, rows[0][2] as long)
            assertSparkDorisResultEquals(reference("select count(*), min(id), max(id), sum(id) from ${source}"), rows)
            logger.info("DELTA_CHECKPOINT_MEDIAN " + JsonOutput.toJson([table: table, seedFiles: seed,
                    ordinaryMillis: measured.ordinary.sort()[1], checkpointMillis: measured.checkpoint.sort()[1]]))
        }
    }
}
