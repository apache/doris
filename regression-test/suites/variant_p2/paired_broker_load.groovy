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

// Run against an isolated FE/BE. The query IDs join each scan to the FE audit CPU and memory counters.
suite("variant_paired_broker_load", "p2,nonConcurrent") {
    int rows = 240000
    int paths = 20000
    int cycles = (System.getenv("VARIANT_PAIR_CYCLES") ?: "1").toInteger()
    assertTrue(cycles > 0)
    String runId = UUID.randomUUID().toString().replace("-", "")
    String objectKey = "regression/variant_paired_broker_load/${runId}.tsv"
    String bucket = getS3BucketName()
    def file = File.createTempFile("variant-paired-", ".tsv")
    def s3 = getS3Client()
    try {
        file.withWriter("UTF-8") { out ->
            for (int i = 0; i < rows; ++i) {
                out.write("${i}\t{\"hot\":${i},\"p${i % paths}\":${i}}\n")
            }
        }
        s3.putObject(bucket, objectKey, file)
        sql "set enable_sql_cache=false"
        sql "set enable_query_cache=false"
        def measure = { String kind, String query, long expected, int leg, boolean v2 ->
            long start = System.nanoTime()
            def result = sql(query)
            long elapsed = System.nanoTime() - start
            assertEquals(expected, result[0][0].toString().toLong())
            String queryId = sql("select last_query_id()")[0][0]
            logger.info("VARIANT_PAIR leg=${leg} v2=${v2} op=${kind} ns=${elapsed} query_id=${queryId}")
        }
        def modes = [false, true] + ([false, true, true, false] * cycles)
        modes.eachWithIndex { v2, index ->
            int leg = index - 2 // Negative legs warm both execution modes.
            setFeConfigTemporary([enable_variant_v2: v2]) {
                assertEquals(v2, getFeConfig("enable_variant_v2").toBoolean())
                String table = "paired_broker_fixture"
                sql "drop table if exists ${table}"
                sql """create table ${table}(id bigint, v variant<properties("variant_max_subcolumns_count"="16")>)
                       duplicate key(id) distributed by hash(id) buckets 1
                       properties("replication_num"="1","disable_auto_compaction"="true")"""
                String label = "variant_pair_${runId}_${index}"
                long start = System.nanoTime()
                sql """load label ${label} (data infile("s3://${bucket}/${objectKey}") into table ${table}
                       columns terminated by "\\t" (id, raw_json) set (v=cast(raw_json as json)))
                       with s3 ("s3.endpoint"="${getS3Endpoint()}","s3.region"="${getS3Region()}",
                                "s3.access_key"="${getS3AK()}","s3.secret_key"="${getS3SK()}",
                                "use_path_style"="true","provider"="${getS3Provider()}")
                       properties("max_filter_ratio"="0","strict_mode"="true")"""
                awaitUntil(600) {
                    def jobs = sql_return_maparray("show load where label='${label}'")
                    if (jobs.isEmpty()) { return false }
                    assertFalse(jobs[0].State == "CANCELLED", jobs[0].ErrorMsg.toString())
                    jobs[0].State == "FINISHED"
                }
                long elapsed = System.nanoTime() - start
                logger.info("VARIANT_PAIR leg=${leg} v2=${v2} op=load bytes=${file.length()} ns=${elapsed}")
                assertEquals(rows.toLong(), sql("select count(*) from ${table}")[0][0])
                measure("whole", "select sum(json_length(cast(v as string))) from ${table}",
                        rows * 2L, leg, v2)
                measure("hot", "select sum(cast(v['hot'] as bigint)) from ${table}",
                        rows * (rows - 1L) / 2L as long, leg, v2)
                measure("sparse", "select sum(cast(v['p0'] as bigint)) from ${table}",
                        paths * (rows / paths) * (rows / paths - 1) / 2 as long, leg, v2)
            }
        }
    } finally {
        try { s3.deleteObject(bucket, objectKey) } finally { file.delete() }
    }
}
