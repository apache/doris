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
import org.apache.doris.regression.util.Http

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
        // The fuzzy FE defaults can select doc mode and override the sparse extraction budget.
        sql "set debug_variant_enable_doc_mode=false"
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
                sql """create table ${table}(id bigint, v variant<properties("variant_max_subcolumns_count"="16",
                             "variant_sparse_hash_shard_count"="1", "variant_max_sparse_column_statistics_size"="10000",
                             "variant_enable_nested_group"="false")>)
                       duplicate key(id) distributed by hash(id) buckets 1
                       properties("replication_num"="1","disable_auto_compaction"="true", "variant_escape_dots_in_keys"="false")"""
                String label = "variant_pair_${runId}_${index}"
                long start = System.nanoTime()
                sql """load label ${label} (data infile("s3://${bucket}/${objectKey}") into table ${table}
                       columns terminated by "\\t" (id, raw_json) set (v=cast(raw_json as json)))
                       with s3 ("s3.endpoint"="${getS3Endpoint()}","s3.region"="${getS3Region()}",
                                "s3.access_key"="${getS3AK()}","s3.secret_key"="${getS3SK()}",
                                "use_path_style"="true","provider"="${getS3Provider()}")
                       properties("max_filter_ratio"="0","strict_mode"="true")"""
                long filteredRows = -1
                awaitUntil(600) {
                    def jobs = sql_return_maparray("show load where label='${label}'")
                    if (jobs.isEmpty()) { return false }
                    assertFalse(jobs[0].State == "CANCELLED", jobs[0].ErrorMsg.toString())
                    if (jobs[0].State != "FINISHED") { return false }
                    filteredRows = parseJson(jobs[0].JobDetails).FilteredRows.toString().toLong()
                    true
                }
                long elapsed = System.nanoTime() - start
                assertEquals(0L, filteredRows)
                def tablet = sql_return_maparray("show tablets from ${table}")[0]
                String url = tablet.MetaUrl
                url += (url.contains("?") ? "&" : "?") + "byte_to_base64=true&include_cloud_rowsets=true"
                def stored = Http.GET(url, true, false).rs_metas.findAll { it.num_rows }
                assertEquals(rows.toLong(), stored.sum { it.num_rows as long })
                long dataBytes = stored.sum { it.data_disk_size as long }
                assertTrue(dataBytes > 0)
                logger.info("VARIANT_PAIR leg=${leg} v2=${v2} op=load bytes=${file.length()} ns=${elapsed}"
                        + " filtered=${filteredRows} data_bytes=${dataBytes} tablet=${tablet.TabletId}")
                assertEquals(rows.toLong(), sql("select count(*) from ${table}")[0][0])
                sql "set describe_extend_variant_column=true"
                def fields = sql("desc ${table}").collect { it[0] as String }
                assertTrue(fields.contains("v.hot"), "Missing v.hot among ${fields.size()} fields")
                assertFalse(fields.contains("v.p0"), "v.p0 was materialized among ${fields.size()} fields")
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
