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

suite("test_deltalake_v2_checkpoint_write", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_v2_checkpoint", "m8_checkpoint")
    support.withSpark("m8_checkpoint") { reference, actions ->
        sql "drop table if exists proleptic_stats"
        sql """create table proleptic_stats (d date) properties ('delta.checkpointPolicy'='v2',
               'delta.checkpointInterval'='1', 'delta.checkpoint.writeStatsAsStruct'='true',
               'delta.checkpoint.writeStatsAsJson'='false')"""
        sql "insert into proleptic_stats values (date '1582-10-10')"
        sql "refresh table proleptic_stats"
        def initial = sql('select max(version) from `proleptic_stats$history`')
        sql "delete from proleptic_stats where d = date '1582-10-20'"
        assertEquals(initial, sql('select max(version) from `proleptic_stats$history`'))
        assertSparkDorisResultEquals(reference("select '1582-10-10'"),
                sql("select cast(d as string) from proleptic_stats"))
        sql "delete from proleptic_stats where d = date '1582-10-10'"
        assertSparkDorisResultEquals(reference("select 0L"), sql("select count(*) from proleptic_stats"))

        [false, true].each { structured ->
            String t = structured ? "structured_stats" : "json_stats"
            String root = "${support.warehouse}/m8_checkpoint/${t}"
            String remote = "delta.`${root}`"
            sql "drop table if exists ${t}"
            sql """create table ${t} (id int, amount decimal(25,4), p int) partition by list(p) ()
                   properties ('delta.columnMapping.mode'='name', 'delta.checkpointPolicy'='v2',
                               'delta.checkpointInterval'='2', 'delta.checkpoint.writeStatsAsStruct'='${structured}',
                               'delta.checkpoint.writeStatsAsJson'='${!structured}')"""
            sql "insert into ${t} values (1, 1234567890123456789.1200, 7), (2, null, 8)"
            sql "insert into ${t} values (3, -0.0200, 7)"
            def verifyCheckpoint = { int version ->
                String pattern = root + "/_delta_log/" + String.format("%020d", version) +
                        ".checkpoint.*." + (structured ? "parquet" : "json")
                def parts = reference("select sidecar.path from ${structured ? 'parquet' : 'json'}.`${pattern}` " +
                        "where sidecar.path is not null order by sidecar.path")
                assertFalse(parts.isEmpty())
                if (structured) {
                    def embedded = reference("select count(*) from parquet.`${pattern}` " +
                            "where add is not null or remove is not null")
                    assertEquals(0L, embedded[0][0])
                }
                parts.each { row ->
                    String path = root + "/_delta_log/_sidecars/" + row[0]
                    def schema = reference("select typeof(add) from parquet.`${path}` limit 1")[0][0]
                    assertEquals(structured, schema.contains("stats_parsed:"))
                    assertEquals(structured, schema.contains("partitionValues_parsed:"))
                    assertEquals(!structured, schema.contains("stats:"))
                }
                assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                        sql("select * from ${t} order by id"))
            }
            verifyCheckpoint(2)
            reference("insert into ${remote} values (4, 3.1400, 9)")
            sql "refresh table ${t}"
            sql "delete from ${t} where id = 2"
            verifyCheckpoint(4)
            assertSparkDorisResultEquals(reference("select id from ${remote} where amount > 5 order by id"),
                    sql("select id from ${t} where amount > 5 order by id"))
        }
    }
}
