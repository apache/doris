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

suite("test_deltalake_int96_row_changes", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_int96", "m5_int96")
    sql "set enable_external_table_batch_mode=true"
    sql "set num_files_in_batch_mode=1"
    sql "set split_batch_size=1"
    sql "set parallel_pipeline_task_num=3"
    support.withSpark("m5_int96") { reference, actions ->
        reference("set spark.sql.parquet.outputTimestampType=INT96")
        reference("set spark.sql.session.timeZone=UTC")
        for (String mode in ["dv", "cow"]) {
            String table = "fold_${mode}"
            String path = "${support.warehouse}/m5_int96/${table}"
            String target = "delta.`${path}`"
            sql "drop table if exists ${table}"
            // Two different instants share the same wall clock at the end of daylight saving time.
            reference("""create table ${target}
                    (id int,n int,ts timestamp,nested struct<t:timestamp>,wall timestamp_ntz)
                    using delta tblproperties ('delta.enableDeletionVectors'='${mode == "dv"}',
                    'delta.enableRowTracking'='true','delta.enableChangeDataFeed'='true',
                    'delta.columnMapping.mode'='${mode == "dv" ? "id" : "name"}')""")
            reference("""insert into ${target} select /*+ coalesce(1) */ id, id*10, ts, named_struct('t', ts),
                    cast('2024-11-03 01:30:00.654321' as timestamp_ntz) from values
                    (1,timestamp_micros(1730622600123456L)), (2,timestamp_micros(1730626200123456L)),
                    (3,timestamp_micros(1730622600123456L)), (4,timestamp_micros(1730626200123456L)) as s(id,ts)""")
            String instant = "id,n,unix_micros(ts),unix_micros(nested.t),cast(wall as string)"
            String identity = "_metadata.row_id,_metadata.row_commit_version"
            def original = reference("select ${instant},${identity} from ${target} order by id")
            sql "refresh catalog delta_int96"
            sql "set time_zone='America/Los_Angeles'"
            // The first MERGE uses the same position for the delete event and the first DV.
            quickTest("${mode}_delete", """merge into ${table} t using (select 4 id) s
                    on t.id=s.id when matched then delete""")
            assertEquals(mode == "dv", actions(table, 2).any { it.add?.deletionVector })
            quickTest("${mode}_update", """update ${table} set n=n+10
                    where ts=cast('2024-11-03 01:30:00.123456-07:00' as timestamptz(6))""")
            quickTest("${mode}_merge", """merge into ${table} t using (select 2 id,200 n) s on t.id=s.id
                    when matched and ts=cast('2024-11-03 01:30:00.123456-08:00' as timestamptz(6))
                    then update set n=s.n""")
            def expected = original.take(3).collect { row ->
                [row[0], row[0] == 2 ? 200 : row[1]+10] + row[2..5] + [row[0] == 2 ? 4L : 3L]
            }
            assertEquals(expected, reference("select ${instant},${identity} from ${target} order by id"))
            def changes = reference("""select ${instant},_change_type,_commit_version
                    from table_changes_by_path('${path}',2,4) order by _commit_version,id,_change_type""")
            assertEquals([original[3].take(5) + ["delete", 2L]], changes.findAll { it[5] == "delete" })
            assertEquals(original.take(3).collect { it.take(5) },
                    changes.findAll { it[5] == "update_preimage" }.sort { it[0] }.collect { it.take(5) })
            assertEquals(expected.collect { it.take(5) },
                    changes.findAll { it[5] == "update_postimage" }.sort { it[0] }.collect { it.take(5) })
            sql "set time_zone='UTC'"
            String projection = """id,n,cast(ts as datetimev2(6)),
                    cast(struct_element(nested,'t') as datetimev2(6)),wall"""
            quickTest("${mode}_rows", "select ${projection} from ${table} order by id")
            String events = """${projection},_change_type,_commit_version
                    from table_changes('table'='delta_int96.m5_int96.${table}','start_version'='2','end_version'='4')
                    order by _commit_version,id,_change_type"""
            for (boolean streaming in [false, true]) {
                quickTest("${mode}_events_${streaming}", """select /*+ SET_VAR(file_split_size=128,
                        enable_external_table_batch_mode=${streaming}) */ ${events}""")
            }
            reference("update ${target} set n=n+1 where id=1")
            sql "refresh table ${table}"
            quickTest("${mode}_continued", "select ${projection} from ${table} order by id")
        }
    }
}
