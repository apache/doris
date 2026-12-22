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

import groovy.json.JsonSlurper

suite("test_deltalake_delete_dv", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String warehouse = support.warehouse
    support.filesystem("delta_delete_dv", "m4_dv")
    support.withSpark("m4_dv") { reference, actions ->
        sql "drop table if exists by_part"
        String path = "${warehouse}/m4_dv/by_part"
        String source = "delta.`${path}`"
        reference("""create table ${source} (id bigint, p string) using delta partitioned by (p)
                     tblproperties ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true',
                         'delta.randomizeFilePrefixes'='true', 'delta.randomPrefixLength'='3')""")
        reference("insert into ${source} select /*+ coalesce(1) */ id, if(id<10,'x','y') from range(20)")
        reference("delete from ${source} where id in (2,7)")
        sql "refresh catalog delta_delete_dv"
        def files = { sql('select path from `by_part$files`').collect { it[0] }.toSet() }
        def original = files()
        def compare = { int version ->
            String query = "select id, p, _change_type, _commit_version from "
            String doris = query + """table_changes('table'='delta_delete_dv.m4_dv.by_part',
                    'start_version'='${version}', 'end_version'='${version}') order by id"""
            String sparkQuery = query + "table_changes_by_path('${path}',${version},${version}) order by id"
            assertSparkDorisResultEquals(reference(sparkQuery), sql(doris))
            quickTest("changes_${version}", doris)
            assertSparkDorisResultEquals(reference("select * from ${source} order by id"),
                    sql("select * from by_part order by id"))
        }
        qt_start 'select max(version) from `by_part$history`'
        // With one writer both frames must share a pack. Different workers can own separate packs.
        sql "set parallel_pipeline_task_num=1"
        explain {
            sql "delete from by_part where id=1"
            contains "rowMode=DELETE_DV"
        }
        test {
            sql """with src as (select /*+ SET_VAR(enable_strict_consistency_dml=false) */ 1 id)
                   delete from by_part a using src where a.id=src.id"""
            exception "enable_strict_consistency_dml=true"
        }
        qt_merge "delete from by_part where id in (1,3,7,8,11,13)"
        qt_repeat "delete from by_part where id in (1,3,7,8,11,13)"
        assertEquals(original, files())
        compare(3)
        qt_vectors '''select partition_values['p'], num_records, deletion_vector_storage_type,
                      deletion_vector_cardinality from `by_part$files` order by 1'''
        qt_partitions '''select file_count, record_count, deleted_record_count
                         from `by_part$partitions` order by 1,2,3'''
        qt_live "select count(*) from by_part"
        def merged = actions("by_part", 3)
        assertFalse(merged.any { it.cdc })
        def adds = merged.findAll { it.add }.collect { it.add }
        assertEquals(merged.findAll { it.remove }.collect { it.remove.path }.sort(), adds*.path.sort())
        assertTrue(adds.every { new JsonSlurper().parseText(it.stats).tightBounds == false })
        def packs = adds.groupBy { it.deletionVector.pathOrInlineDv }
        if (sql("show backends").size() == 1) {
            assertEquals(1, packs.size())
        }
        packs.values().each { group ->
            long next = 1
            group.sort { it.deletionVector.offset }.each { add ->
                assertEquals(next, add.deletionVector.offset as long)
                next += add.deletionVector.sizeInBytes + 8
            }
        }

        reference("delete from ${source} where id in (4,14)")
        sql "refresh table by_part"
        compare(4)
        qt_join """with src as (select 5 id union all select 5 union all select 6)
                   delete from by_part a using src where a.id=src.id"""
        compare(5)
        qt_mixed "delete from by_part where p='x' or id=10"
        qt_mixed_repeat "delete from by_part where p='x' or id=10"
        compare(6)
        qt_final_files '''select num_records, deletion_vector_cardinality
                          from `by_part$files` order by 1,2'''
        order_qt_final "select id from by_part"
        qt_full "delete from by_part"
        compare(7)
        qt_empty 'select count(*) from `by_part$files`'
        qt_history '''select version, operation, readVersion from `by_part$history`
                      where version >= 2 order by version'''
        order_qt_early "select id from by_part for version as of 2"

        // Spark SQL alone cannot generate inline / absolute-path descriptors or omit numRecords.
        for (String name in ["spark_source", "prior_i", "prior_p", "prior_missing"]) {
            sql "drop table if exists ${name}"
        }
        File fixture = new File(context.file.parentFile, "fixtures/prepare_delete_sources.py")
        String launcher = cfg.get("deltalakeCdfSparkSubmit")
        def builder = launcher ? new ProcessBuilder(launcher, fixture.absolutePath, warehouse) :
                new ProcessBuilder("docker", "exec", "-i",
                       cfg.get("deltalakeSparkContainer") ?: "doris--spark-deltalake",
                       "bash", "-c", '''set -eu
dir=$(mktemp -d)
trap 'rm -f "$dir/fixture.py"; rmdir "$dir"' EXIT
cat > "$dir/fixture.py"
/opt/spark/bin/spark-submit --properties-file /mnt/scripts/deltalake/spark-defaults.conf "$dir/fixture.py" "$1"''',
                       "delta-delete", warehouse).redirectInput(fixture)
        def process = builder.redirectErrorStream(true).start()
        def output = new StringBuffer()
        process.consumeProcessOutput(output, null)
        process.waitForOrKill(600_000)
        assertEquals(0, process.exitValue(), output.toString().takeRight(4000))
        sql "refresh catalog delta_delete_dv"
        sql "set parallel_pipeline_task_num=4"
        sql "set file_split_size=16384"
        for (String kind in ["i", "p", "missing"]) {
            String name = "prior_${kind}"
            String location = "${warehouse}/m4_dv/${name}"
            String fileTable = "`${name}\$files`"
            quickTest("before_${kind}", "select num_records, deletion_vector_storage_type from ${fileTable} order by 1")
            quickTest("count_${kind}", "delete from ${name} where id in (1,7,9999,19999)")
            quickTest("after_${kind}", """select num_records, deletion_vector_storage_type, deletion_vector_cardinality
                       from ${fileTable} order by 1""")
            String kept = "select count(*), sum(id) from ${name}"
            assertSparkDorisResultEquals(reference("select count(*), sum(id) from delta.`${location}`"), sql(kept))
            quickTest("kept_${kind}", kept)
            def changes = """select id, _change_type from table_changes('table'='delta_delete_dv.m4_dv.${name}',
                    'start_version'='2','end_version'='2') order by id"""
            assertSparkDorisResultEquals(reference("""select id, _change_type
                    from table_changes_by_path('${location}',2,2) order by id"""), sql(changes))
            quickTest("deleted_${kind}", changes)
        }

        // Only the second 01:30 in Los Angeles matches. A wall-clock comparison loses the offset.
        reference("set spark.sql.parquet.outputTimestampType=INT96")
        sql "set time_zone='America/Los_Angeles'"
        sql "alter catalog delta_delete_dv set properties ('enable.mapping.timestamp_tz'='true')"
        sql "drop table if exists fold_dv"
        String foldPath = "${warehouse}/m4_dv/fold_dv"
        String fold = "delta.`${foldPath}`"
        reference("""create table ${fold} (id int, ts timestamp) using delta tblproperties
                     ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true')""")
        reference("""insert into ${fold} select /*+ coalesce(1) */ id, timestamp_micros(us) from values
                     (1,1730622600123456L), (2,1730626200123456L) as src(id,us)""")
        sql "refresh catalog delta_delete_dv"
        def expected = reference("select id from ${fold} where unix_micros(ts)=1730626200123456")
        qt_fold_dv_delete "delete from fold_dv where ts = cast('2024-11-03 01:30:00.123456-08:00' as timestamptz(6))"
        assertTrue(actions("fold_dv", 2).any { it.add?.deletionVector })
        assertEquals(expected, reference("select id from table_changes_by_path('${foldPath}',2,2)"))
        assertSparkDorisResultEquals(expected, sql("""select id from table_changes(
                'table'='delta_delete_dv.m4_dv.fold_dv','start_version'='2','end_version'='2')"""))
    }
}
