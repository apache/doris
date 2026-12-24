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

suite("test_deltalake_delete_cow", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String warehouse = support.warehouse
    support.filesystem("delta_delete_cow", "m4_cow")
    support.withSpark("m4_cow") { reference, actions ->
        sql "drop table if exists mapped"
        String path = "${warehouse}/m4_cow/mapped"
        String source = "delta.`${path}`"
        reference("""create table ${source} (id bigint, n int, s string, p string) using delta partitioned by (p)
                     tblproperties ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true',
                         'delta.enableRowTracking'='true', 'delta.columnMapping.mode'='name',
                         'delta.enableTypeWidening'='true')""")
        reference("""insert into ${source} select /*+ coalesce(1) */ id, cast(id * 10 as int),
                      if(id=6,null,concat('v',id)), if(id<3,'a/b%',if(id<9,null,'keep')) from range(1,11)""")
        reference("delete from ${source} where id=5")
        reference("alter table ${source} set tblproperties ('delta.enableDeletionVectors'='false')")
        reference("alter table ${source} alter column n type bigint")
        reference("alter table ${source} rename column s to renamed")
        sql "refresh catalog delta_delete_cow"
        def lineage = {
            reference("""select id,n,renamed,p,_metadata.row_id,_metadata.row_commit_version
                         from ${source} order by id""")
        }
        def original = lineage()
        def files = {
            sql("select path from `mapped\$files` where partition_values['p']='keep'").collect { it[0] }
        }
        def untouched = files()
        assertFalse(untouched.isEmpty())
        qt_before 'select max(version) from `mapped$history`'
        qt_old_vector 'select sum(deletion_vector_cardinality) from `mapped$files`'
        explain {
            sql "delete from mapped where id=4"
            contains "rowMode=DELETE_COW"
        }
        // Remove both live rows of A and one of B. B has one old deletion and four survivors.
        qt_first "delete from mapped where p='a/b%' or id=4"
        qt_noop "delete from mapped where p='a/b%' or id in (4,5)"
        order_qt_first_rows "select * from mapped"
        qt_first_files 'select num_records,has_deletion_vector from `mapped$files` order by 1,2'
        assertEquals(untouched, files())
        assertEquals(original.findAll { !(it[0] in [1L,2L,4L]) }, lineage())
        // A second rewrite must load materialized values rather than taking the new file's defaults.
        qt_second "delete from mapped where id=7"
        def survivors = lineage()
        assertEquals(original.findAll { !(it[0] in [1L,2L,4L,7L]) }, survivors)
        assertEquals(untouched, files())
        assertSparkDorisResultEquals(survivors.collect { it.take(4) }, sql("select * from mapped order by id"))
        order_qt_second_rows "select * from mapped"
        order_qt_previous "select * from mapped for version as of 5"
        qt_history '''select version, operation, readVersion from `mapped$history` where version>5 order by 1'''
        String columns = "id,n,renamed,p,_change_type,_commit_version"
        String changes = """select ${columns} from table_changes('table'='delta_delete_cow.m4_cow.mapped',
                'start_version'='6','end_version'='7') order by _commit_version,id"""
        assertSparkDorisResultEquals(reference("""select ${columns} from table_changes_by_path('${path}',6,7)
                    order by _commit_version,id"""), sql(changes))
        qt_changes changes
        for (int v in [6, 7]) {
            def batch = actions("mapped", v)
            def removals = batch.findAll { it.remove }
            def cdc = batch.findAll { it.cdc }.collect { it.cdc }
            assertFalse(removals.isEmpty())
            assertEquals(removals.size(), cdc.size())
            assertTrue(cdc.every { it.dataChange == false && it.size > 0 && it.path.startsWith("_change_data/") })
            assertTrue(batch.findAll { it.add }.every { !it.add.deletionVector })
        }

        // Spark can materialize partition columns in Parquet. Rewrite both partitions first so
        // the next scan must recover the exact logical key from each AddFile, including in CDF.
        sql "drop table if exists comma_key"
        String commaPath = "${warehouse}/m4_cow/comma_key"
        String comma = "delta.`${commaPath}`"
        reference("""create table ${comma} (id bigint, `p,q` string) using delta partitioned by (`p,q`)
                     tblproperties ('delta.columnMapping.mode'='name','delta.enableDeletionVectors'='false',
                                    'delta.enableChangeDataFeed'='true')""")
        reference("""insert into ${comma} select /*+ coalesce(1) */ id, if(id<4,'west','east') from range(1,7)""")
        sql "refresh catalog delta_delete_cow"
        qt_comma_rewrite "delete from comma_key where id in (1,4)"
        qt_comma_rows "select id,`p,q` from comma_key order by id"
        String commaChanges = """select id,`p,q`,_change_type from table_changes(
                'table'='delta_delete_cow.m4_cow.comma_key','start_version'='2','end_version'='2') order by id"""
        assertSparkDorisResultEquals(reference("""select id,`p,q`,_change_type from
                table_changes_by_path('${commaPath}',2,2) order by id"""), sql(commaChanges))
        qt_comma_changes commaChanges
        qt_comma_noop "delete from comma_key where coalesce(length(`p,q`),0)=0"
        reference("alter table ${comma} set tblproperties ('delta.enableDeletionVectors'='true')")
        sql "refresh catalog delta_delete_cow"
        qt_comma_dv "delete from comma_key where concat(`p,q`,'!')='west!' and id=2"
        qt_comma_kept "select id,`p,q` from comma_key order by id"
        assertSparkDorisResultEquals(reference("select id,`p,q` from ${comma} order by id"),
                sql("select id,`p,q` from comma_key order by id"))

        // A real Spark field with this prefix would bind to Doris' synthetic global row ID.
        sql "drop table if exists global_id_name"
        String conflict = "delta.`${warehouse}/m4_cow/global_id_name`"
        String userField = "`__DORIS_GLOBAL_ROWID_COL__source`"
        reference("""create table ${conflict} (id bigint, ${userField} string) using delta
                     tblproperties ('delta.enableDeletionVectors'='false', 'delta.enableChangeDataFeed'='true')""")
        reference("insert into ${conflict} select /*+ coalesce(1) */ * from values (1,'west'),(2,'east')")
        sql "refresh catalog delta_delete_cow"
        def beforeConflict = reference("select * from ${conflict} order by id")
        test {
            sql "delete from global_id_name where id=1"
            exception "conflicts with the Doris global row ID"
        }
        assertEquals(beforeConflict, reference("select * from ${conflict} order by id"))
        qt_global_id_version 'select max(version) from `global_id_name$history`'

        // Spark DATE can represent +10000-01-01. A permissive SELECT may return NULL, but
        // DELETE must not commit that substitution to survivors, CDF or a deletion vector.
        for (boolean cdf in [false, true]) {
            String name = cdf ? "date_event" : "date_survivor"
            String target = "delta.`${warehouse}/m4_cow/${name}`"
            sql "drop table if exists ${name}"
            reference("""create table ${target} (id int, d date) using delta tblproperties
                         ('delta.enableDeletionVectors'='false','delta.enableChangeDataFeed'='${cdf}',
                          'delta.dataSkippingNumIndexedCols'='1')""")
            reference("""insert into ${target} select /*+ coalesce(1) */ id,
                         case when id=1 then date'9999-12-31' when id=2 then date_add(date'9999-12-31',1) end
                         from values (1),(2),(3) as orders(id)""")
            sql "refresh catalog delta_delete_cow"
            String snapshot = "select id,cast(d as string) from ${target} order by id"
            def before = reference(snapshot)
            test {
                sql "delete from ${name} where id=${cdf ? 2 : 1}"
                exception "Parquet DATE value is out of range"
            }
            assertEquals(before, reference(snapshot))
            quickTest("date_abort_${name}", "select max(version) from `${name}\$history`")
            if (!cdf) {
                reference("alter table ${target} set tblproperties ('delta.enableDeletionVectors'='true')")
                sql "refresh catalog delta_delete_cow"
                test {
                    sql "delete from date_survivor where d is null"
                    exception "Parquet DATE value is out of range"
                }
                assertEquals(before, reference(snapshot))
                qt_date_dv_abort 'select max(version) from `date_survivor$history`'
            }
        }

        // A source predicate determines the target IDs even though it has no row locator.
        sql "set enable_strict_cast=false"
        for (boolean dv in [false, true]) {
            String orders = dv ? "orders_dv" : "orders_cow"
            String target = "delta.`${warehouse}/m4_cow/${orders}`"
            sql "drop table if exists ${orders}"
            reference("""create table ${target} (id int) using delta tblproperties
                         ('delta.enableDeletionVectors'='${dv}', 'delta.enableChangeDataFeed'='true')""")
            reference("insert into ${target} values (1),(2),(3)")
            sql "refresh catalog delta_delete_cow"
            for (boolean join in [true, false]) {
                def deleteSql = { String src, String predicate ->
                    join ? "delete from ${orders} a using ${src} b where a.id=b.id and ${predicate}" :
                            "delete from ${orders} where id in (select b.id from ${src} b where ${predicate})"
                }
                test {
                    sql deleteSql("date_survivor", "b.d is null")
                    exception "Parquet DATE value is out of range"
                }
                for (String op in ["=", "<>"]) {
                    test {
                        sql deleteSql("global_id_name", "lower(b.${userField})${op}'west'")
                        exception "conflicts with the Doris global row ID"
                    }
                }
            }
            quickTest("source_abort_${orders}", "select max(version) from `${orders}\$history`")
            // A source that only needs the ID must still work without decoding the unrelated DATE.
            sql "delete from ${orders} a using date_survivor b where a.id=b.id and b.id=1"
            quickTest("source_keep_${orders}", "select id from ${orders} order by id")
            // The source has a reserved-prefix field, but this join reads only its ordinary ID.
            sql (dv ? "delete from ${orders} a using global_id_name b where a.id=b.id and b.id=2" :
                    "delete from ${orders} where id in (select id from global_id_name where id=2)")
            quickTest("source_id_only_${orders}", "select id from ${orders} order by id")
        }

        // The same file first acquires a DV, then gets rewritten with that DV applied.
        for (String mapping in ["none", "name", "id"]) {
            String name = "unicode_${mapping}"
            String uri = "${warehouse}/m4_cow/${name}"
            String target = "delta.`${uri}`"
            sql "drop table if exists ${name}"
            reference("""create table ${target} (id int, addr struct<city:string,`Étage`:int>) using delta
                         tblproperties ('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true',
                                        'delta.columnMapping.mode'='${mapping}')""")
            reference("""insert into ${target} select /*+ coalesce(1) */ id,named_struct('city',city,'Étage',n)
                         from values (1,'北京',7),(2,'北京',cast(null as int)),(3,'上海',9),(4,'上海',null)
                         as orders(id,city,n)""")
            sql "refresh catalog delta_delete_cow"
            String fields = "id,addr.city,addr.`Étage`"
            String snapshot = "select ${fields} from ${target} order by id"
            def originalRows = reference(snapshot)
            String read = "select id,struct_element(addr,'city'),struct_element(addr,'étage') from ${name} order by id"
            assertSparkDorisResultEquals(originalRows, sql(read))
            quickTest("unicode_dv_${mapping}", """delete from ${name} where struct_element(addr,'city')='北京'
                        and struct_element(addr,'étage') is null""")
            assertEquals(originalRows.findAll { it[0] != 2 }, reference(snapshot))
            reference("alter table ${target} set tblproperties ('delta.enableDeletionVectors'='false')")
            sql "refresh catalog delta_delete_cow"
            quickTest("unicode_cow_${mapping}", "delete from ${name} where struct_element(addr,'étage')=7")
            def kept = reference(snapshot)
            assertEquals(originalRows.findAll { it[0] > 2 }, kept)
            assertSparkDorisResultEquals(kept, sql(read))
            assertEquals(originalRows.take(2), reference("""select ${fields} from table_changes_by_path('${uri}',2,4)
                         where _change_type='delete' order by id"""))
        }

        // Prior DV holes shift the in-memory row indices. Split by physical position across
        // batches, including the last row, and preserve the original identities of survivors.
        sql "drop table if exists split_events"
        String splitPath = "${warehouse}/m4_cow/split_events"
        String splitTable = "delta.`${splitPath}`"
        reference("""create table ${splitTable} (id bigint, payload string) using delta tblproperties
                     ('delta.enableRowTracking'='true', 'delta.enableDeletionVectors'='true',
                      'delta.enableChangeDataFeed'='true')""")
        reference("""insert into ${splitTable} select /*+ coalesce(1) */ id, if(id%7=0,null,concat('v',id))
                     from range(8193)""")
        reference("delete from ${splitTable} where id in (0,4096)")
        assertTrue(actions("split_events", 2).any { it.add?.deletionVector })
        reference("alter table ${splitTable} set tblproperties ('delta.enableDeletionVectors'='false')")
        sql "refresh catalog delta_delete_cow"
        String tracked = "select id,payload,_metadata.row_id,_metadata.row_commit_version from ${splitTable}"
        def beforeSplit = reference("${tracked} order by id")
        sql "set enable_strict_consistency_dml=false"
        try {
            test {
                sql "delete from split_events where id % 5 = 0 or id = 8192"
                exception "enable_strict_consistency_dml=true"
            }
        } finally {
            sql "set enable_strict_consistency_dml=true"
        }
        qt_split_events_delete "delete from split_events where id % 5 = 0 or id = 8192"
        def removed = beforeSplit.findAll { it[0] % 5 == 0 || it[0] == 8192 }
        assertEquals(beforeSplit.findAll { it[0] % 5 != 0 && it[0] != 8192 }, reference("${tracked} order by id"))
        assertEquals(removed.collect { it.take(2) }, reference("""select id,payload
                from table_changes_by_path('${splitPath}',4,4) where _change_type='delete' order by id"""))

        // The default range advances to [200,294]. All 95 surviving identities still refer to the old file.
        sql "drop table if exists numbered"
        String numbered = "delta.`${warehouse}/m4_cow/numbered`"
        reference("""create table ${numbered} (id bigint) using delta
                     tblproperties ('delta.enableRowTracking'='true', 'delta.enableDeletionVectors'='false')""")
        reference("insert into ${numbered} select /*+ coalesce(1) */ id from range(100)")
        reference("insert into ${numbered} select /*+ coalesce(1) */ id from range(100,200)")
        sql "refresh catalog delta_delete_cow"
        String identity = "select id,_metadata.row_id,_metadata.row_commit_version from ${numbered} where id>=100"
        def old = reference("${identity} order by id")
        qt_sparse "delete from numbered where id >= 100 and id % 20 = 0"
        assertEquals(old.findAll { it[0] % 20 != 0 }, reference("${identity} order by id"))
        def batch = actions("numbered", 3)
        def replacement = batch.find { it.add }.add
        long first = replacement.baseRowId
        long count = new JsonSlurper().parseText(replacement.stats).numRecords
        def domain = batch.find { it.domainMetadata?.domain == "delta.rowTracking" }.domainMetadata
        long high = new JsonSlurper().parseText(domain.configuration).rowIdHighWaterMark
        assertEquals(first + count - 1, high)
        assertEquals(old.last()[1] + 1, first)
        assertEquals(old.count { it[0] % 20 != 0 } as long, count)
        qt_replacements 'select num_records from `numbered$files` order by num_records'
        qt_sparse_live "select count(*), sum(id) from numbered where id>=100"

        // Spark 4.0.1 cannot decode the Parquet VARIANT logical annotation. Verify Doris across both snapshots.
        sql "drop table if exists shredded"
        sql """create table shredded (id int not null, v variant)
               properties ('delta.enableVariantShredding'='true', 'delta.columnMapping.mode'='name',
                           'delta.enableDeletionVectors'='false')"""
        sql """insert into shredded values
               (1,parse_to_variant('{"k":7,"o":{"n":42}}')), (2,parse_to_variant('{"k":883}')),
               (3,parse_to_variant('{"k":"conflict"}')), (4,null), (5,parse_to_variant('null')),
               (6,parse_to_variant('[1,2,null]')), (7,null)"""
        qt_variant_delete "delete from shredded where id in (2,4)"
        order_qt_variant "select id, to_json(v), v is null from shredded"
        quickTest("variant_unchanged", "select id, to_json(v), v is null from shredded order by id",
                "select id, to_json(v), v is null from shredded for version as of 1 where id not in (2,4) order by id")

        // Both instants display as 01:30 in Los Angeles. Compare epoch micros in Spark so
        // converting INT96 through a local wall clock cannot hide a one-hour shift.
        reference("set spark.sql.parquet.outputTimestampType=INT96")
        sql "set time_zone='America/Los_Angeles'"
        sql "alter catalog delta_delete_cow set properties ('enable.mapping.timestamp_tz'='true')"
        for (String mapping in ["none", "name", "id"]) {
            String name = "fold_" + mapping
            String uri = "${warehouse}/m4_cow/${name}"
            String target = "delta.`${uri}`"
            sql "drop table if exists ${name}"
            reference("""create table ${target} (id int, ts timestamp, nested struct<t:timestamp>,
                         times array<timestamp>, events map<string,timestamp>, wall timestamp_ntz)
                         using delta tblproperties ('delta.enableDeletionVectors'='false',
                         'delta.enableChangeDataFeed'='true', 'delta.columnMapping.mode'='${mapping}')""")
            reference("""insert into ${target} select /*+ coalesce(1) */ id, ts, named_struct('t',ts),
                         array(ts), map('k',ts),
                         cast('2024-11-03 01:30:00.654321' as timestamp_ntz) from values
                         (1,timestamp_micros(1730622600123456L)), (2,timestamp_micros(1730626200123456L)),
                         (3,timestamp_micros(1730626200123456L)) as src(id,ts)""")
            sql "refresh catalog delta_delete_cow"
            String projection = """select id,unix_micros(ts),unix_micros(nested.t),unix_micros(times[0]),
                                   unix_micros(events['k']),cast(wall as string) from"""
            def initial = reference("${projection} ${target} order by id")
            String firstInstant = "cast('2024-11-03 01:30:00.123456-07:00' as timestamptz(6))"
            assertSparkDorisResultEquals(reference("select id from ${target} where unix_micros(nested.t)=1730622600123456"),
                    sql("select id from ${name} where nested.t = ${firstInstant}"))
            quickTest("fold_delete_${mapping}", "delete from ${name} where ts = ${firstInstant} or id=3")
            assertEquals(initial.findAll { it[0] == 2 }, reference("${projection} ${target} order by id"))
            assertEquals(initial.findAll { it[0] != 2 },
                    reference("${projection} table_changes_by_path('${uri}',2,2) where _change_type='delete' order by id"))
        }

        // The legacy false setting no longer downgrades instant columns. Only the second
        // 01:30 survives in fold_none. Comparing local DATETIME values must still find it.
        sql "alter catalog delta_delete_cow set properties ('enable.mapping.timestamp_tz'='false')"
        String localFold = "cast('2024-11-03 01:30:00.123456' as datetime(6))"
        qt_fold_first_offset """delete from fold_none
                where ts=cast('2024-11-03 01:30:00.123456-07:00' as timestamptz(6))"""
        qt_fold_local_match "select id from fold_none where ts=${localFold} order by id"
        qt_fold_local_delete "delete from fold_none where ts=${localFold}"
        qt_fold_remaining "select count(*) from fold_none"
        qt_fold_local_cdf """select id,_change_type,_commit_version from table_changes(
                'table'='delta_delete_cow.m4_cow.fold_none','start_version'='3','end_version'='3') order by id"""

        // A DELETE by id never projects ts during row selection. Preserve both instants on rewrite.
        sql "drop table if exists fold_by_id"
        String foldUri = "${warehouse}/m4_cow/fold_by_id"
        String fold = "delta.`${foldUri}`"
        reference("""create table ${fold} (id int, ts timestamp) using delta
                     tblproperties ('delta.enableDeletionVectors'='false', 'delta.enableChangeDataFeed'='true')""")
        reference("""insert into ${fold} select /*+ coalesce(1) */ id, timestamp_micros(us) from values
                     (1,1730622600123456L), (2,1730626200123456L), (3,1730626200123456L) as src(id,us)""")
        sql "refresh catalog delta_delete_cow"
        def beforeFold = reference("select id,unix_micros(ts) from ${fold} order by id")
        qt_fold_by_id_delete "delete from fold_by_id where id=3"
        assertEquals(beforeFold.take(2), reference("select id,unix_micros(ts) from ${fold} order by id"))
        assertEquals(beforeFold.drop(2), reference("""select id,unix_micros(ts)
                from table_changes_by_path('${foldUri}',2,2) where _change_type='delete'"""))
    }
}
