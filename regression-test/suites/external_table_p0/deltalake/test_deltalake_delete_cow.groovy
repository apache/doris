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
    }
}
