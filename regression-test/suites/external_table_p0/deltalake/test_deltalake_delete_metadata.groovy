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

suite("test_deltalake_delete_metadata", "p0,external,deltalake,external_docker,nonConcurrent") {
    def cfg = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String warehouse = support.warehouse
    support.filesystem("delta_delete_meta", "m4_meta")
    support.withSpark("m4_meta") { reference, actions ->
        sql "drop table if exists by_part"
        sql """create table by_part (id int, p string) partition by list(p) ()
               properties ('delta.enableDeletionVectors'='false', 'delta.enableChangeDataFeed'='true')"""
        sql """insert into by_part values (1, 'a/b%'), (2, 'a/b%'), (3, null), (4, ''),
               (5, 'all'), (6, 'all'), (7, 'some'), (8, 'some'), (9, 'keep')"""
        // Like Spark, the writer normalizes empty string partitions to NULL.
        order_qt_initial "select * from by_part"
        def original = sql('select path from `by_part$files`').collect { it[0] }.toSet()
        qt_initial_version 'select max(version) from `by_part$history`'
        test {
            sql "delete from by_part partition(p1)"
            exception "partition name lists"
        }
        test {
            sql "delete from by_part temporary partition(p1)"
            exception "partition name lists"
        }
        test {
            sql 'delete from `by_part$history`'
            exception "system table"
        }
        // An unassigned partition rule forces eager FE pruning instead of native planning.
        sql "drop table if exists empty_target"
        sql "create table empty_target (id int, p string) partition by list(p) ()"
        sql "drop sql_block_rule if exists delta_delete_prune_empty"
        sql """create sql_block_rule delta_delete_prune_empty properties ("partition_num"="100", "global"="false")"""
        try {
            qt_pruned "delete from by_part where p='missing' and id % 2 = 0"
            qt_pruned_scalar """delete from by_part where p='missing'
                                 and id=(select id from by_part where id=1)"""
            qt_empty_target "delete from empty_target where id % 2 = 0"
            qt_empty_version 'select max(version) from `empty_target$history`'
        } finally {
            sql "drop sql_block_rule if exists delta_delete_prune_empty"
        }
        qt_empty_literal "delete from by_part where p=''"
        qt_none "delete from by_part where id>100"
        qt_zero_limit "delete from by_part limit 0"
        qt_still_initial 'select max(version) from `by_part$history`'
        assertEquals(original, sql('select path from `by_part$files`').collect { it[0] }.toSet())

        qt_all_by_bounds "delete from by_part where id <= 2"
        qt_all_by_partition "delete from by_part where p is null"
        qt_repeat "delete from by_part where p is null"
        qt_before_mixed 'select max(version) from `by_part$history`'
        order_qt_remaining "select * from by_part"
        // The two whole-file commits can infer CDF. A mixed predicate needs one atomic CoW commit.
        for (int version in [2, 3]) {
            def data = actions("by_part", version).findAll { it.remove || it.add || it.cdc }
            assertFalse(data.isEmpty())
            assertTrue(data.every { it.remove?.dataChange && it.remove.extendedFileMetadata })
        }
        qt_mixed "delete from by_part where p='all' or id=7"
        def mixed = actions("by_part", 4)
        assertTrue(mixed.any { it.add } && mixed.any { it.remove } && mixed.any { it.cdc })
        order_qt_mixed_remaining "select * from by_part"
        // Metadata-only deletion does not dispatch a row writer.
        sql "set enable_strict_consistency_dml=false"
        try {
            qt_whole "delete from by_part"
        } finally {
            sql "set enable_strict_consistency_dml=true"
        }
        qt_repeat_whole "delete from by_part"
        qt_no_files 'select count(*) from `by_part$files`'
        qt_history '''select version, operation, readVersion, isBlindAppend from `by_part$history`
                      where version > 1 order by version'''
        order_qt_original "select * from by_part for version as of 1"
        String changes = """select id, p, _change_type, _commit_version from table_changes(
                'table'='delta_delete_meta.m4_meta.by_part','start_version'='2','end_version'='5')
                order by _commit_version, id"""
        String path = "${warehouse}/m4_meta/by_part"
        def expected = reference("""select id, p, _change_type, _commit_version
                from table_changes_by_path('${path}', 2, 5) order by _commit_version, id""")
        assertSparkDorisResultEquals(expected, sql(changes))
        qt_changes changes

        sql "drop table if exists append_only"
        sql "create table append_only (id int) properties ('delta.appendOnly'='true')"
        test {
            sql "delete from append_only where false"
            exception "delta.appendOnly=true"
        }
        sql "insert into append_only values (10)"
        test {
            sql "delete from append_only"
            exception "delta.appendOnly=true"
        }
        qt_protected_version 'select max(version) from `append_only$history`'
        order_qt_protected "select id from append_only"

        // No column bounds. The absence of min/max is not evidence that a file has no matches.
        sql "drop table if exists no_bounds"
        String noBounds = "delta.`${warehouse}/m4_meta/no_bounds`"
        reference("""create table ${noBounds} (id bigint) using delta tblproperties (
                'delta.dataSkippingNumIndexedCols'='0', 'delta.enableDeletionVectors'='true')""")
        reference("insert into ${noBounds} select /*+ coalesce(1) */ id from range(5)")
        def add = actions("no_bounds", 1).find { it.add }.add
        assertFalse(new JsonSlurper().parseText(add.stats).minValues?.containsKey('id') ?: false)
        sql "refresh catalog delta_delete_meta"
        qt_missing_bounds "delete from no_bounds where id between 1 and 3"
        qt_missing_bounds_version 'select max(version) from `no_bounds$history`'
        qt_missing_bounds_files 'select num_records, deletion_vector_cardinality from `no_bounds$files` order by 1, 2'
        order_qt_kept "select id from no_bounds"
        assertSparkDorisResultEquals(reference("select id from ${noBounds} order by id"),
                sql("select id from no_bounds order by id"))

        // Only positions 0 and 4 remain in the same file. The target is 4, the source is 0.
        def expectedSurvivors = reference("select id from ${noBounds} where id = 0")
        qt_self_join_delete "delete from no_bounds a using no_bounds b where a.id = b.id + 4"
        assertSparkDorisResultEquals(expectedSurvivors, sql("select id from no_bounds order by id"))
        assertSparkDorisResultEquals(reference("select id from ${noBounds} order by id"),
                sql("select id from no_bounds order by id"))

        // The older file has no physical column for the new field. Its NULL must not request a DELETE locator.
        sql "drop table if exists locator_name"
        String names = "delta.`${warehouse}/m4_meta/locator_name`"
        String field = "`__DORIS_ICEBERG_ROWID_COL__`"
        reference("create table ${names} (id bigint) using delta")
        reference("insert into ${names} values (1)")
        reference("alter table ${names} add columns (${field} bigint)")
        reference("insert into ${names} values (2,77)")
        sql "refresh catalog delta_delete_meta"
        assertSparkDorisResultEquals(reference("select id, ${field} from ${names} order by id"),
                sql("select id, ${field} from locator_name order by id"))
    }
}
