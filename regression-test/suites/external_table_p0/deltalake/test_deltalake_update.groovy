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

suite("test_deltalake_update", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_updates", "m5_update")
    support.withSpark("m5_update") { reference, actions ->
        for (String mode in ["dv", "cow"]) {
            String table = "target_${mode}"
            String path = "${support.warehouse}/m5_update/${table}"
            String source = "delta.`${path}`"
            sql "drop table if exists ${table}"
            reference("""create table ${source} (id bigint, n bigint, payload string, p string) using delta
                    partitioned by (p) tblproperties ('delta.enableDeletionVectors'='true',
                    'delta.columnMapping.mode'='name', 'delta.enableChangeDataFeed'='true',
                    'delta.enableRowTracking'='true')""")
            reference("""insert into ${source} select /*+ coalesce(1) */ id, id*10,
                    if(id=4,null,concat('v',id)), if(id<5,'a/b%',if(id<7,null,'keep')) from range(1,9)""")
            reference("delete from ${source} where id=3")
            if (mode == "cow") {
                reference("alter table ${source} set tblproperties ('delta.enableDeletionVectors'='false')")
            }
            sql "refresh catalog delta_updates"
            int base = mode == "dv" ? 2 : 3
            String expectedMode = "MERGE_" + mode.toUpperCase(Locale.ROOT)
            def lineage = {
                reference("select id,n,payload,p,_metadata.row_id,_metadata.row_commit_version from ${source} order by id")
            }
            def original = lineage()
            def untouched = { sql("select path from `${table}\$files` where partition_values['p']='keep' order by path") }
            def files = untouched()
            assertFalse(files.isEmpty())
            sql "set enable_strict_consistency_dml=false"
            explain {
                sql "update ${table} set n=n+1 where id=1"
                contains "DELTA LAKE UPDATE"
                contains "rowMode=${expectedMode}"
            }
            "qt_${mode}_constant_empty"("update ${table} set n=0 where false")
            "qt_${mode}_masked"("update ${table} set n=0 where id=3")
            "qt_${mode}_before"("select max(version) from `${table}\$history`")
            // All expressions read the old n. Move across both the NULL and escaped partition keys.
            "qt_${mode}_move"("""update ${table} set n=n+100, payload=if(id=6,null,concat('old-',n)),
                    p=case when id=1 then null when id=6 then 'a/b%' else 'new=key' end
                    where id in (1,2,3,4,6)""")
            def updated = lineage()
            assertEquals(original.collect { it[0] }, updated.collect { it[0] })
            assertEquals(original.collect { it[4] }, updated.collect { it[4] })
            assertEquals(original.collect { it[0] in [1L,2L,4L,6L] ? (long) base+1 : it[5] },
                    updated.collect { it[5] })
            assertEquals(files, untouched())
            assertSparkDorisResultEquals(updated.collect { it.take(4) }, sql("select * from ${table} order by id"))
            "qt_${mode}_rows"("select * from ${table} order by id")
            "qt_${mode}_old"("select * from ${table} for version as of ${base} order by id")
            def batch = actions(table, base+1)
            assertTrue(batch.any { it.remove } && batch.any { it.add } && batch.any { it.cdc })
            assertEquals(mode == "dv", batch.any { it.add?.deletionVector })
            assertTrue(batch.findAll { it.cdc }.every { !it.cdc.dataChange && it.cdc.size > 0 })

            // A second update reads a materialized ID and must bind the target side of the self-join.
            "qt_${mode}_joined"("""update ${table} a set n=b.n,payload=b.payload from ${table} b
                    where a.id=1 and b.id=2""")
            "qt_${mode}_cte"("""with incoming as (select id,n from ${table} where id=4)
                    update ${table} a set n=b.n+1 from incoming b where a.id=b.id""")
            def after = lineage()
            assertEquals(original.collect { it[4] }, after.collect { it[4] })
            assertEquals(updated.collect { it[0] == 1 ? (long) base+2 : it[0] == 4 ? (long) base+3 : it[5] },
                    after.collect { it[5] })
            assertSparkDorisResultEquals(after.collect { it.take(4) }, sql("select * from ${table} order by id"))
            "qt_${mode}_history"("""select version, operation, readVersion from `${table}\$history`
                    where version>${base} order by version""")
            String cols = "id,n,payload,p,_change_type,_commit_version"
            String order = "order by _commit_version,id,_change_type"
            String cdf = """select ${cols} from table_changes('table'='delta_updates.m5_update.${table}',
                    'start_version'='${base+1}', 'end_version'='${base+3}') ${order}"""
            assertSparkDorisResultEquals(reference("""select ${cols}
                    from table_changes_by_path('${path}',${base+1},${base+3}) ${order}"""), sql(cdf))
            "qt_${mode}_changes"(cdf)

            test {
                sql """update ${table} a set n=b.n from ${table} b where a.id=1 and b.id in (2,4)"""
                exception "Multiple source rows matched the same Delta target row"
            }
            "qt_${mode}_unchanged"("select max(version) from `${table}\$history`")
            assertEquals(after, lineage())
            reference("update ${source} set n=n+7 where id=1")
            sql "refresh catalog delta_updates"
            "qt_${mode}_continued"("select * from ${table} order by id")
            assertSparkDorisResultEquals(lineage().collect { it.take(4) }, sql("select * from ${table} order by id"))
        }
    }

    // The SET subquery must resolve src in the WITH scope, even when a physical src exists.
    sql "drop table if exists src"
    sql "drop table if exists cte_input"
    sql "drop table if exists cte_target"
    sql "create table cte_target (id int, n bigint)"
    sql "insert into cte_target values (1,10), (2,20), (3,30)"
    qt_cte_scalar """with src as (select 7 v)
            update cte_target set n=(select max(v) from src) where id=1"""
    sql "create table src (v int)"
    sql "insert into src values (99)"
    qt_cte_shadow """with src as (select 7 v)
            update cte_target set n=(select max(v) from src) where id=2"""
    qt_cte_scalar_rows "select * from cte_target order by id"

    sql "create table cte_input (id int, v int)"
    sql "insert into cte_input values (1,7), (2,11)"
    def oldMaterialize = sql("show variables like 'enable_cte_materialize'")[0][1]
    def oldThreshold = sql("show variables like 'inline_cte_referenced_threshold'")[0][1]
    def oldInlineMode = sql("show variables like 'cte_inline_mode'")[0][1]
    def updateFrom = """with src as (select id,v from cte_input)
            update cte_target t set n=s.v+(select max(v) from src)
            from src s where t.id=s.id"""
    try {
        sql "set enable_cte_materialize=false"
        explain {
            sql updateFrom
            contains "DELTA LAKE UPDATE"
            notContains "MultiCastDataSinks"
        }
        qt_cte_inline updateFrom
        qt_cte_inline_rows "select * from cte_target order by id"

        // Change the inputs so a no-op cannot pass the materialized readback.
        sql "insert into cte_input values (3,17)"
        sql "set enable_cte_materialize=true"
        sql "set inline_cte_referenced_threshold=1"
        sql "set cte_inline_mode=-1"
        qt_cte_before_explain 'select max(version) from `cte_target$history`'
        explain {
            sql updateFrom
            contains "DELTA LAKE UPDATE"
            contains "MultiCastDataSinks"
        }
        qt_cte_after_explain 'select max(version) from `cte_target$history`'
        qt_cte_materialized updateFrom
        qt_cte_materialized_rows "select * from cte_target order by id"
    } finally {
        sql "set cte_inline_mode=${oldInlineMode}"
        sql "set inline_cte_referenced_threshold=${oldThreshold}"
        sql "set enable_cte_materialize=${oldMaterialize}"
    }

    qt_cte_chain """with a as (select 7 v), b as (select v+1 v from a)
            update cte_target set n=(select max(v) from b) where id=1"""
    qt_cte_nested """with src as (select 7 v)
            update cte_target set n=(select max(v) from src)
                + (with src as (select 3 v) select max(v) from src) where id=2"""
    qt_cte_self """with src as (select 7 v)
            update cte_target t set n=b.n+(select max(v) from src)
            from cte_target b where t.id=3 and b.id=1"""
    qt_cte_before_empty 'select max(version) from `cte_target$history`'
    qt_cte_empty """with src as (select 7 v)
            update cte_target set n=(select max(v) from src) where id=999"""
    qt_cte_after_empty 'select max(version) from `cte_target$history`'
    qt_cte_final_rows "select * from cte_target order by id"

    // A user column called operation must remain data, independent of the routing column.
    sql "drop table if exists complex_values"
    sql """create table complex_values (id int, `operation` int, amount decimal(12,2), b varbinary,
                items array<struct<leaf:int>>, labels map<string,int>, v variant)
            properties ('delta.columnMapping.mode'='id', 'delta.enableDeletionVectors'='false',
                        'delta.enableVariantShredding'='true')"""
    sql """insert into complex_values values
            (1, 3, 10.01, cast('abcd' as varbinary), array(named_struct('leaf', 7)), map('x', 9),
                parse_to_variant('{"a":1}')),
            (2, 5, -1.25, null, null, null, null)"""
    qt_complex_update """update complex_values set `operation`=`operation`+1, amount=amount+1.05,
            items=array(named_struct('leaf', id+10)), v=parse_to_variant('{"b":true}') where id=1"""
    qt_complex_rows """select id,`operation`,amount,hex(b),struct_element(element_at(items,1),'leaf'),
            element_at(labels,'x'),to_json(v) from complex_values order by id"""

    sql "drop table if exists required_values"
    sql "create table required_values (id int not null, v string)"
    sql "insert into required_values values (1, 'v1'), (2, 'v2')"
    test {
        sql "update required_values set id=2, ID=3"
        exception "Duplicate UPDATE assignment"
    }
    test {
        sql "update required_values set missing=2"
        exception "unknown column in assignment list"
    }
    test {
        sql 'update `required_values$files` set id=2'
        exception "system table"
    }
    test {
        sql "update required_values set id=if(id=2,null,id+10)"
        exception "NULL"
    }
    qt_constraint_version 'select max(version) from `required_values$history`'
    qt_constraint_rows "select * from required_values order by id"
    sql "drop table if exists append_only"
    sql "create table append_only (id int) properties ('delta.appendOnly'='true')"
    test {
        sql "update append_only set id=1 where false"
        exception "delta.appendOnly=true"
    }

    String user = "delta_update_writer"
    String target = "delta_updates.m5_update.required_values"
    sql "drop user if exists ${user}"
    try {
        sql "create user ${user}"
        sql "grant select_priv on internal.`${context.config.defaultDb}`.* to ${user}"
        sql "grant select_priv on ${target} to ${user}"
        if (isCloudMode()) {
            def clusters = sql "show clusters"
            sql "grant usage_priv on cluster `${clusters[0][0]}` to ${user}"
        }
        connect(user, "", context.config.jdbcUrl) {
            qt_reader "select * from ${target} order by id"
            test {
                sql "update ${target} set v='x'"
                exception "LOAD"
            }
        }
        sql "grant load_priv on ${target} to ${user}"
        connect(user, "", context.config.jdbcUrl) {
            qt_writer "update ${target} set v=upper(v)"
            qt_written "select * from ${target} order by id"
        }
    } finally {
        sql "drop user if exists ${user}"
    }
}
