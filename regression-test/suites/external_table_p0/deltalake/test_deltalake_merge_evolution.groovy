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

suite("test_deltalake_merge_evolution", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_evolves", "m5_evolve")
    support.withSpark("m5_evolve") { reference, actions ->
        for (String mode in ["none","name","id"]) {
            String name = "evolution_${mode}"
            String control = "reference_${mode}"
            String path = "${support.warehouse}/m5_evolve/${name}"
            String expected = "${support.warehouse}/m5_evolve/${control}"
            for (String table in [name,control]) {
                sql "drop table if exists ${table}"
                String dest = "delta.`${support.warehouse}/m5_evolve/${table}`"
                reference("""create table ${dest} (id int,n int,p string,keep_col string)
                        using delta partitioned by (p)
                        tblproperties ('delta.enableDeletionVectors'='${mode == "name"}',
                            'delta.enableTypeWidening'='true','delta.enableChangeDataFeed'='true',
                            'delta.columnMapping.mode'='${mode}','delta.enableRowTracking'='true')""")
                reference("""insert into ${dest} select /*+ coalesce(1) */ cast(id as int),cast(id*10 as int),
                        'old',concat('k',id) from range(1,4)""")
            }
            sql "refresh catalog delta_evolves"
            def identities = {
                reference("select id,_metadata.row_id,_metadata.row_commit_version from delta.`${path}` order by id")
            }
            def original = identities()
            def query = { dest ->
                """merge with schema evolution into ${dest} t using
                   (select 'change' note,1 id,cast(4000000001 as bigint) n,'new' p
                    union all select 'delete',3,cast(3 as bigint),'old'
                    union all select 'insert',4,cast(4 as bigint),null) s on t.id=s.id
                   when matched and s.id=3 then delete
                   when matched then update set * when not matched then insert *"""
            }
            String merge = query(name)
            explain {
                sql merge
                contains "DELTA LAKE MERGE"
            }
            "qt_${mode}_explain_version"("select max(version) from `${name}\$history`")
            "qt_${mode}_merge"(merge)
            reference(query("delta.`${expected}`"))
            String current = "select * from ${name} order by id"
            def rows = sql(current)
            String cols = "id,n,p,keep_col,note,_change_type,_commit_version"
            String cdf = """select ${cols} from table_changes('table'='delta_evolves.m5_evolve.${name}',
                    'start_version'='2','end_version'='2') order by id,_change_type"""
            def changes = sql(cdf)
            for (String dir in [path,expected]) {
                assertSparkDorisResultEquals(reference("select * from delta.`${dir}` order by id"), rows)
                assertSparkDorisResultEquals(reference("""select ${cols} from table_changes_by_path('${dir}',2,2)
                        order by id,_change_type"""), changes)
            }
            def after = identities()
            assertEquals(original[0].take(2), after[0].take(2))
            assertEquals(2L, after[0][2])
            assertEquals(original[1], after[1])
            assertFalse(original.collect { it[1] }.contains(after.last()[1]))
            def batch = actions(name, 2)
            assertEquals(1, batch.count { it.metaData })
            assertTrue(batch.any { it.remove } && batch.any { it.cdc } && batch.any { it.add })
            def fields = { meta -> new groovy.json.JsonSlurper().parseText(meta.schemaString).fields }
            def beforeFields = fields(actions(name, 0).find { it.metaData }.metaData)
            def newFields = fields(batch.find { it.metaData }.metaData)
            assertEquals(["id","n","p","keep_col","note"], newFields.collect { it.name })
            assertEquals("long", newFields[1].type)
            assertEquals([[fromType:"integer",toType:"long"]], newFields[1].metadata["delta.typeChanges"])
            assertTrue(newFields.last().nullable)
            if (mode != "none") {
                for (String key in ["delta.columnMapping.physicalName","delta.columnMapping.id"]) {
                    assertEquals(beforeFields.collect { it.metadata[key] },
                            newFields.take(4).collect { it.metadata[key] })
                }
                assertEquals(5, newFields.last().metadata["delta.columnMapping.id"])
            }
            "qt_${mode}_rows"(current)
            "qt_${mode}_old"("select * from ${name} for version as of 1 order by id")
            "qt_${mode}_cdf"(cdf)
            "qt_${mode}_version"("select version,operation,readVersion from `${name}\$history` where version>1")
            reference("update delta.`${path}` set n=n+1,note='spark' where id=1")
            sql "refresh catalog delta_evolves"
            "qt_${mode}_continued"(current)
            assertSparkDorisResultEquals(reference("select * from delta.`${path}` order by id"), sql(current))
        }

        // The old DATE partition is still reported as a date by the survivor writer.
        // Use one file so the MERGE has to preserve a row while widening the partition.
        for (String mode in ["none", "name", "id"]) {
            String table = "widen_date_${mode}"
            String path = "${support.warehouse}/m5_evolve/${table}"
            String target = "delta.`${path}`"
            sql "drop table if exists ${table}"
            reference("""create table ${target} (id int, ts timestamp_ntz, p date) using delta
                    partitioned by (p) tblproperties ('delta.columnMapping.mode'='${mode}',
                    'delta.enableTypeWidening'='true','delta.enableDeletionVectors'='false',
                    'delta.enableRowTracking'='true','delta.enableChangeDataFeed'='true')""")
            reference("""insert into ${target} select /*+ coalesce(1) */ cast(id as int),
                    cast(null as timestamp_ntz),date '2024-02-29' from range(1,3)""")
            sql "refresh catalog delta_evolves"
            def oldFile = actions(table, 1).find { it.add }.add
            def lineage = {
                reference("select id,_metadata.row_id,_metadata.row_commit_version from ${target} order by id")
            }
            def before = lineage()
            sql """merge with schema evolution into ${table} t using
                    (select 1 id,cast('2024-03-01 12:34:56.123456' as datetime(6)) p) s
                    on t.id=s.id when matched then update set p=s.p"""
            def after = lineage()
            assertEquals(before[0].take(2), after[0].take(2))
            assertEquals(2L, after[0][2])
            assertEquals(before[1], after[1])
            assertTrue(actions(table, 2).any { it.add?.partitionValues == oldFile.partitionValues })
            String projection = "id,date_format(p,'%Y-%m-%d %H:%i:%s.%f')"
            String sparkProjection = "id,date_format(p,'yyyy-MM-dd HH:mm:ss.SSSSSS')"
            String current = "select ${projection} from ${table} order by id"
            String events = """select ${projection},_change_type from
                    table_changes('table'='delta_evolves.m5_evolve.${table}','start_version'='2','end_version'='2')
                    order by id,_change_type"""
            quickTest("${mode}_date_rows", current)
            quickTest("${mode}_date_events", events)
            assertSparkDorisResultEquals(reference("select ${sparkProjection} from ${target} order by id"), sql(current))
            assertSparkDorisResultEquals(reference("""select ${sparkProjection},_change_type
                    from table_changes_by_path('${path}',2,2) order by id,_change_type"""), sql(events))
        }
    }

    sql "drop table if exists evolution"
    sql """create table evolution (id int, n int, keep_col string)
            properties ('delta.columnMapping.mode'='name','delta.enableTypeWidening'='true')"""
    sql "insert into evolution values (1,10,'a'),(2,20,'b')"
    String empty = """merge with schema evolution into evolution t
            using (select 1 id,cast(10 as bigint) n,'extra' note where false) s on t.id=s.id
            when matched then update set * when not matched then insert *"""
    qt_empty empty
    qt_same empty
    qt_empty_rows "select * from evolution order by id"
    qt_empty_history 'select version,operation,readVersion from `evolution$history` order by version'
    qt_unmatched """merge with schema evolution into evolution t using (select 9 id,cast(1 as int) flag) s
            on t.id=s.id when matched then update set flag=s.flag"""
    qt_unmatched_rows "select * from evolution order by id"
    qt_assigned """with src as (select 1 id,'abc' memo,5 unused)
            merge with schema evolution into evolution t using src s on t.id=s.id
            when matched then update set memo=upper(s.memo)
            when not matched by source then update set n=n+1"""
    qt_assigned_rows "select * from evolution order by id"
    test {
        sql """merge into evolution t using (select 1 id,2 n) s on t.id=s.id when matched then update set *"""
        exception "missing target column"
    }
    test {
        sql """merge with schema evolution into evolution t using (select 1 id,1 other) s on t.id=s.id
                when matched then update set absent=s.other"""
        exception "unknown column in assignment list"
    }
    test {
        sql """merge with schema evolution into evolution t using (select 1 id,'x' extra union all select 1,'y') s
                on t.id=s.id when matched then update set *"""
        exception "Multiple source rows matched"
    }
    qt_rollback 'select version,operation,readVersion from `evolution$history` order by version'
    qt_after_rollback "select * from evolution order by id"

    sql "drop table if exists fixed_types"
    sql "create table fixed_types (id int, n int) properties ('delta.enableTypeWidening'='false')"
    sql "insert into fixed_types values (1,10)"
    String fixed = """merge with schema evolution into fixed_types t using
            (select 1 id,cast(4000000001 as bigint) n,'added' note) s on t.id=s.id
            when matched then update set *"""
    test {
        sql fixed
        exception "out of range for type int"
    }
    qt_overflow_version 'select max(version) from `fixed_types$history`'
    qt_overflow_rows "select * from fixed_types"
    qt_fitting fixed.replace("4000000001","42")
    qt_fitting_rows "select * from fixed_types"
    qt_plain """merge into fixed_types t using
            (select 'ignored' extra,'last' note,1 id,55 n) s on t.id=s.id when matched then update set *"""
    qt_plain_rows "select * from fixed_types"
    qt_fixed_type """select column_name,data_type from delta_evolves.information_schema.columns
            where table_schema='m5_evolve' and table_name='fixed_types' and column_name='n'"""

    sql "drop table if exists incoming"
    sql "create table incoming (extra_col string, id int, n bigint)"
    sql "insert into incoming values ('fresh',1,100), ('other',5,500)"
    qt_named_source """merge with schema evolution into evolution t using incoming s on t.id=s.id
            when matched then update set * when not matched then insert *"""
    qt_named_rows "select * from evolution order by id"
    test {
        sql """merge with schema evolution into evolution t using (select 1 id,null void_col) s
                on t.id=s.id when matched then update set *"""
        exception "NULL_TYPE"
    }
    test {
        sql """merge with schema evolution into evolution t using (select 1 id,'bad' n) s
                on t.id=s.id when matched then update set *"""
        exception "Incompatible Delta MERGE types"
    }
    qt_named_version 'select max(version) from `evolution$history`'

    // The same explicit syntax can be a data-only write, or require an actual schema change.
    String user = "delta_evolution_writer"
    String target = "delta_evolves.m5_evolve.fixed_types"
    String alter = """merge with schema evolution into ${target} t
            using (select 2 id,cast(17 as int) extra where false) s on s.id=t.id
            when matched then update set extra=s.extra"""
    sql "drop user if exists ${user}"
    try {
        sql "create user ${user}"
        sql "grant select_priv on internal.`${context.config.defaultDb}`.* to ${user}"
        sql "grant select_priv,load_priv on ${target} to ${user}"
        if (isCloudMode()) {
            def clusters = sql "show clusters"
            sql "grant usage_priv on cluster `${clusters[0][0]}` to ${user}"
        }
        connect(user, "", context.config.jdbcUrl) {
            qt_no_alter """merge with schema evolution into ${target} t
                    using (select 1 id,cast(56 as int) n) s on s.id=t.id when matched then update set n=s.n"""
            test {
                sql alter
                exception "ALTER"
            }
        }
        qt_denied_version 'select max(version) from `fixed_types$history`'
        sql "grant alter_priv on ${target} to ${user}"
        connect(user, "", context.config.jdbcUrl) {
            qt_alter_only alter
        }
        qt_allowed_version 'select max(version) from `fixed_types$history`'
        qt_allowed_rows "select * from fixed_types"
    } finally {
        sql "drop user if exists ${user}"
    }
}
