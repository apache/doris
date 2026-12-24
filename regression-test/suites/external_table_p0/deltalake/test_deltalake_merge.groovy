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

suite("test_deltalake_merge", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_merges", "m5_merge")
    support.withSpark("m5_merge") { reference, actions ->
        for (String mode in ["dv", "cow"]) {
            String target = "target_${mode}"
            String oracle = "oracle_${mode}"
            String path = "${support.warehouse}/m5_merge/${target}"
            String expected = "${support.warehouse}/m5_merge/${oracle}"
            for (String name in [target, oracle]) {
                sql "drop table if exists ${name}"
                String table = "delta.`${support.warehouse}/m5_merge/${name}`"
                reference("""create table ${table} (id int, n bigint, p string) using delta partitioned by (p)
                        tblproperties ('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true',
                            'delta.enableRowTracking'='true','delta.columnMapping.mode'='name')""")
                reference("""insert into ${table} select /*+ coalesce(1) */ cast(id as int),id*10,
                        if(id<=3,'a',null) from range(1,7)""")
                reference("delete from ${table} where id=6")
                if (mode == "cow") {
                    reference("alter table ${table} set tblproperties ('delta.enableDeletionVectors'='false')")
                }
            }
            sql "refresh catalog delta_merges"
            sql "set enable_strict_consistency_dml=false"
            int base = mode == "dv" ? 2 : 3
            def identity = {
                reference("select id,_metadata.row_id,_metadata.row_commit_version from delta.`${path}` order by id")
            }
            def original = identity()
            def merge = { table ->
                """merge into ${table} t using
                   (select 1 id, 0 n, 'a' p union all select 2,200,'b/c' union all select 3,-1,'d'
                    union all select 4,400,null union all select 5,-2,'d' union all select 6,600,'c'
                    union all select 7,0,'skip') s on t.id=s.id
                   when matched and s.n>0 then update set n=s.n, p=s.p
                   when matched and s.n<>0 then delete
                   when not matched and s.n>0 then insert (p,id,n) values(s.p,s.id,s.n)"""
            }
            String statement = merge(target)
            explain {
                sql statement
                contains "DELTA LAKE MERGE"
                contains "rowMode=MERGE_" + mode.toUpperCase(Locale.ROOT)
            }
            "qt_${mode}_mixed"(statement)
            reference(merge("delta.`${expected}`"))
            def changes = actions(target, base+1)
            def info = changes.find { it.commitInfo }.commitInfo
            assertEquals("MERGE", info.operation)
            assertEquals("2", info.operationMetrics.numTargetRowsUpdated)
            assertEquals("2", info.operationMetrics.numTargetRowsDeleted)
            assertEquals("1", info.operationMetrics.numTargetRowsInserted)
            def removals = changes.findAll { it.remove }.collect { it.remove.path }
            assertFalse(removals.isEmpty())
            assertEquals(removals.size(), removals.toSet().size())
            assertTrue(changes.any { it.add } && changes.any { it.cdc })
            // Only the old images of 2 and 3 belong to partition a. The NULL partition
            // also receives a postimage and cannot be used to count old-image files.
            def oldEvents = changes.findAll { it.cdc?.partitionValues?.containsValue("a") }
            assertEquals(1, oldEvents.size())
            def kinds = reference("""select _change_type from parquet.`${path}/${oldEvents[0].cdc.path}`
                    order by _change_type""")
            assertEquals(["delete", "update_preimage"], kinds.collect { it[0] })
            assertEquals(mode == "dv", changes.any { it.add?.deletionVector })
            def after = identity()
            assertEquals(original.findAll { it[0] in [1,2,4] }.collect { it.take(2) },
                    after.findAll { it[0] != 6 }.collect { it.take(2) })
            assertEquals(original.first(), after.first())
            assertTrue(after.findAll { it[0] != 1 }.every { it[2] == base+1 })
            assertFalse(original.collect { it[1] }.contains(after.last()[1]))
            String current = "select * from ${target} order by id"
            def rows = sql(current)
            assertSparkDorisResultEquals(reference("select * from delta.`${path}` order by id"), rows)
            assertSparkDorisResultEquals(reference("select * from delta.`${expected}` order by id"), rows)
            "qt_${mode}_mixed_rows"(current)
            "qt_${mode}_before"("select * from ${target} for version as of ${base} order by id")
            String cols = "id,n,p,_change_type,_commit_version"
            String order = "order by id,_change_type"
            String cdf = """select ${cols} from table_changes('table'='delta_merges.m5_merge.${target}',
                    'start_version'='${base+1}','end_version'='${base+1}') ${order}"""
            def events = sql(cdf)
            for (String root in [path,expected]) {
                assertSparkDorisResultEquals(reference("""select ${cols} from
                        table_changes_by_path('${root}',${base+1},${base+1}) ${order}"""), events)
            }
            "qt_${mode}_mixed_cdf"(cdf)

            // The ON match, including one where no WHEN is selected, competes across source rows.
            String matched = "when matched and s.n>0 then update set n=s.n"
            for (def pair in [[1,0],[0,1],[0,0],[1,1]]) {
                test {
                    sql """merge into ${target} t using
                            (select 1 id, ${pair[0]} n union all select 1, ${pair[1]}) s
                            on t.id=s.id ${matched}"""
                    exception "Multiple source rows matched the same Delta target row"
                }
            }
            test {
                sql """merge into ${target} t using (select 1 id union all select 1) s on t.id=s.id
                        when matched and s.id=1 then delete"""
                exception "Multiple source rows matched the same Delta target row"
            }
            "qt_${mode}_unselected"("""merge into ${target} t using (select 1 id,0 n) s on t.id=s.id ${matched}""")
            "qt_${mode}_unchanged"("select max(version) from `${target}\$history`")
            assertEquals(after, identity())
            "qt_${mode}_delete_once"("""merge into ${target} t using
                    (select 1 id union all select 1 union all select 8) s on t.id=s.id
                    when matched then delete when not matched then insert (id,n) values (s.id,80)""")
            "qt_${mode}_dedup_cdf"("""select ${cols} from table_changes('table'='delta_merges.m5_merge.${target}',
                    'start_version'='${base+2}','end_version'='${base+2}') ${order}""")
            "qt_${mode}_self"("""merge into ${target} a using ${target} b on a.id=2 and b.id=4
                    when matched then update set n=a.n+b.n""")
            reference("update delta.`${path}` set n=n+1 where id=2")
            sql "refresh catalog delta_merges"
            "qt_${mode}_continued"(current)
            assertSparkDorisResultEquals(reference("select * from delta.`${path}` order by id"), sql(current))
        }
    }

    sql "drop table if exists insert_only"
    sql "create table insert_only (id int, n int, p string)"
    String insert = "when not matched then insert (id,n) values (s.id,s.n)"
    test {
        sql """merge into insert_only t using (select 1 id, 10 n) s on t.id=s.id
                when not matched then insert *"""
        exception "Unknown column"
    }
    qt_empty_target """merge into insert_only t using (select 1 id,10 n) s on t.id=s.id ${insert}"""
    qt_insert_only """merge into insert_only t using
            (select 1 id,11 n union all select 1,12 union all select 2,20 union all select 2,21) s
            on t.id=s.id ${insert}"""
    qt_never_match """merge into insert_only t using (select 1 id,99 n) s on false ${insert}"""
    qt_empty_source """merge into insert_only t using (select 3 id,30 n where false) s on t.id=s.id
            when matched then update set n=s.n ${insert}"""
    qt_insert_rows "select * from insert_only order by id,n"
    qt_insert_history 'select version,operation,readVersion from `insert_only$history` order by version'
    String deleteMany = """merge into insert_only t using (select 2 id union all select 2) s
            on t.id=s.id when matched then delete"""
    // Match scan slots by their exact name. The sink keeps its typed output aliases.
    explain {
        verbose true
        sql deleteMany
        contains "col=__DORIS_ICEBERG_ROWID_COL__,"
        notContains "col=n,"
        notContains "col=p,"
    }
    explain {
        verbose true
        sql """merge into insert_only t using (select 2 id) s
                on t.id=s.id when matched and t.n>20 then delete"""
        contains "col=n,"
        notContains "col=p,"
    }
    qt_delete_many_targets deleteMany
    qt_delete_rows "select * from insert_only order by id,n"
    test {
        sql """merge into insert_only t using (select 1 id) s on t.id=s.id
                when matched then delete when matched and s.id=1 then update set n=0"""
        exception "last matched clause"
    }
    test {
        sql """merge into insert_only t using (select 1 id) s on t.id=s.id
                when matched then update set n=1,N=2"""
        exception "Duplicate column name"
    }
    test {
        sql """merge into insert_only t using (select 1 id) s on t.id=s.id
                when not matched then insert (id,n) values(s.id)"""
        exception "Column count"
    }
    qt_final "select * from insert_only order by id,n"
}
