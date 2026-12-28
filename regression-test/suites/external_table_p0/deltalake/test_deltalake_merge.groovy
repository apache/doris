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

import org.apache.doris.regression.action.ProfileAction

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

            // ANSI SQL / Doris MERGE semantics: reject duplicate active actions targeting the same row,
            // while matches that do not satisfy any WHEN predicate are ignored.
            String matched = "when matched and s.n>0 then update set n=s.n"
            test {
                sql """merge into ${target} t using
                        (select 1 id, 1 n union all select 1, 2) s
                        on t.id=s.id ${matched}"""
                exception "Multiple source rows matched the same Delta target row"
            }
            test {
                sql """merge into ${target} t using (select 1 id union all select 1) s on t.id=s.id
                        when matched and s.id=1 then delete"""
                exception "Multiple source rows matched the same Delta target row"
            }
            test {
                sql """merge into ${target} t using (select 1 id union all select 1) s on t.id=s.id
                        when matched then delete"""
                exception "Multiple source rows matched the same Delta target row"
            }
            "qt_${mode}_unselected"("""merge into ${target} t using
                    (select 1 id, 0 n union all select 1, 0) s on t.id=s.id ${matched}""")
            "qt_${mode}_unchanged"("select max(version) from `${target}\$history`")
            assertEquals(after, identity())
            "qt_${mode}_single_active"("""merge into ${target} t using
                    (select 1 id, 11 n union all select 1, 0) s on t.id=s.id ${matched}""")
            "qt_${mode}_delete_and_insert"("""merge into ${target} t using
                    (select 1 id union all select 8) s on t.id=s.id
                    when matched then delete when not matched then insert (id,n) values (s.id,80)""")
            "qt_${mode}_post_cdf"("""select ${cols} from table_changes('table'='delta_merges.m5_merge.${target}',
                    'start_version'='${base+2}','end_version'='${base+3}') order by _commit_version,id,_change_type""")
            "qt_${mode}_self"("""merge into ${target} a using ${target} b on a.id=2 and b.id=4
                    when matched then update set n=a.n+b.n""")
            reference("update delta.`${path}` set n=n+1 where id=2")
            sql "refresh catalog delta_merges"
            "qt_${mode}_continued"(current)
            assertSparkDorisResultEquals(reference("select * from delta.`${path}` order by id"), sql(current))
        }

        // Keep the batch below writer scaling thresholds. Random routing used to put
        // every new partition on one writer, exceeding its default limit of 128.
        def checkDistributedRouting = {
            def profiles = new ProfileAction(context)
            for (String mode in ["dv", "cow"]) {
                String table = "route_${mode}"
                String path = "${support.warehouse}/m5_merge/${table}"
                String spark = "delta.`${path}`"
                sql "drop table if exists ${table}"
                sql """create table ${table} (id int,n int,p string) partition by list(p) ()
                        properties ('delta.enableDeletionVectors'='${mode == "dv"}',
                            'delta.enableRowTracking'='true','delta.enableChangeDataFeed'='true')"""
                sql """insert into ${table} select number,number,concat('old',cast(number%12 as string))
                        from numbers('number'='384')"""
                String move = """update ${table} set p=concat('new',cast(id as string)) where id<192"""
                String token = "m5_route_" + UUID.randomUUID().toString().replace("-", "")
                String mixed = """merge into ${table} t using
                        (select cast(number+192 as int) id from numbers('number'='216')) s on t.id=s.id
                        when matched and s.id%3=0 then delete
                        when matched then update set n=-t.n,p=concat('m',cast(s.id%48 as string))
                        when not matched then insert (id,n,p) values(s.id,0,null)"""
                for (String statement in [move, mixed]) {
                    String plan = sql("explain verbose ${statement}").collect { it[0] }.join("\n")
                    def exchange = plan.readLines().find { it.contains("MERGE_PARTITIONED") }
                    assertTrue(exchange != null && exchange.contains("insert=p") && exchange.contains("delete="), plan)
                    logger.info("M5_ROUTE ${table} ${exchange}")
                }
                sql move
                assertEquals(192, actions(table, 2).find { it.commitInfo }.commitInfo.operationMetrics.numUpdatedRows as int)
                sql "${mixed} /* ${token} */"
                String profile = profiles.getProfileBySql(token, ["DeltaNewRows", "WrittenRows"], 90000L)
                def writers = [:].withDefault { 0 }
                String host
                profile.eachLine { line ->
                    def pipeline = line =~ /Pipeline \d+\(host=TNetworkAddress\(([^)]+)\)/
                    if (pipeline.find()) {
                        host = pipeline.group(1)
                    }
                    def rows = line =~ /- WrittenRows: (\d+)/
                    if (host && rows.find()) {
                        writers[host] += rows.group(1) as int
                    }
                }
                logger.info("M5_ROUTE ${table} ${token} rows by writer backend ${writers}")
                assertTrue(writers.values().count { it > 0 } >= 2, writers.toString())
                assertEquals(128 + 24, writers.values().sum())
                // Each source partition supplies another match for the same target row.
                test {
                    sql """merge into ${table} t using (select id from ${table} where id<192) s
                            on t.id=s.id%2 when matched then update set n=s.id"""
                    exception "Multiple source rows matched"
                }
                assertEquals(3L, sql("select max(version) from `${table}\$history`")[0][0] as long)
                String rows = "select id,n,p from ${table} order by id"
                def result = sql(rows)
                assertEquals(384 - 64 + 24, result.size())
                assertSparkDorisResultEquals(reference("select id,n,p from ${spark} order by id"), result)
                String ids = "select id,_metadata.row_id,_metadata.row_commit_version from ${spark}"
                def before = reference("${ids} version as of 1 order by id")
                def after = reference("${ids} order by id")
                assertEquals(before.findAll { it[0]<192 || it[0]%3!=0 }.collect { it.take(2) },
                        after.findAll { it[0]<384 }.collect { it.take(2) })
                assertTrue(after.every { it[2] == (it[0]<192 ? 2L : 3L) })
                assertEquals(after.size(), after.collect { it[1] }.toSet().size())
                String changes = "id,n,p,_commit_version,_change_type"
                String order = "order by _commit_version,id,_change_type"
                def events = sql("""select ${changes} from table_changes('table'='delta_merges.m5_merge.${table}',
                        'start_version'='2','end_version'='3') ${order}""")
                assertEquals(192*2 + 64 + 128*2 + 24, events.size())
                assertSparkDorisResultEquals(reference("""select ${changes}
                        from table_changes_by_path('${path}',2,3) ${order}"""), events)
            }
        }

        def live = sql_return_maparray("show backends").count { it.Alive.toString().equalsIgnoreCase("true") }
        if (live >= 2) {
            // The earlier MERGE cases disable strict consistency. Here both plans must route new rows by p.
            def settings = [enable_strict_consistency_dml: true, enable_iceberg_merge_partitioning: true,
                            parallel_pipeline_task_num: 2, enable_profile: true, profile_level: 2]
            def saved = settings.keySet().collectEntries { name -> [(name): sql("show variables like '${name}'")[0][1]] }
            try {
                settings.each { name, value -> sql "set ${name}=${value}" }
                checkDistributedRouting()
            } finally {
                saved.each { name, value -> sql "set ${name}=${value}" }
            }
        }
    }

    sql "drop table if exists insert_only"
    sql "create table insert_only (id int, n int, p string)"
    String insert = "when not matched then insert (id,n) values (s.id,s.n)"
    qt_empty_target """merge into insert_only t using (select 1 id,10 n) s on t.id=s.id ${insert}"""
    qt_insert_only """merge into insert_only t using
            (select 1 id,11 n union all select 1,12 union all select 2,20 union all select 2,21) s
            on t.id=s.id ${insert}"""
    qt_never_match """merge into insert_only t using (select 1 id,99 n) s on false ${insert}"""
    qt_empty_source """merge into insert_only t using (select 3 id,30 n where false) s on t.id=s.id
            when matched then update set n=s.n ${insert}"""
    qt_insert_rows "select * from insert_only order by id,n"
    qt_insert_history 'select version,operation,readVersion from `insert_only$history` order by version'
    String deleteMany = """merge into insert_only t using (select 2 id) s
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

    // An all-NULL source row is still present. Equality inserts it, null-safe equality matches it.
    sql "drop table if exists null_keys"
    sql "create table null_keys (id int, n int)"
    sql "insert into null_keys values (null,10),(1,20)"
    String nullSource = "(select cast(null as int) id, cast(null as int) n)"
    qt_null_equal """merge into null_keys t using ${nullSource} s on t.id=s.id
            when matched then update set n=-1
            when not matched and s.n is null then insert (id,n) values (s.id,s.n)"""
    qt_null_inserted "select id,n from null_keys order by id,n"
    qt_null_safe """merge into null_keys t using ${nullSource} s on t.id<=>s.id
            when matched then update set n=ifnull(t.n,0)+1
            when not matched then insert (id,n) values (s.id,s.n)"""
    qt_null_updated "select id,n from null_keys order by id,n"
}
