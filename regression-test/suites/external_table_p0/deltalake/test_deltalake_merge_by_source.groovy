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

suite("test_deltalake_merge_by_source", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_by_source", "m5_source")
    support.withSpark("m5_source") { reference, actions ->
        for (String mode in ["dv","cow"]) {
            String name = "target_${mode}"
            String oracle = "spark_${mode}"
            String path = "${support.warehouse}/m5_source/${name}"
            String expected = "${support.warehouse}/m5_source/${oracle}"
            for (String table in [name,oracle]) {
                sql "drop table if exists ${table}"
                String dest = "delta.`${support.warehouse}/m5_source/${table}`"
                reference("""create table ${dest} (id int,n int,p string) using delta partitioned by (p)
                        tblproperties ('delta.enableDeletionVectors'='${mode == "dv"}',
                            'delta.enableRowTracking'='true','delta.columnMapping.mode'='name',
                            'delta.enableChangeDataFeed'='true')""")
                reference("insert into ${dest} values (1,10,'a'),(2,20,'a'),(3,30,'b'),(null,40,null)")
            }
            sql "refresh catalog delta_by_source"
            // The ordinary join produces two NULL-key rows. The null-safe join updates just one.
            String join = mode == "dv" ? "=" : "<=>"
            def statement = { dest ->
                """merge into ${dest} t using (select 1 id,100 n,'s' p union all select 4,400,'d'
                            union all select cast(null as int),500,null) s on t.id${join}s.id
                        when matched then update set n=t.n+s.n
                        when not matched then insert (id,n,p) values (id,n,p)
                        when not matched by source and id=2 then update set n=n+1,p='moved'
                        when not matched by source and id in (2,3) then delete"""
            }
            String current = "select * from ${name} order by n"
            String merge = statement(name)
            explain {
                sql merge
                contains "FULL OUTER JOIN"
            }
            "qt_${mode}_both"(merge)
            reference(statement("delta.`${expected}`"))
            def rows = sql(current)
            String columns = "id,n,p,_change_type,_commit_version"
            String cdf = """select ${columns} from table_changes('table'='delta_by_source.m5_source.${name}',
                            'start_version'='2','end_version'='2') order by n,_change_type"""
            def events = sql(cdf)
            for (String root in [path,expected]) {
                assertSparkDorisResultEquals(reference("select * from delta.`${root}` order by n"), rows)
                assertSparkDorisResultEquals(reference("""select ${columns} from
                        table_changes_by_path('${root}',2,2) order by n,_change_type"""), events)
            }
            "qt_${mode}_rows"(current)
            "qt_${mode}_cdf"(cdf)
            "qt_${mode}_before"("select * from ${name} for version as of 1 order by n")
            def info = actions(name, 2).find { it.commitInfo }.commitInfo
            assertEquals("MERGE", info.operation)
            assertEquals("1", info.operationMetrics.numTargetRowsDeleted)
            assertEquals(mode == "dv" ? "2" : "3", info.operationMetrics.numTargetRowsUpdated)
            assertEquals(mode == "dv" ? "2" : "1", info.operationMetrics.numTargetRowsInserted)

            // A duplicate pair still conflicts in a BY SOURCE statement with no MATCHED actions.
            String dup = "merge into ${name} t using (select 1 id union all select 1) s on t.id=s.id"
            test {
                sql "${dup} when not matched by source then delete"
                exception "Multiple source rows matched the same Delta target row"
            }
            "qt_${mode}_unchanged"("select max(version) from `${name}\$history`")
            String onlyTarget = """merge into ${name} t using (select 1 id) s on t.id=s.id
                    when not matched by source and n<100 then update set n=n+1
                    when not matched by source and n>450 then delete"""
            "qt_${mode}_left"(onlyTarget)
            "qt_${mode}_target_only"(current)
            assertSparkDorisResultEquals(reference("select * from delta.`${path}` order by n"), sql(current))
            "qt_${mode}_empty_source"("""with source as (select 1 id where false)
                    merge into ${name} t using source on t.id=source.id
                    when not matched by source and n<=100 then delete
                    when not matched by source then update set n=n+2""")
            reference("update delta.`${path}` set n=n+1 where id=1")
            sql "refresh catalog delta_by_source"
            "qt_${mode}_continued"(current)
            assertSparkDorisResultEquals(reference("select * from delta.`${path}` order by n"), sql(current))
        }
    }

    // SOURCE is also a valid, unquoted column and relation name.
    sql "drop table if exists source"
    sql "create table source (id int, source int)"
    sql "insert into source values (1,2),(2,3)"
    qt_presence """merge into source t using (select cast(null as int) id, cast(null as int) source) s
            on t.id=s.id when not matched then insert values(id,source)
            when not matched by source then update set source=source+10"""
    qt_presence_rows "select * from source order by id"
    String prefix = "merge into source t using (select 2 id,5 foreign_value) s on t.id=s.id"
    for (String invalid in [
            "when not matched by source and s.id=2 then delete",
            "when not matched by source and foreign_value=1 then delete",
            "when not matched by source then update set source=s.foreign_value",
            "when not matched and t.id is null then insert values(id,foreign_value)",
            "when not matched then insert values(id,t.source)",
            "when not matched then insert values(id,source)"]) {
        test {
            sql "${prefix} ${invalid}"
            exception "Unknown column"
        }
    }
    test {
        sql """${prefix} when not matched by source then update set source=42
                when not matched by source and t.id is null then delete"""
        exception "last not matched by source clause"
    }
    qt_no_unexpected_version 'select max(version) from `source$history`'
    qt_no_unexpected_write "select * from source order by id"
    qt_delete_once """merge into source t using (select 1 id union all select 1) s on t.id=s.id
            when matched then delete when not matched by source then update set source=ifnull(source,0)+1"""
    qt_deleted "select * from source order by id"
}
