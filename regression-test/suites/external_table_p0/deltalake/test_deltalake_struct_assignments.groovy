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

suite("test_deltalake_struct_assignments", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_structs", "m5_structs")
    support.withSpark("m5_structs") { reference, actions ->
        for (String mode in ["dv", "cow"]) {
            String table = "by_name_${mode}"
            String path = "${support.warehouse}/m5_structs/${table}"
            String target = "delta.`${path}`"
            sql "drop table if exists ${table}"
            reference("""create table ${target} (id int, obj struct<a:int,b:int>,
                    items array<struct<a:int,b:int>>, labels map<string,struct<a:int,b:int>>, memo string) using delta
                    tblproperties ('delta.enableDeletionVectors'='${mode == "dv"}',
                        'delta.columnMapping.mode'='${mode == "dv" ? "id" : "name"}',
                        'delta.enableChangeDataFeed'='true','delta.enableRowTracking'='true')""")
            reference("""insert into ${target} values
                    (1,named_struct('a',1,'b',2),null,null,null),(2,null,null,null,null),(9,null,null,null,null)""")
            sql "refresh catalog delta_structs"
            test {
                sql "update ${table} set obj=named_struct('c',77,'a',66) where id=1"
                exception "Missing struct assignment field"
            }
            String reversed = "named_struct('b',7,'a',6)"
            String ordered = "named_struct('a',1,'b',2)"
            for (String assignment in [
                    "items=array(${reversed},null,${ordered})",
                    "labels=map('x',${reversed},'y',${ordered})",
                    "obj=if(id=1,${reversed},${ordered})",
                    "obj=case when id=1 then ${reversed} else ${ordered} end",
                    "obj=coalesce(if(id=1,null,${reversed}),${ordered})"]) {
                test {
                    sql "update ${table} set ${assignment} where id in (1,2)"
                    exception "Inconsistent struct field order"
                }
            }
            test {
                sql """merge into ${table} t using (select 1 id,named_struct('b',1,'extra',2) obj) s
                        on t.id=s.id when matched then update set obj=s.obj"""
                exception "Missing struct assignment field"
            }
            quickTest("${mode}_unchanged", "select max(version) from `${table}\$history`")
            String pair = "named_struct('B',77,'A',66)"
            quickTest("${mode}_update", """update ${table} set obj=${pair}, items=array(${pair},null),
                    labels=map('x',${pair},'empty',null) where id=1""")
            String projection = "id,obj is null,to_json(obj),to_json(items),to_json(labels)"
            quickTest("${mode}_initial", "select ${projection} from ${table} order by id")

            // A nullable source slot, an all-null struct, a null array element and a missing target row.
            String child = """named_struct('b',cast(number*10+2 as int),'a',cast(number*10+1 as int))"""
            String absent = "named_struct('b',cast(null as int),'a',cast(null as int))"
            quickTest("${mode}_explicit", """merge into ${table} t using
                    (select cast(number+1 as int) id,
                        case when number=1 then null when number=2 then ${absent} else ${child} end obj,
                        if(number=1,null,array(${child},null)) items, map('x',${child}) labels,cast(null as string) memo
                     from numbers('number'='3')) s on t.id=s.id
                    when matched then update set obj=s.obj,items=s.items,labels=s.labels,memo=s.memo
                    when not matched then insert (id,obj,items,labels,memo)
                        values (s.id,s.obj,s.items,s.labels,s.memo)""")
            quickTest("${mode}_aligned", "select ${projection} from ${table} order by id")
            quickTest("${mode}_named", """merge into ${table} t using
                    (select 1 id, ${pair} obj, 'new' memo) s on t.id=s.id
                    when matched then update set obj=s.obj, memo=s.memo""")
            quickTest("${mode}_latest", "select ${projection},memo from ${table} order by id")
            def source = reference("select id,_metadata.row_id from ${target} version as of 1 order by id")
            def present = reference("select id,_metadata.row_id from ${target} order by id")
            assertEquals(source, present.findAll { it[0] != 3 })
            assertFalse(actions(table, 4).any { it.metaData })
            def meta = actions(table, 0).find { it.metaData }.metaData
            def fields = new groovy.json.JsonSlurper().parseText(meta.schemaString).fields
            assertEquals(["a","b"], fields.find { it.name == "obj" }.type.fields*.name)

            String sort = "order by _commit_version,id,_change_type"
            String changes = """select ${projection},_change_type,_commit_version from
                    table_changes('table'='delta_structs.m5_structs.${table}','start_version'='2','end_version'='4')
                    ${sort}"""
            quickTest("${mode}_events", changes)
            String sparkProjection = "id,obj is null," + ["obj","items","labels"].collect {
                "to_json(${it},map('ignoreNullFields','false'))"
            }.join(",")
            assertSparkDorisResultEquals(reference("""select ${sparkProjection},_change_type,_commit_version
                    from table_changes_by_path('${path}',2,4) ${sort}"""), sql(changes))
            reference("update ${target} set obj=named_struct('b',902,'a',901) where id=9")
            sql "refresh table ${table}"
            String live = "select ${projection},memo from ${table} order by id"
            quickTest("${mode}_continued", live)
            assertSparkDorisResultEquals(reference("select ${sparkProjection},memo from ${target} order by id"),
                    sql(live))
        }
    }
}
