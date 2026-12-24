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

suite("test_deltalake_map_assignments", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_map_casts", "m5_maps")
    support.withSpark("m5_maps") { reference, actions ->
        for (String mode in ["dv", "cow"]) {
            String table = "map_keys_${mode}"
            String path = "${support.warehouse}/m5_maps/${table}"
            String target = "delta.`${path}`"
            sql "drop table if exists ${table}"
            sql """create table ${table} (id int, raw_keys map<string,string>, codes map<int,string>,
                    items array<map<int,string>>, payload struct<flag:int,labels:map<int,string>>,
                    lookup map<string,map<int,string>>) properties ('delta.enableDeletionVectors'='${mode == "dv"}',
                    'delta.enableChangeDataFeed'='true','delta.enableRowTracking'='true')"""
            sql """insert into ${table} values
                    (1,map('01','X','1','Y'),map(1,'old'),null,null,null),
                    (2,map('01','A','2','B'),null,null,null,null),
                    (3,null,null,null,null,null)"""
            String collision = "Duplicate MAP key after assignment conversion"
            for (String assignment in [
                    "codes=raw_keys", "codes=map('01','x','1','y')", "codes=map(1.23,'x',1.79,'y')",
                    "items=array(raw_keys,null)", "payload=named_struct('labels',raw_keys,'flag',1)",
                    "lookup=map('outer',raw_keys)", "codes='{01:X,1:Y}'", "items='[{01:X,1:Y}]'",
                    "payload='{1,{01:X,1:Y}}'", "lookup='{outer:{01:X,1:Y}}'"]) {
                test {
                    sql "update ${table} set ${assignment} where id in (1,2)"
                    exception collision
                }
            }
            String src = "(select 1 id,map('01','X','1','Y') codes)"
            for (String action in [
                    "on t.id=s.id when matched then update set codes=s.codes",
                    "on t.id=s.id when matched then update set codes='{01:X,1:Y}'",
                    "on false when not matched then insert(id,codes) values(s.id,s.codes)",
                    "on false when not matched by source then update set codes=t.raw_keys"]) {
                test {
                    sql "merge into ${table} t using ${src} s ${action}"
                    exception collision
                }
            }
            quickTest("${mode}_unchanged", "select max(version) from `${table}\$history`")
            String values = "id,map_size(codes),element_at(codes,1),element_at(codes,2)"
            quickTest("${mode}_original", "select ${values} from ${table} order by id")

            // A user-written CAST keeps ordinary Doris semantics. A skipped action cannot reject a row.
            quickTest("${mode}_explicit", """update ${table} set codes=cast(raw_keys as map<int,string>) where id=1""")
            quickTest("${mode}_inactive", """merge into ${table} t using ${src} s on t.id=s.id
                    when matched and t.id=2 then update set codes=s.codes""")
            quickTest("${mode}_valid", """update ${table} set codes=raw_keys, items=array(raw_keys,null),
                    payload=named_struct('labels',raw_keys,'flag',id),lookup=map('outer',raw_keys) where id>=2""")
            quickTest("${mode}_rows", """select ${values}, element_at(element_at(items,1),1),
                    element_at(struct_element(payload,'labels'),2),element_at(element_at(lookup,'outer'),1)
                    from ${table} order by id""")
            String order = "order by _commit_version,id,_change_type"
            String events = """select ${values},_change_type,_commit_version from
                    table_changes('table'='delta_map_casts.m5_maps.${table}','start_version'='2','end_version'='3')
                    ${order}"""
            quickTest("${mode}_events", events)
            String projected = "id,case when codes is null then null else size(codes) end," +
                    "element_at(codes,1),element_at(codes,2)"
            assertSparkDorisResultEquals(reference("""select ${projected},_change_type,_commit_version
                    from table_changes_by_path('${path}',2,3) ${order}"""), sql(events))
            assertSparkDorisResultEquals(reference("select ${projected} from ${target} order by id"),
                    sql("select ${values} from ${table} order by id"))
        }
    }
}
