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

suite("test_deltalake_schema_evolution", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_schema_evolution", "m7_evolution")
    support.withSpark("m7_evolution") { reference, actions ->
        String root = support.warehouse + "/m7_evolution"
        ["name", "id"].each { mode ->
            String t = "evolved_" + mode
            String sparkTable = "delta.`${root}/${t}`"
            sql "drop table if exists ${t}"
            sql """create table ${t} (id int not null, payload string, score int)
                   properties ('delta.columnMapping.mode'='${mode}', 'delta.enableTypeWidening'='true')"""
            sql "insert into ${t} values (1, 'old', 7)"
            sql "alter table ${t} drop column payload"
            sql "alter table ${t} add column payload string null"
            sql "alter table ${t} modify column score bigint first"
            sql "alter table ${t} modify column id int null after payload"
            sql "alter table ${t} order by (id, score, payload)"
            sql "insert into ${t} values (2, 4294967296, 'after')"
            assertSparkDorisResultEquals(reference("select * from ${sparkTable} order by id"),
                    sql("select * from ${t} order by id"))
            assertSparkDorisResultEquals(reference("select * from ${sparkTable} version as of 1 order by id"),
                    sql("select * from ${t} for version as of 1 order by id"))
            reference("insert into ${sparkTable} values (3, 12L, 'spark')")
            sql "refresh table ${t}"
            assertSparkDorisResultEquals(reference("select * from ${sparkTable} order by id"),
                    sql("select * from ${t} order by id"))
            test {
                sql "alter table ${t} modify column score int"
                exception "type widening"
            }
        }

        sql "drop table if exists clustered_evolution"
        sql """create table clustered_evolution (k int, region int) properties ('delta.columnMapping.mode'='name')"""
        String clusterSource = "delta.`${root}/clustered_evolution`"
        sql "insert into clustered_evolution values (1,10)"
        sql "alter table clustered_evolution cluster by (region,k)"
        def json = new JsonSlurper()
        def original = actions("clustered_evolution", 0).find { it.metaData }.metaData
        def physical = json.parseText(original.schemaString).fields.collectEntries {
            [(it.name): it.metadata['delta.columnMapping.physicalName']]
        }
        def domain = actions("clustered_evolution", 2).find { it.domainMetadata?.domain == "delta.clustering" }
        assertEquals([[physical.region], [physical.k]],
                json.parseText(domain.domainMetadata.configuration).clusteringColumns)
        def clustering = {
            json.parseText(sql('select to_json(clusteringColumns) from `clustered_evolution$detail`')[0][0])
        }
        assertEquals(["region", "k"], clustering())
        test {
            sql "alter table clustered_evolution cluster by (k,K)"
            exception "repeated Delta Lake layout column"
        }
        reference("insert into ${clusterSource} values (2,20)")
        sql "refresh table clustered_evolution"
        sql "alter table clustered_evolution cluster by none"
        assertEquals([], clustering())
        assertSparkDorisResultEquals(reference("select * from ${clusterSource} order by k"),
                sql("select * from clustered_evolution order by k"))

        sql "drop table if exists missing_stats"
        sql """create table missing_stats (k int, region int)
               properties ('delta.dataSkippingNumIndexedCols'='1')"""
        sql "insert into missing_stats values (1, 10)"
        test {
            sql "alter table missing_stats cluster by (region)"
            exception "statistics configuration excludes clustering column"
        }
        sql """alter table missing_stats set ('delta.dataSkippingNumIndexedCols'='2')"""
        def oldVersion = sql('select max(version) from `missing_stats$history`')
        test {
            sql "alter table missing_stats cluster by (region)"
            exception "Missing Delta clustering statistics"
        }
        assertEquals(oldVersion, sql('select max(version) from `missing_stats$history`'))
        sql "alter table missing_stats cluster by (k)"
        sql "insert into missing_stats values (2, 20)"
        long newVersion = sql('select max(version) from `missing_stats$history`')[0][0] as long
        def stats = json.parseText(actions("missing_stats", newVersion).find { it.add }.add.stats)
        assertEquals(2, stats.minValues.k)
        assertEquals(2, stats.maxValues.k)
        assertEquals(0, stats.nullCount.k)

        sql "drop table if exists nested_evolution"
        String nested = "delta.`${root}/nested_evolution`"
        reference("""create table ${nested} (id int, s struct<x:int>, a array<struct<x:int>>,
                      m map<string,struct<x:int>>) using delta
                      tblproperties ('delta.columnMapping.mode'='name', 'delta.enableTypeWidening'='true')""")
        reference("""insert into ${nested} values (1, named_struct('x', 2), array(named_struct('x', 3)),
                      map('k', named_struct('x', 4)))""")
        sql "refresh catalog delta_schema_evolution"
        sql "alter table nested_evolution add column s.y int null first"
        sql "alter table nested_evolution rename column a.element.x to z"
        sql "alter table nested_evolution modify column m.value.x bigint"
        sql "alter table nested_evolution modify column m.value.x comment 'widened'"
        sql "alter table nested_evolution add column m.value.y int null"
        sql "alter table nested_evolution drop column m.value.y"
        reference("""insert into ${nested} values (2, named_struct('y', 6, 'x', 7), array(named_struct('z', 8)),
                      map('k', named_struct('x', 4294967296L)))""")
        sql "refresh table nested_evolution"
        assertSparkDorisResultEquals(
                reference("select id, s.y, s.x, a[0].z, m['k'].x from ${nested} order by id"),
                sql("""select id, struct_element(s, 'y'), struct_element(s, 'x'), struct_element(a[1], 'z'),
                       struct_element(m['k'], 'x') from nested_evolution order by id"""))
    }
}
