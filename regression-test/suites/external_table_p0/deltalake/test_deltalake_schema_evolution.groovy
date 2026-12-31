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

        ["none", "name", "id"].each { mode ->
            String name = "checked_" + mode
            String remote = "delta.`${root}/${name}`"
            sql "drop table if exists ${name}"
            sql """create table ${name} (id int, `Value.With.Dot` int)
                   properties ('delta.columnMapping.mode'='${mode}', 'delta.enableTypeWidening'='true')"""
            sql "insert into ${name} values (1, 10)"
            reference("alter table ${remote} add constraint valid check (`Value.With.Dot` > 0)")
            sql "refresh table ${name}"
            def head = { reference("describe history ${remote} limit 1")[0][0] as long }
            def original = actions(name, head()).find { it.metaData }.metaData
            String key = "delta.constraints.valid"
            assertNotNull(original.configuration[key])
            sql "alter table ${name} add column spare int null"
            sql "alter table ${name} modify column `Value.With.Dot` comment 'constrained'"
            sql "alter table ${name} set ('delta.checkpointInterval'='5')"
            long version = head()
            def current = actions(name, version).find { it.metaData }.metaData
            assertEquals(original.configuration[key], current.configuration[key])
            assertEquals("5", current.configuration["delta.checkpointInterval"])
            if (mode != "none") {
                def attributes = { metadata ->
                    new JsonSlurper().parseText(metadata.schemaString).fields.find {
                        it.name == "Value.With.Dot"
                    }.metadata
                }
                ["delta.columnMapping.id", "delta.columnMapping.physicalName"].each { attr ->
                    assertNotNull(attributes(original)[attr])
                    assertEquals(attributes(original)[attr], attributes(current)[attr])
                }
                for (String op in ["drop column `Value.With.Dot`", "rename column `value.with.dot` other"]) {
                    test {
                        sql "alter table ${name} ${op}"
                        exception "referenced by delta.constraints.valid"
                    }
                }
            }
            test {
                sql "alter table ${name} modify column `Value.With.Dot` bigint"
                exception "referenced by delta.constraints.valid"
            }
            test {
                sql "insert into ${name} values (2, -1, 10)"
                exception "Check constraint failed: valid"
            }
            assertEquals(version, head())
            reference("insert into ${remote} values (2, 20, 7)")
            sql "refresh table ${name}"
            assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                    sql("select * from ${name} order by id"))
        }

        sql "drop table if exists evolving_generated"
        sql """create table evolving_generated (id int, `A.B` int, spare int,
               g bigint generated always as (cast(`a.b` as bigint) * 2))"""
        sql "insert into evolving_generated (id, `A.B`) values (1, 1500000000)"
        sql "alter table evolving_generated set ('delta.columnMapping.mode'='name')"
        def field = { long version, String name ->
            def metadata = actions("evolving_generated", version).find { it.metaData }.metaData
            new JsonSlurper().parseText(metadata.schemaString).fields.find { it.name == name }.metadata
        }
        def original = field(2L, "g")
        sql "alter table evolving_generated add column n int null"
        sql "alter table evolving_generated modify column n int default '42'"
        sql "alter table evolving_generated modify column `A.B` comment 'input'"
        sql "alter table evolving_generated modify column g comment 'derived'"
        sql "alter table evolving_generated order by (id, g, `A.B`, n, spare)"
        sql "alter table evolving_generated rename column spare renamed"
        sql "alter table evolving_generated drop column renamed"
        sql "alter table evolving_generated set ('delta.enableTypeWidening'='true')"
        def version = sql('select max(version) from `evolving_generated$history`')
        def updated = field(version[0][0] as long, "g")
        ["delta.columnMapping.id", "delta.columnMapping.physicalName", "delta.generationExpression"].each { key ->
            assertNotNull(original[key])
            assertEquals(original[key], updated[key])
        }
        for (String op : ["drop column `A.B`", "rename column `a.b` renamed", "modify column `A.B` bigint"]) {
            test {
                sql "alter table evolving_generated ${op}"
                exception "referenced by generated column"
            }
        }
        test {
            sql "alter table evolving_generated drop column g"
            exception "Cannot change generated"
        }
        assertEquals(version, sql('select max(version) from `evolving_generated$history`'))
        sql "insert into evolving_generated (id, `A.B`) values (2, 10)"
        String sparkGenerated = "delta.`${root}/evolving_generated`"
        reference("insert into ${sparkGenerated} (id, `A.B`) values (3, 20)")
        sql "refresh table evolving_generated"
        assertSparkDorisResultEquals(reference("select * from ${sparkGenerated} order by id"),
                sql("select * from evolving_generated order by id"))

        sql "drop table if exists clustered_evolution"
        sql """create table clustered_evolution (k int, region int)
               properties ('delta.clusteringColumns'='k', 'delta.dataSkippingNumIndexedCols'='1')"""
        sql "insert into clustered_evolution values (1, 10)"
        test {
            sql "alter table clustered_evolution order by (region, k)"
            exception "statistics configuration excludes clustering column"
        }
        assertEquals(1L, sql('select max(version) from `clustered_evolution$history`')[0][0] as long)
        sql """alter table clustered_evolution set ('delta.dataSkippingNumIndexedCols'='2')"""
        sql "alter table clustered_evolution order by (region, k)"
        sql "insert into clustered_evolution values (20, 2)"
        def stats = new JsonSlurper().parseText(actions("clustered_evolution", 4).find { it.add }.add.stats)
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
