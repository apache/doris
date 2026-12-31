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

suite("test_deltalake_unsupported_constraints", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    String db = "m8_unsupported"
    support.filesystem("delta_unsupported", db)
    support.withInventory { inventory ->
        support.withSpark(db) { reference, actions ->
            for (def entry in [like_cow:"code LIKE 'A%'", in_dv:"id IN (1,2,3,4,5,6,7,8,9)",
                               case_cow:"CASE WHEN id > 0 THEN true ELSE false END"]) {
                String name = entry.key
                boolean dv = name.endsWith("_dv")
                String location = "${support.warehouse}/${db}/${name}"
                String remote = "delta.`${location}`"
                sql "drop table if exists ${name}"
                reference("""create table ${remote} (id int, code string) using delta
                          tblproperties ('delta.enableDeletionVectors'='${dv}')""")
                for (int start : [1, 5]) {
                    reference("""insert into ${remote} select /*+ coalesce(1) */ cast(id as int), 'A'
                                 from range(${start}, ${start + 4})""")
                }
                reference("alter table ${remote} add constraint valid check (${entry.value})")
                sql "refresh catalog delta_unsupported"
                def head = { reference("describe history ${remote} limit 1")[0][0] as long }
                def verifyRows = {
                    assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                            sql("select * from ${name} order by id"))
                }
                verifyRows()
                long version = head()
                def original = inventory(location)
                assertEquals(2, original.size())
                [
                    "insert into ${name} values (9, 'A')",
                    "insert overwrite table ${name} values (9, 'A')",
                    "insert overwrite table ${name} select 9, 'A' where false",
                    "update ${name} set code='AA' where id=1",
                    """merge into ${name} t using (select 1 as id) s on t.id=s.id
                       when matched then update set code='AA'""",
                    """merge into ${name} t using (select 1 as id) s on t.id=s.id
                       when matched then delete when not matched then insert values (s.id,'A')"""
                ].each { stmt ->
                    test {
                        sql stmt
                        exception "Unsupported connector write expression"
                    }
                    assertEquals(version, head())
                    assertEquals(original, inventory(location))
                }

                // Partial matches within a single file force DV or copy-on-write.
                ["delete from ${name} where id=2",
                 "merge into ${name} t using (select 3 as id) s on t.id=s.id when matched then delete"].each { stmt ->
                    sql stmt
                    assertEquals(++version, head())
                    def changes = actions(name, version)
                    assertTrue(changes.any { it.remove } && changes.any { it.add })
                    assertEquals(dv, changes.any { it.add?.deletionVector })
                    verifyRows()
                }
                def prior = sql("select * from ${name} order by id")
                assertEquals([1,4,5,6,7,8], prior.collect { it[0] as int })
                def result = sql("alter table ${name} execute optimize()")
                assertTrue((result[0][1] as long) > 0 && (result[0][2] as long) >= 2)
                assertEquals(++version, head())
                def rewrite = actions(name, version).findAll { it.add || it.remove }
                assertTrue(rewrite.any { it.add } && rewrite.any { it.remove })
                assertTrue(rewrite.every { (it.add ?: it.remove).dataChange == false })
                assertEquals(prior, sql("select * from ${name} order by id"))
                verifyRows()

                // A row writer cannot run with this setting. A successful DELETE proves the metadata route.
                def strict = sql("select @@enable_strict_consistency_dml")[0][0]
                try {
                    sql "set enable_strict_consistency_dml=false"
                    sql "delete from ${name}"
                } finally {
                    sql "set enable_strict_consistency_dml=${strict}"
                }
                assertEquals(++version, head())
                def removed = actions(name, version)
                assertTrue(removed.any { it.remove } && !removed.any { it.add })
                assertTrue(sql("select * from ${name}").isEmpty())
                verifyRows()
            }
        }
    }
}
