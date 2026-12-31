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

suite("test_deltalake_constraints", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_checks", "m8_checks")
    support.withSpark("m8_checks") { reference, actions ->
        String remote = "delta.`${support.warehouse}/m8_checks/checked_rows`"
        sql "drop table if exists checked_rows"
        sql """create table checked_rows (id int, amount int, region string) partition by list(region) ()
               properties ('delta.checkpointPolicy'='v2', 'delta.checkpointInterval'='2')"""
        sql "insert into checked_rows values (1, 3, 'west'), (2, 2, 'east')"
        reference("alter table ${remote} add constraint positive check (amount > 0 AND region is not null)")
        sql "refresh table checked_rows"
        def head = { sql('select max(version) from `checked_rows$history`')[0][0] as long }
        def before = head()
        assertTrue(actions("checked_rows", before).any { it.metaData?.configuration?.get("delta.constraints.positive") })
        [
            "insert into checked_rows values (3, 1, 'west'), (4, -1, 'north')",
            "insert into checked_rows select 3, cast(null as int), 'north'",
            "insert into checked_rows values (3, 1, '')",
            "insert overwrite table checked_rows values (4, 0, 'east')",
            "insert overwrite table checked_rows partition(region='east') values (4, null)",
            "update checked_rows set amount = -1 where id = 1",
            """merge into checked_rows t using (select 1 as id) s on s.id = t.id
               when matched then update set amount = null""",
            """merge into checked_rows t using (select 3 as id) s on s.id = t.id
               when not matched then insert (id, amount, region) values (s.id, 0, 'north')""",
            """merge into checked_rows t using (select 1 as id union all select 3) s on s.id = t.id
               when matched then delete
               when not matched then insert (id, amount, region) values (s.id, -1, 'north')"""
        ].each { stmt ->
            test {
                sql stmt
                exception "Check constraint failed: positive"
            }
            assertEquals(before, head())
        }
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from checked_rows order by id"))
        sql "insert into checked_rows select 3, 8, 'north'"
        sql "insert overwrite table checked_rows partition(region='east') values (4, 7)"
        sql "update checked_rows set amount = 9 where id = 3"
        sql """merge into checked_rows t using (select 1 as id union all select 3 union all select 5) s
               on s.id = t.id when matched and s.id = 1 then delete
               when matched then update set amount = 11
               when not matched then insert (id, amount, region) values (s.id, 12, 'south')"""
        assertSparkDorisResultEquals(reference("""select * from values (3,11,'north'),(4,7,'east'),(5,12,'south')
                as t(id,a,r) order by id"""), sql("select * from checked_rows order by id"))
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from checked_rows order by id"))
        sql "delete from checked_rows where id=4"
        reference("alter table ${remote} drop constraint positive")
        sql "refresh table checked_rows"
        sql "insert into checked_rows values (6, -1, 'west')"
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from checked_rows order by id"))

        test {
            sql "create table raw_check (x int) properties ('Delta.Constraints.raw'='x > 0')"
            exception "CHECK constraints through table properties"
        }
        before = head()
        test {
            sql "alter table checked_rows set ('delta.constraints.raw'='amount > 0')"
            exception "CHECK constraints through table properties"
        }
        assertEquals(before, head())

        // Spark reduces the comparison scale to fit 38 digits and treats 1.100000 and 1 as equal.
        sql "drop table if exists checked_precision"
        String precise = "delta.`${support.warehouse}/m8_checks/checked_precision`"
        reference("create table ${precise} (x decimal(38,6), y decimal(38,0)) using delta")
        reference("alter table ${precise} add constraint valid check (x > y)")
        sql "refresh catalog delta_checks"
        def preciseVersion = sql('select max(version) from `checked_precision$history`')
        test {
            sql "insert into checked_precision values (1.100000, 1)"
            exception "comparison requires more than 38 decimal digits"
        }
        assertEquals(preciseVersion, sql('select max(version) from `checked_precision$history`'))

        // At 2^53 Spark's DOUBLE and Doris' DECIMAL comparisons disagree.
        sql "drop table if exists checked_types"
        sql "create table checked_types (s string, n decimal(20,1))"
        String mixed = "delta.`${support.warehouse}/m8_checks/checked_types`"
        reference("alter table ${mixed} add constraint cmp check (s > n)")
        sql "refresh table checked_types"
        def version = sql('select max(version) from `checked_types$history`')
        test {
            sql "insert into checked_types values ('9007199254740993', 9007199254740992.0)"
            exception "implicit comparison between STRING and numeric"
        }
        assertEquals(version, sql('select max(version) from `checked_types$history`'))
    }
}
