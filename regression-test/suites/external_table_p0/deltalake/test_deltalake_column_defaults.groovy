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

suite("test_deltalake_column_defaults", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_default_columns", "m7_defaults")
    support.withSpark("m7_defaults") { reference, actions ->
        sql "drop table if exists update_clock"
        test {
            sql """create table update_clock (id int, updated datetime(6) default current_timestamp(6)
                   on update current_timestamp(6))"""
            exception "ON UPDATE is not supported for external column"
        }
        sql "drop table if exists with_defaults"
        String remote = "delta.`${support.warehouse}/m7_defaults/with_defaults`"
        sql """create table with_defaults (id int, n int not null default '7', label string default 'start')
                properties ('delta.columnMapping.mode'='name')"""
        sql "insert into with_defaults (id) values (1)"
        sql "insert into with_defaults (id, label) values (2, null)"
        sql "insert into with_defaults values (3, default, default)"
        sql "alter table with_defaults add column extra int null"
        sql "alter table with_defaults modify column extra int default '42'"
        sql "insert into with_defaults (id) select 4"
        sql "alter table with_defaults modify column n int default '9'"
        sql "insert into with_defaults (id, label) values (5, 'doris')"
        test {
            sql "alter table with_defaults add column bad int default '4'"
            exception "ADD COLUMN cannot set DEFAULT"
        }
        assertSparkDorisResultEquals(reference("""select * from values
                (1,7,'start',null), (2,7,null,null), (3,7,'start',null), (4,7,'start',42), (5,9,'doris',42)
                as expected(id, n, label, extra) order by id"""), sql("select * from with_defaults order by id"))
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from with_defaults order by id"))
        reference("insert into ${remote} (id) values (6)")
        reference("alter table ${remote} alter column label set default 'spark'")
        sql "refresh table with_defaults"
        sql "insert into with_defaults (id) values (7)"
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from with_defaults order by id"))
        assertSparkDorisResultEquals(reference("select 7, 9, 'spark', 42"),
                sql("select * from with_defaults where id = 7"))

        ["none", "name", "id"].each { mode ->
            String table = "predicate_defaults_" + mode
            sql "drop table if exists ${table}"
            sql """create table ${table} (a int default '1', b int default '7', c int)
                    properties ('delta.columnMapping.mode'='${mode}')"""
            sql "insert into ${table} values (10, 1, 0), (20, 7, 0)"
            sql "update ${table} set c = 99 where b = default(b)"
            assertSparkDorisResultEquals(reference("select 10, 1, 0 union all select 20, 7, 99 order by 1"),
                    sql("select * from ${table} order by a"))
            sql """merge into ${table} t using (select 10 as a union all select 20) s
                   on t.a = s.a and t.b = default(t.b)
                   when matched then update set c = 100"""
            assertSparkDorisResultEquals(reference("select 10, 1, 0 union all select 20, 7, 100 order by 1"),
                    sql("select * from ${table} order by a"))
            sql """merge into ${table} t using (select 10 as a union all select 20) s
                   on t.a = s.a when matched and t.b = default(t.b) then update set c = 101"""
            assertSparkDorisResultEquals(reference("select 10, 1, 0 union all select 20, 7, 101 order by 1"),
                    sql("select * from ${table} order by a"))
        }

        // A WHEN predicate sees both relations. Only target slots may supply write defaults.
        test {
            sql """merge into predicate_defaults_name t using (select 10 as a, 0 as b) s on t.a = s.a
                   when matched and default(b) = 7 then update set c = 102"""
            exception "b is ambiguous"
        }
        test {
            sql """merge into predicate_defaults_name t using predicate_defaults_name s on t.a = s.a
                   when matched and default(s.b) = 7 then update set c = 103"""
            exception "DEFAULT must reference a MERGE target column"
        }
        sql """merge into predicate_defaults_name using (select 10 as a union all select 30) s
               on predicate_defaults_name.a = s.a
               when matched and default(delta_default_columns.m7_defaults.predicate_defaults_name.b) = 7
                   then update set c = 104
               when not matched and default(predicate_defaults_name.b) = 7 then insert (a, c) values (s.a, 105)"""
        assertSparkDorisResultEquals(reference("""select * from values (10,1,104),(20,7,101),(30,7,105)
                as expected(a,b,c) order by a"""), sql("select a,b,c from predicate_defaults_name order by a"))

        sql "drop table if exists quoted_defaults"
        sql "create table quoted_defaults (id int, s string default 'O''Brien')"
        sql "insert into quoted_defaults (id) values (1)"
        String quoted = "delta.`${support.warehouse}/m7_defaults/quoted_defaults`"
        reference("insert into ${quoted} (id) values (2)")
        sql "refresh table quoted_defaults"
        sql "alter table quoted_defaults modify column s string default 'D''Angelo'"
        sql "insert into quoted_defaults values (3, default)"
        assertSparkDorisResultEquals(reference("""select * from values (1,'4F27427269656E'),
                (2,'4F27427269656E'),(3,'4427416E67656C6F') as expected(id,s) order by id"""),
                sql("select id, hex(s) from quoted_defaults order by id"))
    }
}
