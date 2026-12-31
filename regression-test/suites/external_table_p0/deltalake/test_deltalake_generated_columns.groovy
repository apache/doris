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

suite("test_deltalake_generated_columns", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_generated", "m7_generated")
    support.withSpark("m7_generated") { reference, actions ->
        // Bind Spark's CHECK against the final target row after default expansion and partition normalization.
        sql "drop table if exists checked_generation"
        sql """create table checked_generation (id int, x int default '3',
               g bigint generated always as (cast(x as bigint) * 2), region string)
               partition by list(region) () properties ('delta.columnMapping.mode'='name')"""
        String checked = "delta.`${support.warehouse}/m7_generated/checked_generation`"
        reference("alter table ${checked} add constraint valid check (g > 0 AND region is not null)")
        sql "refresh table checked_generation"
        sql "insert into checked_generation (id, region) values (1, 'a')"
        sql "insert into checked_generation values (2, default, default, 'b')"
        def checkedVersion = sql('select max(version) from `checked_generation$history`')
        [
            "insert into checked_generation (id, region) values (3, '')",
            "insert into checked_generation (id, x, region) values (3, null, 'c')",
            "insert overwrite table checked_generation partition(region='b') values (3, -1, default)",
            "update checked_generation set x = -1 where id = 1",
            """merge into checked_generation t using (select 2 as id) s on t.id=s.id
               when matched then update set x=0"""
        ].each { stmt ->
            test {
                sql stmt
                exception "Check constraint failed: valid"
            }
            assertEquals(checkedVersion, sql('select max(version) from `checked_generation$history`'))
        }
        sql "update checked_generation set x=5 where id=1"
        sql """merge into checked_generation t using (select 3 as id) s on t.id=s.id
               when not matched then insert (id, region) values (s.id, 'c')"""
        assertSparkDorisResultEquals(reference("""select * from values (1,5,10L,'a'),(2,3,6L,'b'),(3,3,6L,'c')
                as t(id,x,g,r) order by id"""), sql("select * from checked_generation order by id"))
        assertSparkDorisResultEquals(reference("select * from ${checked} order by id"),
                sql("select * from checked_generation order by id"))

        sql "drop table if exists generated_by_doris"
        sql """create table generated_by_doris (id int, x int, doubled int generated always as (x * 2))"""
        sql "insert into generated_by_doris (id, x) values (1, 9)"
        String created = "delta.`${support.warehouse}/m7_generated/generated_by_doris`"
        reference("insert into ${created} (id, x) values (2, 10)")
        sql "refresh table generated_by_doris"
        assertSparkDorisResultEquals(reference("select id, x, x * 2 from ${created} order by id"),
                sql("select * from generated_by_doris order by id"))
        sql "alter table generated_by_doris add column extra int null"
        sql "refresh table generated_by_doris"
        sql "insert into generated_by_doris (id, x) values (3, 11)"
        assertSparkDorisResultEquals(reference("select id, x, x * 2, extra from ${created} order by id"),
                sql("select * from generated_by_doris order by id"))

        sql "drop table if exists unsafe_generation"
        for (String expr : ["x * 2", "cast((x * 2) as bigint)", "y * 2", "(x * 2) - x"]) {
            test {
                sql """create table unsafe_generation (x int, y bigint, g bigint generated always as (${expr}))"""
                exception "unsafe integer arithmetic"
            }
        }
        for (String expr : ["sleep(x)", "length(x)"]) {
            test {
                sql """create table unsafe_generation (x int, g int generated always as (${expr}))"""
                exception "Unsupported connector write expression"
            }
        }

        sql "drop table if exists integral_generation"
        sql """create table integral_generation (id int, x int, y bigint,
                wide bigint generated always as (x), narrow int generated always as (y),
                doubled bigint generated always as (cast(x as bigint) * 2))"""
        sql """insert into integral_generation (id, x, y)
                values (1, 10, 2147483647), (2, null, null), (3, -1, -2147483648)"""
        sql "insert into integral_generation values (4, 5, 6, 5, 6, 10)"
        def integralVersion = sql('select max(version) from `integral_generation$history`')
        def oldStrict = sql("select @@enable_strict_cast")[0][0]
        try {
            sql "set enable_strict_cast = false"
            test {
                sql "insert into integral_generation (id, x, y) values (5, 1, 2147483648)"
                exception "can't cast to INT, overflow"
            }
            test {
                sql """insert into integral_generation (id, x, y)
                       select number + 6, 1, number + 2147483647 from numbers('number'='2')"""
                exception "out of range for type int"
            }
            test {
                sql "insert into integral_generation values (6, 7, 8, 7, 9, 14)"
                exception "Generated column mismatch"
            }
        } finally {
            sql "set enable_strict_cast = ${oldStrict}"
        }
        assertEquals(integralVersion, sql('select max(version) from `integral_generation$history`'))
        String integers = "delta.`${support.warehouse}/m7_generated/integral_generation`"
        sql "alter table integral_generation add column extra int null"
        reference("insert into ${integers} (id, x, y) values (7, 21, 42), (8, 1500000000, 1)")
        sql "refresh table integral_generation"
        sql """insert into integral_generation (id, x, y) values
               (9, 1073741823, 1), (10, 1073741824, 1), (11, 1500000000, 1),
               (12, -1073741825, 1), (13, -2147483648, 1), (14, 2147483647, 1)"""
        // Evaluate the actual persisted SQL. An outer BIGINT cast cannot repair INT multiplication.
        def definition = { long version ->
            def metadata = actions("integral_generation", version).find { it.metaData }.metaData
            new JsonSlurper().parseText(metadata.schemaString).fields.find {
                it.name == "doubled"
            }.metadata["delta.generationExpression"]
        }
        String stored = definition(0L)
        assertEquals(stored, definition((integralVersion[0][0] as long) + 1))
        def previousAnsi = reference("set spark.sql.ansi.enabled")[0][1]
        try {
            ["true", "false"].each { ansi ->
                reference("set spark.sql.ansi.enabled=${ansi}")
                assertSparkDorisResultEquals(reference("""select id, cast(x as bigint), cast(y as int), ${stored}
                        from ${integers} where doubled <=> (${stored}) order by id"""),
                        sql("select id, wide, narrow, doubled from integral_generation order by id"))
            }
        } finally {
            reference("set spark.sql.ansi.enabled=${previousAnsi}")
        }
        for (String strict : ["true", "false"]) {
            try {
                sql "set enable_strict_cast = ${strict}"
                def version = sql('select max(version) from `generated_by_doris$history`')
                for (String value : ["1073741824", "1500000000", "-1073741825"]) {
                    test {
                        sql "insert into generated_by_doris (id, x) values (4, ${value})"
                        exception "overflow"
                    }
                }
                assertEquals(version, sql('select max(version) from `generated_by_doris$history`'))
            } finally {
                sql "set enable_strict_cast = ${oldStrict}"
            }
        }

        sql "drop table if exists legacy_arithmetic"
        String legacy = "delta.`${support.warehouse}/m7_generated/legacy_arithmetic`"
        reference("""create table ${legacy} (id int, x int,
                    doubled bigint generated always as (cast((x * 2) as bigint))) using delta""")
        reference("insert into ${legacy} (id, x) values (1, 3), (2, 4), (3, 5)")
        sql "refresh catalog delta_generated"
        sql "alter table legacy_arithmetic add column spare int null"
        sql "alter table legacy_arithmetic set ('delta.checkpointInterval'='13')"
        sql "delete from legacy_arithmetic where id = 1"
        sql """merge into legacy_arithmetic t using (select 2 as id) s on t.id = s.id
               when matched then delete"""
        def legacyVersion = sql('select max(version) from `legacy_arithmetic$history`')
        for (String stmt : ["insert into legacy_arithmetic (id, x) values (4, 10)",
                            "update legacy_arithmetic set x = 10 where id = 3",
                            """merge into legacy_arithmetic t using (select 3 as id) s on t.id = s.id
                               when matched then update set x = 11"""]) {
            test {
                sql stmt
                exception "unsafe integer arithmetic"
            }
        }
        assertEquals(legacyVersion, sql('select max(version) from `legacy_arithmetic$history`'))
        assertSparkDorisResultEquals(reference("select 3, 5, 10L"),
                sql("select id, x, doubled from legacy_arithmetic order by id"))

        // An old non-ANSI writer can have stored a wrapping cast. Never evaluate it on a DELETE branch.
        sql "drop table if exists mixed_generation"
        String mixed = "delta.`${support.warehouse}/m7_generated/mixed_generation`"
        def previousShortCircuit = sql("select @@short_circuit_evaluation")[0][0]
        try {
            reference("set spark.sql.ansi.enabled=false")
            reference("""create table ${mixed} (id int, y bigint,
                       g int generated always as (cast(y as int))) using delta""")
            reference("insert into ${mixed} (id, y) values (1, 2147483648L), (2, 3L)")
            sql "refresh catalog delta_generated"
            sql "set short_circuit_evaluation = false"
            sql """merge into mixed_generation t
                   using (select 1 as id union all select 2 union all select 3) s on t.id = s.id
                   when matched and t.id = 1 then delete
                   when matched then update set y = t.y + 1
                   when not matched then insert (id, y) values (s.id, 5)"""
            assertSparkDorisResultEquals(reference("select 2, 4L, 4 union all select 3, 5L, 5 order by 1"),
                    sql("select * from mixed_generation order by id"))
        } finally {
            sql "set short_circuit_evaluation = ${previousShortCircuit}"
            reference("set spark.sql.ansi.enabled=${previousAnsi}")
        }

        sql "drop table if exists generated_escapes"
        def previousMode = sql("select @@sql_mode")[0][0]
        try {
            sql "set sql_mode = ''"
            sql "create table generated_escapes (id int, tag string generated always as ('a\\nb'))"
            sql "insert into generated_escapes (id) values (1)"
            sql "set sql_mode = 'NO_BACKSLASH_ESCAPES'"
            sql "insert into generated_escapes (id) values (2)"
            sql "drop table if exists raw_escapes"
            sql "create table raw_escapes (id int, tag string generated always as ('a\\nb'))"
            sql "set sql_mode = 'PIPES_AS_CONCAT'"
            sql "insert into raw_escapes (id) values (1)"
            assertSparkDorisResultEquals(reference("select '615C6E62'"), sql("select hex(tag) from raw_escapes"))
            sql "drop table if exists generated_pipes"
            test {
                sql "create table generated_pipes (s string, g string generated always as (s || 'a'))"
                exception "Unsupported connector write expression"
            }
            sql "set sql_mode = 'NO_BACKSLASH_ESCAPES'"
            test {
                sql "insert into generated_escapes values (3, 'a\\nb')"
                exception "Generated column mismatch"
            }
            assertSparkDorisResultEquals(reference("select 1, '610A62' union all select 2, '610A62' order by 1"),
                    sql("select id, hex(tag) from generated_escapes order by id"))
        } finally {
            sql "set sql_mode = '${previousMode}'"
        }

        sql "drop table if exists generated_exponent"
        sql """create table generated_exponent (`1E0` decimal(1,0),
                g decimal(1,0) generated always as (1E0), tag string generated always as ('O''Brien'))"""
        sql "insert into generated_exponent (`1E0`) values (7)"
        String exponent = "delta.`${support.warehouse}/m7_generated/generated_exponent`"
        reference("alter table ${exponent} add columns (extra int)")
        reference("insert into ${exponent} (`1E0`) values (8)")
        sql "refresh table generated_exponent"
        assertSparkDorisResultEquals(reference("""select * from values (7,1,'4F27427269656E'),
                (8,1,'4F27427269656E') as expected(id,g,tag) order by id"""),
                sql("select cast(`1E0` as int), cast(g as int), hex(tag) from generated_exponent order by 1"))
        sql "drop table if exists incompatible_generation"
        test {
            sql "create table incompatible_generation (id int, f double generated always as (id))"
            exception "Generated expression type does not match column f"
        }
        sql "drop table if exists generated_predicate"
        sql """create table generated_predicate (id int, X int, flag boolean generated always as
                ((`x` > 0 and `x` < 10) or `x` is null))"""
        sql "insert into generated_predicate (id, x) values (1, 0), (2, 4), (3, 12), (4, null)"
        String predicateTable = "delta.`${support.warehouse}/m7_generated/generated_predicate`"
        reference("insert into ${predicateTable} (id, x) values (5, 9), (6, 10)")
        sql "refresh table generated_predicate"
        assertSparkDorisResultEquals(reference("""select id, x, cast((x > 0 and x < 10) or x is null as int)
                from ${predicateTable} order by id"""),
                sql("select id, x, cast(flag as int) from generated_predicate order by id"))

        sql "drop table if exists generated_quoted_predicate"
        sql """create table generated_quoted_predicate (id int, s string, active boolean,
                flag boolean generated always as (s = 'O''Brien' || (active && s = 'a||b')))"""
        sql """insert into generated_quoted_predicate (id, s, active)
                values (1, 'O''Brien', false), (2, 'OBrien', false), (3, 'a||b', true)"""
        String quoted = "delta.`${support.warehouse}/m7_generated/generated_quoted_predicate`"
        sql "alter table generated_quoted_predicate add column extra int null"
        reference("""insert into ${quoted} (id, s, active)
                    values (4, 'O\\'Brien', false), (5, 'OBrien', false), (6, 'a||b', true)""")
        sql "refresh table generated_quoted_predicate"
        assertSparkDorisResultEquals(reference("""select id, cast(s = 'O\\'Brien' or (active and s = 'a||b') as int)
                from ${quoted} order by id"""),
                sql("select id, cast(flag as int) from generated_quoted_predicate order by id"))

        sql "drop table if exists generated_concat"
        String concatTable = "delta.`${support.warehouse}/m7_generated/generated_concat`"
        reference("""create table ${concatTable} (a string, b string,
                    flag boolean generated always as ((a || b) = 'xy')) using delta""")
        sql "refresh catalog delta_generated"
        test {
            sql "insert into generated_concat (a, b) values ('x', 'y')"
            exception "Unsupported connector write expression"
        }
        assertEquals(0L, sql('select max(version) from `generated_concat$history`')[0][0] as long)

        sql "drop table if exists generated_dates"
        sql """create table generated_dates (id int, d date, y int generated always as (year(d)),
                m int generated always as (month(d)), dd int generated always as (day(d)),
                dm int generated always as (dayofmonth(d)))"""
        sql "insert into generated_dates (id, d) values (1, '2024-02-29')"
        // A session alias changes ordinary queries, but must never change a stored generation expression.
        def preferUdf = sql("select @@prefer_udf_over_builtin")[0][0]
        sql "create database if not exists internal.delta_m7_generated_functions"
        sql "use internal.delta_m7_generated_functions"
        try {
            sql "drop function if exists `year`(date)"
            sql "create alias function `year`(date) with parameter(x) as month(x)"
            sql "set prefer_udf_over_builtin = true"
            assertSparkDorisResultEquals(reference("select 2"), sql("select year(cast('2024-02-29' as date))"))
            sql """insert into delta_generated.m7_generated.generated_dates (id, d)
                    values (2, '2024-02-29'), (3, null)"""
        } finally {
            sql "set prefer_udf_over_builtin = ${preferUdf}"
            sql "drop function if exists `year`(date)"
            sql "use delta_generated.m7_generated"
        }
        String dates = "delta.`${support.warehouse}/m7_generated/generated_dates`"
        assertSparkDorisResultEquals(reference("""select id, year(d), month(d), day(d), dayofmonth(d)
                from ${dates} order by id"""), sql("select id, y, m, dd, dm from generated_dates order by id"))

        sql "drop table if exists generated_names"
        sql """create table generated_names (`group` int, `a.b` int, label varchar(10),
                combined int generated always as (`group` + `a.b`),
                copied string generated always as (label), tag string generated always as ('fixed'))
                properties ('delta.columnMapping.mode'='name')"""
        sql "insert into generated_names (`group`, `a.b`, label) values (1, 4, 'east')"
        String names = "delta.`${support.warehouse}/m7_generated/generated_names`"
        reference("insert into ${names} (`group`, `a.b`, label) values (2, 6, 'west')")
        sql "refresh table generated_names"
        assertSparkDorisResultEquals(reference("select `group` + `a.b`, label, 'fixed' from ${names} order by `group`"),
                sql("select combined, copied, tag from generated_names order by `group`"))

        sql "drop table if exists generated_from_partition"
        sql """create table generated_from_partition (id int, region string,
                missing boolean generated always as (region is null)) partition by list(region) ()"""
        sql "insert into generated_from_partition (id, region) values (1, ''), (2, null), (3, 'east')"
        String partitions = "delta.`${support.warehouse}/m7_generated/generated_from_partition`"
        assertSparkDorisResultEquals(reference("select id, region, cast(region is null as int) from ${partitions} order by id"),
                sql("select id, region, cast(missing as int) from generated_from_partition order by id"))

        sql "drop table if exists binary_generation"
        sql """create table binary_generation (id int, p varbinary,
                missing boolean generated always as (p is null)) partition by list(p) ()"""
        sql """insert into binary_generation (id, p)
               values (1, cast('' as varbinary)), (2, null), (3, cast('east' as varbinary))"""
        assertSparkDorisResultEquals(reference("select * from values (1,1), (2,1), (3,0) as t(id,b) order by id"),
                sql("select id, cast(missing as int) from binary_generation order by id"))

        sql "drop table if exists generated_partition"
        sql """create table generated_partition (id int, source_region string,
                region string generated always as (source_region)) partition by list(region) ()"""
        def initial = sql('select max(version) from `generated_partition$history`')
        test {
            sql "insert into generated_partition (id, source_region) values (1, '')"
            exception "Empty generated partition value"
        }
        assertEquals(initial, sql('select max(version) from `generated_partition$history`'))

        sql "insert into generated_partition partition(region='east') values (2, 'east')"
        // Do not normalize an explicitly supplied empty value to NULL before comparison.
        def afterEast = sql('select max(version) from `generated_partition$history`')
        [
            "insert into generated_partition partition(region='') values (3, null)",
            "insert into generated_partition (id, source_region, region) values (3, null, '')"
        ].each { statement ->
            test {
                sql statement
                exception "Empty generated partition value: region"
            }
            assertEquals(afterEast, sql('select max(version) from `generated_partition$history`'))
        }
        test {
            sql "insert into generated_partition partition(region='east') values (4, 'west')"
            exception "Generated column mismatch"
        }
        assertEquals(afterEast, sql('select max(version) from `generated_partition$history`'))
        sql "insert into generated_partition partition(region=null) values (3, null)"
        sql "insert into generated_partition (id, source_region, region) values (4, null, null)"
        assertSparkDorisResultEquals(reference("select * from values (2,'east'), (3,null), (4,null) as t(id,r) order by id"),
                sql("select id, region from generated_partition order by id"))

        sql "drop table if exists derived_values"
        String remote = "delta.`${support.warehouse}/m7_generated/derived_values`"
        reference("""create table ${remote} (id int, x int, doubled int generated always as (x * 2))
                    using delta""")
        sql "refresh catalog delta_generated"
        sql "insert into derived_values (id, x) values (1, 4), (2, null)"
        sql "insert into derived_values values (3, 12, 24), (4, null, null)"
        sql "insert into derived_values values (7, 13, default)"
        assertSparkDorisResultEquals(reference("select 7, 13, 26"),
                sql("select * from derived_values where id = 7"))
        test {
            sql "insert into derived_values values (8, 13, default), (9, 12, 24)"
            exception "Cannot mix DEFAULT"
        }
        def before = sql('select max(version) from `derived_values$history`')
        // Bare DEFAULT requests generation. DEFAULT(doubled) must never expose the internal NULL slot.
        test {
            sql "insert into derived_values (id, x) values (8, default(doubled))"
            exception "DEFAULT cannot be used on generated column"
        }
        test {
            sql "update derived_values set x = 123 where default(doubled) is null"
            exception "DEFAULT cannot be used on generated column"
        }
        test {
            sql """merge into derived_values t using (select 1 as id) s on t.id = s.id
                   when matched and default(t.doubled) is null then update set x = 123"""
            exception "DEFAULT cannot be used on generated column"
        }
        test {
            sql "insert into derived_values values (5, 6, 12), (6, 6, null)"
            exception "Generated column mismatch"
        }
        assertEquals(before, sql('select max(version) from `derived_values$history`'))
        sql "update derived_values set x = x + 1 where id = 1"
        test {
            sql "update derived_values set doubled = 777 where id = 3"
            exception "Cannot assign generated column"
        }
        sql """merge into derived_values d using (select 3 as id, 20 as x union all select 5, 30) s
               on d.id = s.id when matched then update set x = s.x
               when not matched then insert (id, x) values (s.id, s.x)"""
        reference("insert into ${remote} (id,x) values (6, 100)")
        sql "refresh table derived_values"
        assertSparkDorisResultEquals(reference("select id, x, x * 2 from ${remote} order by id"),
                sql("select id, x, doubled from derived_values order by id"))
        assertSparkDorisResultEquals(reference("select * from ${remote} order by id"),
                sql("select * from derived_values order by id"))
        sql "insert overwrite table derived_values values (21, 31, default), (22, null, default)"
        assertSparkDorisResultEquals(reference("select id, x, x * 2 from ${remote} order by id"),
                sql("select * from derived_values order by id"))
        assertEquals(2L, sql("select count(*) from derived_values")[0][0] as long)
    }
}
