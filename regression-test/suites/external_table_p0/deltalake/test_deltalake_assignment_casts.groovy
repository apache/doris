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

suite("test_deltalake_assignment_casts", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    support.filesystem("delta_casts", "m5_casts")
    sql "set enable_strict_cast=false"
    support.withSpark("m5_casts") { reference, actions ->
        for (String mode in ["dv", "cow"]) {
            String table = "checked_${mode}"
            String path = "${support.warehouse}/m5_casts/${table}"
            String target = "delta.`${path}`"
            sql "drop table if exists ${table}"
            sql """create table ${table} (id int, n int, wide bigint, amount decimal(4,2), label string)
                    properties ('delta.enableDeletionVectors'='${mode == "dv"}',
                        'delta.enableChangeDataFeed'='true','delta.enableTypeWidening'='false')"""
            sql """insert into ${table} values (1,10,4000000001,10.01,'bad'),(2,20,45,20.02,'22'),
                    (3,30,null,null,null)"""
            String history = "select max(version) from `${table}\$history`"
            String source = "(select 1 id,cast(4000000001 as bigint) n union all select 2,45 union all select 4,7)"
            // A permissive session cast must not turn an invalid assignment into a successful NULL.
            test {
                sql "update ${table} set n=wide where id in (1,2)"
                exception "out of range for type int"
            }
            test {
                sql "update ${table} set amount=wide where id=1"
                exception "overflow"
            }
            test {
                sql "update ${table} set n=label where id=1"
                exception "parse number fail, string: 'bad'"
            }
            // FE folding must use the same checked conversion as a string read by the BE.
            for (String fraction in ["1.98", ".77"]) {
                test {
                    sql "update ${table} set n='${fraction}' where id=1"
                    exception "can't cast to INT in strict mode"
                }
            }
            // Numeric fractional types still fail when the integral part overflows INT.
            test {
                sql "update ${table} set n=cast(4000000001.5 as decimal(12,1)) where id=1"
                exception "can't cast to INT, overflow"
            }
            test {
                sql "update ${table} set n=cast(4000000001.5 as double) where id=1"
                exception "can't cast to INT, overflow"
            }
            test {
                sql "update ${table} set n=cast(wide as decimal(12,2))+0.5 where id=1"
                exception "overflow"
            }
            test {
                sql "update ${table} set n=cast(wide as double)+0.5 where id=1"
                exception "out of range for type int"
            }
            test {
                sql """merge into ${table} t using ${source} s on t.id=s.id
                        when matched then update set n=s.n
                        when not matched then insert (id,n) values (s.id,s.n)"""
                exception "out of range for type int"
            }
            test {
                sql """merge into ${table} t using ${source} s on false
                        when not matched then insert (id,n) values (s.id,s.n)"""
                exception "out of range for type int"
            }
            test {
                sql """merge into ${table} t using (select 2 id) s on t.id=s.id
                        when not matched by source then update set n=t.wide"""
                exception "out of range for type int"
            }
            quickTest("${mode}_unchanged", history)
            String rows = "select * from ${table} order by id"
            quickTest("${mode}_original", rows)
            assertSparkDorisResultEquals(reference("select * from ${target} version as of 1 order by id"), sql(rows))

            // The out-of-range constant belongs to an inactive branch. It must not fail at fragment open.
            quickTest("${mode}_constant", """merge with schema evolution into ${table} t using
                    (select 1 id, cast(4000000001 as bigint) n) s on t.id=s.id
                    when matched and t.id=2 then update set n=s.n
                    when matched then update set n=42""")
            quickTest("${mode}_selected", """merge into ${table} t using ${source} s on t.id=s.id
                    when matched and s.id=2 then update set n=s.n
                    when not matched then insert (id,n) values (s.id,s.n)""")
            quickTest("${mode}_null", "update ${table} set n=wide where id=3")
            quickTest("${mode}_boundary", "update ${table} set n=cast(-2147483648 as bigint) where id=4")
            quickTest("${mode}_version", history)
            quickTest("${mode}_rows", rows)
            assertSparkDorisResultEquals(reference("select * from ${target} order by id"), sql(rows))
            String order = "order by _commit_version,id,_change_type"
            String cols = "id,n,_change_type,_commit_version"
            String events = """select ${cols} from table_changes('table'='delta_casts.m5_casts.${table}',
                    'start_version'='2','end_version'='5') ${order}"""
            quickTest("${mode}_changes", events)
            assertSparkDorisResultEquals(reference("""select ${cols}
                    from table_changes_by_path('${path}',2,5) ${order}"""), sql(events))

            // Numeric-to-integral assignments truncate fractional digits toward zero, matching Spark ANSI.
            String sparkRefTable = "${table}_spark_ref"
            String sparkRef = "delta.`${support.warehouse}/m5_casts/${sparkRefTable}`"
            sql "drop table if exists ${sparkRefTable}"
            sql """create table ${sparkRefTable} (id int, n int, wide bigint, amount decimal(4,2), label string)
                    properties ('delta.enableDeletionVectors'='${mode == "dv"}',
                        'delta.enableChangeDataFeed'='true','delta.enableTypeWidening'='false')"""
            sql "insert into ${sparkRefTable} select * from ${table}"
            List<String> literalTruncUpdates = [
                    "set n=1.98 where id=1",
                    "set n=-1.98 where id=2",
                    "set n=cast(2.99 as double) where id=4"
            ]
            for (String clause in literalTruncUpdates) {
                sql "update ${table} ${clause}"
                reference("update ${sparkRef} ${clause}")
            }
            quickTest("${mode}_numeric_lit_trunc_rows", rows)
            assertSparkDorisResultEquals(reference("select * from ${sparkRef} order by id"), sql(rows))
            List<String> columnTruncUpdates = [
                    "set n=amount where id=1",
                    "set n=cast(amount as double)+0.97 where id=2"
            ]
            for (String clause in columnTruncUpdates) {
                sql "update ${table} ${clause}"
                reference("update ${sparkRef} ${clause}")
            }
            quickTest("${mode}_numeric_col_trunc_rows", rows)
            assertSparkDorisResultEquals(reference("select * from ${target} order by id"), sql(rows))
            assertSparkDorisResultEquals(reference("select * from ${sparkRef} order by id"), sql(rows))
        }
    }
}
