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

suite("test_deltalake_catalog_row_changes", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    boolean uc = "true".equalsIgnoreCase(cfg.get("enableDeltaLakeUcTest"))
    String glueRoot = cfg.get("deltalakeGlueWriteWarehouse")
    boolean glue = "true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest")) && glueRoot
    if (!uc && !glue) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String db = "m5_catalog"
    String uri = cfg.get("deltalakeUcUri")
    def seed = { String table, String location ->
        sql "drop table if exists ${table}"
        String property = location ? ", 'location'='${location}'" : ""
        sql """create table ${table} (id int,n bigint,p string,note string) partition by list(p) ()
                properties ('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true',
                            'delta.enableRowTracking'='true',
                            'delta.columnMapping.mode'='name'${property})"""
        sql """insert into ${table} (id,n,p) values(1,10,'a'),(2,20,'a'),(3,30,'a'),(4,40,'b'),(7,70,'a'),(8,80,'a')"""
    }

    support.withSpark(db) { reference, actions ->
        boolean namedUc = uc && reference("set spark.sql.catalog.doris_delta")[0][1] ==
                "io.unitycatalog.spark.UCSingleCatalog"
        def exercise = { String catalog, String name, String ddlTarget, String location ->
            String prefix = "${catalog}.${db}."
            String target = prefix + name
            String history = prefix + "`${name}\$history`"
            String files = prefix + "`${name}\$files`"
            boolean byName = name.startsWith("uc_") && namedUc
            String spark = byName ? "doris_delta.${db}.${name}" : "delta.`${location}`"
            def feed = { int first, int last ->
                byName ? "table_changes('${spark}',${first},${last})" :
                        "table_changes_by_path('${location}',${first},${last})"
            }
            def checkManagedLog = { boolean publicationDue ->
                String api = "${uri}/api/2.1/unity-catalog/delta/v1/catalogs/doris_delta/schemas/${db}/tables/${name}"
                def window = new JsonSlurper().parse(new URL(api))
                assertEquals(sql("select max(version) from ${history}")[0][0] as long,
                        window["latest-table-version"] as long)
                assertEquals(["id","n","p","note"], window.metadata.columns.fields*.name)
                assertEquals("long", window.metadata.columns.fields[1].type)
                def pending = window.commits.find { it.version == window["latest-table-version"] }
                assertNotNull(pending)
                if (window.metadata.location.startsWith("file:")) {
                    def log = new File(new File(new URI(window.metadata.location)), "_delta_log")
                    File staged = new File(log, "_staged_commits/${pending['file-name']}")
                    File numbered = new File(log, String.format("%020d.json", pending.version))
                    assertTrue(staged.isFile())
                    if (publicationDue) {
                        assertTrue(numbered.isFile())
                        assertEquals(-1L, java.nio.file.Files.mismatch(staged.toPath(), numbered.toPath()))
                    } else {
                        assertFalse(numbered.exists())
                    }
                }
            }
            quickTest("update_${name}", "update ${target} set n=n+10,p='moved' where id=1")
            quickTest("mixed_${name}", """merge into ${target} t using
                    (select 2 id,0 n union all select 3,31 union all select 4,40 union all select 5,50) s on t.id=s.id
                    when matched and s.n=0 then delete
                    when matched and s.id=4 then update set n=-t.n
                    when matched then update set n=s.n,p='new'
                    when not matched then insert (id,n,p) values(s.id,s.n,null)""")
            quickTest("vectors_${name}", "select sum(deletion_vector_cardinality) from ${files}")
            String cols = "id,n,p,_change_type,_commit_version"
            String order = "order by _commit_version,id,_change_type"
            String before = """select ${cols} from table_changes('table'='${target}',
                    'start_version'='2','end_version'='3') ${order}"""
            quickTest("changes_${name}", before)
            if (name == "uc_managed") {
                checkManagedLog(false)
            }
            if (byName || location) {
                assertSparkDorisResultEquals(reference("select ${cols} from ${feed(2,3)} ${order}"), sql(before))
            }

            // UC requires deletion vectors on managed tables. External tables exercise
            // a CoW rewrite over an existing vector. Both paths must preserve the survivor's ID.
            boolean managed = name == "uc_managed"
            if (!managed) {
                sql "alter table ${ddlTarget} set ('delta.enableDeletionVectors'='false')"
                sql "refresh table ${target}"
            }
            int mergeVersion = managed ? 4 : 5
            quickTest("merge_again_${name}", """merge into ${target} t using
                    (select 5 id,cast(4000000000 as bigint) n,'updated' note,cast(null as string) p union all
                        select 6,600,'extra',null union all select 7,700,'old-vector','a') s
                    on s.id=t.id when matched then update set n=s.n,p=s.p,note=s.note
                    when not matched then insert (id,n,p,note) values (s.id,s.n,s.p,s.note)""")
            quickTest("remaining_vectors_${name}", "select count(*) from ${files} where has_deletion_vector")
            quickTest("history_${name}", """select version,operation,readVersion from ${history}
                    where operation in ('UPDATE','MERGE') order by version""")
            quickTest("old_${name}", "select id,n,p from ${target} for version as of 1 order by id")
            String latest = "select * from ${target} order by id"
            quickTest("rows_${name}", latest)
            String full = "id,n,p,note,_change_type,_commit_version"
            String changes = """select ${full} from table_changes('table'='${target}',
                    'start_version'='${mergeVersion}','end_version'='${mergeVersion}') ${order}"""
            quickTest("late_cdf_${name}", changes)
            if (managed) {
                // The fourth pending commit triggers publication of the numbered log files.
                checkManagedLog(true)
            }
            if (byName || location) {
                assertSparkDorisResultEquals(reference("select * from ${spark} order by id"), sql(latest))
                assertSparkDorisResultEquals(reference("select ${full} from ${feed(mergeVersion,mergeVersion)} ${order}"), sql(changes))
                String lineage = "select id,_metadata.row_id,_metadata.row_commit_version from ${spark}"
                def original = reference("${lineage} version as of 1 order by id")
                def after = reference("${lineage} order by id")
                assertEquals(original.find { it[0]==8 }, after.find { it[0]==8 })
                assertEquals(original.find { it[0]==7 }[1], after.find { it[0]==7 }[1])
                reference("update ${spark} set n=n+1 where id=5")
                sql "refresh table ${target}"
                assertSparkDorisResultEquals(reference("select * from ${spark} order by id"), sql(latest))
                quickTest("after_spark_${name}", latest)
                logger.info("M5_CATALOG ${name} Spark continued by ${byName ? 'catalog' : 'path'}")
            } else {
                logger.warn("M5_CATALOG ${name} Spark UC catalog unavailable, checked the UC window only")
            }
        }

        if (uc) {
            sql "drop catalog if exists delta_row_uc"
            sql """create catalog delta_row_uc properties ('type'='deltalake','deltalake.catalog.type'='uc',
                    'deltalake.uc.uri'='${uri}', 'deltalake.uc.catalog'='doris_delta')"""
            sql "create database if not exists delta_row_uc.${db}"
            String external = cfg.get("deltalakeUcWriteExternalLocation") ?: support.warehouse
            for (String name in ["uc_managed","uc_external"]) {
                String table = "delta_row_uc.${db}.${name}"
                String location = name == "uc_managed" ? null : "${external}/${UUID.randomUUID()}"
                seed(table, location)
                exercise("delta_row_uc", name, table, location)
            }
        }

        if (glue) {
            support.filesystem("delta_row_seed", db, glueRoot)
            String table = "delta_row_seed.${db}.glue_rows"
            seed(table, null)
            support.withGlue("delta_row_glue", db, glueRoot, ["glue_rows"]) { callback ->
                exercise("delta_row_glue", "glue_rows", table, "${glueRoot}/${db}/glue_rows")
            }
        }
    }
}
