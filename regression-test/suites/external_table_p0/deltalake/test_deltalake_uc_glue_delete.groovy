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

import java.util.concurrent.atomic.AtomicInteger

suite("test_deltalake_uc_glue_delete", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    boolean uc = "true".equalsIgnoreCase(cfg.get("enableDeltaLakeUcTest"))
    String glueRoot = cfg.get("deltalakeGlueWriteWarehouse")
    boolean glue = "true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest")) && glueRoot
    if (!uc && !glue) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String db = "m4_catalog_delete"
    String uri = cfg.get("deltalakeUcUri")
    def seed = { String table, String location ->
        sql "drop table if exists ${table}"
        String external = location ? ", 'location'='${location}'" : ""
        sql """create table ${table} (id int,p string) partition by list(p) ()
                properties ('delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true',
                            'delta.enableRowTracking'='true'${external})"""
        sql """insert into ${table} values (1,'a/b%'),(2,'a/b%'),(3,'a/b%'),(4,null),(5,null),
                (6,null),(7,null),(8,'keep'),(9,'keep')"""
    }
    support.withSpark(db) { reference, actions ->
        boolean namedUc = uc && reference("set spark.sql.catalog.doris_delta")[0][1] ==
                "io.unitycatalog.spark.UCSingleCatalog"
        def exercise = { String name, String catalog, String ddlTarget, String location ->
            String prefix = "${catalog}.${db}."
            String target = prefix + name
            String history = prefix + "`${name}\$history`"
            String files = prefix + "`${name}\$files`"
            boolean managed = name == "uc_managed"
            int lastVersion = managed ? 4 : 5
            def checkManagedLog = { long version, boolean published ->
                String api = "${uri}/api/2.1/unity-catalog/delta/v1/catalogs/doris_delta/schemas/${db}/tables/${name}"
                def window = new JsonSlurper().parse(new URL(api))
                assertEquals(version, sql("select max(version) from ${history}")[0][0] as long)
                assertEquals(version, window["latest-table-version"] as long)
                def pending = window.commits.find { it.version == window["latest-table-version"] }
                assertNotNull(pending)
                if (window.metadata.location.startsWith("file:")) {
                    def log = new File(new File(new URI(window.metadata.location)), "_delta_log")
                    File staged = new File(log, "_staged_commits/${pending['file-name']}")
                    File numbered = new File(log, String.format("%020d.json", version))
                    assertTrue(staged.isFile())
                    if (published) {
                        assertTrue(numbered.isFile())
                        assertEquals(-1L, java.nio.file.Files.mismatch(staged.toPath(), numbered.toPath()))
                    } else {
                        assertFalse(numbered.exists())
                    }
                }
            }
            quickTest("${name}_before", "select max(version) from ${history}")
            quickTest("${name}_dv", "delete from ${target} where id=1")
            quickTest("${name}_vector", "select sum(deletion_vector_cardinality) from ${files}")
            quickTest("${name}_whole", "delete from ${target} where p='keep'")
            // UC managed tables require DV throughout their lifetime. The fourth pending
            // commit publishes the numbered log. External and Glue tables exercise CoW over DV.
            if (managed) {
                checkManagedLog(3L, false)
            } else {
                sql "alter table ${ddlTarget} set ('delta.enableDeletionVectors'='false')"
                sql "refresh table ${target}"
            }
            String tag = managed ? "mixed_delete" : "rewrite"
            quickTest("${name}_${tag}", "delete from ${target} where p='a/b%' or id=5")
            quickTest("${name}_repeat", "delete from ${target} where p='a/b%' or id=5")
            quickTest("${name}_history", """select version,readVersion from ${history}
                       where operation='DELETE' order by version""")
            quickTest("${name}_files", "select num_records,has_deletion_vector from ${files} order by 1,2")
            quickTest("${name}_original", "select id,p from ${target} for version as of 1 order by id")
            String rows = "select id,p from ${target} order by id"
            quickTest("${name}_live", rows)
            String columns = "select id,p,_change_type,_commit_version from "
            String changes = columns + """table_changes('table'='${target}','start_version'='2','end_version'='${lastVersion}')
                    order by _commit_version,id"""
            quickTest("${name}_changes", changes)

            if (managed) {
                checkManagedLog(lastVersion, true)
            }
            boolean byName = name.startsWith("uc_") && namedUc
            if (byName || location) {
                String source = byName ? "doris_delta.${db}.${name}" : "delta.`${location}`"
                String feed = byName ? "table_changes('${source}',2,${lastVersion})" :
                        "table_changes_by_path('${location}',2,${lastVersion})"
                assertSparkDorisResultEquals(reference("select id,p from ${source} order by id"), sql(rows))
                assertSparkDorisResultEquals(reference(columns + feed + " order by _commit_version,id"), sql(changes))
                logger.info("Verified Spark snapshot and CDF for ${name} by ${byName ? 'catalog' : 'path'}")
            } else {
                logger.warn("Spark UC catalog doris_delta unavailable. Verified managed DELETE with Doris and UC only")
            }
        }
        if (uc) {
            sql "drop catalog if exists delta_delete_uc"
            sql """create catalog delta_delete_uc properties ('type'='deltalake', 'deltalake.catalog.type'='uc',
                    'deltalake.uc.uri'='${uri}', 'deltalake.uc.catalog'='doris_delta')"""
            sql "create database if not exists delta_delete_uc.${db}"
            String external = cfg.get("deltalakeUcWriteExternalLocation") ?: support.warehouse
            for (String name in ["uc_managed", "uc_external"]) {
                String target = "delta_delete_uc.${db}.${name}"
                String location = name == "uc_managed" ? null : "${external}/${UUID.randomUUID()}"
                seed(target, location)
                exercise(name, "delta_delete_uc", target, location)
            }
        } else {
            logger.info("Unity Catalog DELETE disabled")
        }
        if (glue) {
            support.filesystem("delta_delete_glue_seed", db, glueRoot)
            String table = "delta_delete_glue_seed.${db}.glue_rows"
            seed(table, null)
            support.withGlue("delta_delete_glue", db, glueRoot, ["glue_rows"]) { callback ->
                exercise("glue_rows", "delta_delete_glue", table, "${glueRoot}/${db}/glue_rows")
                // Same Delta table and location, but the Glue registration changes between lookups.
                def revision = new AtomicInteger()
                callback.set({ entry -> entry.VersionId = revision.incrementAndGet().toString() })
                test {
                    sql "delete from delta_delete_glue.${db}.glue_rows"
                    exception "registration changed during DELETE"
                }
                callback.set(null)
                qt_glue_unchanged "select id from ${table} order by id"
                qt_glue_version 'select max(version) from `glue_rows$history`'
            }
        } else {
            logger.info("Glue DELETE disabled")
        }
    }
}
