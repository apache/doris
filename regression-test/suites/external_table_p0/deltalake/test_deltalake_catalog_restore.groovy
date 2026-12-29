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

import java.util.concurrent.atomic.AtomicReference

suite("test_deltalake_catalog_restore", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    boolean uc = "true".equalsIgnoreCase(cfg.get("enableDeltaLakeUcTest"))
    String glueRoot = cfg.get("deltalakeGlueWriteWarehouse")
    boolean glue = "true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest")) && glueRoot
    if (!uc && !glue) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    String db = "m6_catalog"
    support.withSpark(db) { reference, actions ->
        def restoreSchema = { String t, String key ->
            sql "insert into ${t} values (1)"
            sql "alter table ${t} add column extra int"
            sql """alter table ${t} execute restore("version"="1")"""
            quickTest("restored_${key}", "select * from ${t}")
        }
        if (glue) {
            support.filesystem("m6_seed", db, glueRoot)
            sql "drop table if exists restored"
            sql "create table restored (id int)"
            def last = new AtomicReference<Map>()
            support.withGlueUpdates("m6_glue", db, glueRoot, ["restored"], { request ->
                last.set(request)
                return true
            }) { callback ->
                String table = "m6_glue.${db}.restored"
                restoreSchema(table, "glue")
                assertEquals("2", last.get().VersionId)
                assertEquals(["id"], last.get().TableInput.StorageDescriptor.Columns*.Name)
                assertSparkDorisResultEquals(reference("select * from delta.`${glueRoot}/${db}/restored`"),
                        sql("select * from ${table}"))
            }
        }
        if (uc) {
            String uri = cfg.get("deltalakeUcUri")
            boolean namedUc = reference("set spark.sql.catalog.doris_delta")[0][1] ==
                    "io.unitycatalog.spark.UCSingleCatalog"
            sql "drop catalog if exists m6_uc_restore"
            sql """create catalog m6_uc_restore properties ('type'='deltalake','deltalake.catalog.type'='uc',
                   'deltalake.uc.uri'='${uri}', 'deltalake.uc.catalog'='doris_delta')"""
            sql "create database if not exists m6_uc_restore.${db}"
            for (String name in ["external_rows", "managed_rows"]) {
                boolean managed = name == "managed_rows"
                String table = "m6_uc_restore.${db}.${name}"
                String root = cfg.get("deltalakeUcWriteExternalLocation") ?: support.warehouse
                String path = "${root}/${UUID.randomUUID()}"
                sql "drop table if exists ${table}"
                String location = managed ? "" : "properties ('location'='${path}')"
                sql "create table ${table} (id int) ${location}"
                restoreSchema(table, name)
                if (namedUc) {
                    assertSparkDorisResultEquals(reference("select * from doris_delta.${db}.${name}"),
                            sql("select * from ${table}"))
                }
                if (managed) {
                    test {
                        sql "alter table ${table} execute vacuum()"
                        exception "deltalake.enable_catalog_managed_maintenance"
                    }
                    String api = "${uri}/api/2.1/unity-catalog/delta/v1/catalogs/doris_delta/schemas/${db}/tables/${name}"
                    def window = new JsonSlurper().parse(new URL(api))
                    assertEquals(3L, window["latest-table-version"] as long)
                    assertEquals(["id"], window.metadata.columns.fields*.name)
                    def staged = window.commits.find { it.version == 3 }
                    assertNotNull(staged)
                    if (window.metadata.location.startsWith("file:")) {
                        def log = new File(new File(new URI(window.metadata.location)), "_delta_log")
                        assertTrue(new File(log, "_staged_commits/${staged['file-name']}").isFile())
                        assertFalse(new File(log, "00000000000000000003.json").exists())
                    }
                    sql """alter table ${table} execute restore("version"="2")"""
                    def published = new JsonSlurper().parse(new URL(api))
                    assertEquals(["id", "extra"], published.metadata.columns.fields*.name)
                    if (published.metadata.location.startsWith("file:")) {
                        def log = new File(new File(new URI(published.metadata.location)), "_delta_log")
                        assertTrue(new File(log, "00000000000000000004.json").isFile())
                    }
                    qt_published "select * from ${table}"
                    if (namedUc) {
                        reference("refresh table doris_delta.${db}.${name}")
                        assertSparkDorisResultEquals(reference("select * from doris_delta.${db}.${name}"),
                                sql("select * from ${table}"))
                    }
                } else {
                    assertSparkDorisResultEquals(reference("select * from delta.`${path}`"), sql("select * from ${table}"))
                }
            }
        }
    }
}
