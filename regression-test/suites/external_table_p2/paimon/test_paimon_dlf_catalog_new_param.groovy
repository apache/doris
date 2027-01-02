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

suite("test_paimon_dlf_catalog_new_param", "p2,external") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }

    String warehouse = context.config.otherConfigs.get("dlfWarehouse")
    assertTrue(warehouse != null && !warehouse.trim().isEmpty(),
            "Configure dlfWarehouse before enabling Legacy DLF suites")

    String gateway = "test_paimon_dlf_gateway"
    try {
        String catalog = "test_paimon_dlf_catalog_new_param"
        String uid = context.config.otherConfigs.get("dlf_uid")
        String region = context.config.otherConfigs.get("dlf_region")
        String catalog_id = context.config.otherConfigs.get("dlf_catalog_id")
        String access_key = context.config.otherConfigs.get("dlf_access_key")
        String secret_key = context.config.otherConfigs.get("dlf_secret_key")
        String oss_endpoint = context.config.otherConfigs.get("s3Endpoint")
        String dlf_vpc_endpoint = context.config.otherConfigs.get("dlf_vpc_endpoint")

        String common = """
            "warehouse" = "${warehouse}",
            "dlf.proxy.mode" = "DLF_ONLY",
            "dlf.uid" = "${uid}",
            "dlf.region" = "${region}",
            "dlf.catalog.id" = "${catalog_id}",
            "dlf.access_key" = "${access_key}",
            "dlf.secret_key" = "${secret_key}",
            "dlf.endpoint" = "${dlf_vpc_endpoint}",
            "oss.endpoint"="${oss_endpoint}",
            "oss.access_key" = "${access_key}",
            "oss.secret_key" = "${secret_key}"
        """
        sql "DROP CATALOG IF EXISTS ${catalog}"
        sql "DROP CATALOG IF EXISTS ${gateway}"
        sql """CREATE CATALOG ${catalog} PROPERTIES (
                "type" = "paimon", "paimon.catalog.type" = "dlf", ${common})"""
        sql """CREATE CATALOG ${gateway} PROPERTIES (
                "type" = "hms", "hive.metastore.type" = "dlf", ${common})"""
        sql """ switch ${catalog} """
        sql """ show databases """
        sql """ use ${catalog}.regression_paimon """
        sql """ show tables"""

        String table = "${gateway}.regression_paimon.tb_simple"
        def compare = { String query ->
            assertEquals(sql(query), sql(query.replace("tb_simple", table)), query)
        }
        sql "SET force_jni_scanner=false"
        qt_c1 """ select * from tb_simple order by id """
        compare("SELECT * FROM tb_simple ORDER BY id")
        sql "SET force_jni_scanner=true"
        qt_c2 """ select * from tb_simple order by id """
        sql "REFRESH TABLE ${table}"
        compare("SELECT * FROM tb_simple ORDER BY id")
        compare("SELECT * FROM tb_simple FOR VERSION AS OF 1 ORDER BY id")
        compare("SELECT snapshot_id FROM tb_simple\$snapshots ORDER BY snapshot_id")
        compare("SELECT * FROM tb_simple @incr('startTimestamp'='876488912') ORDER BY id")
        sql "SET force_jni_scanner=false"

        // Both registrations use the same table name in different databases of one DLF catalog.
        if ("true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
            assertEquals(sql("SELECT id, name FROM tb_simple ORDER BY id"),
                    sql("""SELECT p.id, i.name FROM ${table} p
                           JOIN ${gateway}.regression_iceberg.tb_simple i ON p.id = i.id ORDER BY p.id"""))
        }
    } finally {
        sql """set force_jni_scanner=false"""
        sql "DROP CATALOG IF EXISTS ${gateway}"
    }
}

