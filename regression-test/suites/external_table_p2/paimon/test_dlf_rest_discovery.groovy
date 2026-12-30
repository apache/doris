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

suite("test_dlf_rest_discovery", "p2,external") {
    def config = context.config.otherConfigs
    String discovery = config.get("dlfRestDiscoveryCatalog")
    if (!discovery?.trim()) {
        return
    }

    // The mixed warehouse contains both REST fixtures. The independent catalogs are the reference.
    String gateway = "dlf_rest_discovery"
    String paimon = "dlf_rest_paimon_reference"
    String iceberg = "dlf_rest_iceberg_reference"
    def dropCatalogs = {
        [gateway, paimon, iceberg].each { name -> sql "DROP CATALOG IF EXISTS ${name}" }
    }
    dropCatalogs()
    try {
        sql """CREATE CATALOG ${gateway} PROPERTIES (
                "type"="hms", "hive.metastore.type"="dlf-rest", ${discovery})"""
        sql """CREATE CATALOG ${paimon} PROPERTIES (${config.get("paimonDlfRestCatalog")})"""
        sql """CREATE CATALOG ${iceberg} PROPERTIES (${config.get("icebergDlfRestCatalog")})"""

        def databases = sql("SHOW DATABASES FROM ${gateway}").collect { it[0] }
        assertTrue(databases.containsAll(["new_dlf_paimon_db", "test_iceberg_db"]))
        def compare = { String query ->
            def expected = sql(query)
            assertTrue(!expected.isEmpty(), query)
            assertEquals(expected, sql(query.replace(paimon, gateway).replace(iceberg, gateway)), query)
        }
        String users = "${paimon}.new_dlf_paimon_db.user_samples"
        String items = "${iceberg}.test_iceberg_db.test_iceberg_table"
        compare("SELECT * FROM ${users} ORDER BY user_id")
        compare("SELECT * FROM ${items} ORDER BY k1")
        compare("SELECT file_format FROM ${items}\$files ORDER BY file_format")
        sql "REFRESH TABLE ${gateway}.new_dlf_paimon_db.user_samples"
        compare("""SELECT u.user_id, u.age, i.k2 FROM ${users} u
                   JOIN ${items} i ON u.user_id = i.k1 ORDER BY u.user_id""")
    } finally {
        dropCatalogs()
    }
}
