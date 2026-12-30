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

import org.apache.doris.regression.action.ProfileAction

// Use separately provisioned catalogs. The same fixture can live behind a native or delegated catalog.
suite("test_iceberg_catalog_read_contract", "p2,external,iceberg") {
    String configured = getConf("icebergReadCatalogs")
    if (!configured?.trim()) {
        logger.info("SKIP live Iceberg read contracts (icebergReadCatalogs is unset)")
        return
    }
    def identifier = { String key ->
        String value = requireConf(key)
        assertTrue(value ==~ /[a-zA-Z_][a-zA-Z_0-9]*/, "Expected a simple identifier for ${key}")
        value
    }
    String database = identifier("icebergReadNamespace")
    def profiles = new ProfileAction(context)
    sql "set enable_profile=true"
    sql "set enable_sql_cache=false"
    sql "set enable_hive_sql_cache=false"
    sql "set num_files_in_batch_mode=1"
    def backends = configured.split(",", -1).collect { it.trim() }
    assertTrue(backends.every { it in ["hms", "hadoop", "glue", "dlf", "jdbc", "s3tables", "rest", "hive"] })
    def checkBackend = { String catalog, String backend ->
        def properties = sql("show catalog ${catalog}").collectEntries {
            [(it[0].toString().toLowerCase()): it[1]]
        }
        if (backend == "hive") {
            assertTrue("hms".equalsIgnoreCase(properties["type"]))
        } else {
            assertTrue(backend.equalsIgnoreCase(properties["iceberg.catalog.type"]))
        }
    }
    def checkReads = { String backend, String catalog ->
        checkBackend(catalog, backend)
        String table = "${catalog}.${database}.read_contract"
        def deniedRead = {
            if (backend in ["rest", "s3tables"]) {
                String restricted = identifier("icebergDenied_${backend}")
                assertTrue(restricted != catalog)
                checkBackend(restricted, backend)
                test {
                    sql "select payload from ${restricted}.${database}.read_contract order by rid"
                    exception requireConf("icebergDeniedMessage_${backend}")
                }
            }
        }
        deniedRead()
        assertTrue(sql("show databases from ${catalog}").any { it[0] == database })
        assertTrue(sql("show tables from ${catalog}.${database}").any { it[0] == "read_contract" })
        sql "refresh table ${table}"
        def snapshots = sql("select snapshot_id from ${table}\$snapshots where parent_id is null")
        assertEquals(1, snapshots.size())
        def original = snapshots[0][0]
        assertTrue(sql("select content from ${table}\$files where content=1").size() > 0)
        assertEquals(1L, sql("select count(*) from ${table}\$position_deletes")[0][0] as long)
        for (String batch : ["false", "true"]) {
            sql "set enable_external_table_batch_mode=${batch}"
            assertEquals([[13], [null]], sql("select q from ${table} order by rid"))
            assertEquals([[7, 13], [8, null]], sql("select p, q from ${table} order by rid"))
            assertEquals([[13, 7], [null, 8]], sql("select q, p from ${table} order by rid"))
            assertEquals([[1]], sql("select rid from ${table} where q=13"))
            assertEquals([[2]], sql("select rid from ${table} where q is null"))
            assertEquals(2L, sql("select count(*) from ${table}")[0][0] as long)
            assertEquals([[1], [2], [3]], sql("select rid from ${table} for version as of ${original} order by rid"))
            String token = "live_${backend}_${UUID.randomUUID().toString().replace('-', '')}"
            assertEquals([[2, 82]], sql("select rid as ${token}, payload from ${table} order by rid desc limit 1"))
            String profile = profiles.getProfileBySql(token, ["PerScannerRowsRead"])
            assertTrue((profile =~ /PerScannerRowsRead[^\n]*[1-9]/).find(), "Expected a physical scan for ${backend}")
            // The restricted reader must still fail after another identity has populated catalog and file caches.
            deniedRead()
            assertEquals([[1, 71], [2, 82]], sql("select rid, payload from ${table} order by rid"))
        }
    }
    backends.each { backend ->
        if (backend == "rest") {
            // SHOW masks credential settings. Request vending explicitly on a fresh test catalog.
            String catalog = "read_vended_" + UUID.randomUUID().toString().replace("-", "")
            String properties = requireConf("icebergReadRestProperties")
            // The suite SQL helper logs its input, including any REST authentication properties.
            context.getConnection().createStatement().withCloseable { statement ->
                try {
                    statement.execute("""create catalog ${catalog} properties (
                        'type'='iceberg', 'iceberg.catalog.type'='rest',
                        'iceberg.rest.vended-credentials-enabled'='true', ${properties})""")
                } catch (java.sql.SQLException failure) {
                    throw new IllegalStateException("REST catalog creation failed, SQL state ${failure.getSQLState()}, "
                            + "code ${failure.errorCode}")
                }
            }
            try {
                checkReads(backend, catalog)
            } finally {
                sql "drop catalog ${catalog}"
            }
        } else {
            checkReads(backend, identifier("icebergRead_${backend}"))
        }
    }
}
