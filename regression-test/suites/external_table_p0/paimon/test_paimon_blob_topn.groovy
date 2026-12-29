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

// Spark fixtures in paimon/run15.sql and run16.sql.
suite("test_paimon_blob_topn", "p0,external,doris,external_docker,external_docker_doris") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def endpoint = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS paimon_blob_topn"
    sql """CREATE CATALOG paimon_blob_topn PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem',
        'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${endpoint}:${port}',
        's3.access_key'='admin', 's3.secret_key'='password',
        's3.region'='us-east-1', 's3.path.style.access'='true')"""
    sql "USE paimon_blob_topn.test_paimon_spark_blob"
    sql "SET enable_file_scanner_v2 = true"
    sql "SET force_jni_scanner = false"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"

    // Keep FL_GET_BINARY above the shared TopN so the scan can defer the FILE slots.
    // The selected positions span several packs and include NULL and empty payloads.
    String packs = """
        WITH picked AS (
            SELECT id, image, thumbnail FROM blob_rollover
            WHERE id IN (0, 1, 2, 1030, 2040, 4095, 4096)
            ORDER BY id DESC LIMIT 6 OFFSET 1
        )
        SELECT a.id, HEX(CAST(FL_GET_BINARY(a.image) AS STRING)),
               HEX(CAST(FL_GET_BINARY(b.thumbnail) AS STRING))
        FROM picked a JOIN picked b ON a.id = b.id ORDER BY a.id DESC
    """
    String descriptor = """
        WITH picked AS (
            SELECT id, image FROM blob_descriptor_default ORDER BY id DESC LIMIT 2
        )
        SELECT HEX(CAST(FL_GET_BINARY(a.image) AS STRING)), a.id
        FROM picked a JOIN picked b ON a.id = b.id ORDER BY a.id DESC
    """
    String pk = """
        WITH picked AS (
            SELECT id, image FROM test_paimon_spark_blob_pk.blob_pk_scalar ORDER BY id LIMIT 4
        )
        SELECT HEX(CAST(FL_GET_BINARY(a.image) AS STRING)), a.id
        FROM picked a JOIN picked b ON a.id = b.id ORDER BY a.id
    """
    // Both scans initially project only id. Reusing either range for the other drops one BLOB mapping.
    String aliases = """
        WITH a AS (SELECT id, image FROM blob_rollover ORDER BY id LIMIT 3),
             b AS (SELECT id, thumbnail FROM blob_rollover ORDER BY id LIMIT 3)
        SELECT a.id, a.image, b.thumbnail FROM a JOIN b ON a.id = b.id ORDER BY a.id
    """
    def checkDeferred = { String query, String table, List columns ->
        explain {
            sql "verbose ${query}"
            check { plan ->
                assertTrue(plan.contains("VMaterializeNode"))
                assertTrue(plan.contains("__DORIS_GLOBAL_ROWID_COL__${table}"))
                String deferred = plan.readLines().find { it.contains("column_descs_lists") }
                assertTrue(deferred != null && !deferred.contains("`id`"))
                columns.each { name -> assertTrue(deferred.contains("`${name}` FILE")) }
                return true
            }
        }
    }
    sql "SET topn_lazy_materialization_threshold = 1024"
    checkDeferred(packs, "blob_rollover", ["image", "thumbnail"])
    qt_packs_lazy packs
    checkDeferred(descriptor, "blob_descriptor_default", ["image"])
    qt_descriptor_lazy descriptor
    checkDeferred(pk, "blob_pk_scalar", ["image"])
    qt_pk_lazy pk
    sql "SET enable_external_scan_task_reuse = true"
    explain {
        sql "verbose ${aliases}"
        check { plan ->
            def deferred = plan.readLines().findAll { it.contains("column_descs_lists") }
            assertEquals(2, deferred.size())
            assertTrue(deferred.any { it.contains("`image` FILE") })
            assertTrue(deferred.any { it.contains("`thumbnail` FILE") })
            return true
        }
    }
    qt_aliases_lazy aliases
    // Neither an ORC anchor nor a PK merge supplies a native BLOB row position.
    explain {
        sql "SELECT id, image FROM blob_orc_fallback ORDER BY id LIMIT 2"
        notContains "VMaterializeNode"
    }
    explain {
        sql "SELECT id, image FROM test_paimon_spark_blob_pk.blob_pk_merge ORDER BY id LIMIT 2"
        notContains "VMaterializeNode"
    }
    // Only row 13 exceeds the inline limit. Ascending TopN must never read that payload.
    sql "SET paimon_blob_max_size = 8"
    String bounded = "SELECT id, image FROM blob_size_limit ORDER BY id LIMIT 4"
    checkDeferred(bounded, "blob_size_limit", ["image"])
    qt_bounded bounded
    test {
        sql "SELECT id, image FROM blob_size_limit ORDER BY id DESC LIMIT 4"
        exception "9 bytes exceeds paimon_blob_max_size=8 bytes"
    }
    sql "SET topn_lazy_materialization_threshold = 0"
    test {
        sql bounded
        exception "9 bytes exceeds paimon_blob_max_size=8 bytes"
    }
    sql "SET paimon_blob_max_size = DEFAULT"
    [packs, descriptor, pk, aliases].each { query ->
        explain {
            sql "verbose ${query}"
            notContains "VMaterializeNode"
        }
    }
    qt_packs_eager packs
    qt_descriptor_eager descriptor
    qt_pk_eager pk
    qt_aliases_eager aliases
}
