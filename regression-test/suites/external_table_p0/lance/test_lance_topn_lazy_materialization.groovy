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

suite("test_lance_topn_lazy_materialization", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable Lance TopN test because the Iceberg MinIO environment is disabled.")
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalogName = "test_lance_topn_lazy_materialization"
    String tableName = "${catalogName}.doris.vs_ivf_pq_f32"

    sql "DROP CATALOG IF EXISTS `${catalogName}`"
    sql """
        CREATE CATALOG `${catalogName}` PROPERTIES (
            "type" = "lance",
            "lance.catalog.type" = "filesystem",
            "warehouse" = "s3://warehouse/lance",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.region" = "us-east-1",
            "use_path_style" = "true"
        )
    """
    sql "SET enable_file_scanner_v2 = true"
    // The same SQL is executed with two different materialization settings below. Disable
    // both caches so the second execution cannot reuse the first execution's result.
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"

    // OFFSET skips 510. The surviving rows 512, 514 and 516 span both fragments.
    String query = """
        SELECT row_id, label, embedding
        FROM ${tableName}
        WHERE category = 'odd' AND row_id >= 510
        ORDER BY row_id
        LIMIT 3 OFFSET 1
    """
    sql "SET topn_lazy_materialization_threshold = 1024"
    explain {
        sql "verbose ${query}"
        check { plan ->
            assertTrue(plan.contains("VMaterializeNode"))
            assertTrue(plan.contains("__DORIS_GLOBAL_ROWID_COL__vs_ivf_pq_f32"))
            String deferred = plan.readLines().find { it.contains("column_descs_lists") }
            assertTrue(deferred != null && deferred.contains("embedding") && deferred.contains("label"))
            assertFalse(deferred.contains("row_id"))
            assertFalse(deferred.contains("category"))
            return true
        }
    }
    qt_lazy "${query}"

    // A TopN without any deferred output should not introduce a fetch.
    explain {
        sql "verbose SELECT row_id FROM ${tableName} ORDER BY row_id LIMIT 3"
        notContains "VMaterializeNode"
    }

    sql "SET topn_lazy_materialization_threshold = 2"
    explain {
        sql "verbose ${query}"
        notContains "VMaterializeNode"
    }
    qt_eager "${query}"
}
