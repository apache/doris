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


// Fixtures: create_preinstalled_scripts/paimon/run16.sql. Compare against ordinary
// binary columns in independent tables; this suite needs no handwritten golden file.
suite("test_paimon_blob_pk", "p0,external,doris,external_docker,external_docker_doris") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        logger.info("disable paimon test")
        return
    }
    String endpoint = "http://${context.config.otherConfigs.get('externalEnvIp')}:" +
            context.config.otherConfigs.get('iceberg_minio_port')
    sql "drop catalog if exists test_paimon_blob_pk"
    sql """create catalog test_paimon_blob_pk properties (
        'type' = 'paimon', 'paimon.catalog.type' = 'filesystem',
        'warehouse' = 's3://warehouse/wh', 's3.endpoint' = '${endpoint}',
        's3.access_key' = 'admin', 's3.secret_key' = 'password',
        's3.region' = 'us-east-1', 's3.path.style.access' = 'true'
    )"""
    sql "use test_paimon_blob_pk.test_paimon_spark_blob_pk"
    sql "set enable_file_scanner_v2 = true"
    sql "set enable_paimon_rust_reader = false"

    def collectionQuery = { String relation, boolean blob ->
        String payload = blob ? "fl_get_binary(x)" : "x"
        String mapValues = ["empty", "nil", "raw"].collect { key ->
            String value = blob ? "fl_get_binary(assets['${key}'])" : "assets['${key}']"
            "hex(cast(${value} as string))"
        }.join(", ")
        """select id, note, to_json(array_map(x -> hex(cast(${payload} as string)), gallery)),
                  to_json(array_sort(map_keys(assets))), ${mapValues}
           from ${relation} order by id"""
    }
    for (boolean forceJni : [false, true]) {
        sql "set force_jni_scanner = ${forceJni}"
        sql "set paimon_blob_max_size = 10485760"
        // Compaction makes the PK scalar and collection tables eligible for native reads.
        // The overlapping uncompacted scalar versions must retain the SDK merge path.
        for (String table : ["blob_pk_scalar", "blob_pk_collections", "blob_pk_merge"]) {
            String columns = table == "blob_pk_collections" ? "gallery, assets" : "image"
            explain {
                sql "select id, ${columns} from ${table}"
                check { plan ->
                    def matcher = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
                    assertTrue(matcher.find(), "Missing Paimon split counters: ${plan}")
                    int nativeSplits = matcher.group(1).toInteger()
                    int totalSplits = matcher.group(2).toInteger()
                    return totalSplits > 0 && (forceJni || table == "blob_pk_merge"
                            ? nativeSplits == 0 : nativeSplits == totalSplits)
                }
            }
        }
        for (String table : ["blob_pk_scalar", "blob_pk_merge"]) {
            check_sqls_result_equal("""
                select id, note, hex(cast(fl_get_binary(image) as string))
                from ${table} order by id
            """, "select id, note, hex(cast(image as string)) from blob_expected_scalar order by id")
        }
        check_sqls_result_equal(collectionQuery("blob_pk_collections", true),
                collectionQuery("blob_expected_collections", false))
        check_sqls_result_equal(collectionQuery("blob_append_collections", true),
                collectionQuery("blob_expected_append_collections", false))
        check_sqls_result_equal("""
            select id, element_at(image, 'size'), fl_get_binary(image) is null
            from blob_pk_scalar@options('blob-as-descriptor'='true') order by id
        """, "select id, length(image), true from blob_expected_scalar order by id")

        // Force partial/final aggregation so FILE references pass through aggregate-state
        // serialization and an Exchange before the consumer calls fl_get_binary.
        String collected = """
            select /*+ SET_VAR(agg_phase=2, enable_bucketed_hash_agg=false) */
                   bucket, hex(cast(fl_get_binary(item) as string))
            from (select id % 2 as bucket, collect_list(image) as images
                  from blob_pk_scalar group by id % 2) t
            lateral view explode(images) exploded as item order by bucket, 2
        """
        explain {
            sql collected
            contains "update serialize"
            contains "merge finalize"
        }
        check_sqls_result_equal(collected, """
            select id % 2, hex(cast(image as string)) from blob_expected_scalar
            where image is not null order by 1, 2
        """)
        if (!forceJni) {
            sql "set paimon_blob_max_size = 1"
            // Returning a reference must not trigger the payload limit.
            check_sqls_result_equal("""
                select id, image is null, element_at(image, 'inline') is null
                from blob_pk_scalar order by id
            """, "select id, image is null, true from blob_expected_scalar order by id")
            test {
                sql "select fl_get_binary(image) from blob_pk_scalar where id = 1"
                exception "paimon_blob_max_size=1"
            }
        }
        sql "set paimon_blob_max_size = 1"
        for (String table : ["blob_pk_collections", "blob_append_collections"]) {
            for (String column : ["gallery", "assets"]) {
                // A collection-only JNI projection must enforce the per-element limit.
                test {
                    sql "select ${column} from ${table} where id = 3" +
                            (forceJni || table == "blob_append_collections" ? "" :
                            " and length(fl_get_binary(" +
                                    (column == "gallery" ? "gallery[1]" : "assets['raw']") + ")) > 0")
                    exception "paimon_blob_max_size=1"
                }
            }
            check_sqls_result_equal("""
                select id, to_json(array_map(x -> fl_get_binary(x) is null, gallery))
                from ${table}@options('blob-as-descriptor'='true') order by id
            """, """
                select id, to_json(array_map(x -> true, gallery))
                from ${table}@options('blob-as-descriptor'='true') order by id
            """)
        }
    }
}
