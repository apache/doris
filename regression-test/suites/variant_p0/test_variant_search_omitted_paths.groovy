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

suite("test_variant_search_omitted_paths", "p0") {
    // V2 can mistake a TEXT leaf for a doc snapshot. V3 can embed it under the
    // root instead of recording it in the external path index.
    [V2: "__DORIS_VARIANT_DOC_VALUE__b0", V3: "__DORIS_VARIANT_SPARSE__"].each { format, leaf ->
        def tbl = "test_variant_search_omitted_paths_${format}"
        sql "DROP TABLE IF EXISTS ${tbl}"
        sql """CREATE TABLE ${tbl} (
            id INT, v VARIANT<'label_*':TEXT, PROPERTIES(
                "variant_max_subcolumns_count"="1", "variant_max_sparse_column_statistics_size"="1",
                "variant_doc_hash_shard_count"="2", "variant_enable_doc_mode"="false",
                "variant_doc_materialization_min_rows"="0", "variant_enable_nested_group"="false")>,
            INDEX idx(v) USING INVERTED PROPERTIES("field_pattern"="label_*","parser"="english")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "storage_format"="${format}", "inverted_index_storage_format"="V3")"""
        sql """INSERT INTO ${tbl} VALUES
            (1, parse_to_variant('{"hot":1,"b":1,"c":2,"label_Key":{"${leaf}":"hit"}}')),
            (2, parse_to_variant('{"hot":1}'))"""

        def checkUnavailable = { ->
            ["v.label_Key:hit", "NOT v.label_Key:hit"].each { dsl ->
                test {
                    sql """SELECT id FROM ${tbl} WHERE SEARCH('${dsl}')"""
                    exception "SEARCH index unavailable for Variant field 'v.label_Key'"
                }
            }
        }
        checkUnavailable()
        // An unrelated missing field can still use the absence proof.
        qt_missing """SELECT id FROM ${tbl} WHERE SEARCH('NOT v.label_missing:hit') ORDER BY id"""

        // SipHash64(path) % 2 is 1 for both aaa_noise and label_Key.leaf/slash3.
        // Only the first is recorded, so the reader must check physical keys in bucket 1.
        sql "TRUNCATE TABLE ${tbl}"
        sql """INSERT INTO ${tbl} VALUES
            (3, parse_to_variant('{"hot":1,"aaa_noise":1}')),
            (4, parse_to_variant('{"hot":1,"label_Key":{"leaf/slash3":"hit"}}'))"""
        checkUnavailable()
    }

    // A V3 TEXT child can share the physical bucket prefix without being a MAP.
    sql "DROP TABLE IF EXISTS test_variant_search_bucket_prefix"
    sql """CREATE TABLE test_variant_search_bucket_prefix (
        id INT, v VARIANT<'__DORIS_VARIANT_SPARSE__*':TEXT, PROPERTIES(
            "variant_max_subcolumns_count"="1", "variant_max_sparse_column_statistics_size"="1",
            "variant_doc_hash_shard_count"="2", "variant_enable_doc_mode"="false",
            "variant_doc_materialization_min_rows"="0", "variant_enable_nested_group"="false")>,
        INDEX idx(v) USING INVERTED PROPERTIES("field_pattern"="__DORIS_VARIANT_SPARSE__*","parser"="english")
    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num"="1", "storage_format"="V3", "inverted_index_storage_format"="V3")"""
    // Only the MAP type check can distinguish the exact numeric suffix.
    ["b0_extra", "b0"].each { leaf ->
        sql "TRUNCATE TABLE test_variant_search_bucket_prefix"
        sql """INSERT INTO test_variant_search_bucket_prefix VALUES
            (1, parse_to_variant('{"hot":1,"b":1,"c":2,"__DORIS_VARIANT_SPARSE__":{"${leaf}":"hit"}}')),
            (2, parse_to_variant('{"hot":1}'))"""
        ["v.__DORIS_VARIANT_SPARSE__:hit", "NOT v.__DORIS_VARIANT_SPARSE__:hit"].each { dsl ->
            test {
                sql """SELECT id FROM test_variant_search_bucket_prefix WHERE SEARCH('${dsl}')"""
                exception "SEARCH index unavailable for Variant field 'v.__DORIS_VARIANT_SPARSE__'"
            }
        }
    }
}
