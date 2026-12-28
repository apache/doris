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

suite("test_paimon_native_topn", "p0,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def endpoint = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS paimon_native_topn"
    sql """CREATE CATALOG paimon_native_topn PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'fs.s3.support'='true',
        'warehouse'='s3://warehouse/wh', 's3.endpoint'='http://${endpoint}:${port}',
        's3.access_key'='admin', 's3.secret_key'='password',
        's3.region'='us-east-1', 'use_path_style'='true')"""
    sql "SWITCH paimon_native_topn"
    sql "CREATE DATABASE IF NOT EXISTS paimon_native_topn_db"
    sql "USE paimon_native_topn_db"

    sql "DROP TABLE IF EXISTS append_orc"
    sql """CREATE TABLE append_orc (id INT, payload STRING, flag INT) ENGINE=paimon
           PROPERTIES ('bucket'='-1', 'file.format'='orc')"""
    sql "INSERT INTO append_orc VALUES (1,'a',1),(2,'b',0),(3,'c',1),(4,'d',1)"
    String appendQuery = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                            id, payload FROM append_orc WHERE flag=1 ORDER BY id LIMIT 2 OFFSET 1"""
    explain {
        sql appendQuery
        contains "VMaterializeNode"
        contains "row_ids: [__DORIS_GLOBAL_ROWID_COL__append_orc]"
    }
    qt_append_orc appendQuery
    // A hidden column in the scan schema must not veto the rewrite unless the query reads it.
    explain {
        sql """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                      id, payload, __paimon_row_index FROM append_orc ORDER BY id LIMIT 2"""
        notContains "VMaterializeNode"
    }

    // Fetch the same field ID from files written under two different column names.
    sql "ALTER TABLE append_orc RENAME COLUMN payload renamed_payload"
    sql "INSERT INTO append_orc VALUES (5,'e',1)"
    String renamed = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                        id, renamed_payload FROM append_orc ORDER BY id DESC LIMIT 3"""
    explain {
        sql "verbose ${renamed}"
        contains "column_descs_lists[[`renamed_payload`"
        contains "row_ids: [__DORIS_GLOBAL_ROWID_COL__append_orc]"
    }
    qt_renamed_payload renamed
    check_sqls_result_equal(renamed, renamed.replace("threshold=1024", "threshold=0"))

    sql "DROP TABLE IF EXISTS pk_dv"
    sql """CREATE TABLE pk_dv (id INT NOT NULL, payload STRING, flag INT) ENGINE=paimon
           PROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
                       'deletion-vectors.enabled'='true')"""
    sql "INSERT INTO pk_dv VALUES (1,'a',1),(2,'b',1),(3,'c',0),(4,'d',1),(5,'e',1)"
    sql "DELETE FROM pk_dv WHERE id=2"
    qt_delete_vector """SELECT SUM(row_count) FROM `pk_dv\$table_indexes`
                        WHERE index_type='DELETION_VECTORS'"""
    // Physical positions 1 and 2 are excluded by the DV and filter. OFFSET then skips position 0.
    String ranked = "id, payload FROM pk_dv WHERE flag=1 ORDER BY id LIMIT 2 OFFSET 1"
    String lazy = "SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */ ${ranked}"
    String eager = "SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=0) */ ${ranked}"
    String jni = "SELECT /*+ SET_VAR(force_jni_scanner=true, topn_lazy_materialization_threshold=1024) */ ${ranked}"
    explain {
        sql lazy
        contains "paimonNativeReadSplits=1/1"
        contains "VMaterializeNode"
        contains "row_ids: [__DORIS_GLOBAL_ROWID_COL__pk_dv]"
    }
    explain {
        sql eager
        notContains "VMaterializeNode"
    }
    explain {
        sql jni
        notContains "VMaterializeNode"
    }
    qt_pk_dv lazy
    check_sqls_result_equal(lazy, eager)
    check_sqls_result_equal(lazy, jni)

    sql "DROP TABLE IF EXISTS pk_part"
    sql """CREATE TABLE pk_part (pt INT NOT NULL, id INT NOT NULL, payload STRING) ENGINE=paimon
           PARTITION BY (pt) ()
           PROPERTIES ('primary-key'='pt,id', 'bucket'='1', 'file.format'='parquet', 'write-only'='true')"""
    sql "INSERT INTO pk_part VALUES (1,1,'a'),(1,3,'c'),(2,2,'b'),(2,4,'d')"
    sql "INSERT INTO pk_part VALUES (2,2,'B')"
    // Only pt=2 needs merging. A predicate directly on the scan can make pt=1 eligible.
    String raw = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                    id, payload FROM pk_part WHERE pt=1 ORDER BY id LIMIT 2"""
    explain {
        sql raw
        contains "paimonNativeReadSplits=1/1"
        contains "row_ids: [__DORIS_GLOBAL_ROWID_COL__pk_part]"
    }
    qt_raw_partition raw
    // NOT(EQ) must prune the merge partition just like the equivalent equality above.
    String excludingMerge = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                               id, payload FROM pk_part WHERE pt != 2 ORDER BY id LIMIT 2"""
    explain {
        sql excludingMerge
        contains "paimonNativeReadSplits=1/1"
        contains "row_ids: [__DORIS_GLOBAL_ROWID_COL__pk_part]"
    }
    check_sqls_result_equal(excludingMerge, raw)
    explain {
        sql """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                      id, payload FROM pk_part WHERE pt=2 ORDER BY id LIMIT 2"""
        contains "paimonNativeReadSplits=0/1"
        notContains "VMaterializeNode"
    }
    // Read the partition value as a deferred column from the all-native first snapshot.
    String partitionValue = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                               id, pt, payload FROM pk_part FOR VERSION AS OF 1 ORDER BY id LIMIT 3"""
    explain {
        sql "verbose ${partitionValue}"
        check { plan ->
            assertTrue(plan.contains("row_ids: [__DORIS_GLOBAL_ROWID_COL__pk_part]"))
            String deferred = plan.readLines().find { it.contains("column_descs_lists") }
            assertTrue(deferred != null && deferred.contains("`pt`") && deferred.contains("`payload`"))
        }
    }
    qt_partition_value partitionValue

    // Only the historical side can defer its payload. The latest side must see the update in pt=2.
    String snapshots = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                          a.id, a.payload, b.payload
                          FROM (SELECT id, payload FROM pk_part FOR VERSION AS OF 1) a
                          JOIN pk_part b ON a.id=b.id ORDER BY a.id LIMIT 3"""
    explain {
        sql snapshots
        contains "row_ids: [__DORIS_GLOBAL_ROWID_COL__pk_part]"
    }
    qt_snapshot_join snapshots
    check_sqls_result_equal(snapshots, snapshots.replace("threshold=1024", "threshold=0"))

    // Data evolution can place columns in different files even without a global index.
    sql "DROP TABLE IF EXISTS evolution_no_index"
    sql """CREATE TABLE evolution_no_index (id INT, payload STRING) ENGINE=paimon
           PROPERTIES ('bucket'='-1', 'file.format'='parquet', 'row-tracking.enabled'='true',
                       'data-evolution.enabled'='true', 'global-index.enabled'='false')"""
    sql "INSERT INTO evolution_no_index VALUES (1,'a'),(3,'c')"
    String evolution = """SELECT /*+ SET_VAR(force_jni_scanner=false, topn_lazy_materialization_threshold=1024) */
                          id, payload FROM evolution_no_index ORDER BY id LIMIT 2"""
    explain {
        sql evolution
        contains "paimonNativeReadSplits=1/1"
        notContains "VMaterializeNode"
    }
    qt_evolution_no_index evolution
}
