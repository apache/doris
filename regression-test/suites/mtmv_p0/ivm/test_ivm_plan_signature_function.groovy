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

suite("test_ivm_plan_signature_function") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"

    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_single_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_join_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_loj_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_union_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_agg_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_full_keys_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_dup_detail_mv"
    sql "DROP MATERIALIZED VIEW IF EXISTS ivm_sig_regular_mv"
    sql "DROP TABLE IF EXISTS ivm_sig_t1"
    sql "DROP TABLE IF EXISTS ivm_sig_t2"
    sql "DROP TABLE IF EXISTS ivm_sig_dup_src"

    sql """
        CREATE TABLE ivm_sig_t1 (
            id INT NOT NULL,
            k2 INT NOT NULL,
            v INT
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    sql """
        CREATE TABLE ivm_sig_t2 (
            k1 INT NOT NULL,
            k2 VARCHAR(32) NOT NULL,
            v INT
        )
        UNIQUE KEY(k1, k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    sql """
        CREATE TABLE ivm_sig_dup_src (
            id INT NOT NULL,
            v INT
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'changelog.enable' = 'true'
        )
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_single_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT id, v FROM ivm_sig_t1 WHERE v > 0
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_join_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT a.id, b.k2, a.v + b.v AS total_v
        FROM ivm_sig_t1 a
        INNER JOIN ivm_sig_t2 b ON a.id = b.k1
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_loj_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT a.id, b.k2, b.v
        FROM ivm_sig_t1 a
        LEFT OUTER JOIN ivm_sig_t2 b ON a.id = b.k1
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_union_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT id, v FROM ivm_sig_t1
        UNION ALL
        SELECT k1 AS id, v FROM ivm_sig_t2
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_agg_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT a.id + a.k2 AS grp_key, b.k2, COUNT(*) AS cnt, SUM(a.v) AS sum_v
        FROM ivm_sig_t1 a
        INNER JOIN ivm_sig_t2 b ON a.id = b.k1
        GROUP BY a.id + a.k2, b.k2
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_full_keys_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'ivm_use_full_keys' = 'true'
        )
        AS
        SELECT a.v AS v1, b.v AS v2
        FROM ivm_sig_t1 a
        INNER JOIN ivm_sig_t2 b ON a.id = b.k1
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_dup_detail_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT id, v FROM ivm_sig_dup_src
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_sig_regular_mv
        BUILD DEFERRED REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS
        SELECT id, v FROM ivm_sig_t1
    """

    qt_sig_single "SELECT ivm_plan_signature('ivm_sig_single_mv')"
    qt_sig_single_with_db "SELECT ivm_plan_signature('${context.dbName}.ivm_sig_single_mv')"
    qt_sig_single_with_catalog_db "SELECT ivm_plan_signature('internal.${context.dbName}.ivm_sig_single_mv')"
    qt_sig_single_with_backticks "SELECT ivm_plan_signature('`${context.dbName}`.`ivm_sig_single_mv`')"
    qt_sig_join "SELECT ivm_plan_signature('ivm_sig_join_mv')"
    qt_sig_loj "SELECT ivm_plan_signature('ivm_sig_loj_mv')"
    qt_sig_union "SELECT ivm_plan_signature('ivm_sig_union_mv')"
    qt_sig_agg "SELECT ivm_plan_signature('ivm_sig_agg_mv')"
    qt_sig_full_keys "SELECT ivm_plan_signature('ivm_sig_full_keys_mv')"
    qt_sig_dup_detail "SELECT ivm_plan_signature('ivm_sig_dup_detail_mv')"
    qt_sig_null_arg "SELECT ivm_plan_signature(NULL)"

    test {
        sql "SELECT ivm_plan_signature('ivm_sig_regular_mv')"
        exception "not an IVM materialized view"
    }

    test {
        sql "SELECT ivm_plan_signature('external_ctl.${context.dbName}.ivm_sig_single_mv')"
        exception "Unsupported catalog"
    }

    test {
        sql "SELECT ivm_plan_signature(k2) FROM ivm_sig_t2"
        exception "constant string argument"
    }
}
