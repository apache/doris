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

suite("test_spm_between_identity", "spm") {
    sql "SET enable_spm_rewrite = true"
    sql "SET enable_spm_fallback = false"
    sql "SET enable_sql_cache = false"
    sql("SHOW BASELINE PLANS").findAll { it[1].toString().contains("spm_between_identity_") }
            .each { row -> sql "DROP BASELINE PLAN ${row[0]}" }
    sql "DROP TABLE IF EXISTS spm_between_identity_t"
    sql "DROP TABLE IF EXISTS spm_between_identity_u"
    sql """CREATE TABLE spm_between_identity_t (k INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """CREATE TABLE spm_between_identity_u (k INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_between_identity_t VALUES (1)"
    sql "INSERT INTO spm_between_identity_u VALUES (2)"

    String bind = "SELECT (SELECT max(k) FROM spm_between_identity_t) BETWEEN " +
            "(SELECT max(k) FROM spm_between_identity_u) AND 10 AS ok"
    String swapped = "SELECT (SELECT max(k) FROM spm_between_identity_u) BETWEEN " +
            "(SELECT max(k) FROM spm_between_identity_t) AND 10 AS ok"
    long id = sql("CREATE GLOBAL BASELINE PLAN '${bind}' WITH '${bind}'")[0][0] as Long
    assertTrue(sql("EXPLAIN ${bind}").toString().contains("SPM baseline hit: id=${id}"))
    order_qt_original bind
    String variant = bind.replace("AND 10", "AND 20")
    assertTrue(sql("EXPLAIN ${variant}").toString().contains("SPM baseline hit: id=${id}"))
    order_qt_literal_variant variant
    assertFalse(sql("EXPLAIN ${swapped}").toString().contains("SPM baseline hit: id=${id}"))
    order_qt_swapped swapped
    sql "SET enable_spm_rewrite = false"
    order_qt_swapped_reference swapped
    sql "SET enable_spm_rewrite = true"
    sql "DROP BASELINE PLAN ${id}"

    // Also retain the common frozen range predicate hit for literal-only variants.
    String range = "SELECT k FROM spm_between_identity_t WHERE k BETWEEN 0 AND 1 ORDER BY k"
    long rangeId = sql("CREATE GLOBAL BASELINE PLAN '${range}' WITH '${range}'")[0][0] as Long
    def stored = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */') FROM __internal_schema.spm_baselines WHERE id = ${rangeId}")[0][0]
    assertTrue(stored.toString() in ["1", "true"])
    String rangeVariant = range.replace("0 AND 1", "1 AND 2")
    assertTrue(sql("EXPLAIN ${rangeVariant}").toString().contains("SPM baseline hit: id=${rangeId}"))
    qt_frozen_range rangeVariant
    sql "DROP BASELINE PLAN ${rangeId}"
}
