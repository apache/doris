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

suite("test_spm_match_identity", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    def hit = { String query, long id ->
        sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},")
    }
    String lambda = 'SELECT array_map((a,b,x,`c, d`)->x,array(1),array(2),array(3),array(4)) AS c'
    String variant = 'SELECT array_map((`a, b`,x,c,d)->x,array(1),array(2),array(3),array(4)) AS c'
    long lambdaId = sql("CREATE SESSION BASELINE PLAN '${lambda}'")[0][0] as Long
    try {
        assertTrue(hit(lambda, lambdaId))
        order_qt_lambda_original lambda
        assertFalse(hit(variant, lambdaId))
        order_qt_lambda_variant variant
    } finally {
        sql "DROP BASELINE PLAN ${lambdaId}"
    }
    sql "DROP TABLE IF EXISTS spm_cte_label_t"
    sql """CREATE TABLE spm_cte_label_t(k INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_cte_label_t VALUES (1), (3)"
    String cteLabel = "WITH c AS (SELECT k + 1 FROM spm_cte_label_t INDEX spm_cte_label_t)" +
        " SELECT c.`k + 1` FROM c"
    long cteId = sql("CREATE SESSION BASELINE PLAN '${cteLabel}'")[0][0] as Long
    try {
        String stored = sql("SHOW BASELINE PLANS WHERE id=${cteId}")[0][4].toString()
        assertTrue(stored.startsWith("/* SPM_FREEZE_V1 */") && !stored.contains("WITH __spm_cte_"), stored)
        assertTrue(stored.contains(" INDEX spm_cte_label_t"), stored)
        assertTrue(hit(cteLabel, cteId))
        order_qt_cte_label_original cteLabel
        test {
            sql cteLabel.replace("SELECT k + 1", "SELECT k + 2")
            exception "Unknown column 'k + 1'"
        }
    } finally {
        sql "DROP BASELINE PLAN ${cteId}"
    }
    // The inlined scan can no longer be identified by the table alone in a self join.
    String ambiguous = "WITH c AS (SELECT k FROM spm_cte_label_t INDEX spm_cte_label_t)" +
        " SELECT c.k FROM c JOIN spm_cte_label_t b ON c.k=b.k WHERE c.k>0"
    test {
        sql 'CREATE SESSION BASELINE PLAN "' + ambiguous + '"'
        exception "SPM cannot freeze baseline"
    }
    assertFalse(sql("EXPLAIN ${ambiguous}").toString().contains("SPM baseline hit:"))
    for (String modifier : ["EXCEPT (`k + 1`)", "REPLACE (0 AS `k + 1`)"]) {
        String consumed = "WITH c AS (SELECT k AS id, k + 1 FROM spm_cte_label_t INDEX spm_cte_label_t)" +
            " SELECT d.id FROM (SELECT * ${modifier} FROM c) d"
        test {
            sql 'CREATE SESSION BASELINE PLAN "' + consumed + '"'
            exception "SPM cannot freeze baseline"
        }
        assertFalse(sql("EXPLAIN ${consumed}").toString().contains("SPM baseline hit:"))
        quickTest("cte_modifier_" + modifier.split(" ")[0].toLowerCase(), consumed, true)
        test {
            sql consumed.replace("id, k + 1", "id, k + 2")
            exception "k + 1"
        }
    }
    sql "DROP TABLE IF EXISTS spm_cte_correlated_t"
    sql """CREATE TABLE spm_cte_correlated_t(k INT) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_cte_correlated_t VALUES (2), (4)"
    String correlated = "SELECT d.id FROM (SELECT k AS id, k + 1 FROM spm_cte_label_t INDEX spm_cte_label_t) d" +
        " WHERE EXISTS (SELECT 1 FROM spm_cte_correlated_t n WHERE n.k = d.`k + 1`)"
    long correlatedId = sql("CREATE SESSION BASELINE PLAN '${correlated}'")[0][0] as Long
    try {
        assertTrue(hit(correlated, correlatedId))
        order_qt_correlated_label_original correlated
        test {
            sql correlated.replace("id, k + 1", "id, k + 2")
            exception "Unknown column 'k + 1'"
        }
    } finally {
        sql "DROP BASELINE PLAN ${correlatedId}"
    }
    def savedNested = sql("SELECT @@global.enable_nested_namespace")[0][0]
    try {
        sql "SET GLOBAL enable_nested_namespace=true"
        sql "SET enable_unicode_name_support=true"
        sql "CREATE DATABASE IF NOT EXISTS spm47_match_a"
        sql 'CREATE DATABASE IF NOT EXISTS `spm47_match_a.b`'
        sql 'DROP TABLE IF EXISTS internal.spm47_match_a.`b.c`'
        sql 'DROP TABLE IF EXISTS internal.`spm47_match_a.b`.c'
        sql """CREATE TABLE internal.spm47_match_a.`b.c` (k INT) DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
        sql """CREATE TABLE internal.`spm47_match_a.b`.c (k INT) DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
        sql 'INSERT INTO internal.spm47_match_a.`b.c` VALUES(1)'
        sql 'INSERT INTO internal.`spm47_match_a.b`.c VALUES(2)'
        String query = 'SELECT l.k-r.k AS d FROM internal.spm47_match_a.`b.c` l CROSS JOIN internal.`spm47_match_a.b`.c r'
        String swapped = 'SELECT l.k-r.k AS d FROM internal.`spm47_match_a.b`.c l CROSS JOIN internal.spm47_match_a.`b.c` r'
        long id = sql("CREATE SESSION BASELINE PLAN '${query}'")[0][0] as Long
        try {
            assertTrue(hit(query, id))
            order_qt_qualified_original query
            assertFalse(hit(swapped, id))
            order_qt_qualified_swapped swapped
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
        sql 'DROP TABLE IF EXISTS `spm50 a b OFFSET ?`'
        sql 'DROP TABLE IF EXISTS `spm50 a b`'
        sql """CREATE TABLE `spm50 a b OFFSET ?` (k INT) DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
        sql """CREATE TABLE `spm50 a b` (k INT) DUPLICATE KEY(k)
            DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
        sql 'INSERT INTO `spm50 a b OFFSET ?` VALUES(1)'
        sql 'INSERT INTO `spm50 a b` VALUES(2)'
        String offsetName = 'SELECT l.k-r.k AS d FROM `spm50 a b OFFSET ?` l CROSS JOIN `spm50 a b` r'
        String offsetSwapped = 'SELECT l.k-r.k AS d FROM `spm50 a b` l CROSS JOIN `spm50 a b OFFSET ?` r'
        long offsetId = sql("CREATE SESSION BASELINE PLAN '${offsetName}'")[0][0] as Long
        try {
            assertTrue(hit(offsetName, offsetId))
            order_qt_offset_name_original offsetName
            assertFalse(hit(offsetSwapped, offsetId))
            order_qt_offset_name_swapped offsetSwapped
        } finally {
            sql "DROP BASELINE PLAN ${offsetId}"
        }
        sql "SET disable_join_reorder=true"
        sql "SET enable_spm_rewrite=false"
        order_qt_right_anti_mark """SELECT r.k,m FROM internal.spm47_match_a.`b.c` l
            RIGHT ANTI MARK JOIN internal.`spm47_match_a.b`.c r MARK_SLOT m ON l.k=r.k"""
        test {
            sql """SELECT r.k,m FROM internal.spm47_match_a.`b.c` l
                RIGHT ANTI MARK JOIN [shuffle] internal.`spm47_match_a.b`.c r MARK_SLOT m ON l.k=r.k"""
            exception "RIGHT ANTI MARK JOIN does not support distribution hints"
        }
    } finally {
        sql "SET GLOBAL enable_nested_namespace=${savedNested}"
    }
}
