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

import org.apache.doris.regression.util.JdbcUtils

suite("test_spm_v1_extended_coverage", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_sql_cache=false"
    sql "SET enable_strict_cast=false"
    sql "DROP TABLE IF EXISTS spm_v1_extended"
    sql """CREATE TABLE spm_v1_extended(k INT,g INT,s VARCHAR(20),dt DATE)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_v1_extended VALUES
        (1,1,'alpha','2000-01-01'),(2,1,'bravo','2000-01-02'),(3,2,'charlie','2000-01-03')"""

    def capture = { String query ->
        def id = sql('CREATE SESSION BASELINE PLAN "' + query + '"')[0][0]
        def row = sql("SHOW BASELINE PLANS WHERE scope='SESSION'").find { it[0].toString() == id.toString() }
        assertNotNull(row)
        assertTrue(row[4].toString().startsWith("/* SPM_FREEZE_V1 */"), row[4].toString())
        return [id, row[4].toString()]
    }
    def hit = { String query, def id ->
        assertTrue(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    def miss = { String query, def id ->
        assertFalse(sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
    }
    def sameResult = { String query ->
        def (replayRows, replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        try {
            def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
            assertEquals(nativeRows, replayRows)
            assertEquals(nativeMeta.getColumnCount(), replayMeta.getColumnCount())
            for (int c = 1; c <= nativeMeta.getColumnCount(); c++) {
                assertEquals(nativeMeta.getColumnTypeName(c), replayMeta.getColumnTypeName(c))
                assertEquals(nativeMeta.getPrecision(c), replayMeta.getPrecision(c))
                assertEquals(nativeMeta.getScale(c), replayMeta.getScale(c))
                assertEquals(nativeMeta.getColumnLabel(c), replayMeta.getColumnLabel(c))
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    }

    String bind = "SELECT k,dt-INTERVAL '90' DAY AS v FROM spm_v1_extended ORDER BY k"
    def (id, frozen) = capture(bind)
    try {
        assertTrue(frozen.contains("_spm_const_var(1, 'INT')"), frozen)
        for (String value : ["91", "091", "+91", " 91 ", "91.0"]) {
            String caller = bind.replace("'90'", "'${value}'")
            hit(caller, id)
            sameResult(caller)
        }
        qt_interval bind.replace("'90'", "'91'")
        for (String value : ["91.5", "abc", "2147483648", "9e1"]) {
            String caller = bind.replace("'90'", "'${value}'")
            miss(caller, id)
            sameResult(caller)
        }
        miss(bind.replace("'90'", "91"), id)
        qt_fractional_interval bind.replace("'90'", "'91.5'")
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    // DATE(string) chooses a DATETIME input signature (TPC-H Q20).
    bind = "SELECT k FROM spm_v1_extended WHERE dt>=date('2000-01-02') ORDER BY k"
    (id, frozen) = capture(bind)
    try {
        String caller = bind.replace("'2000-01-02'", "'2000-01-03'")
        hit(caller, id)
        sameResult(caller)
        qt_date_string caller
        for (String value : ["20000102", "2000-01-02 15:00:00"]) {
            caller = bind.replace("'2000-01-02'", "'${value}'")
            hit(caller, id)
            sameResult(caller)
        }
        caller = bind.replace("'2000-01-02'", "'2000-02-30'")
        miss(caller, id)
        sameResult(caller)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    // Another builtin uses exactly the same admission, not an INTERVAL-only exception.
    bind = "SELECT k,substring(s,'1','2') AS v FROM spm_v1_extended ORDER BY k"
    (id, frozen) = capture(bind)
    try {
        String caller = bind.replace("'1'", "'2'")
        hit(caller, id)
        sameResult(caller)
        qt_substring caller
        miss(bind.replace("'1'", "'1.5'"), id)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    bind = "SELECT k FROM spm_v1_extended WHERE s IN ('alpha','bravo') ORDER BY k"
    (id, frozen) = capture(bind)
    try {
        assertTrue(frozen.contains("_spm_const_list(1, 'TEXT')"), frozen)
        String caller = bind.replace("'alpha'", "'charlie'")
        hit(caller, id)
        sameResult(caller)
        qt_longer_string_list caller
        miss(bind.replace("'alpha'", "1"), id)
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    bind = "SELECT stddev_samp(k+1) AS v FROM spm_v1_extended WHERE k>0"
    (id, frozen) = capture(bind)
    try {
        assertTrue(frozen.toLowerCase().contains("stddev_samp("), frozen)
        String caller = bind.replace("k+1", "k+2").replace("k>0", "k>1")
        hit(caller, id)
        sameResult(caller)
        qt_stddev caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    bind = "SELECT k,reverse(concat(s,'x')) AS v FROM spm_v1_extended ORDER BY k"
    (id, frozen) = capture(bind)
    try {
        String caller = bind.replace("'x'", "'zy'")
        hit(caller, id)
        sameResult(caller)
        qt_reverse caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    // Capture keeps multi-array CONCAT_WS; normal replay rebinds and lowers it.
    bind = "SELECT k,concat_ws('-',s,'x') AS v FROM spm_v1_extended ORDER BY k"
    (id, frozen) = capture(bind)
    try {
        String caller = bind.replace("'-'", "':'").replace("'x'", "'y'")
        hit(caller, id)
        sameResult(caller)
        qt_concat_ws_scalar caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }
    String multiArray = "SELECT k,concat_ws('-',array(s),array(CAST(k AS STRING))) AS v " +
            "FROM spm_v1_extended ORDER BY k"
    (id, frozen) = capture(multiArray)
    try {
        assertTrue(frozen.toLowerCase().contains("concat_ws("), frozen)
        hit(multiArray, id)
        sameResult(multiArray)
        qt_concat_ws_array_raw multiArray
        String caller = multiArray.replace("'-'", "':'")
        hit(caller, id)
        sameResult(caller)
        qt_concat_ws_array_variant caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    bind = "SELECT a.k,(SELECT k FROM spm_v1_extended WHERE k>=3) AS v FROM spm_v1_extended a ORDER BY a.k"
    (id, frozen) = capture(bind)
    try {
        assertTrue(frozen.contains("ASSERT_ROWS"), frozen)
        hit(bind, id)
        sameResult(bind)
        qt_scalar_one bind
        String empty = bind.replace("k>=3", "k>=4")
        hit(empty, id)
        sameResult(empty)
        qt_scalar_empty empty
        String multiple = bind.replace("k>=3", "k>=2")
        hit(multiple, id)
        test {
            sql multiple
            exception "Expected EQ 1"
        }
        sql "SET enable_spm_rewrite=false"
        try {
            test {
                sql multiple
                exception "Expected EQ 1"
            }
        } finally {
            sql "SET enable_spm_rewrite=true"
        }
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    // Scalar unnesting turns a parsed no-FROM one-row query into a projection over joins.
    bind = "SELECT (SELECT max(k) FROM spm_v1_extended) BETWEEN " +
            "(SELECT min(k) FROM spm_v1_extended) AND 10 AS ok"
    (id, frozen) = capture(bind)
    try {
        String caller = bind.replace("AND 10", "AND 2")
        hit(caller, id)
        sameResult(caller)
        qt_scalar_no_from caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    bind = "SELECT a.k,(SELECT avg(b.k) FROM spm_v1_extended b WHERE b.g=a.k AND b.k>1) AS m," +
            "(SELECT count(*) FROM spm_v1_extended b WHERE b.g=a.k AND b.k>1) AS n " +
            "FROM spm_v1_extended a ORDER BY a.k"
    (id, frozen) = capture(bind)
    try {
        String caller = bind.replace("b.k>1", "b.k>2")
        hit(caller, id)
        sameResult(caller)
        qt_scalar_correlated_aggregate caller
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    bind = "SELECT a.k,(SELECT b.s FROM spm_v1_extended b WHERE b.g=a.k AND b.k>=2) AS v " +
            "FROM spm_v1_extended a ORDER BY a.k"
    (id, frozen) = capture(bind)
    try {
        assertTrue(frozen.toLowerCase().contains("assert_true("), frozen)
        hit(bind, id)
        sameResult(bind)
        qt_scalar_correlated_one bind
        String multiple = bind.replace("b.k>=2", "b.k>=1")
        hit(multiple, id)
        test {
            sql multiple
            exception "correlate scalar subquery must return only 1 row"
        }
    } finally {
        sql "DROP BASELINE PLAN ${id}"
    }

    for (String union : ["UNION", "UNION ALL"]) {
        bind = "(SELECT 'a' AS channel,k AS item,g AS n FROM spm_v1_extended WHERE k>0) ${union} " +
               "(SELECT 'b' AS channel,k AS item,g AS n FROM spm_v1_extended WHERE k>0) ${union} " +
               "(SELECT 'c' AS channel,k AS item,g AS n FROM spm_v1_extended WHERE k>0) " +
               "ORDER BY 1,3,2 LIMIT 1"
        (id, frozen) = capture(bind)
        try {
            String caller = bind.replace("LIMIT 1", "LIMIT 10")
            hit(caller, id)
            sameResult(caller)
            String offset = bind.replace("LIMIT 1", "LIMIT 5 OFFSET 2")
            hit(offset, id)
            sameResult(offset)
            if (union == "UNION") {
                qt_union_distinct caller
                qt_union_distinct_offset offset
            } else {
                qt_union_all caller
                qt_union_all_offset offset
            }
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }
}
