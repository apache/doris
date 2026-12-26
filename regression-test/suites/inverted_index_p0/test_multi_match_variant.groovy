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

suite("test_multi_match_variant") {
    sql "DROP TABLE IF EXISTS test_multi_match_variant"
    sql """
        CREATE TABLE test_multi_match_variant (
            id INT, v VARIANT, s STRING, t STRING, w VARIANT, plain VARIANT, raw_text STRING,
            INDEX wi(w) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english"),
            INDEX pi(plain) USING INVERTED PROPERTIES("parser"="english"),
            INDEX vi(v) USING INVERTED PROPERTIES("variant_index_scope"="values", "parser"="english"),
            INDEX si(s) USING INVERTED PROPERTIES("parser"="english"),
            INDEX ti(t) USING INVERTED PROPERTIES("parser"="english")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII")
    """
    sql """INSERT INTO test_multi_match_variant (id, v, s, t, raw_text) VALUES
        (1, parse_to_variant('{"x":"alpha"}'), 'beta', 'alpha', 'beta'),
        (2, parse_to_variant('{"x":"beta"}'), 'alpha', 'beta', 'alpha')"""

    // Each column contributes a different row. Skipping either one loses a hit.
    qt_strings """SELECT id FROM test_multi_match_variant
                  WHERE multi_match(t, s, 'any', 'alpha') ORDER BY id"""
    qt_values """SELECT id FROM test_multi_match_variant
                 WHERE v MATCH 'alpha' USING ANALYZER english OR s MATCH 'alpha' ORDER BY id"""
    qt_mixed """SELECT id FROM test_multi_match_variant
                WHERE multi_match(v, s, 'any', 'alpha') ORDER BY id"""
    qt_reversed """SELECT id FROM test_multi_match_variant
                   WHERE multi_match(s, v, 'any', 'alpha') ORDER BY id"""
    qt_single """SELECT id FROM test_multi_match_variant
                 WHERE multi_match(v, 'any', 'alpha') ORDER BY id"""

    qt_root_alias """SELECT id FROM (SELECT id, v AS r, s FROM test_multi_match_variant) p
                     WHERE multi_match(r, s, 'any', 'alpha') ORDER BY id"""
    qt_equality """SELECT id FROM test_multi_match_variant
                   WHERE s = 'alpha' AND multi_match(v, s, 'any', 'alpha') ORDER BY id"""
    qt_constant """SELECT /*+ SET_VAR(enable_fold_constant_by_be=false) */ id FROM test_multi_match_variant
                   WHERE multi_match(v, 'any', regexp_replace('xalpha', '^x', '')) ORDER BY id"""
    qt_folded_mode_null """SELECT count(*) FROM test_multi_match_variant
                           WHERE multi_match(v, s, concat('a', 'ny'), NULL)"""
    qt_null_query """SELECT count(*) FROM test_multi_match_variant WHERE multi_match(v, 'any', NULL)"""
    test {
        sql "EXPLAIN SELECT id FROM test_multi_match_variant WHERE multi_match(v, 'any', s)"
        exception "multi_match on VARIANT requires a constant query"
    }
    test {
        sql "SELECT id FROM test_multi_match_variant WHERE multi_match(v, 'alpha', 'any', 'alpha')"
        exception "multi_match requires indexed search columns"
    }

    // For 'all', both terms must occur in one column. Rows 1 and 2 split them across columns.
    sql """INSERT INTO test_multi_match_variant (id, v, s, w) VALUES
        (3, parse_to_variant('{"x":"alpha beta"}'), NULL, NULL),
        (4, NULL, 'alpha beta', parse_to_variant('{"y":"alpha beta"}')),
        (5, parse_to_variant('{"alpha":"other"}'), 'other', NULL)"""
    qt_folded_mode """SELECT id FROM test_multi_match_variant
                      WHERE v IS NULL AND multi_match(v, s, concat('a', 'ny'), 'alpha') ORDER BY id"""
    qt_all """SELECT id FROM test_multi_match_variant
              WHERE multi_match(v, s, 'all', 'alpha beta') ORDER BY id"""
    qt_roots """SELECT id FROM test_multi_match_variant
                WHERE multi_match(v, w, 'all', 'alpha beta') ORDER BY id"""
    qt_any """SELECT id FROM test_multi_match_variant
              WHERE multi_match(v, s, 'any', 'alpha beta') ORDER BY id"""
    qt_unfolded """SELECT /*+ SET_VAR(enable_fold_constant_by_be=false) */ id
                   FROM test_multi_match_variant WHERE multi_match(v, 'any',
                       substring('alpha', cast(map_size(map('x', 1)) AS INT), 5)) ORDER BY id"""
    String url = getServerPrepareJdbcUrl(context.config.jdbcUrl, context.dbName) +
            "&emulateUnsupportedPstmts=false"
    connect(context.config.jdbcUser, context.config.jdbcPassword, url) {
        prepareStatement("""SELECT id FROM test_multi_match_variant
                            WHERE multi_match(v, ?, ?) ORDER BY id""").withCloseable { stmt ->
            assertEquals(com.mysql.cj.jdbc.ServerPreparedStatement, stmt.class)
            stmt.setString(1, "any")
            stmt.setString(2, "alpha beta")
            qe_prepared_any stmt
            stmt.setString(1, "all")
            qe_prepared_all stmt
            stmt.setString(1, "phrase")
            try {
                stmt.executeQuery()
                throw new AssertionError("Expected unsupported mode for a VARIANT root")
            } catch (java.sql.SQLException e) {
                assertTrue(e.message.contains("multi_match on VARIANT supports only 'any' and 'all'"))
            }
        }
    }
    for (mode in ["'phrase'", "'phrase_prefix'", "concat('ph', 'rase')", "s"]) {
        test {
            sql "EXPLAIN SELECT id FROM test_multi_match_variant WHERE multi_match(v, s, ${mode}, 'alpha')"
            exception "multi_match on VARIANT supports only 'any' and 'all'"
        }
    }
    test {
        sql "SELECT id FROM test_multi_match_variant WHERE multi_match(plain, s, 'any', 'alpha')"
        exception "multi_match requires a values index"
    }
    test {
        sql """SELECT id FROM (SELECT id, plain AS r, s FROM test_multi_match_variant) p
               WHERE multi_match(r, s, 'any', 'alpha')"""
        exception "multi_match requires a values index"
    }
    test {
        sql "SELECT id FROM test_multi_match_variant WHERE multi_match(v, raw_text, 'any', 'alpha')"
        exception "multi_match with VARIANT requires an inverted index on every search column"
    }
    test {
        sql "SELECT id FROM test_multi_match_variant WHERE multi_match(CAST(v AS STRING), s, 'any', 'alpha')"
        exception "multi_match requires a direct VARIANT column"
    }

    // An earlier transaction keeps the old reader alive after a light DROP and ADD.
    // Switching lower_case in either direction would lose a hit or add a spurious one.
    sql "SET enable_add_index_for_new_data=true"
    sql "SET enable_sql_cache=false"
    sql "SET enable_query_cache=false"
    sql "SET enable_condition_cache=false"
    for (boolean lower : [false, true]) {
        String table = "test_multi_match_replace_${lower}"
        String replacement = lower ? "vo" : "vn"
        sql "DROP TABLE IF EXISTS ${table}"
        sql """CREATE TABLE ${table} (id INT, v VARIANT, s STRING,
                INDEX vo(v) USING INVERTED PROPERTIES(
                    "variant_index_scope"="values", "parser"="english", "lower_case"="${lower}"),
                INDEX si(s) USING INVERTED PROPERTIES("parser"="english"))
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII",
                           "disable_auto_compaction"="true")"""
        sql """INSERT INTO ${table} VALUES
                (1, parse_to_variant('{"x":"HELLO"}'), 'other'),
                (2, parse_to_variant('{"x":"other"}'), 'hello')"""
        quickTest("before_${lower}",
                "SELECT id FROM ${table} WHERE multi_match(v, s, 'any', 'hello') ORDER BY id")
        def job = {
            sql_return_maparray("SHOW BUILD INDEX WHERE TableName='${table}' ORDER BY JobId DESC LIMIT 1")
                    .find()
        }
        def rejectStaleIndex = {
            for (cols in ["v", "v, s", "s, v"]) {
                test {
                    sql "SELECT id FROM ${table} WHERE multi_match(${cols}, 'any', 'hello')"
                    exception "multi_match with VARIANT requires an inverted index on every search column"
                }
            }
        }
        def jobId
        context.config.getConnectionByDbName(context.dbName).withCloseable { conn ->
            conn.createStatement().withCloseable { stmt ->
                stmt.execute("BEGIN")
                try {
                    stmt.execute("INSERT INTO ${table}(id, s) VALUES (3, 'other')")
                    sql "DROP INDEX vo ON ${table}"
                    awaitUntil(60, 0.2) { job()?.State == "WAITING_TXN" }
                    jobId = job().JobId
                    sql """ALTER TABLE ${table} ADD INDEX ${replacement}(v) USING INVERTED PROPERTIES(
                           "variant_index_scope"="values", "parser"="english", "lower_case"="${!lower}")"""
                    rejectStaleIndex()
                    quickTest("string_${lower}",
                            "SELECT id FROM ${table} WHERE multi_match(s, 'any', 'hello') ORDER BY id")
                    def waiting = job()
                    assertEquals(jobId, waiting.JobId)
                    assertEquals("WAITING_TXN", waiting.State)
                } finally {
                    stmt.execute("ROLLBACK")
                }
            }
        }
        awaitUntil(120) { job()?.State == "FINISHED" }
        assertEquals(jobId, job().JobId)
        rejectStaleIndex()
    }
}
