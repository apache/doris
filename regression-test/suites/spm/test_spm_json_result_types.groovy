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

suite("test_spm_json_result_types", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_spm_fallback=false"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_json_result_t"
    sql """CREATE TABLE spm_json_result_t(k INT, s VARCHAR(20), j STRING)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql """INSERT INTO spm_json_result_t VALUES
        (1,'12','{"v":12,"w":42}'),
        (2,'abc','{"v":"abc","w":"12"}'),
        (3,NULL,'{"v":true,"w":false}'),
        (4,NULL,'{"v":null}'),
        (5,NULL,'{}')"""

    def capture = { String query ->
        long id = sql('CREATE GLOBAL BASELINE PLAN "' + query + '"')[0][0] as Long
        def row = sql("SELECT starts_with(plan_sql, '/* SPM_FREEZE_V1 */'),plan_sql FROM __internal_schema.spm_baselines WHERE id=${id}")[0]
        assertTrue(row[0].toString() in ["1", "true"], row.toString())
        assertTrue(row[1].toString().contains("CAST(jsonb_extract("), row.toString())
        return id
    }
    def compare = { String query, long id, boolean expectedHit = true ->
        assertEquals(expectedHit, sql("EXPLAIN ${query}").toString().contains("SPM baseline hit: id=${id},"), query)
        def (replayed, replayMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        sql "SET enable_spm_rewrite=false"
        def (nativeRows, nativeMeta) = JdbcUtils.executeToList(context.getConnection(), query)
        assertEquals(nativeRows, replayed)
        assertEquals(nativeMeta.getColumnTypeName(1), replayMeta.getColumnTypeName(1))
        assertEquals(nativeMeta.getPrecision(1), replayMeta.getPrecision(1))
        assertEquals(nativeMeta.getScale(1), replayMeta.getScale(1))
        sql "SET enable_spm_rewrite=true"
    }

    def old = sql("SELECT @@enable_strict_cast")[0][0]
    String path = '$.v'
    String variantPath = '$.w'
    try {
        // All names of the six typed extractors, including the text input overload.
        sql "SET enable_strict_cast=false"
        for (String function : ["jsonb_extract_int", "json_extract_int", "get_json_int",
                "jsonb_extract_bigint", "json_extract_bigint", "get_json_bigint",
                "jsonb_extract_largeint", "json_extract_largeint",
                "jsonb_extract_double", "json_extract_double", "get_json_double",
                "jsonb_extract_bool", "json_extract_bool",
                "jsonb_extract_string", "json_extract_string", "json_extract_no_quotes", "get_json_string"]) {
            String query = "SELECT ${function}(j,'${path}') AS v FROM spm_json_result_t ORDER BY k"
            String variant = query.replace(path, variantPath)
            long id = capture(query)
            try {
                compare(query, id)
                compare(variant, id)
                if (function == "get_json_int") {
                    String badPath = query.replace(path, "badpath")
                    assertTrue(sql("EXPLAIN ${badPath}").toString().contains("SPM baseline hit: id=${id},"))
                    for (boolean enabled : [true, false]) {
                        sql "SET enable_spm_rewrite=${enabled}"
                        test {
                            sql badPath
                            exception "Invalid Json Path"
                        }
                    }
                    sql "SET enable_spm_rewrite=true"
                }
                quickTest(function + "_original", query, false)
                quickTest(function + "_variant", variant, false)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        }

        // A typed result nested inside arithmetic or a comparison must not lose
        // its conversion when the surrounding implicit common-type casts are stripped.
        for (String expression : ["get_json_int(CAST(json_object('v',s) AS STRING),'${path}')",
                "get_json_int(json_parse(j),'${path}') + 0.5",
                "get_json_int(json_parse(j),'${path}') > 10"]) {
            String query = "SELECT ${expression} AS v FROM spm_json_result_t WHERE k<=2 ORDER BY k"
            long id = capture(query)
            try {
                compare(query, id)
                compare(query.replace("k<=2", "k<=1"), id)
                compare(query.replace(path, variantPath), id)
            } finally {
                sql "DROP BASELINE PLAN ${id}"
            }
        }

        // Capture the same valid query under both strict modes. Replayed
        // conversions must follow the caller's mode, not the capture mode.
        String valid = "SELECT get_json_int(CAST(json_object('v',s) AS STRING),'${path}')" +
            " AS v FROM spm_json_result_t WHERE k=1 ORDER BY k"
        String invalid = valid.replace("k=1", "k=2")
        sql "SET enable_strict_cast=true"
        test {
            sql 'CREATE GLOBAL BASELINE PLAN "' + valid + '"'
            exception "strict CAST mode or hint"
        }
        sql "SET enable_strict_cast=false"
        long id = capture(valid)
        try {
            for (boolean to : [false, true]) {
                sql "SET enable_strict_cast=${to}"
                compare(valid, id, !to)
                if (to) {
                    assertFalse(sql("EXPLAIN ${invalid}").toString().contains("SPM baseline hit: id=${id},"))
                    test {
                        sql invalid
                        exception "Cannot cast from jsonb value type"
                    }
                    sql "SET enable_spm_rewrite=false"
                    test {
                        sql invalid
                        exception "Cannot cast from jsonb value type"
                    }
                    sql "SET enable_spm_rewrite=true"
                } else {
                    compare(invalid, id, true)
                }
            }
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    } finally {
        sql "SET enable_strict_cast=${old}"
    }
}
