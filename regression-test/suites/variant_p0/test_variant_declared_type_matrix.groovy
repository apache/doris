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

import groovy.json.JsonOutput
import com.google.gson.JsonParser

suite("test_variant_declared_type_matrix", "p0,nonConcurrent") {
    sql "set group_commit = 'off_mode'"
    def debugPointsEnabled = getFeConfig("enable_debug_points").toBoolean()
    if (debugPointsEnabled) {
        sql "set debug_variant_enable_doc_mode = false"
    }
    sql "set time_zone = '+00:00'"

    // Each entry supplies the DDL type, a JSON source value, and the stored canonical value.
    def cases = [
        b:   ["BOOLEAN", true, true],
        i8:  ["TINYINT", 7, 7],
        i16: ["SMALLINT", 128, 128],
        i32: ["INT", 32768, 32768],
        i64: ["BIGINT", 9007199254740993L, 9007199254740993L],
        i128:["LARGEINT", "9223372036854775808", 9223372036854775808G],
        f:   ["FLOAT", 1.25, 1.25],
        d:   ["DOUBLE", 2.5, 2.5],
        d32: ["DECIMAL(9,2)", "1.25", 1.25],
        d64: ["DECIMAL(18,2)", "1234567890.25", 1234567890.25],
        d128:["DECIMAL(38,2)", "123456789012345678901.25", 123456789012345678901.25],
        day:["DATEV2", "2024-02-29", "2024-02-29"],
        dt: ["DATETIMEV2(6)", "2024-02-29 12:34:56.123456", "2024-02-29 12:34:56.123456"],
        ns: ["TIMESTAMP_NS", "2024-02-29 12:34:56.123456789", "2024-02-29 12:34:56.123456789"],
        ip4:["IPV4", "127.0.0.1", "127.0.0.1"],
        ip6:["IPV6", "::1", "::1"],
        uid:["UUID", "550e8400-e29b-41d4-a716-446655440000", "550e8400-e29b-41d4-a716-446655440000"],
        s:  ["STRING", 42, "42"],
    ]
    def valid = [:]
    def mixed = [:]
    cases.each { key, spec ->
        valid[key] = spec[1]
        valid["a_${key}"] = [spec[1]]
        mixed[key] = key == "s" ? "null" : "not-a-value"
        mixed["a_${key}"] = [spec[1], null, mixed[key]]
    }
    def fields = cases.collectMany { key, spec ->
        ["'${key}': ${spec[0]}", "'a_${key}': ARRAY<${spec[0]}>"]
    }.join(", ")
    def canonical = { value ->
        if (value == null || value.isJsonNull()) {
            return null
        }
        def scalar = value.getAsJsonPrimitive()
        if (scalar.isNumber()) {
            return scalar.getAsBigDecimal().stripTrailingZeros()
        }
        return scalar.isBoolean() ? scalar.getAsBoolean() : scalar.getAsString()
    }
    def table = "variant_declared_type_matrix"
    def layouts = debugPointsEnabled ? [false, true] : [false]
    def denseArrayRows
    layouts.each { sparse ->
        sql "DROP TABLE IF EXISTS ${table}"
        if (debugPointsEnabled) {
            sql "SET debug_variant_enable_typed_paths_to_sparse = ${sparse}"
        }
        sql """
            CREATE TABLE ${table} (
                id INT, v VARIANT<${fields}, PROPERTIES("variant_max_subcolumns_count" = "${sparse ? 0 : 1}")>
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num" = "1", "disable_auto_compaction" = "true")
        """
        if (debugPointsEnabled) {
            sql "SET debug_variant_enable_typed_paths_to_sparse = false"
        }
        def good = JsonOutput.toJson(valid)
        def bad = JsonOutput.toJson(mixed)
        sql "INSERT INTO ${table} VALUES (1, parse_to_variant('${good}'))"
        sql """
            INSERT INTO ${table} VALUES (2, parse_to_variant('${bad}')),
                (3, parse_to_variant('${good}')), (4, parse_to_variant('${bad}'))
        """
        // JsonSlurper reads integral tokens through signed LONG, which can wrap LARGEINT.
        def rows = sql("SELECT CAST(v AS STRING) FROM ${table} ORDER BY id").collect {
            JsonParser.parseString(it[0]).getAsJsonObject()
        }
        assertEquals(4, rows.size())
        rows.eachWithIndex { row, index ->
            boolean validRow = index % 2 == 0
            cases.each { key, spec ->
                def expected = spec[2]
                if (expected instanceof Number) {
                    expected = new BigDecimal(expected.toString()).stripTrailingZeros()
                }
                def badValue = key == "s" ? "null" : null
                def array = "a_${key}".toString()
                def label = "${spec[0]} row ${index + 1} sparse=${sparse}".toString()
                assertEquals(validRow ? expected : badValue, canonical(row.get(key)), label)
                assertEquals(validRow ? [expected] : [expected, null, badValue],
                        row.getAsJsonArray(array).collect(canonical), "ARRAY<${label}>".toString())
            }
        }
        // Mixed batches used to accept an extra pair of quotes in either order.
        sql """
            INSERT INTO ${table} VALUES
                (5, parse_to_variant(json_object(
                    'a_day', '["''20240229''",''"2024-03-01"'']',
                    'a_dt', '["''2024-02-29 12:34:56.123456''"]',
                    'a_ns', '["''2024-02-29 12:34:56.123456789''"]',
                    'a_ip4', '["''127.0.0.1''"]',
                    'a_ip6', '[''"::1"'']',
                    'a_uid', '["''550e8400-e29b-41d4-a716-446655440000''"]'))),
                (6, parse_to_variant('{"a_day":[null],"a_dt":[null],"a_ns":[null],"a_ip4":[null],"a_ip6":[null],"a_uid":[null]}'))
        """
        sql """
            INSERT INTO ${table} VALUES
                (7, parse_to_variant(json_object('a_day', '["2024-02-29" ]'))),
                (8, parse_to_variant(json_object('a_day', '[,"2024-02-29"]'))),
                (9, parse_to_variant(json_object('a_day', '["''2024-02-29''","bad","2024-03-01" ]')))
        """
        def arrayQuery = """
            SELECT id, v['a_day'], v['a_dt'], v['a_ns'], v['a_ip4'], v['a_ip6'], v['a_uid']
            FROM ${table} WHERE id >= 5 ORDER BY id
        """
        // The optional sparse pass must not change the generated golden file.
        if (sparse) {
            assertEquals(denseArrayRows, sql(arrayQuery))
        } else {
            qt_text_arrays arrayQuery
            denseArrayRows = sql(arrayQuery)
        }
        sql "DROP TABLE ${table}"
    }
}
