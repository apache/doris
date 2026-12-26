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

suite("test_first_sort_key_pruning_types", "nonConcurrent") {
    sql "SET enable_decimal256 = true"
    setFeConfigTemporary([
            disable_datev1: false,
            enable_date_conversion: false,
            disable_decimalv2: false,
            enable_decimal_conversion: false
    ]) {
        def cases = [
                ["bool", "BOOLEAN", "false", "true"],
                ["date_legacy", "DATEV1", "'1999-12-31'", "'2000-01-01'"],
                ["date", "DATEV2", "'1999-12-31'", "'2000-01-01'"],
                ["datetime_legacy", "DATETIME", "'2000-01-01 00:00:00'", "'2000-01-01 00:00:01'"],
                ["datetime", "DATETIMEV2(6)", "'2000-01-01 00:00:00.000001'", "'2000-01-01 00:00:00.000002'"],
                ["decimal_legacy", "DECIMALV2(27,9)", "-0.000000001", "0.000000001"],
                ["decimal32", "DECIMALV3(9,2)", "-1.23", "0.01"],
                ["decimal64", "DECIMALV3(18,5)", "-1234567890123.00001", "0.00001"],
                ["decimal128", "DECIMALV3(38,6)", "-12345678901234567890123456789012.123456", "0.000001"],
                ["decimal256", "DECIMALV3(76,8)", "-1234567890123456789012345678901234567890.12345678",
                 "1234567890123456789012345678901234567890.12345678"],
                ["char", "CHAR(8)", "'a'", "'a '"],
                ["char_long", "CHAR(64)", "'a'", "'ab'"]
        ]
        cases.each { label, type, low, high ->
            def lowExpr = type.startsWith("DECIMALV3") ? "CAST('${low}' AS ${type})" : low
            def highExpr = type.startsWith("DECIMALV3") ? "CAST('${high}' AS ${type})" : high
            // Exercise per-segment bounds for narrow CHAR and aggregate bounds for the other
            // types. Wide CHAR spans the default truncation threshold and must still read safely.
            def table = "test_first_sort_key_pruning_${label}"
            def mow = label == "char"
            def keyModel = mow ? "UNIQUE" : "DUPLICATE"
            def mowProperty = mow ? ',"enable_unique_key_merge_on_write" = "true"' : ""
            sql "DROP TABLE IF EXISTS ${table}"
            sql """
                CREATE TABLE ${table} (k ${type} NULL, id INT NOT NULL)
                ${keyModel} KEY(k, id)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true" ${mowProperty})
            """
            sql "INSERT INTO ${table} VALUES (NULL, 0), (${lowExpr}, 1)"
            sql "INSERT INTO ${table} VALUES (${highExpr}, 2)"
            quickTest("${label}_eq", "SELECT id FROM ${table} WHERE k = ${lowExpr} ORDER BY id")
            quickTest("${label}_range", "SELECT id FROM ${table} WHERE k > ${lowExpr} AND k <= ${highExpr} ORDER BY id")
            quickTest("${label}_in", "SELECT id FROM ${table} WHERE k IN (${lowExpr}, ${highExpr}) ORDER BY id")
            if (label == "decimal128" || label == "decimal256") {
                // Verify the literals survived FE coercion and were stored without rounding.
                quickTest("${label}_stored", "SELECT CAST(k AS STRING) FROM ${table} WHERE k IS NOT NULL ORDER BY id")
            }
        }
    }
}
