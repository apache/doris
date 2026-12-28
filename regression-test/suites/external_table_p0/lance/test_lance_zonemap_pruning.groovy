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

suite("test_lance_zonemap_pruning", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("Lance ZoneMap pruning requires the Iceberg MinIO environment")
        return
    }
    String endpoint = "http://${context.config.otherConfigs.get('externalEnvIp')}:" +
            context.config.otherConfigs.get('iceberg_minio_port')
    sql "DROP CATALOG IF EXISTS test_lance_zonemap_pruning"
    sql """CREATE CATALOG test_lance_zonemap_pruning PROPERTIES (
        "type" = "lance", "lance.catalog.type" = "filesystem",
        "warehouse" = "s3://warehouse/lance/zonemap_pruning_v1",
        "s3.endpoint" = "${endpoint}", "s3.access_key" = "admin",
        "s3.secret_key" = "password", "s3.region" = "us-east-1",
        "use_path_style" = "true")"""

    // The unindexed table contains exactly the same rows as the indexed table.
    def withoutIndexes = { String query ->
        query.replace("test_lance_zonemap_pruning.`default`.indexed",
                "test_lance_zonemap_pruning.`default`.unindexed")
    }
    def checkPruning = { String caseName, String query, int prunedFragments, String indexNames ->
        logger.info("Checking ZoneMap pruning case: ${caseName}, SQL: ${query}")
        explain {
            sql(query)
            if (prunedFragments > 0) {
                contains "lanceZonemapPrunedFragments=${prunedFragments}"
                contains "lanceZonemapIndexes=[${indexNames}]"
            } else {
                notContains "lanceZonemapPrunedFragments="
                notContains "lanceZonemapIndexes="
            }
            notContains "lanceFragmentGrouping=INDEX_SEGMENT"
        }
    }

    // Six eight-row fragments, two zones per fragment. The generator and row-level oracle are in
    // docker/thirdparties/docker-compose/iceberg/scripts/lance_build_zonemap_pruning.py.

    // Fragment 0 has [0, 0] and [1000, 1000] zones: its total range contains 50, but neither zone does.
    String zoneGapQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE gap_value = 50 ORDER BY id"
    sql "SET enable_lance_zonemap_pruning = false"
    checkPruning("zone_gap_session_disabled", zoneGapQuery, 0, "")
    sql "SET enable_lance_zonemap_pruning = true"
    checkPruning("zone_gap_indexed", zoneGapQuery, 6, "gap_zonemap")
    checkPruning("zone_gap_unindexed", withoutIndexes(zoneGapQuery), 0, "")
    qt_zone_gap_indexed(zoneGapQuery)
    qt_zone_gap_unindexed(withoutIndexes(zoneGapQuery))

    // Integer comparisons, IN, empty results, and a nonselective predicate.
    String intEqQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value = 17 ORDER BY id"
    checkPruning("int_eq_indexed", intEqQuery, 5, "i64_zonemap")
    checkPruning("int_eq_unindexed", withoutIndexes(intEqQuery), 0, "")
    qt_int_eq_indexed(intEqQuery)
    qt_int_eq_unindexed(withoutIndexes(intEqQuery))

    String intRangeQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value >= 16 AND i64_value < 24 ORDER BY id"
    checkPruning("int_range_indexed", intRangeQuery, 5, "i64_zonemap")
    checkPruning("int_range_unindexed", withoutIndexes(intRangeQuery), 0, "")
    qt_int_range_indexed(intRangeQuery)
    qt_int_range_unindexed(withoutIndexes(intRangeQuery))

    String intInQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value IN (17, 41) ORDER BY id"
    checkPruning("int_in_indexed", intInQuery, 4, "i64_zonemap")
    checkPruning("int_in_unindexed", withoutIndexes(intInQuery), 0, "")
    qt_int_in_indexed(intInQuery)
    qt_int_in_unindexed(withoutIndexes(intInQuery))

    String intAbsentQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value < 0 ORDER BY id"
    checkPruning("int_absent_indexed", intAbsentQuery, 6, "i64_zonemap")
    checkPruning("int_absent_unindexed", withoutIndexes(intAbsentQuery), 0, "")
    qt_int_absent_indexed(intAbsentQuery)
    qt_int_absent_unindexed(withoutIndexes(intAbsentQuery))

    String intAllQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value >= 0 ORDER BY id"
    checkPruning("int_all_indexed", intAllQuery, 0, "")
    checkPruning("int_all_unindexed", withoutIndexes(intAllQuery), 0, "")
    qt_int_all_indexed(intAllQuery)
    qt_int_all_unindexed(withoutIndexes(intAllQuery))

    // Boolean values and all-NULL fragments.
    String boolEqQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE flag = TRUE ORDER BY id"
    checkPruning("bool_eq_indexed", boolEqQuery, 4, "flag_zonemap")
    checkPruning("bool_eq_unindexed", withoutIndexes(boolEqQuery), 0, "")
    qt_bool_eq_indexed(boolEqQuery)
    qt_bool_eq_unindexed(withoutIndexes(boolEqQuery))

    String boolNullQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE flag IS NULL ORDER BY id"
    checkPruning("bool_null_indexed", boolNullQuery, 5, "flag_zonemap")
    checkPruning("bool_null_unindexed", withoutIndexes(boolNullQuery), 0, "")
    qt_bool_null_indexed(boolNullQuery)
    qt_bool_null_unindexed(withoutIndexes(boolNullQuery))

    // String ordering, supplementary Unicode characters, LargeUtf8, and NULL predicates.
    String stringEqQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE text_value = 'banana' ORDER BY id"
    checkPruning("string_eq_indexed", stringEqQuery, 5, "text_zonemap")
    checkPruning("string_eq_unindexed", withoutIndexes(stringEqQuery), 0, "")
    qt_string_eq_indexed(stringEqQuery)
    qt_string_eq_unindexed(withoutIndexes(stringEqQuery))

    String stringUnicodeQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE text_value = '𐀀' ORDER BY id"
    checkPruning("string_unicode_indexed", stringUnicodeQuery, 5, "text_zonemap")
    checkPruning("string_unicode_unindexed", withoutIndexes(stringUnicodeQuery), 0, "")
    qt_string_unicode_indexed(stringUnicodeQuery)
    qt_string_unicode_unindexed(withoutIndexes(stringUnicodeQuery))

    String largeStringUnicodeQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE large_text = '𐀀' ORDER BY id"
    checkPruning("large_string_unicode_indexed", largeStringUnicodeQuery, 5, "large_text_zonemap")
    checkPruning("large_string_unicode_unindexed", withoutIndexes(largeStringUnicodeQuery), 0, "")
    qt_large_string_unicode_indexed(largeStringUnicodeQuery)
    qt_large_string_unicode_unindexed(withoutIndexes(largeStringUnicodeQuery))

    String stringNullQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE text_value IS NULL ORDER BY id"
    checkPruning("string_null_indexed", stringNullQuery, 5, "text_zonemap")
    checkPruning("string_null_unindexed", withoutIndexes(stringNullQuery), 0, "")
    qt_string_null_indexed(stringNullQuery)
    qt_string_null_unindexed(withoutIndexes(stringNullQuery))

    String stringNotNullQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE text_value IS NOT NULL ORDER BY id"
    checkPruning("string_not_null_indexed", stringNotNullQuery, 1, "text_zonemap")
    checkPruning("string_not_null_unindexed", withoutIndexes(stringNotNullQuery), 0, "")
    qt_string_not_null_indexed(stringNotNullQuery)
    qt_string_not_null_unindexed(withoutIndexes(stringNotNullQuery))

    // Date32 day units and dates before the Unix epoch.
    String dateEqQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE day_value = CAST('1970-01-02' AS DATEV2) ORDER BY id"
    checkPruning("date_eq_indexed", dateEqQuery, 5, "day_zonemap")
    checkPruning("date_eq_unindexed", withoutIndexes(dateEqQuery), 0, "")
    qt_date_eq_indexed(dateEqQuery)
    qt_date_eq_unindexed(withoutIndexes(dateEqQuery))

    String dateBeforeEpochQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE day_value < CAST('1970-01-01' AS DATEV2) ORDER BY id"
    checkPruning("date_before_epoch_indexed", dateBeforeEpochQuery, 4, "day_zonemap")
    checkPruning("date_before_epoch_unindexed", withoutIndexes(dateBeforeEpochQuery), 0, "")
    qt_date_before_epoch_indexed(dateBeforeEpochQuery)
    qt_date_before_epoch_unindexed(withoutIndexes(dateBeforeEpochQuery))

    // Timezone-free timestamps: second, millisecond, and microsecond precision.
    String timestampSecondsQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE ts_s = CAST('1970-01-01 00:00:01' AS DATETIMEV2(0)) ORDER BY id"
    checkPruning("timestamp_seconds_indexed", timestampSecondsQuery, 5, "ts_s_zonemap")
    checkPruning("timestamp_seconds_unindexed", withoutIndexes(timestampSecondsQuery), 0, "")
    qt_timestamp_seconds_indexed(timestampSecondsQuery)
    qt_timestamp_seconds_unindexed(withoutIndexes(timestampSecondsQuery))

    String timestampMillisQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE ts_ms = CAST('1970-01-01 00:00:00.001' AS DATETIMEV2(3)) ORDER BY id"
    checkPruning("timestamp_millis_indexed", timestampMillisQuery, 5, "ts_ms_zonemap")
    checkPruning("timestamp_millis_unindexed", withoutIndexes(timestampMillisQuery), 0, "")
    qt_timestamp_millis_indexed(timestampMillisQuery)
    qt_timestamp_millis_unindexed(withoutIndexes(timestampMillisQuery))

    String timestampMicrosQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE ts_us = CAST('1970-01-01 00:00:00.000001' AS DATETIMEV2(6)) ORDER BY id"
    checkPruning("timestamp_micros_indexed", timestampMicrosQuery, 5, "ts_us_zonemap")
    checkPruning("timestamp_micros_unindexed", withoutIndexes(timestampMicrosQuery), 0, "")
    qt_timestamp_micros_indexed(timestampMicrosQuery)
    qt_timestamp_micros_unindexed(withoutIndexes(timestampMicrosQuery))

    String timestampBeforeEpochQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE ts_us < CAST('1970-01-01 00:00:00' AS DATETIMEV2(6)) ORDER BY id"
    checkPruning("timestamp_before_epoch_indexed", timestampBeforeEpochQuery, 4, "ts_us_zonemap")
    checkPruning("timestamp_before_epoch_unindexed", withoutIndexes(timestampBeforeEpochQuery), 0, "")
    qt_timestamp_before_epoch_indexed(timestampBeforeEpochQuery)
    qt_timestamp_before_epoch_unindexed(withoutIndexes(timestampBeforeEpochQuery))

    // Floating-point literals, including the FP32 rounding used by native predicate pushdown.
    String float32EqQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE f32_value = CAST(1.7 AS FLOAT) ORDER BY id"
    checkPruning("float32_eq_indexed", float32EqQuery, 5, "f32_zonemap")
    checkPruning("float32_eq_unindexed", withoutIndexes(float32EqQuery), 0, "")
    qt_float32_eq_indexed(float32EqQuery)
    qt_float32_eq_unindexed(withoutIndexes(float32EqQuery))

    String float64EqQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE f64_value = CAST(1.7 AS DOUBLE) ORDER BY id"
    checkPruning("float64_eq_indexed", float64EqQuery, 5, "f64_zonemap")
    checkPruning("float64_eq_unindexed", withoutIndexes(float64EqQuery), 0, "")
    qt_float64_eq_indexed(float64EqQuery)
    qt_float64_eq_unindexed(withoutIndexes(float64EqQuery))

    // A NaN-bearing zone remains a candidate even when its finite values do not match.
    String nanBoundsQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE nan_value = CAST(17 AS DOUBLE) ORDER BY id"
    checkPruning("nan_bounds_indexed", nanBoundsQuery, 4, "nan_zonemap")
    checkPruning("nan_bounds_unindexed", withoutIndexes(nanBoundsQuery), 0, "")
    qt_nan_bounds_indexed(nanBoundsQuery)
    qt_nan_bounds_unindexed(withoutIndexes(nanBoundsQuery))

    // Both -0.0 and +0.0 match the same SQL equality predicate.
    String signedZeroQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE zero_value = CAST(0 AS DOUBLE) ORDER BY id"
    checkPruning("signed_zero_indexed", signedZeroQuery, 4, "zero_zonemap")
    checkPruning("signed_zero_unindexed", withoutIndexes(signedZeroQuery), 0, "")
    qt_signed_zero_indexed(signedZeroQuery)
    qt_signed_zero_unindexed(withoutIndexes(signedZeroQuery))

    // SDK 12 exposes UInt64 bounds as signed Long; FE must leave this type unpruned.
    String unsignedFallbackQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE u64_value = 9223372036854775825 ORDER BY id"
    checkPruning("unsigned_fallback_indexed", unsignedFallbackQuery, 0, "")
    checkPruning("unsigned_fallback_unindexed", withoutIndexes(unsignedFallbackQuery), 0, "")
    qt_unsigned_fallback_indexed(unsignedFallbackQuery)
    qt_unsigned_fallback_unindexed(withoutIndexes(unsignedFallbackQuery))

    // Combine supported predicates from two different column types.
    String andTypesQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value = 17 AND flag = FALSE ORDER BY id"
    checkPruning("and_types_indexed", andTypesQuery, 5, "flag_zonemap, i64_zonemap")
    checkPruning("and_types_unindexed", withoutIndexes(andTypesQuery), 0, "")
    qt_and_types_indexed(andTypesQuery)
    qt_and_types_unindexed(withoutIndexes(andTypesQuery))

    // The two branches match different fragments. Neither branch alone can produce all nine rows.
    String orTypesQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.indexed " +
            "WHERE i64_value = 17 OR text_value = 'banana' ORDER BY id"
    checkPruning("or_types_indexed", orTypesQuery, 4, "i64_zonemap, text_zonemap")
    checkPruning("or_types_unindexed", withoutIndexes(orTypesQuery), 0, "")
    qt_or_types_indexed(orTypesQuery)
    qt_or_types_unindexed(withoutIndexes(orTypesQuery))

    // Appended fragments have no ZoneMap coverage and must still contribute matching rows.
    String partialAppendQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.partial " +
            "WHERE i64_value >= 32 ORDER BY id"
    checkPruning("partial_append", partialAppendQuery, 4, "i64_zonemap")
    qt_partial_append(partialAppendQuery)

    String partialMatchQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.partial " +
            "WHERE i64_value = 17 ORDER BY id"
    checkPruning("partial_match", partialMatchQuery, 3, "i64_zonemap")
    qt_partial_match(partialMatchQuery)

    String partialAbsentQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.partial " +
            "WHERE i64_value < 0 ORDER BY id"
    checkPruning("partial_absent", partialAbsentQuery, 4, "i64_zonemap")
    qt_partial_absent(partialAbsentQuery)

    // Two logical ZoneMaps on the same column disable FE pruning for that column.
    String ambiguousQuery = "SELECT id FROM test_lance_zonemap_pruning.`default`.ambiguous " +
            "WHERE i64_value = 17 ORDER BY id"
    checkPruning("ambiguous", ambiguousQuery, 0, "")
    qt_ambiguous(ambiguousQuery)
}
