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

import groovy.json.JsonSlurper

suite("test_stream_load_avro_read", "p0") {
    sql "SET enable_file_scanner_v2 = true"
    // Apache Avro generates and independently reads this OCF; no external catalog is needed.
    File fixture = new File(context.config.dataPath, "load_p0/stream_load/avro/nested_views.avro")
    for (boolean strict : [false, true]) {
        for (boolean chunked : [false, true]) {
            for (boolean jsonFirst : [false, true]) {
                sql "DROP TABLE IF EXISTS avro_load_views"
                // Keep source names distinct: a reference to a typed destination is an explicit
                // complex-to-VARIANT cast, whereas these aliases must test source JSON parsing.
                String typed = """typed_items ARRAY<STRING>, typed_bytes ARRAY<STRING>,
                    typed_fixed ARRAY<STRING>, typed_record STRUCT<raw:STRING,label:STRING>,
                    typed_map MAP<STRING,STRING>"""
                String views = """items_variant VARIANT, bytes_variant VARIANT,
                    fixed_variant VARIANT, record_variant VARIANT, map_variant VARIANT, items_text STRING"""
                sql """CREATE TABLE avro_load_views (id BIGINT, ${jsonFirst ? views + ',' + typed : typed + ',' + views})
                    DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                    PROPERTIES ('replication_num'='1')"""
                streamLoad {
                    table 'avro_load_views'
                    set 'format', 'avro'
                    set 'strict_mode', strict.toString()
                    set 'columns', 'id,items,array_bytes,fixed_tokens,nested_record,map_tokens,' +
                        'items_variant=items,bytes_variant=array_bytes,fixed_variant=fixed_tokens,' +
                        'record_variant=nested_record,map_variant=map_tokens,items_text=items,' +
                        'typed_items=items,typed_bytes=array_bytes,typed_fixed=fixed_tokens,' +
                        'typed_record=nested_record,typed_map=map_tokens'
                    if (chunked) {
                        inputStream new ByteArrayInputStream(fixture.bytes)
                    } else {
                        file fixture.absolutePath
                    }
                    check { result, exception, startTime, endTime ->
                        if (exception != null) { throw exception }
                        def response = new JsonSlurper().parseText(result)
                        assertEquals('Success', response.Status)
                        assertEquals(2, response.NumberLoadedRows)
                        assertEquals(0, response.NumberFilteredRows)
                    }
                }
                "order_qt_views_${strict}_${chunked}_${jsonFirst}" """SELECT id, size(typed_items), typed_items[1], hex(typed_items[2]),
                    hex(typed_bytes[1]), hex(typed_bytes[2]), hex(typed_fixed[1]),
                    hex(typed_record.raw), typed_record.label, hex(typed_map['key']),
                    CAST(items_variant AS STRING), CAST(bytes_variant AS STRING),
                    CAST(fixed_variant AS STRING), CAST(record_variant AS STRING), CAST(map_variant AS STRING),
                    hex(items_text) FROM avro_load_views ORDER BY id"""
            }
        }
    }

    for (boolean strict : [false, true]) {
        for (boolean chunked : [false, true]) {
            sql "DROP TABLE IF EXISTS avro_load_explicit_views"
            sql """CREATE TABLE avro_load_explicit_views
                (id BIGINT, parsed VARIANT, typed_bytes ARRAY<STRING>, invalid BIGINT, nested_bytes ARRAY<STRING>)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
            // Explicit parsers need JSON escapes; TRY_CAST must keep raw bytes and error-to-NULL semantics.
            streamLoad {
                table 'avro_load_explicit_views'
                set 'format', 'avro'
                set 'strict_mode', strict.toString()
                set 'columns', 'id,items,array_bytes,fixed_tokens,nested_record,map_tokens,' +
                    'parsed=parse_to_variant(items),typed_bytes=try_cast(array_bytes AS ARRAY<STRING>),' +
                    'nested_bytes=array_popback(try_cast(array_bytes AS ARRAY<STRING>)),' +
                    'invalid=try_cast(items AS BIGINT)'
                if (chunked) {
                    inputStream new ByteArrayInputStream(fixture.bytes)
                } else {
                    file fixture.absolutePath
                }
                check { result, exception, startTime, endTime ->
                    if (exception != null) { throw exception }
                    def response = new JsonSlurper().parseText(result)
                    assertEquals('Success', response.Status)
                    assertEquals(2, response.NumberLoadedRows)
                    assertEquals(0, response.NumberFilteredRows)
                }
            }
            "order_qt_explicit_views_${strict}_${chunked}" """SELECT id, CAST(parsed AS STRING),
                HEX(typed_bytes[1]), HEX(typed_bytes[2]), invalid
                FROM avro_load_explicit_views ORDER BY id"""
            check_sqls_result_equal """SELECT id, HEX(nested_bytes[1]), SIZE(nested_bytes)
                    FROM avro_load_explicit_views ORDER BY id""",
                    """SELECT id, HEX(typed_bytes[1]), SIZE(typed_bytes)-1
                       FROM avro_load_explicit_views ORDER BY id"""
        }
    }

    File scalarFixture = new File(context.config.dataPath, "load_p0/stream_load/avro/scalar_views.avro")
    File reviewFixture = new File(context.config.dataPath, "load_p0/stream_load/avro/review_views.avro")
    for (boolean strict : [false, true]) {
        for (boolean chunked : [false, true]) {
            sql "DROP TABLE IF EXISTS avro_load_scalars"
            sql """CREATE TABLE avro_load_scalars (id BIGINT, raw_bytes VARIANT, raw_flag VARIANT)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
            streamLoad {
                table 'avro_load_scalars'
                set 'format', 'avro'
                set 'strict_mode', strict.toString()
                if (chunked) {
                    inputStream new ByteArrayInputStream(scalarFixture.bytes)
                } else {
                    file scalarFixture.absolutePath
                }
                check { result, exception, startTime, endTime ->
                    if (exception != null) { throw exception }
                    def response = new JsonSlurper().parseText(result)
                    assertEquals('Success', response.Status)
                    assertEquals(3, response.NumberLoadedRows)
                    assertEquals(0, response.NumberFilteredRows)
                }
            }
            // VARIANT booleans can stringify as 1/0. Check the value and stored type independently.
            check_sqls_result_equal """SELECT id, CAST(raw_bytes AS STRING), CAST(raw_flag AS BOOLEAN),
                    VARIANT_TYPE(raw_flag) FROM avro_load_scalars ORDER BY id""",
                """SELECT 1, '0xAB00', TRUE, VARIANT_TYPE(PARSE_TO_VARIANT('true'))
                   UNION ALL SELECT 2, '0x', FALSE, VARIANT_TYPE(PARSE_TO_VARIANT('false'))
                   UNION ALL SELECT 3, NULL, FALSE, VARIANT_TYPE(PARSE_TO_VARIANT('false')) ORDER BY 1"""

            // Reuse one slot directly, below a function, and as ordinary text.
            sql "DROP TABLE IF EXISTS avro_load_parser"
            sql """CREATE TABLE avro_load_parser (id BIGINT, parsed VARIANT, parsed_kind STRING, raw_text STRING)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
            streamLoad {
                table 'avro_load_parser'
                set 'format', 'avro'
                set 'strict_mode', strict.toString()
                set 'columns', 'id,raw_bytes,raw_flag,parsed=parse_to_variant(raw_flag),' +
                        'parsed_kind=variant_type(parse_to_variant(raw_flag)),raw_text=raw_flag'
                if (chunked) {
                    inputStream new ByteArrayInputStream(scalarFixture.bytes)
                } else {
                    file scalarFixture.absolutePath
                }
                check { result, exception, startTime, endTime ->
                    if (exception != null) { throw exception }
                    def response = new JsonSlurper().parseText(result)
                    assertEquals('Success', response.Status)
                    assertEquals(3, response.NumberLoadedRows)
                    assertEquals(0, response.NumberFilteredRows)
                }
            }
            check_sqls_result_equal """SELECT id, CAST(parsed AS BOOLEAN), VARIANT_TYPE(parsed), parsed_kind, raw_text
                    FROM avro_load_parser ORDER BY id""",
                """SELECT 1, TRUE, 'bool', 'bool', '1'
                   UNION ALL SELECT 2, FALSE, 'bool', 'bool', '0'
                   UNION ALL SELECT 3, FALSE, 'bool', 'bool', '0' ORDER BY 1"""

            sql "DROP TABLE IF EXISTS avro_load_same_names"
            sql """CREATE TABLE avro_load_same_names (id BIGINT, items VARIANT, raw_bool VARIANT,
                raw_float VARIANT, raw_double VARIANT, raw_record STRUCT<n:BIGINT,blob:STRING>, missing_items VARIANT)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
            streamLoad {
                table 'avro_load_same_names'
                set 'format', 'avro'
                set 'strict_mode', strict.toString()
                if (chunked) {
                    inputStream new ByteArrayInputStream(reviewFixture.bytes)
                } else {
                    file reviewFixture.absolutePath
                }
                check { result, exception, startTime, endTime ->
                    if (exception != null) { throw exception }
                    def response = new JsonSlurper().parseText(result)
                    assertEquals('Success', response.Status)
                    assertEquals(2, response.NumberLoadedRows)
                    assertEquals(0, response.NumberFilteredRows)
                }
            }
            // A nullable destination's FE fallback must not replace a present physical value.
            "order_qt_same_names_${strict}_${chunked}" """SELECT id, CAST(items AS STRING),
                CAST(raw_bool AS STRING), CAST(raw_float AS STRING), CAST(raw_double AS STRING),
                HEX(raw_record.blob), raw_record.n, missing_items FROM avro_load_same_names ORDER BY id"""

            sql "DROP TABLE IF EXISTS avro_load_evolved"
            sql """CREATE TABLE avro_load_evolved (id BIGINT,
                widened STRUCT<n:DOUBLE,added:STRING,blob:STRING>,
                converted STRUCT<blob:STRING,n:DECIMAL(10,0)>)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
            streamLoad {
                table 'avro_load_evolved'
                set 'format', 'avro'
                set 'strict_mode', strict.toString()
                set 'columns', 'id,items,raw_bool,raw_float,raw_double,raw_record,' +
                        'widened=raw_record,converted=raw_record'
                if (chunked) {
                    inputStream new ByteArrayInputStream(reviewFixture.bytes)
                } else {
                    file reviewFixture.absolutePath
                }
                check { result, exception, startTime, endTime ->
                    if (exception != null) { throw exception }
                    def response = new JsonSlurper().parseText(result)
                    assertEquals('Success', response.Status)
                    assertEquals(2, response.NumberLoadedRows)
                    assertEquals(0, response.NumberFilteredRows)
                }
            }
            check_sqls_result_equal """SELECT id, HEX(widened.blob), LENGTH(widened.blob), CAST(widened.n AS BIGINT),
                    widened.added IS NULL, HEX(converted.blob), CAST(converted.n AS BIGINT)
                    FROM avro_load_evolved ORDER BY id""",
                """SELECT 1, 'AB00', 2, 2147483647, TRUE, 'AB00', 2147483647
                   UNION ALL SELECT 2, 'AB00', 2, 2147483647, TRUE, 'AB00', 2147483647 ORDER BY 1"""
            sql "DROP TABLE IF EXISTS avro_load_json_fallback"
            sql """CREATE TABLE avro_load_json_fallback (id BIGINT, parsed JSON, booleans JSON, floats JSON)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"""
            streamLoad {
                table 'avro_load_json_fallback'
                set 'format', 'avro'
                set 'strict_mode', strict.toString()
                set 'columns', 'id,items,raw_bool,raw_float,raw_double,raw_record,' +
                    'parsed=json_parse_error_to_value(items,json_object()),' +
                    'booleans=json_parse(raw_bool),floats=json_parse(raw_double)'
                if (chunked) {
                    inputStream new ByteArrayInputStream(reviewFixture.bytes)
                } else {
                    file reviewFixture.absolutePath
                }
                check { result, exception, startTime, endTime ->
                    if (exception != null) { throw exception }
                    def response = new JsonSlurper().parseText(result)
                    assertEquals('Success', response.Status)
                    assertEquals(2, response.NumberLoadedRows)
                    assertEquals(0, response.NumberFilteredRows)
                }
            }
            "order_qt_json_fallback_${strict}_${chunked}" """SELECT id, CAST(parsed AS STRING),
                CAST(booleans AS STRING), CAST(floats AS STRING) FROM avro_load_json_fallback ORDER BY id"""
        }
    }
    // The first block is complete. Losing the second sync marker must abort the whole load.
    sql "TRUNCATE TABLE avro_load_same_names"
    streamLoad {
        table 'avro_load_same_names'
        set 'format', 'avro'
        byte[] bytes = reviewFixture.bytes
        inputStream new ByteArrayInputStream(bytes, 0, bytes.length - 1)
        check { result, exception, startTime, endTime ->
            if (exception != null) { throw exception }
            def response = new JsonSlurper().parseText(result)
            assertEquals('Fail', response.Status)
        }
    }
    assertEquals(0L, sql("SELECT COUNT(*) FROM avro_load_same_names")[0][0])

}
