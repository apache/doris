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

suite("variant_parse_functions", "p0,nonConcurrent") {
    order_qt_valid_json_supported """
        SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
            CAST(parse_to_variant('{"object":{"k":1},"array":[true,null],"text":"v"}')['object']['k'] AS INT),
            CAST(parse_to_variant('{"object":{"k":1},"array":[true,null],"text":"v"}')['array'] AS ARRAY<BOOLEAN>),
            CAST(parse_to_variant('{"object":{"k":1},"array":[true,null],"text":"v"}')['text'] AS STRING),
            CAST(parse_to_variant('42') AS INT), CAST(parse_to_variant('"json string"') AS STRING)
    """

    def wide = "99999999999999999999999999999"
    def mixed = """{"n":${wide},"i":-9223372036854775808,"u":18446744073709551615,"f":1.25,"e":1e-5,"s":"${wide}"}"""
    ["parse_to_variant", "try_parse_to_variant"].each { fn ->
        def row = sql """SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                ${fn}('{"n":${wide}}'), variant_type(v['n']), CAST(v['n'] AS DECIMAL(38,0)),
                variant_type(v['i']), CAST(v['i'] AS BIGINT),
                variant_type(v['u']), CAST(v['u'] AS DECIMAL(38,0)),
                variant_type(v['f']), CAST(v['f'] AS DOUBLE),
                variant_type(v['e']), CAST(v['e'] AS DOUBLE),
                variant_type(v['s']), CAST(v['s'] AS STRING)
            FROM (SELECT ${fn}('${mixed}') AS v) t"""
        assertEquals(['{"n":' + wide + '}', 'decimal', wide, 'bigint', '-9223372036854775808',
                      'decimal', '18446744073709551615', 'double', '1.25', 'double', '1.0E-5',
                      'string', wide], row[0]*.toString())
    }

    def nullableInput = """SELECT 1 AS id, CAST(NULL AS STRING) AS payload
            UNION ALL SELECT 2 AS id, 'null' AS payload
            UNION ALL SELECT 3 AS id, '{"k":1}' AS payload"""
    order_qt_sql_null_json_null_and_nullable_input_supported """
        SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/ id,
            parse_to_variant(payload) IS NULL, try_parse_to_variant(payload) IS NULL,
            payload IS NULL,
            CASE WHEN payload = '{"k":1}' THEN CAST(parse_to_variant(payload)['k'] AS INT) END,
            CASE WHEN payload = '{"k":1}' THEN CAST(try_parse_to_variant(payload)['k'] AS INT) END
        FROM (${nullableInput}) t ORDER BY id
    """

    // Text that is not a JSON document, including an empty string, is an error; the TRY form
    // returns NULL instead.
    test {
        sql """
            SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                parse_to_variant('{')
        """
        exception "Parse json document failed at row 0, error:"
    }
    test {
        sql """
            SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                parse_to_variant('')
        """
        exception "Parse json document failed at row 0, error:"
    }
    test {
        sql """
            SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                json_parse('{')
        """
        exception "Parse json document failed at row 0, error:"
    }
    order_qt_strict_error_to_null """
        SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
            try_parse_to_variant('{') IS NULL,
            try_parse_to_variant('') IS NULL,
            try_parse_to_variant('not-json') IS NULL
    """

    setBeConfigTemporary([variant_max_json_key_length: 3]) {
        test {
            sql """
                SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                    parse_to_variant('{"long":1}')
            """
            exception "Parse json document failed at row 0, error:"
        }
        order_qt_key_too_long_error_to_null """
            SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                try_parse_to_variant('{"long":1}') IS NULL
        """
    }

    test {
        sql """
            SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
                parse_to_variant('{"dup":1,"dup":2}')
        """
        exception "Parse json document failed at row 0, error:"
    }
    order_qt_duplicate_key_error_to_null """
        SELECT /*+SET_VAR(enable_fold_constant_by_be=false)*/
            try_parse_to_variant('{"dup":1,"dup":2}') IS NULL
    """

}
