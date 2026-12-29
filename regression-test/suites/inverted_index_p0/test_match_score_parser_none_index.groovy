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

// score() over MATCH on a column whose first index has "parser" = "none" and whose second index is
// analyzed. FE sends no analyzer for such a column and the analyzed index is read, looking the whole
// value up as one term. Collecting the BM25 statistics used to abort the BE.
suite("test_match_score_parser_none_index", "p0") {
    // MATCH needs index execution even when CI fuzzes these session defaults.
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_inverted_index_query = true"
    sql "set enable_match_without_inverted_index = false"
    // The VARIANT path must be a subcolumn with its own index.
    sql "set debug_variant_enable_typed_paths_to_sparse = false"
    sql "set debug_variant_enable_doc_mode = false"

    for (def storageFormat : ["V2", "V3", "SNII"]) {
        sql "DROP TABLE IF EXISTS test_match_score_parser_none_index"
        sql """
            CREATE TABLE test_match_score_parser_none_index (
                id INT NOT NULL,
                name STRING NULL,
                v VARIANT<MATCH_NAME 's' : STRING> NULL,
                INDEX idx_name_raw(name) USING INVERTED PROPERTIES("parser" = "none"),
                INDEX idx_name_english(name) USING INVERTED
                    PROPERTIES("parser" = "english", "support_phrase" = "true"),
                INDEX idx_v_raw(v) USING INVERTED PROPERTIES("parser" = "none", "field_pattern" = "s"),
                INDEX idx_v_english(v) USING INVERTED
                    PROPERTIES("parser" = "english", "support_phrase" = "true", "norms" = "true",
                               "field_pattern" = "s")
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default:1",
                "inverted_index_storage_format" = "${storageFormat}"
            )
        """
        sql """INSERT INTO test_match_score_parser_none_index VALUES
            (1, 'apple', parse_to_variant('{"s":"apple"}')),
            (2, 'apple pie', parse_to_variant('{"s":"apple pie"}')),
            (3, 'banana', parse_to_variant('{"s":"banana"}'))
        """
        sql "sync"

        for (def column : [["column", "name"], ["variant_path", "v['s']"]]) {
            for (def query : [
                    // The scores of the analyzed index, to compare the others with.
                    ["english", "MATCH_ANY 'apple' USING ANALYZER english"],
                    ["any", "MATCH_ANY 'apple'"],
                    ["all", "MATCH_ALL 'apple'"],
                    ["phrase", "MATCH_PHRASE 'apple'"],
                    // A trailing " ~N" is the slop of the phrase, not part of the term.
                    ["phrase_slop", "MATCH_PHRASE 'apple ~1'"],
                    // A prefix alone scores a constant.
                    ["phrase_prefix", "MATCH_PHRASE_PREFIX 'app'"],
                    // No indexed term is the whole value "apple pie".
                    ["any_two_words", "MATCH_ANY 'apple pie'"]]) {
                quickTest("${storageFormat}_${column[0]}_${query[0]}", """
                    SELECT id, ROUND(s, 6) FROM (
                        SELECT id, score() AS s FROM test_match_score_parser_none_index
                        WHERE ${column[1]} ${query[1]} ORDER BY s DESC LIMIT 10
                    ) hits ORDER BY id
                """, true)
            }
        }
    }
}
