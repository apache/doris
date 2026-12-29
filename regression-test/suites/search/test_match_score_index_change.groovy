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

// ADD INDEX without BUILD INDEX leaves old rowsets with the indexes they were written with. With a
// "parser" = "none" index first, MATCH gets no analyzer: old segments look the value up in that index
// and new segments in the english one added later. The BM25 statistics hold both, so rows of old and
// new rowsets are scored together. They used to come from the english index alone, which failed the
// query while no new rowset existed.
suite("test_match_score_index_change", "p0") {
    // The cloud mode rewrites old rowsets with the new index.
    if (isCloudMode()) {
        return
    }
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_inverted_index_query = true"
    sql "set enable_match_without_inverted_index = true"
    sql "set default_variant_enable_typed_paths_to_sparse = false"
    sql "set default_variant_enable_doc_mode = false"

    def table = "test_match_score_index_change"
    def score = { tag ->
        for (def query : [
                ["column", "c MATCH_ANY 'apple'"],
                ["typed_path", "v['s'] MATCH_ANY 'apple'"],
                ["dynamic_path", "v['d'] MATCH_ANY 'apple'"],
                // Rows of old rowsets match without an english index and score 0.
                ["column_english", "c MATCH_ANY 'apple' USING ANALYZER english"]]) {
            quickTest("${tag}_${query[0]}", """
                SELECT id, ROUND(s, 6) FROM (
                    SELECT id, score() AS s FROM ${table}
                    WHERE ${query[1]} ORDER BY s DESC LIMIT 10
                ) hits ORDER BY id
            """, true)
        }
    }

    sql "DROP TABLE IF EXISTS ${table}"
    sql """
        CREATE TABLE ${table} (
            id BIGINT NOT NULL,
            c STRING NULL,
            v VARIANT<MATCH_NAME 's' : STRING> NULL,
            INDEX idx_c_raw(c) USING INVERTED PROPERTIES("parser" = "none"),
            INDEX idx_v_raw(v) USING INVERTED PROPERTIES("parser" = "none")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "inverted_index_storage_format" = "V3",
            "disable_auto_compaction" = "true"
        )
    """
    sql """INSERT INTO ${table} VALUES
        (1, 'apple', '{"s":"apple","d":"apple"}'),
        (2, 'apple pear', '{"s":"apple pear","d":"apple pear"}'),
        (3, 'cherry', '{"s":"cherry","d":"cherry"}')
    """
    for (def column : ["c", "v"]) {
        sql """ALTER TABLE ${table} ADD INDEX idx_${column}_english(${column}) USING INVERTED
            PROPERTIES("parser" = "english", "support_phrase" = "true", "norms" = "true")"""
        wait_for_last_col_change_finish(table, 60000)
    }
    score("old_rowset")

    sql """INSERT INTO ${table} VALUES
        (4, 'apple fig', '{"s":"apple fig","d":"apple fig"}'),
        (5, 'kiwi', '{"s":"kiwi","d":"kiwi"}'), (6, 'apple', '{"s":"apple","d":"apple"}')
    """
    sql "sync"
    score("old_and_new_rowsets")
}
