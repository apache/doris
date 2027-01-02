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

// score() of a MATCH on an analyzed index built with support_phrase=false. The index keeps no
// positions or frequencies, so a term counts once per row, and MATCH scores what SEARCH scores.
suite("test_match_score_without_phrase") {
    // The index has to answer, not a scan of the rows.
    sql "set enable_match_without_inverted_index = false"

    for (def format : ["V2", "V3", "SNII"]) {
        sql "DROP TABLE IF EXISTS test_match_score_without_phrase"
        sql """
            CREATE TABLE test_match_score_without_phrase (
                id INT,
                body TEXT,
                tag TEXT,
                INDEX idx_body(body) USING INVERTED PROPERTIES(
                    "parser" = "english", "support_phrase" = "false"),
                INDEX idx_tag(tag) USING INVERTED
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1",
                "inverted_index_storage_format" = "${format}"
            )
        """
        sql """
            INSERT INTO test_match_score_without_phrase VALUES
            (1, 'apple', 'x'),
            (2, 'apple apple pear', 'x'),
            (3, 'pear plum', 'y'),
            (4, NULL, NULL)
        """
        sql "sync"

        def scored = { String predicate ->
            """
                SELECT id, ROUND(s, 4) FROM (
                    SELECT id, score() s FROM test_match_score_without_phrase
                    WHERE ${predicate} ORDER BY s DESC LIMIT 10
                ) t ORDER BY id
            """
        }
        for (def query : [
                ["any", "body MATCH_ANY 'apple plum'", "search('body:ANY(apple plum)')"],
                ["all", "body MATCH_ALL 'apple pear'", "search('body:ALL(apple pear)')"],
                ["with_keyword", "body MATCH 'apple' AND tag MATCH 'x'", "search('body:apple AND tag:x')"]]) {
            quickTest("${format}_${query[0]}", scored(query[1]), true)
            assertEquals(sql(scored(query[2])), sql(scored(query[1])),
                    "${format}: MATCH and SEARCH scores differ for ${query[0]}")
        }
        // A phrase still needs positions.
        test {
            sql scored("body MATCH_PHRASE 'apple pear'")
            exception "phrase queries require setting support_phrase = true"
        }
    }
}
