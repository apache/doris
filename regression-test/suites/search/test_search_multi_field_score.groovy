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

// best_fields searches each field of the list with its own copy of the query. A clause that names
// its field is the same in every copy, so it has to add its score once, however long the list is.
suite("test_search_multi_field_score") {
    sql "DROP TABLE IF EXISTS test_search_multi_field_score"
    sql """
        CREATE TABLE test_search_multi_field_score (
            id INT,
            title TEXT,
            content TEXT,
            tag TEXT,
            INDEX idx_title(title) USING INVERTED PROPERTIES("parser" = "english"),
            INDEX idx_content(content) USING INVERTED PROPERTIES("parser" = "english"),
            INDEX idx_tag(tag) USING INVERTED PROPERTIES("parser" = "english")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO test_search_multi_field_score VALUES
        (1, 'apple', 'red', 'fruit'),
        (2, 'pear', 'green', 'fruit'),
        (3, 'plum', 'pear', 'fruit'),
        (4, 'stone', 'grey', 'mineral'),
        (5, NULL, 'pear', 'fruit'),
        (6, NULL, 'fig', 'fruit')
    """
    sql "sync"

    def scored = { String tag, String dsl, String fields, String more = "" ->
        "order_qt_${tag}"("""
            SELECT id, ROUND(s, 4) FROM (
                SELECT id, score() s FROM test_search_multi_field_score
                WHERE search('${dsl}', '{"mode":"standard","fields":[${fields}]${more}}')
                ORDER BY s DESC LIMIT 10
            ) t
        """)
    }
    // The same score for every length of the list.
    scored("explicit_1_field", "title:apple", '"title"')
    scored("explicit_2_fields", "title:apple", '"title","content"')
    scored("explicit_3_fields", "title:apple", '"title","content","tag"')
    scored("explicit_and", "title:apple AND tag:fruit", '"title","content"')
    scored("explicit_group", "title:(apple OR pear)", '"title","content"')

    // The bare term is searched in both fields, and "apple" counts as much as "pear".
    scored("mixed_or", "title:apple OR pear", '"title","content"')
    scored("mixed_or_cross_fields", "title:apple OR pear", '"title","content"', ',"type":"cross_fields"')
    scored("mixed_and", "tag:fruit AND pear", '"title","content"')
    // Only rows with an excluded term in every field are left out, and NOT adds no score.
    scored("mixed_and_not", "tag:fruit AND NOT pear", '"title","content"')
    scored("mixed_and_nots", "tag:fruit AND NOT pear AND NOT apple", '"title","content"')
    // "*" gives every row 1 once.
    scored("all_rows", "*", '"title","content"')
    scored("all_rows_or", "* OR pear", '"title","content"')
    scored("all_rows_and_not", "* AND NOT pear", '"title","content"')
    // Both bare terms have to be in one field, so no row matches.
    scored("mixed_and_one_field", "plum AND tag:fruit AND pear", '"title","content"')
    // A query without explicit fields is still copied for each field.
    scored("bare_or", "pear OR plum", '"title","content"')

    // This row has both bare terms in both fields. Parentheses around a nested AND change nothing.
    sql "INSERT INTO test_search_multi_field_score VALUES (7, 'pear plum', 'pear plum', 'fruit')"
    sql "sync"
    scored("mixed_flat_and", "pear AND tag:fruit AND plum", '"title","content"')
    scored("mixed_nested_and", "pear AND (tag:fruit AND plum)", '"title","content"')
    // Rows with the excluded query in one field or in none get the same score.
    scored("mixed_not", "NOT (tag:fruit AND pear)", '"title","content"')
}
