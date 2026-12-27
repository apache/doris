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

import org.apache.doris.regression.action.ProfileAction

suite("test_search_analyzer_options", "p0") {
    sql """CREATE INVERTED INDEX TOKENIZER IF NOT EXISTS search_options_edge_tokenizer
           PROPERTIES ("type"="edge_ngram", "min_gram"="1", "max_gram"="10", "token_chars"="letter")"""
    sql """CREATE INVERTED INDEX ANALYZER IF NOT EXISTS search_options_edge
           PROPERTIES ("tokenizer"="search_options_edge_tokenizer", "token_filter"="lowercase")"""
    // No index uses this analyzer. Recreate it below without rebuilding the table.
    sql "DROP INVERTED INDEX ANALYZER IF EXISTS search_options_query_only"
    sql """CREATE INVERTED INDEX ANALYZER search_options_query_only
           PROPERTIES ("tokenizer"="keyword", "token_filter"="lowercase, ")"""

    def waitForPolicySync = { String probe ->
        for (int i = 0; ; i++) {
            try {
                sql probe
                break
            } catch (Exception e) {
                if (i == 30) {
                    throw e
                }
                sleep(1000)
            }
        }
    }

    sql "SET enable_common_expr_pushdown = true"
    sql "SET enable_inverted_index_query = true"
    sql "SET enable_match_without_inverted_index = false"

    def edge = '{"index_analyzer":"search_options_edge","search_analyzer":"standard"}'
    def fields = '{"index_analyzers":{"name":"search_options_edge"},"search_analyzer":"standard"}'
    def queryOnly = '{"search_analyzer":"search_options_query_only"}'
    def policyMatch = """SELECT id FROM search_analyzer_products
                         WHERE MATCH_ALL(description, 'mobile software', '${queryOnly}') ORDER BY id"""
    def policySearch = """SELECT id FROM search_analyzer_products
                          WHERE SEARCH('description:ALL(mobile software)', '${queryOnly}') ORDER BY id"""
    for (String format in ["V2", "V3"]) {
        sql "DROP TABLE IF EXISTS search_analyzer_products"
        sql """
            CREATE TABLE search_analyzer_products (
                id INT NOT NULL,
                name STRING,
                description STRING,
                brand VARCHAR(32),
                unindexed STRING,
                sku VARCHAR(32),
                INDEX idx_name_edge (name) USING INVERTED PROPERTIES("analyzer"="search_options_edge"),
                INDEX idx_name_std (name) USING INVERTED PROPERTIES("parser"="standard"),
                INDEX idx_name_raw (name) USING INVERTED,
                INDEX idx_desc_std (description) USING INVERTED PROPERTIES("parser"="standard"),
                INDEX idx_desc_raw (description) USING INVERTED,
                INDEX idx_brand (brand) USING INVERTED,
                INDEX idx_sku (SKU) USING INVERTED PROPERTIES(
                    "parser"="standard", "lower_case"="false", "char_filter_type"="char_replace",
                    "char_filter_pattern"="x", "char_filter_replacement"="p")
            ) DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num"="1", "inverted_index_storage_format"="${format}",
                        "disable_auto_compaction"="true")
        """
        // The writer may not have the index analyzer yet. A failed INSERT writes nothing, so it can be retried.
        waitForPolicySync("""
            INSERT INTO search_analyzer_products VALUES
                (1, 'apple',       'fresh fruit',      'Orchard', 'apple',       'APP'),
                (2, 'application', 'mobile software',  'Studio',  'application', 'app'),
                (3, 'apricot',     'mobile case',      'Orchard', 'apricot',     'apx'),
                (4, 'banana',      'mobile app',       'Orchard', 'banana',      'case'),
                (5, 'app',         'desktop software', 'Studio',  'app',         'other')
        """)
        sql "SYNC"
        // A probe using the bound policy id also detects a BE still serving an older definition.
        waitForPolicySync(policyMatch)

        // Only changing the query analyzer excludes apricot. Changing the index leaves just app.
        def ids = { label, predicate ->
            quickTest("${format}_${label}", """
                SELECT id FROM search_analyzer_products WHERE ${predicate} ORDER BY id
            """, true)
        }
        ids("edge", """MATCH(name, 'app', '${edge}')""")
        ids("legacy", "name MATCH 'app' USING ANALYZER search_options_edge")
        ids("index_only", """MATCH_ANY(name, 'app', '{"index_analyzer":"search_options_edge"}')""")
        ids("standard", """MATCH(name, 'app', '{"index_analyzer":"standard","search_analyzer":"standard"}')""")
        // Without index_analyzer, the first tokenized index of the table is used.
        ids("default_index", """MATCH(name, 'app', '{"search_analyzer":"standard"}')""")
        ids("default_index_search", """SEARCH('name:app', '{"search_analyzer":"standard"}')""")
        ids("warm", """MATCH(name, 'app', '${edge}')""")
        ids("all", """MATCH_ALL(description, 'mobile software', '{"search_analyzer":"standard"}')""")
        ids("keyword", """MATCH(description, 'mobile software', '${queryOnly}')""")
        ids("custom", """MATCH(name, 'APP',
                         '{"index_analyzer":"search_options_edge","search_analyzer":"search_options_query_only"}')""")
        ids("folded", """MATCH(name, 'app',
                      concat('{"index_analyzer":"search_options_edge",','"search_analyzer":"standard"}'))""")
        ids("any_terms", """MATCH_ANY(name, 'app ban', '${edge}')""")
        ids("distinct_queries", """MATCH(name, 'app', '{"index_analyzer":"search_options_edge"}')
                                 AND NOT MATCH(name, 'app', '${edge}')""")
        ids("empty", """MATCH(name, '!!!', '${edge}')""")
        ids("empty_or", """SEARCH('name:ANY(!!!) OR description:mobile', '${fields}')""")
        ids("empty_and", """SEARCH('name:ANY(!!!) AND description:mobile', '${fields}')""")

        // The same parser name on both sides does not imply shared case or character filters.
        ids("index_filter", """MATCH(sku, 'apx', '{"index_analyzer":"standard"}')""")
        ids("query_filter", """MATCH(sku, 'apx', '{"search_analyzer":"standard"}')""")
        ids("index_case", """SEARCH('sku:APP', '{"index_analyzers":{"sku":"standard"}}')""")
        ids("query_case", """SEARCH('sku:APP', '{"search_analyzer":"standard"}')""")
        // 4.1 keeps its native prefix handling even when the sibling TERM has an override.
        ids("prefix_legacy", "SEARCH('sku:apx* AND sku:app')")
        ids("prefix_case", """SEARCH('sku:APP* OR sku:app', '{"search_analyzer":"standard"}')""")
        ids("prefix_filter", """SEARCH('sku:apx* AND sku:app', '{"search_analyzer":"standard"}')""")

        ids("repeated", """SEARCH('name:ANY(app) OR name:ANY(ban)', '${fields}')""")
        ids("per_field", """SEARCH('name:ANY(app) AND description:mobile',
                           '{"index_analyzers":{"name":"search_options_edge","description":"standard"}}')""")
        ids("partial", """SEARCH('name:app AND description:mobile',
                         '{"index_analyzers":{"name":"search_options_edge"}}')""")
        ids("exact", """SEARCH('name:ANY(app) AND brand:EXACT(Orchard)', '${fields}')""")
        ids("same_field_exact", """SEARCH('name:app AND name:EXACT(apple)', '${fields}')""")
        ids("pattern", """SEARCH('name:app AND description:mob*', '${fields}')""")
        ids("wildcard", """SEARCH('name:app AND description:mob?le', '${fields}')""")
        ids("regexp", """SEARCH('name:app AND description:/mobi.*/', '${fields}')""")
        ids("custom_search", """SEARCH('name:ANY(APP)',
                            '{"index_analyzers":{"NAME":"search_options_edge"},"search_analyzer":"search_options_query_only"}')""")
        ids("distinct_search", """SEARCH('name:app', '{"index_analyzers":{"name":"search_options_edge"}}')
                                AND NOT SEARCH('name:app', '${fields}')""")
        ids("boolean", """SEARCH('description:mobile description:software',
                       '{"mode":"lucene","minimum_should_match":2,"search_analyzer":"standard"}')""")
        ids("negation", """SEARCH('name:app AND NOT description:mobile', '${fields}')""")
        for (String type in ["cross_fields", "best_fields"]) {
            ids(type, """SEARCH('app AND mobile',
                '{"mode":"standard","type":"${type}","fields":["name","description"],
                  "index_analyzers":{"name":"search_options_edge"},"search_analyzer":"standard"}')""")
        }

        // MATCH and SEARCH must score the same single term using the same index statistics.
        for (def query in [["match", "MATCH(name, 'app', '${edge}')"],
                           ["search", "SEARCH('name:app', '${fields}')"],
                           // Another spelling of the same options is still one predicate.
                           ["repeated", """SEARCH('name:app', '{"search_analyzer":"standard"}')
                                           AND SEARCH('name:app', '{"search_analyzer": "standard"}')"""],
                           // The case-sensitive index retains APP, but the query must score app.
                           ["sku", """SEARCH('sku:APP', '{"search_analyzer":"standard"}')"""],
                           ["multi", "SEARCH('name:app OR description:mobile', '${fields}')"]]) {
            quickTest("${format}_${query[0]}_score", """
                SELECT id, ROUND(s, 5) FROM (
                    SELECT id, score() AS s FROM search_analyzer_products
                    WHERE ${query[1]} ORDER BY s DESC LIMIT 10
                ) hits ORDER BY id
            """, true)
        }

        sql """INSERT INTO search_analyzer_products VALUES (6, NULL, NULL, NULL, NULL, NULL)"""
        sql "SYNC"
        sql "SET enable_match_without_inverted_index = true"
        sql "SET enable_inverted_index_query = false"
        ids("row", """MATCH(name, 'app', '${edge}')""")
        ids("row_filter", """MATCH(sku, 'apx', '{"search_analyzer":"standard"}')""")
        ids("row_case", """MATCH(sku, 'APP', '{"search_analyzer":"standard"}')""")
        quickTest("${format}_nullable", """
            SELECT id, MATCH(name, 'app', '${edge}') FROM search_analyzer_products ORDER BY id
        """, true)
        sql "SET enable_inverted_index_query = true"
        sql "SET enable_match_without_inverted_index = false"
        ids("indexed", """MATCH(name, 'app', '${edge}')""")
    }

    // PREPARE has no JSON value. Each EXECUTE must bind its own options, even for identical text.
    def database = sql("SELECT DATABASE()")[0][0]
    def url = getServerPrepareJdbcUrl(context.config.jdbcUrl, database, false) + "&emulateUnsupportedPstmts=false"
    connectToDoris(context.config.jdbcUser, context.config.jdbcPassword, url) {
        // Fuzzy mode picks session variables again for a new connection.
        sql "SET enable_common_expr_pushdown = true"
        def cases = [
            ["match", "MATCH(name, ?, ?)", "app", edge, '{"index_analyzer":"search_options_edge"}'],
            ["search", "SEARCH(?, ?)", "name:app", fields, '{"index_analyzers":{"name":"search_options_edge"}}'],
            // PREPARE cannot judge the options here, as they are valid only for the bound value.
            ["match_if", "MATCH(name, ?, IF(? = 'standard', '${edge}', NULL))", "app", "standard", "standard"]
        ]
        for (def entry in cases) {
            try (def statement = prepareStatement(
                    "SELECT id FROM search_analyzer_products WHERE ${entry[1]} ORDER BY id")) {
                statement.setString(1, entry[2])
                [entry[3], entry[4], entry[3]].eachWithIndex { options, i ->
                    statement.setString(2, options)
                    quickRunTest("prepared_${entry[0]}_${i}", statement, true)
                }
            }
        }
    }

    // Identical SQL and table version, but the query analyzer changes from one token to two.
    quickTest("before_match", policyMatch, true)
    quickTest("before_search", policySearch, true)
    // A repeated SEARCH with options must read its bitmap from the query cache.
    sql "SET enable_inverted_index_query_cache = true"
    sql "SET enable_condition_cache = false"
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql policySearch.replace("SELECT id", "SELECT id, 'warm'")
    def token = UUID.randomUUID().toString()
    sql policySearch.replace("SELECT id", "SELECT id, '${token}'")
    def profile = new ProfileAction(context).getProfileBySql(token, ["InvertedIndexQueryCacheHit"])
    assertTrue((profile =~ /InvertedIndexQueryCacheHit: (\d+)/).findAll().any { (it[1] as long) > 0 },
            "Expected a query cache hit: ${profile}")
    sql "SET enable_profile = false"
    sql "DROP INVERTED INDEX ANALYZER search_options_query_only"
    test {
        sql policyMatch
        exception "Invalid search_analyzer"
    }
    test {
        sql policySearch
        exception "Invalid search_analyzer"
    }
    sql """CREATE INVERTED INDEX ANALYZER search_options_query_only
           PROPERTIES ("tokenizer"="standard", "token_filter"="lowercase")"""
    waitForPolicySync(policyMatch)
    quickTest("after_match", policyMatch, true)
    quickTest("after_search", policySearch, true)

    test {
        sql """SELECT * FROM search_analyzer_products WHERE MATCH(brand, 'app', '{"search_analyzer":"standard"}')"""
        exception "No tokenized inverted index"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE MATCH(unindexed, 'app', '{"search_analyzer":"standard"}')"""
        exception "No tokenized inverted index"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('name:app',
               '{"index_analyzers":{"name":"idx_name_edge"}}')"""
        exception "Specify the analyzer name"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('description:mobile', '${fields}')"""
        exception "index_analyzers field 'name'"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('brand:EXACT(Orchard)',
               '{"search_analyzer":"standard"}')"""
        exception "requires a TERM, ANY or ALL clause"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('description:"mobile software"',
               '{"search_analyzer":"standard"}')"""
        exception "PHRASE"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE MATCH(description, 'mobile',
               '{"search_analyzer":"search_options_missing"}')"""
        exception "Invalid search_analyzer"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE MATCH(description, 'mobile', unindexed)"""
        exception "constant JSON string"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('description:mobile', unindexed)"""
        exception "constant JSON string"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('name:app AND brand:Orchard', '${fields}')"""
        exception "No tokenized inverted index on column 'brand'"
    }
    test {
        sql """SELECT * FROM search_analyzer_products WHERE SEARCH('name:app',
               '{"index_analyzers":{"name":["search_options_edge","standard"]}}')"""
        exception "index_analyzers.name must be a non-empty analyzer name"
    }
    test {
        sql """SELECT id, score() AS s FROM search_analyzer_products
               WHERE SEARCH('name:app OR name:EXACT(apple)', '${fields}') ORDER BY s DESC LIMIT 10"""
        exception "select different inverted indexes"
    }

    // A light ADD leaves old segments without the new index. Cloud rewrites those segments.
    sql "SET enable_sql_cache = false"
    sql """ALTER TABLE search_analyzer_products ADD INDEX idx_desc_edge(description)
           USING INVERTED PROPERTIES("analyzer"="search_options_edge")"""
    waitForSchemaChangeDone {
        sql """SHOW ALTER TABLE COLUMN WHERE TableName='search_analyzer_products'
               ORDER BY CreateTime DESC LIMIT 1"""
        time 60
    }
    def prefixMatch = """SELECT id FROM search_analyzer_products
                         WHERE MATCH(description, 'mob', '${edge}') ORDER BY id"""
    def prefixSearch = """SELECT id FROM search_analyzer_products WHERE SEARCH('description:mob',
                          '{"index_analyzers":{"description":"search_options_edge"},"search_analyzer":"standard"}')
                          ORDER BY id"""
    sql "SET enable_match_without_inverted_index = true"
    qt_unbuilt_fallback prefixMatch
    qt_existing_index """SELECT id FROM search_analyzer_products
                         WHERE MATCH(description, 'mob', '{"index_analyzer":"standard"}') ORDER BY id"""
    if (isCloudMode()) {
        sql "SET enable_match_without_inverted_index = false"
        assertEquals([[2], [3], [4]], sql(prefixSearch))
        assertEquals([[2], [3], [4]], sql(prefixMatch))
    } else {
        for (String suffix in ["", " OR id = 1"]) {
            test {
                sql """SELECT id FROM search_analyzer_products WHERE SEARCH('description:mob',
                       '{"index_analyzers":{"description":"search_options_edge"},"search_analyzer":"standard"}')${suffix}"""
                exception "is not in this segment"
            }
        }
        sql "SET enable_match_without_inverted_index = false"
        test {
            sql prefixMatch
            exception "not support execute_match"
        }
    }

    // These columns have inverted indexes but cannot participate in an explicit analyzer binding.
    sql "DROP TABLE IF EXISTS search_analyzer_complex"
    sql """CREATE TABLE search_analyzer_complex (
               id INT, names ARRAY<STRING>, doc VARIANT,
               INDEX idx_names(names) USING INVERTED,
               INDEX idx_doc(doc) USING INVERTED PROPERTIES("parser"="standard")
           ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")"""
    sql """INSERT INTO search_analyzer_complex VALUES (1, ['red', 'blue'], '{"name":"red"}')"""
    for (String column in ["names", "doc", "doc['name']"]) {
        test {
            sql """SELECT id FROM search_analyzer_complex
                   WHERE MATCH(${column}, 'red', '{"search_analyzer":"standard"}')"""
            exception "requires a CHAR, VARCHAR or STRING column"
        }
    }
    for (String field in ["names", "doc", "doc.name"]) {
        test {
            sql """SELECT id FROM search_analyzer_complex
                   WHERE SEARCH('${field}:red', '{"search_analyzer":"standard"}')"""
            exception "do not support ARRAY or VARIANT"
        }
    }

    for (String format in ["V2", "V3"]) {
        sql "DROP TABLE IF EXISTS search_analyzer_stats"
        sql """CREATE TABLE search_analyzer_stats (
                   id INT, code CHAR(16), body STRING,
                   INDEX idx_code(code) USING INVERTED PROPERTIES("parser"="standard", "lower_case"="false"),
                   INDEX idx_body_std(body) USING INVERTED PROPERTIES("parser"="standard"),
                   INDEX idx_body_edge(body) USING INVERTED PROPERTIES("analyzer"="search_options_edge")
               ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
               PROPERTIES("replication_num"="1", "inverted_index_storage_format"="${format}")"""
        waitForPolicySync("""INSERT INTO search_analyzer_stats VALUES
            (1, 'APP', 'app apple'), (2, 'app', 'apple pie'), (3, 'red app', 'app'), (4, NULL, NULL)""")
        sql "SYNC"
        quickTest("${format}_char_match", """SELECT id FROM search_analyzer_stats
            WHERE MATCH(code, 'APP', '{"search_analyzer":"standard"}') ORDER BY id""", true)
        quickTest("${format}_char_search", """SELECT id FROM search_analyzer_stats
            WHERE SEARCH('code:APP', '{"search_analyzer":"standard"}') ORDER BY id""", true)

        // One field keeps one set of statistics, so predicates on two of its indexes cannot be scored together.
        test {
            sql """SELECT id, score() AS s FROM search_analyzer_stats
                   WHERE MATCH(body, 'app', '{"index_analyzer":"standard","search_analyzer":"standard"}')
                       AND MATCH(body, 'app', '${edge}')
                   ORDER BY s DESC LIMIT 10"""
            exception "select different inverted indexes"
        }
    }
}
