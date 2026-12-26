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

suite("test_variant_search_rename_score", "p0") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_parallel_scan = false"
    sql "SET enable_match_without_inverted_index = false"
    if (getFeConfig("enable_debug_points").toBoolean()) {
        sql "SET debug_variant_enable_doc_mode = false"
        sql "SET debug_variant_enable_typed_paths_to_sparse = false"
    }

    ["SNII", "V2", "V3"].each { format ->
        def tableName = "test_variant_search_rename_score_" + format.toLowerCase()
        sql "DROP TABLE IF EXISTS ${tableName}"
        sql """CREATE TABLE ${tableName} (
            id INT NOT NULL,
            v VARIANT<PROPERTIES("variant_max_subcolumns_count"="2",
                "variant_doc_materialization_min_rows"="0", "variant_enable_doc_mode"="false")>,
            INDEX idx(v) USING INVERTED PROPERTIES("parser"="english", "norms"="true")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="${format}",
                   "disable_auto_compaction"="true", "light_schema_change"="true")"""

        // Each document has one term, so BM25 reduces to IDF. Check the value as
        // well as the row IDs: dropping the old segment from the statistics alone
        // changes a two-row result from 0.693147 to 0.287682 on both hits.
        def check = { String root, String term, List ids, int docs ->
            double expected = Math.log((docs + 1.0d) / (ids.size() + 0.5d))
            ["SEARCH('${root}.s:${term}')", "${root}['s'] MATCH_ANY '${term}'"].each { pred ->
                def count = sql "SELECT count(*) FROM ${tableName} WHERE ${pred}"
                assertEquals(ids.size(), count[0][0].toInteger())
                def plain = sql "SELECT id FROM ${tableName} WHERE ${pred} ORDER BY id"
                assertEquals(ids, plain.collect { it[0] })
                def rows = sql """SELECT id, score() AS s FROM ${tableName}
                    WHERE ${pred} ORDER BY s DESC LIMIT 10"""
                assertEquals(ids, rows.collect { it[0] }.sort())
                rows.each { row ->
                    assertTrue(Math.abs(row[1].toDouble() - expected) < 1e-5,
                            "${format} ${pred} expected ${expected}, got ${row}")
                }
            }
        }
        sql """INSERT INTO ${tableName} VALUES
            (1, parse_to_variant('{"s":"hit"}')),
            (2, parse_to_variant('{"s":"other"}')),
            (3, parse_to_variant('{"s":"other"}'))"""
        check("v", "hit", [1], 3)
        sql "ALTER TABLE ${tableName} RENAME COLUMN v mixedRoot"
        check("mixedRoot", "hit", [1], 3)
        sql """INSERT INTO ${tableName} VALUES (4, parse_to_variant('{"s":"hit"}'))"""
        check("mixedRoot", "hit", [1, 4], 4)
        def filtered = sql """SELECT id, score() AS s FROM ${tableName}
            WHERE SEARCH('mixedRoot.s:hit') AND score() > 0.5 ORDER BY s DESC LIMIT 10"""
        assertEquals([1, 4], filtered.collect { it[0] }.sort())

        // Neither previous segment contains "fresh". Both still contribute to N.
        sql "ALTER TABLE ${tableName} RENAME COLUMN mixedRoot payload"
        sql """INSERT INTO ${tableName} VALUES (5, parse_to_variant('{"s":"fresh"}'))"""
        check("payload", "fresh", [5], 5)
        check("payload", "hit", [1, 4], 5)

        // Keep the same slot for x.s in both plans by projecting c.k only in the
        // first. Renaming b to x must not reuse a's cached rows for either term.
        def reuse = tableName + "_reuse"
        def col = 'VARIANT<PROPERTIES("variant_max_subcolumns_count"="2", "variant_enable_doc_mode"="false", "variant_doc_materialization_min_rows"="0")>'
        sql "DROP TABLE IF EXISTS ${reuse}"
        sql """CREATE TABLE ${reuse} (
            id INT NOT NULL, c ${col}, a ${col}, b ${col},
            INDEX idx_a(a) USING INVERTED PROPERTIES("parser"="english", "norms"="true"),
            INDEX idx_b(b) USING INVERTED PROPERTIES("parser"="english", "norms"="true")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="${format}",
                   "disable_auto_compaction"="true", "light_schema_change"="true")"""
        sql """INSERT INTO ${reuse} VALUES (1, parse_to_variant('{"k":"ok"}'),
            parse_to_variant('{"s":"hit"}'), parse_to_variant('{"s":"other"}'))"""
        sql "SET enable_inverted_index_query_cache = true"
        sql "ALTER TABLE ${reuse} RENAME COLUMN a x"
        def checkBinding = { String projection, String expected ->
            ["hit", "other"].each { term ->
                def query = "SELECT ${projection} FROM ${reuse} WHERE SEARCH('x.s:${term}')"
                def ids = term == expected ? [1] : []
                2.times { assertEquals(ids, sql(query).collect { it[0] }) }
            }
        }
        checkBinding("id,c['k']", "hit")
        sql "ALTER TABLE ${reuse} RENAME COLUMN x y"
        sql "ALTER TABLE ${reuse} RENAME COLUMN b x"
        checkBinding("id", "other")
    }
}
