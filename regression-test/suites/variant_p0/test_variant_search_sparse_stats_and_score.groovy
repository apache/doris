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

suite("test_variant_search_sparse_stats_and_score", "p0") {
    if (getFeConfig("enable_debug_points").toBoolean()) {
        sql "SET debug_variant_enable_doc_mode = false"
    }
    def tbl = "test_variant_search_sparse_stats_and_score"
    sql "DROP TABLE IF EXISTS ${tbl}"
    sql """CREATE TABLE ${tbl} (
        id INT NOT NULL,
        mixedRoot VARIANT<'label_*':TEXT, PROPERTIES(
            "variant_max_subcolumns_count"="1", "variant_max_sparse_column_statistics_size"="1",
            "variant_doc_materialization_min_rows"="0", "variant_doc_hash_shard_count"="1")>,
        INDEX idx(mixedRoot) USING INVERTED PROPERTIES(
            "field_pattern"="label_*", "parser"="english", "norms"="true")
    ) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num"="1", "storage_format"="V2", "inverted_index_storage_format"="V3",
               "disable_auto_compaction"="true")"""
    sql """INSERT INTO ${tbl} VALUES
        (1, parse_to_variant('{"label_Key":"hit","label_key":"other"}')),
        (2, parse_to_variant('{"label_Key":"other","label_key":"hit"}'))"""
    // COUNT(*) includes both rows. The absent field is NULL in each one.
    assertEquals([[2L, 0L]], sql("""SELECT COUNT(*), COUNT(mixedRoot['label_missing'])
        FROM ${tbl} WHERE SEARCH('NOT mixedRoot.label_missing:hit')"""))
    ["label_Key": 1, "label_key": 2].each { key, id ->
        def pred = """SEARCH('mixedRoot.${key}:hit', '{"mode":"lucene"}')"""
        assertEquals([[id]], sql("SELECT id FROM ${tbl} WHERE ${pred}"))
        def rows = sql("SELECT id, score() AS s FROM ${tbl} WHERE ${pred} ORDER BY s LIMIT 10")
        assertEquals([id], rows.collect { it[0] })
        assertTrue(rows[0][1].toDouble() > 0)
    }

    sql """INSERT INTO ${tbl} VALUES (3, parse_to_variant('{"noise_a":1,"noise_b":2,"noise_c":3}'))"""
    assertEquals([[1]], sql("""SELECT id FROM ${tbl} WHERE SEARCH('mixedRoot.label_Key:hit')"""))
    assertEquals([[2],[3]], sql("""SELECT id FROM ${tbl} WHERE SEARCH('NOT mixedRoot.label_Key:hit') ORDER BY id"""))

    def checkLabelUnavailable = { ->
        ["mixedRoot.label_Key:hit", "NOT mixedRoot.label_Key:hit"].each { dsl ->
            test {
                sql """SELECT id FROM ${tbl} WHERE SEARCH('${dsl}', '{"mode":"lucene"}')"""
                exception "SEARCH index unavailable for Variant field 'mixedRoot.label_Key'"
            }
        }
    }

    // A visible materialized descendant keeps its parent out of the absent-path shortcut.
    sql "TRUNCATE TABLE ${tbl}"
    sql """INSERT INTO ${tbl} VALUES
        (4, parse_to_variant('{"hot":2,"aaa_noise":1}')),
        (5, parse_to_variant('{"hot":2,"label_Key":{"leaf":"hit"}}')),
        (6, parse_to_variant('{"hot":2}'))"""
    assertEquals([['{"leaf":"hit"}']], sql("""
        SELECT CAST(mixedRoot['label_Key'] AS STRING) FROM ${tbl} WHERE id = 5
    """))
    checkLabelUnavailable()

    // A slash descendant hidden by unrelated stats still prevents the template shortcut.
    sql "TRUNCATE TABLE ${tbl}"
    sql """INSERT INTO ${tbl} VALUES
        (4, parse_to_variant('{"hot":2,"aaa_noise":1}')),
        (5, parse_to_variant('{"hot":2,"label_Key":{"leaf/slash":"hit"}}')),
        (6, parse_to_variant('{"hot":2}'))"""
    assertEquals([['{"leaf/slash":"hit"}']], sql("""
        SELECT CAST(mixedRoot['label_Key'] AS STRING) FROM ${tbl} WHERE id = 5
    """))
    checkLabelUnavailable()

    // JSON keys are case-sensitive even when the SQL parent name changes case.
    assertEquals([], sql("""SELECT id FROM ${tbl} WHERE SEARCH('MIXEDROOT.label_key:hit')"""))
    assertEquals([[4], [5], [6]], sql("""SELECT id FROM ${tbl}
        WHERE SEARCH('NOT MIXEDROOT.label_key:hit') ORDER BY id"""))

    // The inline footer can omit a materialized key containing the nested-group marker.
    // Check both complete and saturated sparse statistics.
    ["", '"aaa_noise":1,'].each { noise ->
        sql "TRUNCATE TABLE ${tbl}"
        sql """INSERT INTO ${tbl} VALUES
            (1, parse_to_variant('{"hot":1,${noise}"label_left__D0_ng__right":"hit","label_Key":{"leaf__D0_ng__suffix":"hit"}}')),
            (2, parse_to_variant('{"hot":1}'))"""
        ["mixedRoot.label_left__D0_ng__right", "mixedRoot.label_Key"].each { field ->
            [field + ":hit", "NOT " + field + ":hit"].each { dsl ->
                test {
                    sql """SELECT id FROM ${tbl} WHERE SEARCH('${dsl}', '{"mode":"lucene"}')"""
                    exception "SEARCH index unavailable for Variant field '" + field + "'"
                }
            }
        }
    }

    // Unrelated sparse keys may exceed the stats and dictionary limits. The rowset's
    // template still proves that the missing top-level field has no match in that rowset.
    sql "TRUNCATE TABLE ${tbl}"
    sql """INSERT INTO ${tbl} VALUES (7, parse_to_variant('{"label_Key":"hit"}'))"""
    def unrelatedKeys = (0..<4096).collectEntries {
        [("noise_" + it + "_" + ("x" * 80)): it]
    }
    unrelatedKeys["hot"] = 1
    def largeKeys = groovy.json.JsonOutput.toJson(unrelatedKeys)
    sql """INSERT INTO ${tbl} VALUES (8, parse_to_variant('${largeKeys}'))"""
    assertEquals([[7]], sql("""SELECT id FROM ${tbl} WHERE SEARCH('mixedRoot.label_Key:hit')"""))
    assertEquals([[8]], sql("""SELECT id FROM ${tbl} WHERE SEARCH('NOT mixedRoot.label_Key:hit')"""))

    // The second row has a descendant beyond the key dictionary's capacity.
    sql """INSERT INTO ${tbl} VALUES
        (9, parse_to_variant('${largeKeys}')),
        (10, parse_to_variant('{"hot":1,"label_Key":{"leaf/slash":"hit"}}'))"""
    checkLabelUnavailable()

    // Fill statistics before the slash key, then force plain pages after its dictionary entry.
    sql "TRUNCATE TABLE ${tbl}"
    sql """INSERT INTO ${tbl} VALUES
        (11, parse_to_variant('{"hot":1,"aaa_noise":1}')),
        (12, parse_to_variant('{"hot":1,"label_Key":{"leaf/slash":"hit"}}')),
        (13, parse_to_variant('${largeKeys}'))"""
    checkLabelUnavailable()

    // An empty member in either the key dictionary or the PLAIN tail is unrelated
    // to label_Key. The first row fills the sparse statistics in both cases.
    ['{"hot":1,"aaa_noise":1}', largeKeys].each { first ->
        sql "TRUNCATE TABLE ${tbl}"
        sql """INSERT INTO ${tbl} VALUES
            (14, parse_to_variant('${first}')),
            (15, parse_to_variant('{"hot":2,"":2}'))"""
        assertEquals([], sql("""SELECT id FROM ${tbl} WHERE SEARCH('mixedRoot.label_Key:hit')"""))
        def missing = "SEARCH('NOT mixedRoot.label_Key:hit')"
        assertEquals([[14], [15]], sql("SELECT id FROM ${tbl} WHERE ${missing} ORDER BY id"))
        assertEquals([[15, 2]], sql("""SELECT id, CAST(mixedRoot['hot'] AS INT) FROM ${tbl}
            WHERE ${missing} AND CAST(mixedRoot['hot'] AS INT) = 2"""))
    }

    // Pin both keys for the inherited parent index even when dynamic paths remain sparse.
    // A lower-case parent makes the dotted scalar collide with the logical name too.
    [["mixedRoot", "'string_*':TEXT,"], ["mixedRoot", ""], ["mixedroot", ""]].each { parent, template ->
        def plain = "${tbl}_plain"
        sql "DROP TABLE IF EXISTS ${plain}"
        sql """CREATE TABLE ${plain} (
            id INT NOT NULL, ${parent} VARIANT<${template}
                PROPERTIES("variant_max_subcolumns_count"="2", "variant_doc_materialization_min_rows"="0")>,
            `mixedroot.string_Key` INT,
            INDEX idx(${parent}) USING INVERTED PROPERTIES("parser"="english", "norms"="true")
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num"="1", "inverted_index_storage_format"="V3")"""
        sql """INSERT INTO ${plain} (id, ${parent}) VALUES
            (1, parse_to_variant('{"string_Key":"hit","string_key":"other"}')),
            (2, parse_to_variant('{"string_Key":"other","string_key":"hit"}'))"""
        [("${parent}.string_Key"): 1, "MIXEDROOT.string_key": 2].each { field, id ->
            def rows = sql("""SELECT id, score() AS s FROM ${plain}
                WHERE SEARCH('${field}:hit') ORDER BY s DESC LIMIT 2""")
            assertEquals([id], rows.collect { it[0] })
            assertTrue(rows[0][1].toDouble() > 0)
        }
        // The SQL parent is case-insensitive, but no row matches both JSON keys.
        def both = sql("""SELECT id, score() AS s FROM ${plain}
            WHERE SEARCH('${parent}.string_Key:hit AND ${parent}.string_key:hit')
            ORDER BY s DESC LIMIT 2""")
        assertTrue(both.isEmpty())
    }

    // A root values index cannot supply norms or postings for an inherited leaf.
    sql "DROP TABLE IF EXISTS test_variant_search_values_score"
    sql """CREATE TABLE test_variant_search_values_score (
        id INT NOT NULL, v VARIANT<PROPERTIES("variant_max_subcolumns_count"="2",
            "variant_doc_materialization_min_rows"="0")>,
        INDEX vals(v) USING INVERTED PROPERTIES("parser"="english", "variant_index_scope"="values"),
        INDEX idx(v) USING INVERTED PROPERTIES("parser"="english", "norms"="true", "support_phrase"="true")
    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num"="1", "inverted_index_storage_format"="SNII")"""
    sql """INSERT INTO test_variant_search_values_score VALUES
        (1, parse_to_variant('{"s":"hit"}')), (2, parse_to_variant('{"s":"other"}'))"""
    def scored = sql """SELECT id, score() AS s FROM test_variant_search_values_score
        WHERE SEARCH('v.s:hit') ORDER BY s DESC LIMIT 2"""
    assertEquals([1], scored.collect { it[0] })
    assertTrue(scored[0][1].toDouble() > 0)
}
