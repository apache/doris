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
    def tbl = "test_variant_search_sparse_stats_and_score"
    sql "DROP TABLE IF EXISTS ${tbl}"
    sql """CREATE TABLE ${tbl} (
        id INT NOT NULL,
        mixedRoot VARIANT<'string_*':TEXT, PROPERTIES(
            "variant_max_subcolumns_count"="1", "variant_max_sparse_column_statistics_size"="1",
            "variant_enable_typed_paths_to_sparse"="false", "variant_sparse_hash_shard_count"="1")>,
        INDEX idx(mixedRoot) USING INVERTED PROPERTIES(
            "field_pattern"="string_*", "parser"="english", "norms"="true")
    ) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num"="1", "inverted_index_storage_format"="V3",
               "disable_auto_compaction"="true")"""
    sql """INSERT INTO ${tbl} VALUES
        (1, parse_to_variant('{"string_Key":"hit","string_key":"other"}')),
        (2, parse_to_variant('{"string_Key":"other","string_key":"hit"}'))"""
    sql """INSERT INTO ${tbl} VALUES (3, parse_to_variant('{"noise_a":1,"noise_b":2,"noise_c":3}'))"""
    // A whole segment has unrelated sparse keys. Its missing leaf matches no rows;
    // complementing that leaf must retain the unrelated row.
    assertEquals([[2], [3]], sql("""SELECT id FROM ${tbl}
        WHERE SEARCH('NOT mixedRoot.string_Key:hit', '{"mode":"lucene"}') ORDER BY id"""))
    // Scalar paths with different key casing must bind their own index and score.
    ["string_Key": 1, "string_key": 2].each { key, id ->
        def pred = """SEARCH('mixedRoot.${key}:hit', '{"mode":"lucene"}')"""
        assertEquals([[id]], sql("SELECT id FROM ${tbl} WHERE ${pred}"))
        def rows = sql("SELECT id, score() AS s FROM ${tbl} WHERE ${pred} ORDER BY s LIMIT 10")
        assertEquals([id], rows.collect { it[0] })
        assertTrue(rows[0][1].toDouble() > 0)
    }

    // Only the descendant is present. Its numeric input must be stored as template TEXT
    // even across '/', and SEARCH on the unindexed parent must not silently skip it.
    sql """INSERT INTO ${tbl} VALUES
        (4, parse_to_variant('{"hot":2,"aaa_noise":1}')),
        (5, parse_to_variant('{"hot":2,"string_Key":{"leaf/slash":42}}')),
        (6, parse_to_variant('{"hot":2}'))"""
    assertEquals([['{"leaf/slash":"42"}']], sql("""
        SELECT CAST(mixedRoot['string_Key'] AS STRING) FROM ${tbl} WHERE id = 5
    """))
    ["mixedRoot.string_Key:hit", "NOT mixedRoot.string_Key:hit"].each { dsl ->
        test {
            sql """SELECT id FROM ${tbl} WHERE SEARCH('${dsl}', '{"mode":"lucene"}')"""
            exception "SEARCH index unavailable for Variant field 'mixedRoot.string_Key'"
        }
    }

    // An inherited parent index also needs the physical suffix when collecting BM25 statistics.
    def plain = "${tbl}_plain"
    sql "DROP TABLE IF EXISTS ${plain}"
    sql """CREATE TABLE ${plain} (
        id INT NOT NULL, mixedRoot VARIANT,
        INDEX idx(mixedRoot) USING INVERTED PROPERTIES("parser"="english", "norms"="true")
    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES("replication_num"="1", "inverted_index_storage_format"="V3")"""
    sql """INSERT INTO ${plain} VALUES
        (1, parse_to_variant('{"string_Key":"hit","string_key":"other"}')),
        (2, parse_to_variant('{"string_Key":"other","string_key":"hit"}'))"""
    ["mixedRoot.string_Key": 1, "MIXEDROOT.string_key": 2].each { field, id ->
        def rows = sql("""SELECT id, score() AS s FROM ${plain}
            WHERE SEARCH('${field}:hit') ORDER BY s DESC LIMIT 2""")
        assertEquals([id], rows.collect { it[0] })
        assertTrue(rows[0][1].toDouble() > 0)
    }
}
