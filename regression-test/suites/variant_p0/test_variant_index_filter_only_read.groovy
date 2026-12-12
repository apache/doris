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

// A variant subcolumn that only an index-answered filter uses is not read from the data pages
// when no column of its variant is output. Whatever is selected (only the key, the filtered
// subcolumn, a sibling, or the whole variant) must come back the same with the index on and off.
suite("test_variant_index_filter_only_read") {
    def table = "test_variant_index_filter_only_read"
    sql "DROP TABLE IF EXISTS ${table}"
    // Pin how v is stored, doc mode off and a subcolumn per path, so fuzzy defaults cannot move
    // its paths out of the subcolumns.
    sql "set default_variant_enable_doc_mode = false"
    sql """
        CREATE TABLE ${table} (
            id INT,
            v VARIANT<PROPERTIES("variant_max_subcolumns_count" = "2048")>,
            INDEX idx_v (v) USING INVERTED PROPERTIES(
                "parser" = "unicode", "lower_case" = "true", "support_phrase" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO ${table}
        SELECT number, concat('{"title":"',
                   element_at(['software engineer', 'sales manager', 'cloud engineer', 'data analyst'],
                              number % 4 + 1),
                   '","desc":"', repeat(concat('word', number % 7, ' '), 50),
                   'python sql","n":', number % 10,
                   ',"fs":"', if(number % 2 = 0, 'true', 'false'), '","o":{"city":"',
                   element_at(['manila', 'berlin', 'pune'], number % 3 + 1), '"}}')
        FROM numbers("number" = "3000")
    """
    sql "sync"
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_condition_cache = false"
    sql "set enable_inverted_index_query_cache = false"

    def filters = [
        match_phrase : "v['title'] MATCH_PHRASE 'cloud engineer'",
        match_any    : "v['desc'] MATCH_ANY 'word5 word6'",
        nested_path  : "v['o']['city'] MATCH 'manila' AND v['title'] MATCH 'engineer'",
        cast_eq      : "cast(v['n'] as int) = 4",
        // The subcolumn also feeds an expression no index answers, so it is still read.
        cast_and_expr: "cast(v['n'] as int) = 4 AND cast(v['n'] as boolean)",
        // A conjunct that is only a cast of the subcolumn.
        cast_root    : "v['fs'] MATCH 'true' AND cast(v['fs'] as boolean)",
        length_expr  : "v['title'] MATCH_ANY 'engineer' AND length(cast(v['title'] as string)) > 14",
    ]
    def outputs = [
        key_only : ["id"],
        filtered : ["id", "cast(v['title'] as string)", "cast(v['desc'] as string)"],
        sibling  : ["id", "cast(v['o']['city'] as string)", "cast(v['n'] as int)"],
        variant  : ["id", "cast(v as string)"],
    ]
    def check = { String tag, String filter, String mode ->
        outputs.each { name, columns ->
            def select = columns.join(", ")
            def named = columns.withIndex().collect { c, i -> "${c} AS c${i}" }.join(", ")
            def digest = "concat_ws('|', ${(0..<columns.size()).collect { "cast(c${it} as string)" }.join(', ')})"
            "qt_${tag}_${name}_${mode}_sum"("""
                SELECT count(*), sum(c0), sum(murmur_hash3_32(${digest})) FROM (
                    SELECT ${named} FROM ${table} WHERE ${filter}) t""")
            "order_qt_${tag}_${name}_${mode}_rows"(
                    "SELECT ${select} FROM ${table} WHERE ${filter} ORDER BY id LIMIT 3")
        }
    }
    filters.each { tag, filter ->
        [index_on: "true", index_off: "false"].each { mode, index ->
            sql "set enable_inverted_index_query = ${index}"
            check(tag, filter, mode)
        }
    }

    // SEARCH needs the index, so it has no index-off run; each must match the MATCH filter it
    // stands for above.
    sql "set enable_inverted_index_query = true"
    def searches = [
        search_phrase: "search('v.title:\"cloud engineer\"')",
        search_any   : "search('v.desc:ANY(word5 word6)')",
        search_nested: "search('v.o.city:manila AND v.title:engineer')",
        search_length: "search('v.title:engineer') AND length(cast(v['title'] as string)) > 14",
    ]
    searches.each { tag, filter -> check(tag, filter, "index_on") }
}
