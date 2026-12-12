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

// A variant subcolumn that only an index-answered filter uses is not read when no column of its
// variant is output. The debug point fails any query that reads v.desc.
suite("test_variant_filter_only_read_fault_injection", "nonConcurrent") {
    def table = "test_variant_filter_only_read_fault_injection"
    sql "DROP TABLE IF EXISTS ${table}"
    // Pin how the variants are stored, doc mode off and a subcolumn per path, so fuzzy defaults
    // cannot move desc out of the subcolumn v.desc that the debug point watches.
    sql "set default_variant_enable_doc_mode = false"
    sql """
        CREATE TABLE ${table} (
            id INT,
            v VARIANT<PROPERTIES("variant_max_subcolumns_count" = "2048")>,
            v2 VARIANT<PROPERTIES("variant_max_subcolumns_count" = "2048")>,
            INDEX idx_v (v) USING INVERTED PROPERTIES("parser" = "unicode", "support_phrase" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO ${table}
        SELECT number,
               concat('{"title":"', if(number % 2 = 0, 'cloud engineer', 'data analyst'),
                      '","desc":"', repeat(concat('word', number % 7, ' '), 20), '"}'),
               concat('{"k":', number % 5, '}')
        FROM numbers("number" = "500")
    """
    sql "sync"
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_condition_cache = false"
    sql "set enable_inverted_index_query_cache = false"

    try {
        GetDebugPoint().enableDebugPointForAllBEs("segment_iterator._read_columns_by_index",
                [column_name: "v.desc"])

        // Only index-answered filters use v.desc and nothing of v is output: v.desc is not read.
        qt_search_key "SELECT count(*), sum(id) FROM (SELECT id FROM ${table} WHERE search('v.desc:word3')) t"
        qt_match_key "SELECT count(*), sum(id) FROM (SELECT id FROM ${table} WHERE v['desc'] MATCH_ANY 'word5 word6') t"
        // A column of another variant is output.
        qt_other_variant "SELECT count(*), sum(id), sum(cast(k as int)) FROM (SELECT id, v2['k'] AS k FROM ${table} WHERE search('v.desc:word3')) t"

        // A sibling subcolumn of v is output, so every subcolumn of v is still read.
        test {
            sql "SELECT id, cast(v['title'] as string) FROM ${table} WHERE search('v.desc:word3')"
            exception "does not need to read data"
        }
        // v.desc also feeds an expression no index answers, so it is read.
        test {
            sql "SELECT id FROM ${table} WHERE search('v.desc:word3') AND length(cast(v['desc'] as string)) > 10"
            exception "does not need to read data"
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs("segment_iterator._read_columns_by_index")
    }
}
