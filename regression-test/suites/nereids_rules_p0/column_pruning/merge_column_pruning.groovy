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

suite("merge_column_pruning") {
    // Both rowsets must be visible before comparing the two scan modes.
    sql "SET insert_visible_timeout_return_mode = 'error'"

    sql "DROP TABLE IF EXISTS mcp_mor"
    sql """
        CREATE TABLE mcp_mor (k VARCHAR(16), k2 INT, v VARCHAR(16), seq BIGINT)
        UNIQUE KEY(k, k2) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "enable_unique_key_merge_on_write" = "false", "sequence_mapping.seq" = "v")
    """
    // Equal-length keys must stay distinct. The older row wins on sequence for ('aa', 1).
    sql "INSERT INTO mcp_mor VALUES ('aa', 1, 'winner', 9), ('bb', 1, 'x', 1)"
    sql "INSERT INTO mcp_mor VALUES ('aa', 1, 'lost', 2), ('aa', 2, 'yy', 3)"
    def mor = "length(k), k2 IS NULL, length(v), seq IS NULL FROM mcp_mor ORDER BY 1, 2, 3, 4"
    explain {
        sql "SELECT ${mor}"
        notContains "k.OFFSET"
        notContains "k2.NULL"
        notContains "seq.NULL"
        contains "v.OFFSET"
    }
    check_sqls_result_equal("SELECT ${mor}", "SELECT /*+ SET_VAR(enable_prune_nested_column=false) */ ${mor}")

    sql "DROP TABLE IF EXISTS mcp_agg"
    sql """
        CREATE TABLE mcp_agg (
            k VARCHAR(16), k2 INT, v VARCHAR(16) MAX, n INT SUM,
            arr ARRAY<STRING> REPLACE, txt STRING REPLACE,
            kept STRING REPLACE_IF_NOT_NULL, marker INT REPLACE
        )
        AGGREGATE KEY(k, k2) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    // MAX must compare the strings before LENGTH is evaluated. 'zzz' wins over 'aaaa'.
    // The newer row replaces arr, txt and marker, but its NULL must not replace kept.
    sql """
        INSERT INTO mcp_agg VALUES
            ('aa', 1, 'zzz', 1, ['old'], 'old', 'keep', 1),
            ('bb', 1, 'x', NULL, NULL, NULL, NULL, NULL)
    """
    sql """
        INSERT INTO mcp_agg VALUES
            ('aa', 1, 'aaaa', 2, ['new', 'items'], 'longer', NULL, NULL),
            ('aa', 2, 'yy', 3, [], '', 'y', 2)
    """
    def agg = """length(k), k2 IS NULL, length(v), n IS NULL,
                 cardinality(arr), length(txt), length(kept), marker IS NULL
                 FROM mcp_agg ORDER BY 1, 2, 3, 4, 5, 6, 7, 8"""
    explain {
        sql "SELECT ${agg}"
        notContains "k.OFFSET"
        notContains "k2.NULL"
        notContains "v.OFFSET"
        notContains "n.NULL"
        contains "arr.OFFSET"
        contains "txt.OFFSET"
        contains "kept.OFFSET"
        contains "marker.NULL"
    }
    check_sqls_result_equal("SELECT ${agg}", "SELECT /*+ SET_VAR(enable_prune_nested_column=false) */ ${agg}")
}
