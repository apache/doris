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

suite("test_variant_values_index_sorted_schema_change", "p0,nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "SET debug_variant_enable_nested_group=false"
        sql "SET debug_variant_enable_doc_mode=false"
        sql "SET enable_sql_cache=false"
        sql "SET enable_query_cache=false"
        sql "SET enable_condition_cache=false"
        sql "SET enable_match_without_inverted_index=false"
        sql "DROP TABLE IF EXISTS vvi_sorted_sc"
        sql """CREATE TABLE vvi_sorted_sc(k1 INT, k2 INT, v VARIANT,
            INDEX values_idx(v) USING INVERTED PROPERTIES("variant_index_scope"="values","parser"="english"))
            DUPLICATE KEY(k1,k2) DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES("replication_num"="1","disable_auto_compaction"="true",
                       "inverted_index_storage_format"="SNII","variant_escape_dots_in_keys"="false")"""
        sql """INSERT INTO vvi_sorted_sc VALUES
            (1,2,parse_to_variant('{"s":"hello"}')),
            (2,1,parse_to_variant('{"s":"other"}'))"""
        assertEquals([[1, 2]], sql("SELECT k1,k2 FROM vvi_sorted_sc WHERE v MATCH_ANY 'hello'"))

        // Changing the key order runs the sorting rewrite, including the intermediate rowset.
        sql "ALTER TABLE vvi_sorted_sc ORDER BY (k2,k1,v)"
        waitForSchemaChangeDone {
            sql "SHOW ALTER TABLE COLUMN WHERE TableName='vvi_sorted_sc' ORDER BY CreateTime DESC LIMIT 1"
            time 120
        }
        assertTrue(sql("SHOW CREATE TABLE vvi_sorted_sc")[0][1].contains("DUPLICATE KEY(`k2`, `k1`)"))
        assertEquals([[1, 2]], sql("SELECT k1,k2 FROM vvi_sorted_sc WHERE v MATCH_ANY 'hello'"))
        assertEquals([[2, 1]], sql("SELECT k1,k2 FROM vvi_sorted_sc WHERE v MATCH_ANY 'other'"))

        // Removing the index and changing the key order in one rewrite leaves the target
        // without the V2 requirement. The read block must match that target representation.
        setFeConfigTemporary([enable_light_index_change: false]) {
            sql "ALTER TABLE vvi_sorted_sc DROP INDEX values_idx, ORDER BY (k1,k2,v)"
            waitForSchemaChangeDone {
                sql "SHOW ALTER TABLE COLUMN WHERE TableName='vvi_sorted_sc' ORDER BY CreateTime DESC LIMIT 1"
                time 120
            }
            assertEquals([], sql("SHOW INDEX FROM vvi_sorted_sc"))
            assertEquals([[1, 2, "hello"], [2, 1, "other"]], sql("""
                SELECT k1,k2,CAST(v['s'] AS STRING) FROM vvi_sorted_sc ORDER BY k1,k2
            """))
        }
    }
}
