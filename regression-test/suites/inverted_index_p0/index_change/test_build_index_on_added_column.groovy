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

suite("test_build_index_on_added_column", "inverted_index") {
    if (isCloudMode()) {
        return
    }

    sql "SET enable_common_expr_pushdown = true"
    sql "SET enable_match_without_inverted_index = false"

    for (String format : ["V2", "SNII"]) {
        sql "DROP TABLE IF EXISTS build_index_on_added_column"
        sql """
            CREATE TABLE build_index_on_added_column (
                id INT,
                title TEXT,
                INDEX idx_title(title) USING INVERTED PROPERTIES("parser" = "english")
            )
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "light_schema_change" = "true",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "${format}"
            )
        """

        sql "INSERT INTO build_index_on_added_column VALUES (1, 'historical'), (2, 'historical')"
        sql "ALTER TABLE build_index_on_added_column ADD COLUMN new_text TEXT NULL"
        sql "ALTER TABLE build_index_on_added_column ADD COLUMN default_text STRING NOT NULL DEFAULT 'apple'"
        sql "ALTER TABLE build_index_on_added_column ADD COLUMN default_int INT NOT NULL DEFAULT '7'"
        sql """
            CREATE INDEX idx_new_text ON build_index_on_added_column(new_text)
            USING INVERTED PROPERTIES("parser" = "english")
        """
        sql """
            CREATE INDEX idx_default_text ON build_index_on_added_column(default_text)
            USING INVERTED PROPERTIES("parser" = "english")
        """
        sql "CREATE INDEX idx_default_int ON build_index_on_added_column(default_int) USING INVERTED"

        wait_for_last_col_change_finish("build_index_on_added_column", 60000)

        sql "BUILD INDEX idx_new_text ON build_index_on_added_column"
        wait_for_last_build_index_finish("build_index_on_added_column", 60000)
        sql "BUILD INDEX idx_default_text ON build_index_on_added_column"
        wait_for_last_build_index_finish("build_index_on_added_column", 60000)
        sql "BUILD INDEX idx_default_int ON build_index_on_added_column"
        wait_for_last_build_index_finish("build_index_on_added_column", 60000)

        sql "INSERT INTO build_index_on_added_column VALUES (3, 'recent', 'searchable', 'banana', 8)"

        "order_qt_${format}_multi_match"("SELECT id FROM build_index_on_added_column WHERE multi_match(new_text, 'any', 'searchable')")
        "order_qt_${format}_search_nullable"("SELECT id FROM build_index_on_added_column WHERE search('new_text:searchable')")
        "order_qt_${format}_search_default"("SELECT id FROM build_index_on_added_column WHERE search('default_text:apple')")
        // SEARCH() cannot run without the index, unlike a comparison predicate.
        "order_qt_${format}_search_default_int"("SELECT id FROM build_index_on_added_column WHERE search('default_int:7')")
        "order_qt_${format}_match_default"("SELECT id FROM build_index_on_added_column WHERE default_text MATCH_ANY 'apple'")
        "order_qt_${format}_preserved_index"("SELECT id FROM build_index_on_added_column WHERE search('title:historical')")

        // The old segments still store a dropped column with the same name. The index must cover
        // the new column's default, also after compaction merges the old rowsets.
        sql "DROP TABLE IF EXISTS build_index_on_readded_column"
        sql """
            CREATE TABLE build_index_on_readded_column (
                id INT,
                c TEXT
            )
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "light_schema_change" = "true",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "${format}"
            )
        """

        sql "INSERT INTO build_index_on_readded_column VALUES (1, 'dropped')"
        sql "INSERT INTO build_index_on_readded_column VALUES (2, 'dropped')"
        sql "ALTER TABLE build_index_on_readded_column DROP COLUMN c"
        wait_for_last_col_change_finish("build_index_on_readded_column", 60000)
        sql "ALTER TABLE build_index_on_readded_column ADD COLUMN c STRING NOT NULL DEFAULT 'apple'"
        wait_for_last_col_change_finish("build_index_on_readded_column", 60000)
        sql """
            CREATE INDEX idx_readded ON build_index_on_readded_column(c)
            USING INVERTED PROPERTIES("parser" = "english")
        """
        wait_for_last_col_change_finish("build_index_on_readded_column", 60000)
        sql "BUILD INDEX idx_readded ON build_index_on_readded_column"
        wait_for_last_build_index_finish("build_index_on_readded_column", 60000)

        "order_qt_${format}_readded_default"("SELECT id FROM build_index_on_readded_column WHERE c MATCH_ANY 'apple'")
        "order_qt_${format}_readded_dropped"("SELECT id FROM build_index_on_readded_column WHERE c MATCH_ANY 'dropped'")
        trigger_and_wait_compaction("build_index_on_readded_column", "full")
        "order_qt_${format}_readded_compacted"("SELECT id FROM build_index_on_readded_column WHERE search('c:apple')")

        // An added ARRAY column needs its element type to open the index built from the default.
        sql "DROP TABLE IF EXISTS build_index_on_added_array"
        sql """
            CREATE TABLE build_index_on_added_array (
                id INT,
                title TEXT
            )
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "light_schema_change" = "true",
                "disable_auto_compaction" = "true",
                "inverted_index_storage_format" = "${format}"
            )
        """

        sql "INSERT INTO build_index_on_added_array VALUES (1, 'historical'), (2, 'historical')"
        sql "ALTER TABLE build_index_on_added_array ADD COLUMN tags ARRAY<STRING> NOT NULL DEFAULT '[]'"
        wait_for_last_col_change_finish("build_index_on_added_array", 60000)
        sql "CREATE INDEX idx_tags ON build_index_on_added_array(tags) USING INVERTED"
        wait_for_last_col_change_finish("build_index_on_added_array", 60000)
        sql "BUILD INDEX idx_tags ON build_index_on_added_array"
        wait_for_last_build_index_finish("build_index_on_added_array", 60000)

        sql "INSERT INTO build_index_on_added_array VALUES (3, 'recent', ['searchable'])"

        "order_qt_${format}_array_match"("SELECT id FROM build_index_on_added_array WHERE tags MATCH_ANY 'searchable'")
    }
}
