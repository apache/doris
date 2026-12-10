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

suite("topn_row_store_schema_change") {
    sql "DROP TABLE IF EXISTS topn_row_store_schema_change"
    sql """
        CREATE TABLE topn_row_store_schema_change (id INT NOT NULL, score INT NOT NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "light_schema_change" = "true",
                    "store_row_column" = "true", "disable_auto_compaction" = "true")
    """
    sql "INSERT INTO topn_row_store_schema_change VALUES (1, 10), (2, 30)"
    sql """
        ALTER TABLE topn_row_store_schema_change ADD COLUMN (
            stamp INT NOT NULL DEFAULT '41', tag VARCHAR(20) NULL DEFAULT ''
        )
    """
    sql """
        INSERT INTO topn_row_store_schema_change VALUES (3, 0, 77, 'new'), (4, 20, 0, NULL)
    """
    sql "INSERT INTO topn_row_store_schema_change (id, score) VALUES (5, 40)"

    def checkTopN = { String name ->
        def query = "id, stamp, tag FROM topn_row_store_schema_change ORDER BY score, id LIMIT 5"
        def scan = "SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=0) */ ${query}"
        def lazy = "SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=5) */ ${query}"
        explain {
            sql "VERBOSE ${lazy}"
            contains "VMaterializeNode"
            contains "column_descs_lists"
            contains "`stamp` int NOT NULL"
        }
        quickTest(name, scan, lazy)
    }
    sql "SET sort_phase_num = 1"
    checkTopN("mixed_schema_gather")
    sql "SET sort_phase_num = 2"
    checkTopN("mixed_schema_merge")

    // A field with the old stamp UID is present in some JSONB rows after re-adding the name.
    sql "ALTER TABLE topn_row_store_schema_change DROP COLUMN stamp"
    sql "ALTER TABLE topn_row_store_schema_change ADD COLUMN stamp INT NOT NULL DEFAULT '17'"
    checkTopN("readded_column")
}
