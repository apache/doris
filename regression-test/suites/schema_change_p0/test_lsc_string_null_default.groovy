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

suite("test_lsc_string_null_default") {
    sql "DROP TABLE IF EXISTS lsc_string_null_default"
    sql "SET enable_short_circuit_query=false, enable_sql_cache=false, enable_query_cache=false"
    sql """
        CREATE TABLE lsc_string_null_default (id INT NOT NULL, n INT)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true", "store_row_column" = "true",
            "disable_auto_compaction" = "true"
        )
    """
    sql "INSERT INTO lsc_string_null_default VALUES (1, 7)"
    sql """
        ALTER TABLE lsc_string_null_default ADD COLUMN (
            u VARCHAR(8) NULL DEFAULT 'NULL',
            l VARCHAR(8) NULL DEFAULT 'null',
            d VARCHAR(8) NULL DEFAULT NULL
        )
    """
    waitForSchemaChangeDone {
        sql """SHOW ALTER TABLE COLUMN WHERE TableName = 'lsc_string_null_default'
               ORDER BY CreateTime DESC LIMIT 1"""
        time 600
    }
    sql "INSERT INTO lsc_string_null_default (id, n) VALUES (2, 7)"
    sql "INSERT INTO lsc_string_null_default VALUES (3, 7, NULL, NULL, NULL)"

    qt_scan """SELECT id, u IS NULL, HEX(u), l IS NULL, HEX(l), d IS NULL, HEX(d)
               FROM lsc_string_null_default ORDER BY id"""
    qt_historical """SELECT id, u IS NULL, HEX(u), l IS NULL, HEX(l), d IS NULL, HEX(d)
                     FROM lsc_string_null_default WHERE id = 1"""
    qt_literal_filter "SELECT id FROM lsc_string_null_default WHERE u = 'NULL' ORDER BY id"
    qt_sql_null_filter "SELECT id FROM lsc_string_null_default WHERE u IS NULL ORDER BY id"
}
