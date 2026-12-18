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

suite("test_point_query_row_store_defaults", "p0") {
    sql "SET enable_sql_cache = false, enable_query_cache = false"
    sql "DROP TABLE IF EXISTS point_query_row_store_defaults"
    sql """
        CREATE TABLE point_query_row_store_defaults (id INT NOT NULL, n INT)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'store_row_column' = 'true',
            'light_schema_change' = 'true',
            'disable_auto_compaction' = 'true'
        )
    """
    sql "INSERT INTO point_query_row_store_defaults VALUES (1, 7)"
    sql """
        ALTER TABLE point_query_row_store_defaults ADD COLUMN (
            empty_s VARCHAR(30) NULL DEFAULT '',
            quoted_s VARCHAR(30) NULL DEFAULT '"abc"',
            literal_s VARCHAR(30) NULL DEFAULT 'null',
            no_default VARCHAR(30) NULL,
            score INT NULL DEFAULT '73',
            char_s CHAR(10) NULL DEFAULT '"c"',
            text_s STRING NULL DEFAULT '"s"',
            items ARRAY<INT> NULL DEFAULT '[]'
        )
    """
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='point_query_row_store_defaults' ORDER BY CreateTime DESC LIMIT 1"
        time 600
    }

    // Length and hex distinguish empty strings, quotes and the text 'null' from SQL NULL.
    def lookup = """SELECT id, length(empty_s), hex(quoted_s), hex(literal_s), no_default,
                           score, hex(char_s), hex(text_s), items
                    FROM point_query_row_store_defaults WHERE id = """
    sql "SET enable_short_circuit_query = false"
    explain {
        sql(lookup + "1")
        notContains "SHORT-CIRCUIT"
    }
    order_qt_scan(lookup + "1")

    sql "SET enable_short_circuit_query = true"
    explain {
        sql(lookup + "1")
        contains "SHORT-CIRCUIT"
    }
    order_qt_before_load(lookup + "1")
    order_qt_single_column "SELECT hex(quoted_s) FROM point_query_row_store_defaults WHERE id = 1"

    // Row 2 stores the defaults at insert time. Row 3 must return 'stored' even though
    // the default for quoted_s is '"abc"'. Row 4 stores SQL NULLs. Only row 1, written
    // before ADD COLUMN, needs the reader to supply values for the missing column IDs.
    sql "INSERT INTO point_query_row_store_defaults (id, n) VALUES (2, 7)"
    sql """
        INSERT INTO point_query_row_store_defaults VALUES
            (3, 7, '', 'stored', 'null', NULL, 73, '"c"', '"s"', []),
            (4, 7, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    """
    order_qt_old_row(lookup + "1")
    order_qt_implicit_defaults(lookup + "2")
    order_qt_explicit_values(lookup + "3")
    order_qt_explicit_nulls(lookup + "4")
}
