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

suite("test_short_circuit_partial_rowstore_projection", "p0") {
    sql "DROP TABLE IF EXISTS short_circuit_partial_rowstore_projection"
    sql """
        CREATE TABLE short_circuit_partial_rowstore_projection (
            k INT NOT NULL,
            v VARCHAR(20),
            w INT,
            z VARCHAR(20)
        )
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "row_store_columns" = "v,z,w",
            "replication_num" = "1"
        )
    """
    sql "INSERT INTO short_circuit_partial_rowstore_projection VALUES (7, 'seven', 70, 't')"
    sql "SET enable_sql_cache = false"
    sql "SET enable_short_circuit_query_access_column_store = true"

    sql "SET enable_short_circuit_query = false"
    explain {
        sql "SELECT v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
        notContains "SHORT-CIRCUIT"
    }
    order_qt_scan_v "SELECT v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
    order_qt_scan_v_v "SELECT v, v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
    order_qt_scan_k_v "SELECT k, v FROM short_circuit_partial_rowstore_projection WHERE k = 7"

    sql "SET enable_short_circuit_query = true"
    explain {
        sql "SELECT v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
        contains "SHORT-CIRCUIT"
    }
    order_qt_point_v "SELECT v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
    order_qt_point_v_v "SELECT v, v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
    order_qt_point_k_v "SELECT k, v FROM short_circuit_partial_rowstore_projection WHERE k = 7"
}
