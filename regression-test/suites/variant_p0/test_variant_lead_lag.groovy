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

suite("test_variant_lead_lag") {
    sql "DROP TABLE IF EXISTS test_variant_lead_lag_dst"
    sql "DROP TABLE IF EXISTS test_variant_lead_lag_src"
    sql """
        CREATE TABLE test_variant_lead_lag_src (id INT, v VARIANT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    sql """
        CREATE TABLE test_variant_lead_lag_dst (id INT, v VARIANT)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
    """
    sql """INSERT INTO test_variant_lead_lag_src VALUES (1, JSON_PARSE('{"a":1}')), (2, JSON_PARSE('{"a":2}'))"""
    sql """
        INSERT INTO test_variant_lead_lag_dst
        SELECT id, LAG(v) OVER (ORDER BY id) FROM test_variant_lead_lag_src
    """
    qt_jira """
        SELECT id, v, v['a'], JSON_TYPE(v, '\$') FROM test_variant_lead_lag_dst ORDER BY id
    """
    sql """INSERT INTO test_variant_lead_lag_src VALUES (3, JSON_PARSE(JSON_QUOTE('{"a":3}'))), (4, NULL)"""
    qt_window """
        SELECT id, previous_v['a'], JSON_TYPE(previous_v, '\$'), next_v['a'], JSON_TYPE(next_v, '\$')
        FROM (
            SELECT id, LAG(v) OVER (ORDER BY id) AS previous_v, LEAD(v, 1, NULL) OVER (ORDER BY id) AS next_v
            FROM test_variant_lead_lag_src
        ) AS w
        ORDER BY id
    """
    // A V1 cast to VARIANT keeps this object in the root value.
    qt_variant_default """
        SELECT id, JSON_EXTRACT_INT(CAST(next_v AS JSON), '\$.a'), JSON_TYPE(next_v, '\$')
        FROM (
            SELECT id, LEAD(v, 1, CAST(JSON_PARSE('{"a":9}') AS VARIANT)) OVER (ORDER BY id) AS next_v
            FROM test_variant_lead_lag_src
        ) AS w
        ORDER BY id
    """
}
