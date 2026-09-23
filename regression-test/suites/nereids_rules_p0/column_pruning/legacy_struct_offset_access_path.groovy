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

// Legacy struct field names must remain data paths during nested-column pruning.

suite("legacy_struct_offset_access_path") {
    sql "set enable_prune_nested_column = true"
    // ─── Struct fields literally named `null` / `offset` ───────────────────────
    // Legacy DATA paths must keep routing these names as data fields, so projections
    // and predicates return real data instead of pruned defaults.
    sql """ DROP TABLE IF EXISTS ncp_meta_name_tbl """
    sql """
        CREATE TABLE ncp_meta_name_tbl (
            id  INT,
            s   STRUCT<`null`: STRING, `offset`: STRING> NULL
        ) ENGINE = OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """
        INSERT INTO ncp_meta_name_tbl VALUES
            (1, named_struct('null', 'n1', 'offset', 'off1')),
            (2, named_struct('null', null, 'offset', 'longer_offset')),
            (3, named_struct('null', 'n3', 'offset', null)),
            (4, null)
    """

    explain {
        sql "select length(element_at(s, 'offset')) from ncp_meta_name_tbl"
        contains "nested columns"
        contains "s.offset"
    }
    order_qt_35 "select id, length(element_at(s, 'offset')) from ncp_meta_name_tbl"

    order_qt_36 "select id, element_at(s, 'null'), element_at(s, 'offset') from ncp_meta_name_tbl"

    explain {
        sql "select 1 from ncp_meta_name_tbl where element_at(s, 'null') is null"
        contains "nested columns"
        contains "s.null"
    }
    order_qt_37 "select id from ncp_meta_name_tbl where element_at(s, 'null') is null"

    order_qt_38 "select id from ncp_meta_name_tbl where element_at(s, 'offset') is not null"

    order_qt_39 "select id, s is null, element_at(s, 'offset') from ncp_meta_name_tbl where s is not null"
}
