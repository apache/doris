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

// Check the same results with or without the BE's restart-only writer opt-in.
suite("test_linked_schema_change_key_bounds", "nonConcurrent,p0") {
    if (isCloudMode()) {
        return
    }
    sql "SET enable_memtable_on_sink_node = false"
    setBeConfigTemporary([
        enable_aggregate_non_mow_key_bounds: false,
        segments_key_bounds_truncation_threshold: 64
    ]) {
        sql "DROP TABLE IF EXISTS trusted_segment_key_bounds_int"
        sql """
            CREATE TABLE trusted_segment_key_bounds_int (
                tenant_id INT NOT NULL, k2 INT NOT NULL, k3 INT NOT NULL,
                order_id INT NOT NULL, v INT NOT NULL
            ) DUPLICATE KEY(tenant_id, k2, k3, order_id)
            DISTRIBUTED BY HASH(tenant_id) BUCKETS 1
            PROPERTIES (
                "replication_num"="1", "short_key"="3", "disable_auto_compaction"="true",
                "light_schema_change"="false"
            )
        """
        sql "INSERT INTO trusted_segment_key_bounds_int VALUES (1,0,0,100,10)"
        sql "INSERT INTO trusted_segment_key_bounds_int VALUES (2,0,0,200,20),(2,0,0,201,21)"
        sql "INSERT INTO trusted_segment_key_bounds_int VALUES (3,0,0,300,30)"
        order_qt_prefix "SELECT tenant_id,order_id,v FROM trusted_segment_key_bounds_int WHERE tenant_id=1"
        order_qt_missing "SELECT tenant_id,order_id,v FROM trusted_segment_key_bounds_int WHERE tenant_id=4"
        order_qt_union "SELECT tenant_id,order_id,v FROM trusted_segment_key_bounds_int WHERE tenant_id IN (1,3)"

        // Leave the three short-key columns unchanged so ALTER uses the linked path.
        sql 'ALTER TABLE trusted_segment_key_bounds_int ADD COLUMN region_id INT KEY NOT NULL DEFAULT "0" AFTER k3'
        waitForSchemaChangeDone {
            sql "SHOW ALTER TABLE COLUMN WHERE TableName='trusted_segment_key_bounds_int' ORDER BY createtime DESC LIMIT 1"
            time 600
        }
        order_qt_inserted_default """
            SELECT tenant_id,region_id,order_id,v FROM trusted_segment_key_bounds_int
            WHERE (tenant_id=1 AND region_id=0 AND order_id=100) OR tenant_id=3
        """
        order_qt_missing_default """
            SELECT tenant_id,region_id,order_id,v FROM trusted_segment_key_bounds_int
            WHERE tenant_id=1 AND region_id=9 AND order_id=100
        """
        sql "ALTER TABLE trusted_segment_key_bounds_int DROP COLUMN order_id"
        waitForSchemaChangeDone {
            sql "SHOW ALTER TABLE COLUMN WHERE TableName='trusted_segment_key_bounds_int' ORDER BY createtime DESC LIMIT 1"
            time 600
        }
        order_qt_after_drop "SELECT tenant_id,region_id,v FROM trusted_segment_key_bounds_int WHERE tenant_id=2"

        sql "DROP TABLE IF EXISTS trusted_segment_key_bounds_varchar"
        sql """
            CREATE TABLE trusted_segment_key_bounds_varchar (
                tenant_id INT NOT NULL, k2 INT NOT NULL, k3 INT NOT NULL,
                code VARCHAR(32) NOT NULL, v INT NOT NULL
            ) DUPLICATE KEY(tenant_id, k2, k3, code)
            DISTRIBUTED BY HASH(tenant_id) BUCKETS 1
            PROPERTIES (
                "replication_num"="1", "short_key"="3", "disable_auto_compaction"="true",
                "light_schema_change"="false"
            )
        """
        sql "INSERT INTO trusted_segment_key_bounds_varchar VALUES (1,0,0,'a',10)"
        sql "INSERT INTO trusted_segment_key_bounds_varchar VALUES (1,0,0,'abc',20)"
        setBeConfigTemporary([segments_key_bounds_truncation_threshold: 6]) {
            sql "INSERT INTO trusted_segment_key_bounds_varchar VALUES (2,0,0,'abcd',30)"
        }
        order_qt_terminal_varchar "SELECT tenant_id,code,v FROM trusted_segment_key_bounds_varchar WHERE tenant_id=1 AND code='abc'"
        order_qt_truncated_varchar "SELECT tenant_id,code,v FROM trusted_segment_key_bounds_varchar WHERE tenant_id=2 AND code='abcd'"
        sql 'ALTER TABLE trusted_segment_key_bounds_varchar ADD COLUMN tail INT KEY NOT NULL DEFAULT "0" AFTER code'
        waitForSchemaChangeDone {
            sql "SHOW ALTER TABLE COLUMN WHERE TableName='trusted_segment_key_bounds_varchar' ORDER BY createtime DESC LIMIT 1"
            time 600
        }
        order_qt_nonterminal_varchar """
            SELECT tenant_id,code,tail,v FROM trusted_segment_key_bounds_varchar
            WHERE tenant_id=1 AND code IN ('a','abc') AND tail=0
        """
    }
}
