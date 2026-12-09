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

// Keep the short-key prefix unchanged so historical local rowsets can remain linked.
suite("test_linked_schema_change_key_bounds", "p0") {
    sql "DROP TABLE IF EXISTS test_linked_schema_change_key_bounds"
    sql """
        CREATE TABLE test_linked_schema_change_key_bounds (
            k1 INT NOT NULL,
            k2 INT NOT NULL,
            k3 INT NOT NULL,
            k4 INT NOT NULL,
            v INT NOT NULL
        )
        DUPLICATE KEY(k1, k2, k3, k4)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "short_key" = "3",
            "disable_auto_compaction" = "true",
            "light_schema_change" = "false"
        )
    """
    sql "INSERT INTO test_linked_schema_change_key_bounds VALUES (1,2,3,100,10),(1,2,3,200,20)"
    sql "INSERT INTO test_linked_schema_change_key_bounds VALUES (2,2,3,300,30),(2,2,3,400,40)"
    order_qt_initial "SELECT * FROM test_linked_schema_change_key_bounds"

    sql 'ALTER TABLE test_linked_schema_change_key_bounds ADD COLUMN k5 INT KEY NOT NULL DEFAULT "0" AFTER k3'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    order_qt_added_key "SELECT k1,k2,k3,k5,k4,v FROM test_linked_schema_change_key_bounds"
    sql "INSERT INTO test_linked_schema_change_key_bounds VALUES (1,2,3,9,500,50),(3,2,3,8,600,60)"
    order_qt_mixed "SELECT k1,k2,k3,k5,k4,v FROM test_linked_schema_change_key_bounds"
    order_qt_default_filter "SELECT k1,k2,k3,k5,k4,v FROM test_linked_schema_change_key_bounds WHERE k5=0 AND k4>=200"

    sql "ALTER TABLE test_linked_schema_change_key_bounds DROP COLUMN k4"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    order_qt_dropped_tail "SELECT k1,k2,k3,k5,v FROM test_linked_schema_change_key_bounds"
    sql "ALTER TABLE test_linked_schema_change_key_bounds DROP COLUMN k5"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    order_qt_dropped_again "SELECT k1,k2,k3,v FROM test_linked_schema_change_key_bounds"
    order_qt_totals "SELECT k1,COUNT(*),SUM(v) FROM test_linked_schema_change_key_bounds GROUP BY k1"

    sql 'ALTER TABLE test_linked_schema_change_key_bounds ADD COLUMN v2 INT NOT NULL DEFAULT "7"'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    order_qt_value_only "SELECT k1,k2,k3,v,v2 FROM test_linked_schema_change_key_bounds"
}
