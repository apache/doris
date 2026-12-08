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

import org.apache.doris.regression.action.ProfileAction
import java.util.regex.Pattern

suite("test_linked_schema_change_key_bounds_query", "nonConcurrent") {
    sql "DROP TABLE IF EXISTS test_linked_schema_change_key_bounds_query"
    sql """
        CREATE TABLE test_linked_schema_change_key_bounds_query (
            k1 INT NOT NULL,
            v INT NOT NULL
        ) DUPLICATE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "short_key" = "1",
            "disable_auto_compaction" = "true",
            "light_schema_change" = "false"
        )
    """
    sql "INSERT INTO test_linked_schema_change_key_bounds_query VALUES (10,100)"
    sql "INSERT INTO test_linked_schema_change_key_bounds_query VALUES (20,200)"
    sql 'ALTER TABLE test_linked_schema_change_key_bounds_query ADD COLUMN k2 INT KEY NOT NULL DEFAULT "0" AFTER k1'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds_query' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    sql "INSERT INTO test_linked_schema_change_key_bounds_query VALUES (30,0,300)"
    sql "SET enable_profile = true"
    def token = "key_bounds_query_" + UUID.randomUUID().toString().replace("-", "")
    order_qt_full_point "SELECT /* ${token} */ k1,k2,v FROM test_linked_schema_change_key_bounds_query WHERE k1=10 AND k2=0"
    // The BE UT separately checks pre-open iterator counts, so scanning all segments
    // cannot pass. This profile check verifies pruning is also visible from SQL.
    def profile = new ProfileAction(context).getProfileBySql(token).toString()
    def matcher = Pattern.compile("NumSegmentFiltered:\\s*([0-9,]+)").matcher(profile)
    long filtered = 0
    while (matcher.find()) {
        filtered += Long.parseLong(matcher.group(1).replace(",", ""))
    }
    logger.info("key bounds SQL profile: ${profile}")
    assertTrue(filtered > 0)
    // A zonemap-only implementation must not satisfy this check: the hook lives
    // before iterator creation, exclusively in segments_key_bounds rejection.
    GetDebugPoint().enableDebugPointForAllBEs("BetaRowsetReader::key_bounds_pruned")
    try {
        test {
            sql "SELECT k1,k2,v FROM test_linked_schema_change_key_bounds_query WHERE k1=10 AND k2=0"
            exception "segment key bounds pruning reached"
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs("BetaRowsetReader::key_bounds_pruned")
    }
    order_qt_union "SELECT k1,k2,v FROM test_linked_schema_change_key_bounds_query WHERE k1 IN (10,30) AND k2=0"
    order_qt_range "SELECT k1,k2,v FROM test_linked_schema_change_key_bounds_query WHERE k1>=10 AND k1<=20 AND k2=0"
    sql 'ALTER TABLE test_linked_schema_change_key_bounds_query ADD COLUMN v2 INT NOT NULL DEFAULT "7"'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds_query' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    order_qt_value_only "SELECT * FROM test_linked_schema_change_key_bounds_query WHERE k1=10 AND k2=0"
    sql 'ALTER TABLE test_linked_schema_change_key_bounds_query ADD COLUMN k3 INT KEY NOT NULL DEFAULT "9" AFTER k2'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName='test_linked_schema_change_key_bounds_query' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    order_qt_relinked "SELECT * FROM test_linked_schema_change_key_bounds_query WHERE k1=10 AND k2=0 AND k3=9"

    sql "DROP TABLE IF EXISTS test_key_bounds_varchar_int_query"
    sql """
        CREATE TABLE test_key_bounds_varchar_int_query (
            k1 VARCHAR(32) NOT NULL,
            k2 INT NOT NULL,
            v INT NOT NULL
        ) DUPLICATE KEY(k1,k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num"="1", "short_key"="1", "disable_auto_compaction"="true")
    """
    sql "INSERT INTO test_key_bounds_varchar_int_query VALUES ('a',0,1)"
    sql "INSERT INTO test_key_bounds_varchar_int_query SELECT concat('a',char(1),'z'),0,2"
    sql "INSERT INTO test_key_bounds_varchar_int_query VALUES ('z',0,3)"
    order_qt_varchar_point "SELECT hex(k1),k2,v FROM test_key_bounds_varchar_int_query WHERE k1='a' AND k2=0"
    order_qt_varchar_range "SELECT hex(k1),k2,v FROM test_key_bounds_varchar_int_query WHERE k1>='a' AND k1<=concat('a',char(1),'z') AND k2=0"
}
