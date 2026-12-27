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

suite("adaptive_segment_meta_v3") {
    sql "DROP TABLE IF EXISTS adaptive_segment_meta_v3"
    sql """
        CREATE TABLE adaptive_segment_meta_v3 (
            id INT NOT NULL,
            measure FLOAT NOT NULL,
            amount DECIMAL(12, 2) NOT NULL,
            payload STRING NOT NULL
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "storage_format" = "V3",
            "disable_auto_compaction" = "true"
        )
    """
    sql """
        INSERT INTO adaptive_segment_meta_v3
        SELECT number, 1000 + number % 4, CAST(number * 1.25 AS DECIMAL(12, 2)),
               CONCAT(REPEAT('x', 1024 + number), CAST(number AS STRING))
        FROM numbers("number" = "16")
    """
    sql "SET preferred_block_size_bytes = 1048576"
    sql "SET batch_size = 8192"

    // Non-key predicate: the segment can be rejected without opening payload's metadata.
    qt_pruned """
        SELECT id, payload FROM adaptive_segment_meta_v3 WHERE measure >= 3000 ORDER BY id
    """
    qt_narrow """
        SELECT id, amount, LENGTH(payload) FROM adaptive_segment_meta_v3
        WHERE measure >= 1000 AND measure < 1001 ORDER BY id
    """
    qt_all_columns """
        SELECT id, measure, amount, LENGTH(payload), MD5(payload)
        FROM adaptive_segment_meta_v3 ORDER BY id
    """
    sql "ALTER TABLE adaptive_segment_meta_v3 ADD COLUMN added INT DEFAULT '42'"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName = 'adaptive_segment_meta_v3' ORDER BY createtime DESC LIMIT 1"
        time 600
    }
    qt_old_segment_default """
        SELECT id, added, LENGTH(payload) FROM adaptive_segment_meta_v3 ORDER BY id
    """
}
