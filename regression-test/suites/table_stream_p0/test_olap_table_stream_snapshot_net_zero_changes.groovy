// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

suite("test_olap_table_stream_snapshot_net_zero_changes") {
    sql "DROP STREAM IF EXISTS snapshot_net_zero_stream"
    sql "DROP TABLE IF EXISTS snapshot_net_zero_base"
    sql """
        CREATE TABLE snapshot_net_zero_base (id INT NOT NULL, v VARCHAR(20) NOT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true")
    """
    sql "INSERT INTO snapshot_net_zero_base VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four')"
    sql "SYNC"
    sql """
        CREATE STREAM snapshot_net_zero_stream ON TABLE snapshot_net_zero_base
        PROPERTIES ("type"="min_delta", "show_initial_rows"="false")
    """

    sql "INSERT INTO snapshot_net_zero_base VALUES (1, 'one')"
    sql "DELETE FROM snapshot_net_zero_base WHERE id = 2"
    sql "INSERT INTO snapshot_net_zero_base VALUES (2, 'two')"
    sql "UPDATE snapshot_net_zero_base SET v = 'intermediate' WHERE id = 3"
    sql "UPDATE snapshot_net_zero_base SET v = 'three' WHERE id = 3"
    sql "SYNC"

    // The live rows are the same as at the offset even though three keys were rewritten.
    quickTest("snapshot_restores_net_zero_keys",
            "SELECT id, v FROM snapshot_net_zero_stream@snapshot() ORDER BY id",
            "SELECT id, v FROM snapshot_net_zero_base ORDER BY id")
    quickTest("stream_still_folds_net_zero_keys",
            "SELECT COUNT(*) FROM snapshot_net_zero_stream",
            "SELECT COUNT(*) FROM snapshot_net_zero_base WHERE FALSE")
}
