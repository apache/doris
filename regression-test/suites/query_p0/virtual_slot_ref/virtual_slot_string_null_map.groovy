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

suite("virtual_slot_string_null_map") {
    sql "set enable_sql_cache=false"
    sql "set experimental_enable_virtual_slot_for_cse=true"
    sql "set short_circuit_evaluation=false"
    sql "drop table if exists virtual_slot_string_null_map"
    sql """
        CREATE TABLE virtual_slot_string_null_map (
            id INT NOT NULL, n INT NULL, s STRING NOT NULL, m INT NOT NULL
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    // Keep both rows in one batch. The inner REPEAT returns ['x', NULL].
    // CONCAT shares its NULL map with the cached result of the inner REPEAT.
    sql """
        INSERT INTO virtual_slot_string_null_map VALUES
            (0, 1, repeat('a', 4194304), 0), (1, NULL, '', 0)
    """
    sql "set preferred_block_size_bytes=16777216"
    sql "set enable_reserve_memory=false"
    // The input and CONCAT each need an 8 MiB buffer. A copy of CONCAT needs
    // another 16 MiB. The outer REPEAT needs no characters because m is zero.
    sql "set exec_mem_limit='26M'"
    def query = """
        SELECT repeat('x', n) FROM virtual_slot_string_null_map
        WHERE ifnull(length(repeat(concat(repeat('x', n), s), m)), m) = id
        ORDER BY id
    """
    explain {
        sql query
        contains "virtualColumn=repeat("
        verbose true
    }
    qt_shared_map query
}
