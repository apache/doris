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

suite("test_array_index_virtual_slot") {
    sql "set experimental_enable_virtual_slot_for_cse = true"
    sql "set short_circuit_evaluation = false"
    sql "set enable_inverted_index_query = true"
    sql "set inverted_index_skip_threshold = 100"
    sql "set enable_no_need_read_data_opt = false"

    sql "drop table if exists test_array_index_virtual_slot"
    sql """
        create table test_array_index_virtual_slot (
            id bigint not null,
            a array<bigint> not null,
            index ix (a) using inverted
        ) duplicate key(id)
        distributed by hash(id) buckets 1
        properties ("replication_num" = "1")
    """

    // The predicate and projection share a BIGINT virtual slot.
    def positions = """
        select id, array_position(a, 9000000000)
        from test_array_index_virtual_slot
        where array_position(a, 9000000000) = id
        order by id
    """
    sql "insert into test_array_index_virtual_slot values (2, [1, 9000000000])"
    qt_single_row positions

    // Keep matches, misses and a filtered row in the same segment.
    sql "truncate table test_array_index_virtual_slot"
    sql """
        insert into test_array_index_virtual_slot values
            (0, [1]), (1, [9000000000, 9000000000]),
            (2, [1, 9000000000, 9000000000]), (3, [1, 9000000000])
    """
    qt_position positions
    qt_count """
        select id, countequal(a, 9000000000)
        from test_array_index_virtual_slot
        where countequal(a, 9000000000) = id
        order by id
    """
    qt_contains """
        select id from test_array_index_virtual_slot
        where array_contains(a, 9000000000) order by id
    """
}
