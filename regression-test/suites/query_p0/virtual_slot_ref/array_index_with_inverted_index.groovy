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

suite("array_index_with_inverted_index") {
    multi_sql """
        set experimental_enable_virtual_slot_for_cse=true;
        set short_circuit_evaluation=false;
        set enable_inverted_index_query=true;
        set inverted_index_skip_threshold=100;
        set enable_no_need_read_data_opt=false;
        drop table if exists array_index_with_inverted_index force;
        create table array_index_with_inverted_index (
            id bigint not null,
            a array<bigint> not null,
            index ix (a) using inverted
        ) duplicate key(id)
        distributed by hash(id) buckets 1
        properties("replication_num" = "1");
        insert into array_index_with_inverted_index values
            (0, [1, 2]),
            (1, [9000000000, 9000000000]),
            (2, [1, 9000000000]),
            (3, [1, 9000000000]);
    """

    qt_array_position """
        select id, array_position(a, 9000000000) from array_index_with_inverted_index
        where array_position(a, 9000000000) = id order by id;
    """
    qt_countequal """
        select id, countequal(a, 9000000000) from array_index_with_inverted_index
        where countequal(a, 9000000000) = id + 1 order by id;
    """
    qt_array_contains """
        select id from array_index_with_inverted_index
        where array_contains(a, 9000000000) order by id;
    """
}
