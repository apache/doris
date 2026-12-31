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
suite("test_map_dot_order") {
    sql "set enable_sql_cache=false"
    sql "set experimental_enable_virtual_slot_for_cse=false"
    sql "DROP TABLE IF EXISTS test_map_dot_order"
    sql """CREATE TABLE test_map_dot_order (id INT NOT NULL, m MAP<INT,FLOAT> NOT NULL)
           DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
           PROPERTIES ("replication_num"="1")"""
    sql """INSERT INTO test_map_dot_order VALUES
           (1,map(3,1073741824,2,-1073741824,1,1)), (2,map(1,-2))"""
    sql "SYNC"

    // Adding 1 before the two large terms loses it to rounding. Exercise ties
    // and a literal larger than row 1 but no larger than the full batch.
    for (def keys : ["1,1,2,1,3,1", "1,1,2,1,3,1,4,1"]) {
        def literal = "CAST(map(${keys}) AS MAP<INT,FLOAT>)"
        for (def args : ["m,${literal}", "${literal},m"]) {
            def query = "SELECT inner_product(${args}) FROM test_map_dot_order"
            def mixed = sql "${query} ORDER BY id"
            def single = sql "${query} WHERE id=1"
            assertEquals(2, mixed.size())
            assertEquals(1, single.size())
            assertEquals(single[0], mixed[0])
            assertTrue(mixed[1][0].toString().toDouble() == -2.0d)
        }
    }
    sql "DROP TABLE test_map_dot_order"
}
