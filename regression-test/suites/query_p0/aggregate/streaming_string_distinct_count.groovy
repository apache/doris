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

suite("streaming_string_distinct_count") {
    sql "set agg_phase=2"
    sql "set parallel_pipeline_task_num=8"
    sql "set enable_local_exchange_before_streaming_agg=false"
    sql "DROP TABLE IF EXISTS streaming_string_distinct_count"
    sql """
        CREATE TABLE streaming_string_distinct_count (
            id INT NOT NULL,
            g VARCHAR(64),
            k VARCHAR(128)
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES('replication_num'='1')
    """
    sql """
        INSERT INTO streaming_string_distinct_count
        SELECT number,
               CASE WHEN number < 60000 THEN ''
                    WHEN number < 120000 THEN unhex('610062')
                    WHEN number < 180000 THEN 'a longer repeated group key'
                    WHEN number < 240000 THEN NULL
                    WHEN number % 4 = 1 THEN 'a'
                    WHEN number % 4 = 2 THEN 'aaa'
                    ELSE 'aa' END,
               IF(number % 13 = 0, NULL, concat(repeat('k', 32), cast(number % 997 as string)))
        FROM numbers('number'='300003')
    """
    String query = """SELECT hex(g), count(*), count(distinct k)
                      FROM streaming_string_distinct_count GROUP BY g"""
    explain {
        sql query
        contains("STREAMING")
        contains("multi_distinct_count")
    }
    order_qt_string_count query
    order_qt_string_sum """SELECT hex(g), sum(id), min(k), max(k)
                           FROM streaming_string_distinct_count GROUP BY g"""
}
