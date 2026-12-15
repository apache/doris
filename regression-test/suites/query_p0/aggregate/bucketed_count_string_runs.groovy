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

suite("bucketed_count_string_runs") {
    sql "set enable_bucketed_hash_agg=true"
    sql "set be_number_for_test=1"
    sql "set enable_spill=false"
    sql "set enable_force_spill=false"
    sql "set agg_phase=1"
    sql "set parallel_pipeline_task_num=4"
    sql "set bucketed_agg_min_input_rows=0"
    sql "set bucketed_agg_max_group_keys=0"
    sql "set bucketed_agg_high_card_threshold=1.0"

    sql "DROP TABLE IF EXISTS bucketed_count_string_runs"
    sql """
        CREATE TABLE bucketed_count_string_runs (
            id INT NOT NULL,
            k VARCHAR(64),
            v VARCHAR(64) NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES('replication_num'='1')
    """
    sql """
        INSERT INTO bucketed_count_string_runs
        SELECT number,
               CASE WHEN number < 40000 THEN ''
                    WHEN number < 80000 THEN 'a long repeated string key'
                    WHEN number < 120000 THEN NULL
                    WHEN number % 7 = 0 THEN NULL
                    ELSE 'a long repeated string key' END,
               CASE WHEN number < 40000 THEN unhex('610062')
                    WHEN number < 80000 THEN 'aa'
                    WHEN number % 8 = 2 THEN 'a'
                    WHEN number % 8 = 3 THEN 'aaa'
                    ELSE 'aa' END
        FROM numbers('number'='160000')
    """
    for (int buckets in [1, 8]) {
        sql "set bucketed_agg_num_buckets=${buckets}"
        for (String key in ["k", "v"]) {
            String query = "SELECT hex(${key}), count(*) FROM bucketed_count_string_runs GROUP BY ${key}"
            explain {
                sql query
                contains("BUCKETED AGGREGATE")
            }
            order_qt_runs query
        }
    }
}
