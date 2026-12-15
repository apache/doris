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

suite("bucketed_count_string_byte") {
    sql "set enable_bucketed_hash_agg=true"
    sql "set be_number_for_test=1"
    sql "set enable_spill=false"
    sql "set enable_force_spill=false"
    sql "set agg_phase=1"
    sql "set parallel_pipeline_task_num=4"
    sql "set bucketed_agg_min_input_rows=0"
    sql "set bucketed_agg_max_group_keys=0"
    sql "set bucketed_agg_high_card_threshold=1.0"
    sql "DROP TABLE IF EXISTS bucketed_count_string_byte"
    sql """
        CREATE TABLE bucketed_count_string_byte (
            id INT NOT NULL,
            k VARCHAR(64),
            b TINYINT NOT NULL,
            n TINYINT
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES('replication_num'='1')
    """
    sql """
        INSERT INTO bucketed_count_string_byte
        SELECT number,
               CASE WHEN number < 25000 THEN unhex('610062')
                    WHEN number < 45000 THEN ''
                    WHEN number < 65000 THEN NULL
                    WHEN number % 2 = 0 THEN 'aa' ELSE unhex('610062') END,
               CASE number % 3 WHEN 0 THEN -128 WHEN 1 THEN 127 ELSE 0 END,
               IF(number % 2 = 0, NULL, -1)
        FROM numbers('number'='90001')
    """
    for (int buckets in [1, 8]) {
        sql "set bucketed_agg_num_buckets=${buckets}"
        for (String key in ["b", "n"]) {
            String query = "SELECT hex(k), ${key}, count(*) FROM bucketed_count_string_byte GROUP BY k, ${key}"
            explain {
                sql query
                contains("BUCKETED AGGREGATE")
            }
            order_qt_pairs query
        }
    }
}
