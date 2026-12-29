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

import org.apache.doris.regression.util.Http

suite("test_query_plan_scan_validation", "arrow_flight_sql") {
    def db = context.dbName
    sql "DROP TABLE IF EXISTS query_plan_scan_input"
    sql """CREATE TABLE query_plan_scan_input (id INT, encoded STRING)
           DUPLICATE KEY(id)
           PARTITION BY RANGE(id) (
               PARTITION p1 VALUES LESS THAN ("2"),
               PARTITION p2 VALUES LESS THAN ("3")
           )
           DISTRIBUTED BY HASH(id) BUCKETS 1
           PROPERTIES ("replication_num" = "1")"""
    sql "INSERT INTO query_plan_scan_input VALUES (1, '616263'), (2, '84')"

    def select = "SELECT id, encoded FROM ${db}.query_plan_scan_input"
    def query = "${select} WHERE id = 1"
    def plan = Http.POST(
            "http://${context.config.feHttpAddress}/api/${db}/query_plan_scan_input/_query_plan",
            [sql: query], true, context.config.feHttpUser, context.config.feHttpPassword)
    assertEquals(0, plan.code, plan.toString())
    assertEquals(200, plan.data.status, plan.data.toString())
    assertEquals(1, plan.data.partitions.size())
    assertFalse(plan.data.partitions.values().first().routings.isEmpty())
    assertFalse(plan.data.opaqued_query_plan.isEmpty())

    def tabletId = plan.data.partitions.keySet().first() as long
    // sql() also uses Flight when the arrow_flight_sql group is selected.
    def expected = jdbc_sql("${query} ORDER BY id")
    assertEquals(1, expected.size())

    // Omit the predicate so only TABLET can exclude the row in the second partition.
    assertEquals(2, arrow_flight_sql("${select} ORDER BY id").size())
    assertEquals(expected, arrow_flight_sql("${select} TABLET(${tabletId}) ORDER BY id"))
}
