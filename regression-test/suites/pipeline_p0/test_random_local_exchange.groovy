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

suite("test_random_local_exchange", "nonConcurrent,p0") {
    // Use two local receivers. One receiver must stay writable when the other queue fills.
    sql "set enable_sql_cache = false"
    sql "set parallel_pipeline_task_num = 2"
    sql "set enable_local_exchange = true"
    sql "set enable_local_shuffle = true"
    // Keep the second row of the LIMIT test in a separate block.
    sql "set batch_size = 1"

    // The empty branch keeps the UNION ALL and adds no rows.
    // The first branch produces one block for the main test. Its only row contains
    // 20 KiB of '0' characters. This is the minimum queue limit in ExchangeLocalState.
    def rows = { count ->
        """
            select repeat(cast(number as string), if(number = 0, 20480, 1)) as payload
            from numbers("number" = "${count}")
            union all
            select cast(number as string) from numbers("number" = "0")
        """
    }
    def query = """
        select length(payload), length(replace(payload, '0', ''))
        from (${rows(1)}) u
    """

    // Check both branches. The branch that supplies the row must use a RANDOM sink.
    def plan = sql("explain verbose ${query}").collect { it[0] }.join("\n")
    def randomSinks = plan =~ /STREAM DATA SINK\s+EXCHANGE ID: [0-9]+\s+RANDOM/
    assertEquals(2, randomSinks.count, plan)

    setBeConfigTemporary([exchg_node_buffer_size_bytes: 20480]) {
        // The sender can read EOS while one queue is full. The query must return
        // one row with 20480 bytes and no characters other than '0'.
        // The BE test RandomOneFullLocalQueueDoesNotBlock keeps that queue full
        // during the scheduler check. This SQL test also checks the result and EOS.
        order_qt_local query

        // With no input, both receivers must get EOS.
        qt_empty "select count(*) from (${rows(0)}) u"

        // Two rows are the smallest input for which LIMIT 1 can stop the reader early.
        qt_limit "select count(*) from (select * from (${rows(2)}) u limit 1) l"
    }
}
