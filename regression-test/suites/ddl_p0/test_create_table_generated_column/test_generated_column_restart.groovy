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

import org.apache.doris.regression.suite.ClusterOptions

// The generated column and alias function expressions are reloaded from metadata on FE restart,
// then printed and parsed again, so the OR group under AND must keep its parentheses.
suite("test_generated_column_restart", "docker") {
    def options = new ClusterOptions()
    options.feNum = 1
    options.beNum = 1

    docker(options) {
        def trueKeys = { String table -> sql("select k from ${table} where g order by k").collect { it[0] as int } }

        sql "drop table if exists gen_col_restart"
        sql """
            create table gen_col_restart (
                k int not null,
                a int, b int, c int,
                g boolean as (a = 1 and (b = 1 or c = 1))
            ) duplicate key (k) distributed by hash(k) buckets 1
            properties ("replication_num" = "1")
        """
        sql "drop function if exists gen_col_restart_fn(int, int, int)"
        sql """
            create alias function gen_col_restart_fn(int, int, int) with parameter(a, b, c)
            as if(a = 1 and (b = 1 or c = 1), 1, 0)
        """

        sql "insert into gen_col_restart (k, a, b, c) values (1, 0, 0, 1), (2, 1, 0, 1)"
        assertEquals([2], trueKeys("gen_col_restart"))
        assertEquals(0, sql("select gen_col_restart_fn(0, 0, 1)")[0][0] as int)
        def ddlBeforeRestart = sql("show create table gen_col_restart")[0][1]

        cluster.restartFrontends()
        sleep(20000)
        context.reconnectFe()

        sql "insert into gen_col_restart (k, a, b, c) values (3, 0, 0, 1), (4, 1, 0, 1)"
        assertEquals([2, 4], trueKeys("gen_col_restart"))
        assertEquals(0, sql("select gen_col_restart_fn(0, 0, 1)")[0][0] as int)
        assertEquals(ddlBeforeRestart, sql("show create table gen_col_restart")[0][1])

        sql "drop table if exists gen_col_restart_like"
        sql "create table gen_col_restart_like like gen_col_restart"
        sql "insert into gen_col_restart_like (k, a, b, c) values (1, 0, 0, 1), (2, 1, 0, 1)"
        assertEquals([2], trueKeys("gen_col_restart_like"))
    }
}
