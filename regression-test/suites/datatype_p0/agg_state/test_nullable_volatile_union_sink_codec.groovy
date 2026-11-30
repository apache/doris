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

// Table creation changes FE configuration. Run this suite alone.
suite("test_nullable_volatile_union_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    for (int storedVersion : [19, 20]) {
        sql "drop table if exists volatile_union_sink_${storedVersion}"
        setFeConfigTemporary(["be_exec_version": storedVersion]) {
            sql """
                create table volatile_union_sink_${storedVersion} (
                    k int not null, v double replace, vn double replace,
                    s agg_state<avg(double not null)> generic,
                    sn agg_state<avg(double null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // Two SELECT rows reproduce the UNION path without a source table.
            // FINALIZE consumes the original v21 state. The sink consumes a second
            // state with the old codec. Both must use the same random input value.
            // Check nullable and non-nullable arguments in the same two rows.
            sql """
                insert into volatile_union_sink_${storedVersion}
                select k, avg_finalize(s), avg_finalize(sn), s, sn from (
                    select 1 k, avg_state(random()) s, avg_state(nullable(random())) sn
                    union all
                    select 2, avg_state(random()), avg_state(nullable(random()))
                ) u
            """
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                // Each AVG state contains one input. Finalizing the stored state
                // must return exactly the value from the original state. Compare
                // values here; do not put random values into the golden file.
                quickRunTest("volatile_sink_${storedVersion}_read_${queryVersion}", """
                    select k, v >= 0 and v < 1, vn >= 0 and vn < 1,
                           avg_finalize(s) = v, avg_finalize(sn) = vn,
                           s is not null, sn is not null
                    from volatile_union_sink_${storedVersion} order by k
                """)
            }
        }
    }
}
