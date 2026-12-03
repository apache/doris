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

// Version 8 is a supported execution version. This suite restores the FE config.
suite("test_nullable_state_pre19_insert", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_state_pre19_insert"
    setFeConfigTemporary(["be_exec_version": 8]) {
        sql """
            create table nullable_state_pre19_insert (
                k int not null, s agg_state<sum(bigint null)> generic
            ) aggregate key(k) distributed by hash(k) buckets 1
            properties("replication_num"="1")
        """
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        // Each path writes one value. Matching nullable BIGINT arguments isolate
        // the codec change from argument-type and argument-nullability changes.
        sql "insert into nullable_state_pre19_insert values (1,sum_state(nullable(cast(1 as bigint))))"
        sql "insert into nullable_state_pre19_insert select 2,sum_state(nullable(cast(2 as bigint)))"
        qt_raw_writes "select k,sum_finalize(s) from nullable_state_pre19_insert order by k"
        // A stored version-8 state has no raw inputs to rebuild. Keep rejecting an
        // unproved byte conversion, even though a raw STATE producer can write v8.
        test {
            sql "select cast(s as agg_state<sum(bigint null)>) from nullable_state_pre19_insert"
            exception "cannot cast"
        }
    }
}
