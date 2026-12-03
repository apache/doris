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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

suite('rf_merge_context_reuse') {
    sql 'drop table if exists rf_merge_reuse_edges'
    sql '''create table rf_merge_reuse_edges (src int, dst int) duplicate key(src)
            distributed by hash(src) buckets 4 properties ("replication_num" = "1")'''
    sql 'insert into rf_merge_reuse_edges values (1, 2), (2, 3), (3, 4)'
    // Keep the probe scan in its own fragment. With bucket shuffle enabled the regulator may put
    // it into the join fragment (BUCKET_SHUFFLE) for small parallel_pipeline_task_num values,
    // which turns the RF into a local filter: no global merge coordinator, no publish, and no
    // round reset on that path. P0 fuzzes parallel_pipeline_task_num, so pin the plan instead of
    // letting the coverage depend on the connection.
    sql 'set enable_bucket_shuffle_join = false'
    // P0 fuzzes enable_runtime_filter_prune as well. The pruner keeps this RF today (the build
    // side has no usable statistics), but pin the setting so the plan assertions below cannot
    // depend on the pruner's future decisions.
    sql 'set enable_runtime_filter_prune = false'

    String plan = sql('''explain with recursive numbers(n) as (
                            select cast(1 as int)
                            union all
                            select cast(e.dst as int) from rf_merge_reuse_edges e
                            inner join [shuffle] numbers r on e.src = r.n where r.n < 4
                         ) select n from numbers order by n''').toString()
    // The recursive join must publish RFs across an Exchange on every round;
    // a constants-only recursive query never exercises the merge-context reset.
    assertTrue(plan.contains('INNER JOIN(PARTITIONED)'), plan)
    assertTrue(plan.contains('runtime filters: RF'), plan)
    assertTrue(plan.contains('-> src'), plan)
    assertTrue(plan.contains('VEXCHANGE'), plan)

    order_qt_recursive '''with recursive numbers(n) as (
                            select cast(1 as int)
                            union all
                            select cast(e.dst as int) from rf_merge_reuse_edges e
                            inner join [shuffle] numbers r on e.src = r.n where r.n < 4
                          ) select n from numbers order by n'''

    // A merged Bloom filter is serialized as a raw pointer into the merger's buffer and then
    // copied by the coordinator, while a small IN set is copied through protobuf. Force Bloom
    // (runtime_filter_type = 2) so the recursive rounds also exercise that copy path, which a
    // round reset must not invalidate.
    sql 'set runtime_filter_type = 2'
    String bloomPlan = sql('''explain with recursive numbers(n) as (
                            select cast(1 as int)
                            union all
                            select cast(e.dst as int) from rf_merge_reuse_edges e
                            inner join [shuffle] numbers r on e.src = r.n where r.n < 4
                         ) select n from numbers order by n''').toString()
    assertTrue(bloomPlan.contains('runtime filters: RF') && bloomPlan.contains('[bloom]'), bloomPlan)
    order_qt_recursive_bloom '''with recursive numbers(n) as (
                            select cast(1 as int)
                            union all
                            select cast(e.dst as int) from rf_merge_reuse_edges e
                            inner join [shuffle] numbers r on e.src = r.n where r.n < 4
                          ) select n from numbers order by n'''
    sql "set runtime_filter_mode = 'OFF'"
    order_qt_recursive_without_rf '''with recursive numbers(n) as (
                            select cast(1 as int)
                            union all
                            select cast(e.dst as int) from rf_merge_reuse_edges e
                            inner join [shuffle] numbers r on e.src = r.n where r.n < 4
                          ) select n from numbers order by n'''
}
