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

suite("test_fluss_live_changes", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableFlussTest"))) {
        return
    }

    withFlussWriter("fluss_live") { writer, catalog ->
        def path = writer.create("evolving", false)
        writer.write(path, [[1, 10]])
        order_qt_before_change "select * from ${catalog}.fluss.${catalog}_evolving"

        writer.addColumn(path)
        writer.write(path, [[2, 20, 200]])
        sql "refresh table ${catalog}.fluss.${catalog}_evolving"
        order_qt_after_change "select extra, id, amount from ${catalog}.fluss.${catalog}_evolving"

        // Return to the original schema under the same name, this time with a different table ID.
        def oldId = writer.admin.getTableInfo(path).get().tableId
        path = writer.create("evolving", false)
        assertTrue(oldId != writer.admin.getTableInfo(path).get().tableId)
        writer.write(path, [[3, 30]])
        sql "refresh catalog ${catalog}"
        order_qt_recreated "select * from ${catalog}.fluss.${catalog}_evolving"

        def parts = writer.create("rescaled", false, true)
        writer.partition(parts, "old")
        awaitUntil(60, 0.5) { writer.emptyPartitionReady(parts, "old", 1, null) }
        writer.write(parts, [[1, 10, "old"]])
        order_qt_old_partition "select * from ${catalog}.fluss.${catalog}_rescaled"
        writer.rescale(parts, 3)
        writer.partition(parts, "new")
        awaitUntil(60, 0.5) { writer.emptyPartitionReady(parts, "new", 3, null) }
        writer.write(parts, (1..30).collect { [it, it * 10, "new"] })
        sql "refresh table ${catalog}.fluss.${catalog}_rescaled"
        def partitions = writer.admin.listPartitionInfos(parts).get().collectEntries { [(it.partitionName): it] }
        assertEquals(1, partitions.old.bucketCount)
        assertEquals(3, partitions.new.bucketCount)
        def plan = sql("explain select * from ${catalog}.fluss.${catalog}_rescaled").toString()
        assertTrue(plan.contains("logRanges=4"), plan)
        order_qt_rescaled """select dt, count(*), count(distinct id), sum(amount)
                            from ${catalog}.fluss.${catalog}_rescaled group by dt"""
        // The SDK writer caches bucket counts by partition name. Recreate old with its original
        // width so that the final read isolates the partition ID change.
        writer.rescale(parts, 1)
        writer.partition(parts, "old", true)
        writer.partition(parts, "old")
        awaitUntil(60, 0.5) { writer.emptyPartitionReady(parts, "old", 1, partitions.old.partitionId) }
        def recreated = writer.admin.listPartitionInfos(parts).get().find { it.partitionName == "old" }
        assertEquals(1, recreated.bucketCount)
        assertTrue(recreated.partitionId != partitions.old.partitionId)
        writer.write(parts, [[2, 99, "old"]])
        sql "refresh table ${catalog}.fluss.${catalog}_rescaled"
        order_qt_new_identity "select * from ${catalog}.fluss.${catalog}_rescaled where dt = 'old'"
    }
}
