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

package org.apache.doris.connector.deltalake;

import org.apache.doris.thrift.TDeltaLakeCommitData;

import com.fasterxml.jackson.databind.JsonNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.transaction.DataLayoutSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

class DeltaLakeDeleteActionsTest extends DeltaLakeWriteTestBase {
    @Test
    void publishesCdcWithBothFileActionsInOneVersion() throws Exception {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.enableChangeDataFeed", "true"), null);
        var initial = txn(latest(), QUERY);
        report(initial, QUERY, 1);
        initial.commit();
        publishMixed(runtime.engine, latest(), null, null);
        assertMixed(version(2));
        Assertions.assertEquals(2, latest().getVersion());
    }

    // Exercise the JSON boundary of the actual committers without a BE. File contents aren't read.
    static void publishMixed(Engine engine, Snapshot base, DeltaLakeUnityCatalog uc,
            DeltaLakeTableHandle handle) throws Exception {
        var replacement = new TDeltaLakeCommitData().setFilePath(base.getPath() + "/new.parquet")
                .setFileSize(32).setRowCount(1).setModificationTime(100)
                .setPartitionValues(List.of()).setPartitionNullMask(List.of());
        var removed = new DeltaKernelCompat.OverwriteFiles(base, true, null);
        removed.collect(engine, base, Set.of());
        var cdc = DeltaKernelCompat.cdcAction("_change_data/cdc-1.parquet", Map.of(), 42);
        Committer writer = (e, actions, metadata) -> base.getCommitter().commit(
                e, actions.combine(Utils.singletonCloseableIterator(cdc)), metadata);
        var write = DeltaKernelCompat.prepareWrite(engine, base, writer, List.of(replacement), removed, uc, handle);
        write.commit(engine, DeltaLakeWriteSchema.from(base), List.of(replacement), removed, false);
    }

    static void assertMixed(Path commit) throws Exception {
        var lines = Files.readAllLines(commit);
        Assertions.assertTrue(JSON.readTree(lines.get(0)).has("commitInfo"));
        for (String type : List.of("add", "remove", "cdc")) {
            List<String> matches = lines.stream().filter(line -> line.contains("\"" + type + "\":")).toList();
            Assertions.assertEquals(1, matches.size(), lines.toString());
            JsonNode file = JSON.readTree(matches.get(0)).get(type);
            Assertions.assertTrue(file.has("dataChange"));
            Assertions.assertEquals(!"cdc".equals(type), file.get("dataChange").asBoolean());
            if ("cdc".equals(type)) {
                Assertions.assertEquals("_change_data/cdc-1.parquet", file.path("path").asText());
                Assertions.assertEquals(42, file.path("size").asLong());
                Assertions.assertTrue(file.path("partitionValues").isObject());
            }
        }
    }
}
