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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.LongType;

import java.io.IOException;
import java.net.URI;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Keep one active set. Cancel common logical files as the latest snapshot streams past. */
final class DeltaLakeRestorePlan {
    private static final List<ConnectorColumn> COLUMNS = List.of("table_size_after_restore",
            "num_of_files_after_restore", "num_removed_files", "num_restored_files",
            "removed_files_size", "restored_files_size").stream()
            .map(name -> new ConnectorColumn(name, DeltaLakeTypeMapping.toConnectorType(LongType.LONG, true, true),
                    "", true, null).withSourceNullable(false)).toList();

    private record Key(URI path, String vector) {
        static Key of(String root, Row row) {
            var file = DeltaKernelCompat.logicalFile(row);
            return new Key(DeltaKernelCompat.logicalFileUri(root, file.path()), file.vectorId());
        }
    }

    final Snapshot latest;
    final Snapshot target;
    final Map<String, String> parameters;
    final DeltaKernelCompat.FileRemovals removals = new DeltaKernelCompat.FileRemovals();
    private final Map<Key, Row> additions = new LinkedHashMap<>();
    final Map<String, String> providers = new HashMap<>();
    private long tableSize;
    private long fileCount;
    private long removedBytes;
    private long restoredBytes;

    private DeltaLakeRestorePlan(Snapshot latest, Snapshot target, DeltaLakeProcedureOps.RestoreTarget request) {
        this.latest = latest;
        this.target = target;
        parameters = Map.of(request.kind() == ConnectorTimeTravelSpec.Kind.TIMESTAMP
                ? "timestamp" : "version", Long.toString(request.coordinate()));
    }

    static DeltaLakeRestorePlan build(Engine engine, Snapshot latest, Snapshot target,
            DeltaLakeProcedureOps.RestoreTarget request) throws IOException {
        var plan = new DeltaLakeRestorePlan(latest, target, request);
        boolean same = latest.getVersion() == target.getVersion();
        DeltaKernelCompat.visitFiles(engine, target, file -> true, file -> {
            plan.tableSize = Math.addExact(plan.tableSize, file.getSize());
            plan.fileCount++;
            if (!same) {
                Key key = Key.of(target.getPath(), file.toRow());
                if (plan.additions.put(key, DeltaKernelCompat.copyFileStruct(file.toRow())) != null) {
                    throw new DorisConnectorException("Duplicate active Delta RESTORE file: " + file.getPath());
                }
            }
            return true;
        });
        if (!same) {
            plan.restoredBytes = plan.tableSize;
            DeltaKernelCompat.visitFiles(engine, latest, file -> true, file -> {
                Row matched = plan.additions.remove(Key.of(latest.getPath(), file.toRow()));
                if (matched == null) {
                    plan.removals.remove(file);
                    plan.removedBytes = Math.addExact(plan.removedBytes, file.getSize());
                } else {
                    plan.restoredBytes -= matched.getLong(matched.getSchema().indexOf("size"));
                }
                return true;
            });
            DeltaKernelCompat.restoreProviders(engine, target, plan.additions.values(), plan.providers);
        }
        return plan;
    }

    Collection<Row> additions() {
        return additions.values();
    }

    Map<String, String> metrics() {
        return Map.of("tableSizeAfterRestore", Long.toString(tableSize), "numOfFilesAfterRestore",
                Long.toString(fileCount), "numRemovedFiles", Integer.toString(removals.actions.size()),
                "numRestoredFiles", Integer.toString(additions.size()), "removedFilesSize", Long.toString(removedBytes),
                "restoredFilesSize", Long.toString(restoredBytes));
    }

    ConnectorProcedureResult result() {
        return new ConnectorProcedureResult(COLUMNS, List.of(List.of(Long.toString(tableSize), Long.toString(fileCount),
                Integer.toString(removals.actions.size()), Integer.toString(additions.size()),
                Long.toString(removedBytes), Long.toString(restoredBytes))));
    }
}
