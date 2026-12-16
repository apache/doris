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
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;
import org.apache.doris.thrift.TDeltaLakeFileDesc;

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.Row;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** The DELETE target is identified by its projected row locator, not by how often the table was pinned. */
final class DeltaLakeDeleteScan {
    // The position-delete plan builder in fe-core uses the same reserved name for all connectors.
    static final String ROW_ID = "__DORIS_ICEBERG_ROWID_COL__";
    static final ConnectorColumn COLUMN = new ConnectorColumn(ROW_ID,
            ConnectorType.structOf(Arrays.asList("file_path", "row_position"),
                    List.of(ConnectorType.of("STRING"), ConnectorType.of("BIGINT"))),
            "Delta Lake file and physical row position", false, null, false).invisible();

    enum Locator implements ConnectorColumnHandle {
        INSTANCE
    }

    private final long catalogId;
    private final DeltaLakeTableHandle target;
    private final long version;
    private final ConnectorTaskScheduler tasks;
    private final List<DeltaLakeMetadataDelete> filters = new ArrayList<>();
    private DeltaLakeMetadataDelete statementPredicate;
    private DeltaLakeGlueCatalog.DeleteRegistration glueRegistration;
    private boolean unfiltered;
    private volatile boolean additionalRead;
    private volatile Map<String, TDeltaLakeDeleteTargetFile> candidates;

    DeltaLakeDeleteScan(ConnectorSession session, DeltaLakeTableHandle target, Snapshot snapshot) {
        catalogId = session.getCatalogId();
        this.target = target;
        version = snapshot.getVersion();
        // StmtExecutor closes the query task groups on cancellation, including while
        // FE is publishing a finished BE write. Split completion alone is not cancellation.
        tasks = session.getTaskScheduler(ConnectorTaskScheduler.Stage.METADATA);
    }

    boolean isCancelled() {
        return tasks.isClosed();
    }

    synchronized void checkRegistration(DeltaLakeGlueCatalog.DeleteRegistration current) {
        if (glueRegistration != null && !glueRegistration.equals(current)) {
            throw new DorisConnectorException("Delta Glue registration changed during DELETE");
        }
        glueRegistration = current;
    }

    boolean owns(ConnectorSession session, DeltaLakeTableHandle handle) {
        return !handle.isTimeTravel() && handle.kind() == DeltaLakeTableKind.DATA
                && catalogId == session.getCatalogId()
                && target.getDatabase().equals(handle.getDatabase())
                && target.getTable().equals(handle.getTable())
                && target.getTableId().equals(handle.getTableId())
                && Objects.equals(target.reference().registrationId, handle.reference().registrationId);
    }

    void verify(ConnectorSession session, DeltaLakeTableHandle handle, long pinnedVersion) {
        if (!owns(session, handle) || pinnedVersion != version) {
            throw new DorisConnectorException("Delta DELETE target changed during planning: " + handle.getPath());
        }
    }

    void recordAdditionalRead() {
        additionalRead = true;
    }

    boolean hasAdditionalRead() {
        return additionalRead;
    }

    synchronized void complete(Map<String, TDeltaLakeDeleteTargetFile> files, DeltaLakeMetadataDelete filter) {
        if (candidates != null) {
            Map<String, TDeltaLakeDeleteTargetFile> union = new HashMap<>(candidates);
            files.forEach((path, file) -> {
                var previous = union.putIfAbsent(path, file);
                if (previous != null && !previous.equals(file)) {
                    throw new DorisConnectorException("Conflicting Delta DELETE target scans for " + path);
                }
            });
            files = union;
            // A second locator scan can be a self-read, even if one scan was pruned to empty.
            recordAdditionalRead();
        }
        candidates = Collections.unmodifiableMap(files);
        if (filter == null) {
            unfiltered = true;
        } else {
            filters.add(filter);
        }
    }

    synchronized void recordPredicate(DeltaLakeMetadataDelete predicate) {
        statementPredicate = predicate;
    }

    synchronized DeltaLakeDeleteConflictChecker.ReadSet readSet() {
        var paths = candidates == null ? Collections.<String>emptySet() : candidates.keySet();
        // The complete predicate covers the original target even if metadata proof fell back.
        // Scan filters are necessary conditions only. Use their union, never the list of
        // existing partitions selected by pruning, which can omit newly created partitions.
        if (statementPredicate != null) {
            return new DeltaLakeDeleteConflictChecker.ReadSet(paths, statementPredicate::mayMatchPartition,
                    additionalRead);
        }
        var ranges = List.copyOf(filters);
        return new DeltaLakeDeleteConflictChecker.ReadSet(paths, unfiltered || ranges.isEmpty()
                ? values -> true : values -> ranges.stream().anyMatch(filter -> filter.mayMatchPartition(values)),
                additionalRead);
    }

    Map<String, TDeltaLakeDeleteTargetFile> candidates() {
        var files = candidates;
        if (files == null) {
            throw new DorisConnectorException("Missing Delta DELETE target scan for " + target.getPath());
        }
        return files;
    }

    static TDeltaLakeDeleteTargetFile describe(Row row, TDeltaLakeFileDesc descriptor,
            String path, long size, Map<String, String> partitions) {
        // Materialize values while the Kernel batch is still open. Keep the exact log identity
        // separate from the physical URI (for example, "dir%20a/f" versus "file:/.../dir a/f").
        var target = new TDeltaLakeDeleteTargetFile()
                .setOriginalFilePath(descriptor.getOriginalFilePath())
                .setPhysicalFilePath(path)
                .setFileSize(size)
                .setPartitionValues(partitions.values().stream().map(v -> v == null ? "" : v).toList())
                .setPartitionNullMask(partitions.values().stream().map(Objects::isNull).toList());
        if (descriptor.isSetSchemaId()) {
            target.setSchemaId(descriptor.getSchemaId());
        }
        if (descriptor.isSetDeletionVector()) {
            target.setExistingDeletionVector(descriptor.getDeletionVector());
        }
        DeltaKernelCompat.fillDeleteTarget(row, target);
        return target;
    }
}
