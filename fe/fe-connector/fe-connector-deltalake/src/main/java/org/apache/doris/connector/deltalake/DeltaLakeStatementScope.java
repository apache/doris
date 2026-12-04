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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import io.delta.kernel.Snapshot;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

final class DeltaLakeStatementScope {
    static final String SNAPSHOT_NAMESPACE = "deltalake.snapshot";
    static final String VERSION_NAMESPACE = "deltalake.snapshot-version";
    static final String EXPLICIT_VERSION_NAMESPACE = "deltalake.time-travel-version";
    static final String TIMESTAMP_NAMESPACE = "deltalake.snapshot-timestamp";

    static final String DATA_SNAPSHOT_NAMESPACE = "deltalake.data-snapshot";
    static final String FILE_COUNT_NAMESPACE = "deltalake.file-count";

    /** Observed only at this statement's fixed table identity/version; never a cross-query cache. */
    static final class FileCount {
        volatile long value = -1;
    }

    static FileCount fileCount(ConnectorSession session, DeltaLakeTableHandle handle) {
        return ConnectorStatementScopes.resolveInStatement(session, FILE_COUNT_NAMESPACE, handle.getDatabase(),
                handle.getTable() + ":" + handle.getSnapshotTableId() + ":" + handle.getVersion(), FileCount::new);
    }

    private DeltaLakeStatementScope() {
    }

    static Snapshot dataSnapshot(ConnectorSession session, DeltaLakeTableHandle handle, Supplier<Snapshot> loader) {
        // Ordinary reads and writes choose one base. Explicit historical reads have separate coordinates.
        return ConnectorStatementScopes.resolveInStatement(session, DATA_SNAPSHOT_NAMESPACE,
                handle.getDatabase(), handle.getTable(), loader);
    }

    static Optional<DeltaLakeTableHandle> resolve(ConnectorSession session, String database, String table,
            Supplier<Optional<DeltaLakeTableHandle>> loader) {
        return ConnectorStatementScopes.resolveInStatement(session, SNAPSHOT_NAMESPACE, database, table, loader);
    }

    static DeltaLakeTableHandle atVersion(ConnectorSession session, DeltaLakeTableHandle handle, long version,
            Supplier<DeltaLakeTableHandle> loader) {
        return resolveByCoordinate(session, VERSION_NAMESPACE, handle, version, loader);
    }

    static DeltaLakeTableHandle timeTravel(ConnectorSession session, DeltaLakeTableHandle handle,
            ConnectorTimeTravelSpec.Kind kind, long coordinate, Supplier<DeltaLakeTableHandle> loader) {
        // An implicitly pinned MVCC handle in VERSION_NAMESPACE has not passed the explicit read-age check.
        String namespace = kind == ConnectorTimeTravelSpec.Kind.TIMESTAMP
                ? TIMESTAMP_NAMESPACE : EXPLICIT_VERSION_NAMESPACE;
        return resolveByCoordinate(session, namespace, handle, coordinate, loader);
    }

    private static DeltaLakeTableHandle resolveByCoordinate(ConnectorSession session, String namespace,
            DeltaLakeTableHandle handle, long coordinate, Supplier<DeltaLakeTableHandle> loader) {
        String key = String.join("\0", handle.getTable(), handle.getPath(),
                Objects.toString(handle.reference().registrationId, ""), handle.getTableId(),
                handle.kind().name(), Long.toString(coordinate));
        return ConnectorStatementScopes.resolveInStatement(session, namespace, handle.getDatabase(), key, loader);
    }
}
