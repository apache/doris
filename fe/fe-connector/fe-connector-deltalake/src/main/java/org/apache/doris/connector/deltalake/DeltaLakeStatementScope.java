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
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import io.delta.kernel.Snapshot;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

final class DeltaLakeStatementScope {
    static final String SNAPSHOT_NAMESPACE = "deltalake.snapshot";
    static final String VERSION_NAMESPACE = "deltalake.snapshot-version";
    static final String EXPLICIT_VERSION_NAMESPACE = "deltalake.time-travel-version";
    static final String TIMESTAMP_NAMESPACE = "deltalake.snapshot-timestamp";

    static final String DATA_SNAPSHOT_NAMESPACE = "deltalake.data-snapshot";
    static final String FILE_COUNT_NAMESPACE = "deltalake.file-count";
    static final String HANDLE_VIEW_NAMESPACE = "deltalake.handle-view";
    private static final String DELETE_NAMESPACE = "deltalake.delete-scan";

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

    // DeltaLakeTableHandle uses Object identity; distinct references must not borrow each other's views.
    private record HandleView(DeltaLakeTableHandle base, boolean timeTravel, DeltaLakeCdfRange cdf) {
        DeltaLakeTableHandle decorate() {
            return (cdf == null ? base : base.withCdf(cdf)).withTimeTravel(timeTravel);
        }
    }

    static DeltaLakeTableHandle handleView(ConnectorSession session, DeltaLakeTableHandle base,
            boolean timeTravel, DeltaLakeCdfRange cdf) {
        HandleView key = new HandleView(base, timeTravel, cdf);
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return key.decorate();
        }
        // Only allocate the private memo in the host loader. Version IO has already completed, and
        // decorating a view neither resolves another scope entry nor records a read dependency.
        Map<HandleView, DeltaLakeTableHandle> views = session.getStatementScope().computeIfAbsent(
                HANDLE_VIEW_NAMESPACE + ":" + session.getQueryId(), ConcurrentHashMap::new);
        return views.computeIfAbsent(key, HandleView::decorate);
    }

    private record Coordinate(String tableId, long version) {
        void verify(DeltaLakeTableHandle handle) {
            if (!tableId.equals(handle.getTableId())) {
                throw new DorisConnectorException(
                        "Delta table was recreated during the statement: " + handle.getPath());
            }
        }

        void verify(Snapshot snapshot) {
            if (!tableId.equals(DeltaKernelCompat.tableId(snapshot)) || version != snapshot.getVersion()) {
                throw new DorisConnectorException("Delta Lake loaded snapshot differs from the statement coordinate");
            }
        }
    }

    private record LocalTable(long catalogId, String database, String table, String path,
            String registrationId, boolean managed) {
        LocalTable(ConnectorSession session, DeltaLakeTableHandle handle) {
            this(session.getCatalogId(), handle.getDatabase(), handle.getTable(), handle.getPath(),
                    handle.reference().registrationId, handle.reference().managed);
        }
    }

    @FunctionalInterface
    interface ReadFence {
        ReadFence NONE = version -> false;

        /** Returns whether the target was read; rejects any observed version different from the write base. */
        boolean isSelfRead(long writeVersion);
    }

    private record ReadTable(String location, String tableId) {
    }

    private record DeleteTarget(ReadTable table, DeltaLakeDeleteScan scan) {
    }

    static DeltaLakeDeleteScan beginRowChange(ConnectorSession session, DeltaLakeTableHandle handle,
            DeltaLakeRuntime runtime, Snapshot base, WriteOperation operation) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            throw new DorisConnectorException("Delta " + operation + " requires a statement scope");
        }
        // Unlike the split-planning memo, this survives endPlanning until planWrite binds the transaction.
        ReadTable table = new ReadTable(memo(session).location(session, handle, runtime), handle.getTableId());
        DeleteTarget target = session.getStatementScope().computeIfAbsent(DELETE_NAMESPACE + ":" + session.getQueryId(),
                () -> new DeleteTarget(table, new DeltaLakeDeleteScan(session, handle, base, operation)));
        if (!target.table().equals(table) || target.scan().operation() != operation) {
            throw new DorisConnectorException("Delta row change target or operation changed during planning");
        }
        target.scan().verify(session, handle, base.getVersion());
        return target.scan();
    }

    private static DeleteTarget deleteTarget(ConnectorSession session) {
        return session == null ? null
                : session.getStatementScope().getIfPresent(DELETE_NAMESPACE + ":" + session.getQueryId());
    }

    // USING and subqueries also select rows for deletion, including reads of other tables and old versions.
    static boolean isDeleteStatement(ConnectorSession session) {
        return deleteTarget(session) != null;
    }

    static DeltaLakeDeleteScan deleteScan(ConnectorSession session, DeltaLakeTableHandle handle,
            DeltaLakeRuntime runtime) {
        DeleteTarget target = deleteTarget(session);
        if (target == null || handle.isTimeTravel() || !target.table().tableId().equals(handle.getTableId())) {
            return null;
        }
        return target.table().location().equals(memo(session).location(session, handle, runtime))
                ? target.scan() : null;
    }

    private static final class DataSnapshots {
        // Only immutable coordinates cross catalogs. Kernel objects retain the caller's own engine/registration.
        private final Map<String, Coordinate> coordinates = new ConcurrentHashMap<>();
        private final Map<LocalTable, String> locations = new ConcurrentHashMap<>();
        private final Map<LocalTable, Snapshot> local = new ConcurrentHashMap<>();
        private final Map<ReadTable, Set<Long>> reads = new ConcurrentHashMap<>();

        String location(ConnectorSession session, DeltaLakeTableHandle handle, DeltaLakeRuntime runtime) {
            return locations.computeIfAbsent(new LocalTable(session, handle),
                    ignored -> DeltaLakePhysicalLocation.of(handle.reference(), runtime));
        }

        Snapshot resolve(ConnectorSession session, DeltaLakeTableHandle handle,
                DeltaLakeRuntime runtime, Supplier<Snapshot> loader) {
            LocalTable caller = new LocalTable(session, handle);
            String location = location(session, handle, runtime);
            Coordinate coordinate = coordinates.computeIfAbsent(location, ignored -> {
                Snapshot first = loader.get();
                Coordinate selected = new Coordinate(DeltaKernelCompat.tableId(first), first.getVersion());
                selected.verify(handle);
                // Publish the owner's local instance before making its coordinate visible to other callers.
                local.put(caller, first);
                return selected;
            });
            coordinate.verify(handle);
            return local.computeIfAbsent(caller, ignored -> {
                Snapshot snapshot = runtime.execute(() -> handle.reference().load(runtime.engine(handle.reference()),
                        runtime.resolver, handle.getDatabase(), handle.getTable(), Optional.of(coordinate.version())));
                coordinate.verify(snapshot);
                return snapshot;
            });
        }
    }

    /** Lookup only. A different registration or table incarnation cannot supply the writer's expressions. */
    static Optional<Snapshot> pinnedDataSnapshot(ConnectorSession session, DeltaLakeTableHandle handle) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE
                || handle.kind() != DeltaLakeTableKind.DATA) {
            return Optional.empty();
        }
        return Optional.ofNullable(memo(session).local.get(new LocalTable(session, handle)))
                .filter(snapshot -> handle.getTableId().equals(DeltaKernelCompat.tableId(snapshot)));
    }

    static Snapshot dataSnapshot(ConnectorSession session, DeltaLakeTableHandle handle, DeltaLakeRuntime runtime,
            Supplier<Snapshot> loader) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return loader.get();
        }
        // The host scope loader only creates an empty memo. IO and the private maps run after it returns;
        // no host ConcurrentHashMap computation can re-enter the statement scope (including VERSION_NAMESPACE).
        DataSnapshots memo = memo(session);
        return memo.resolve(session, handle, runtime, loader);
    }

    private static DataSnapshots memo(ConnectorSession session) {
        return session.getStatementScope().computeIfAbsent(
                DATA_SNAPSHOT_NAMESPACE + ":" + session.getQueryId(), DataSnapshots::new);
    }

    static void recordRead(ConnectorSession session, DeltaLakeTableHandle handle, DeltaLakeRuntime runtime) {
        if (handle.isTimeTravel() || session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return;
        }
        DataSnapshots memo = memo(session);
        String location = memo.location(session, handle, runtime);
        Coordinate coordinate = memo.coordinates.computeIfAbsent(location,
                ignored -> new Coordinate(handle.getSnapshotTableId(), handle.getVersion()));
        coordinate.verify(handle);
        ReadTable table = new ReadTable(location, handle.getTableId());
        // System tables may bypass DATA pinning. Keep the version they really consumed, not a writer's newer pin.
        memo.reads.computeIfAbsent(table, ignored -> ConcurrentHashMap.newKeySet()).add(handle.getVersion());
    }

    static ReadFence readFence(ConnectorSession session, DeltaLakeTableHandle handle, DeltaLakeRuntime runtime) {
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return ReadFence.NONE;
        }
        DataSnapshots memo = memo(session);
        ReadTable table = new ReadTable(memo.location(session, handle, runtime), handle.getTableId());
        return version -> {
            Set<Long> reads = memo.reads.get(table);
            if (reads == null) {
                return false;
            }
            if (reads.stream().anyMatch(read -> read != version)) {
                throw new DorisConnectorException("Delta Lake self-read version differs from the write base; "
                        + "retry the statement");
            }
            return true;
        };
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
