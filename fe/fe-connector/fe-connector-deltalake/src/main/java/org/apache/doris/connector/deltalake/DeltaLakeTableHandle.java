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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder.CommitBoundary;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Immutable statement coordinates; the in-memory snapshot avoids replay throughout planning. */
final class DeltaLakeTableHandle implements ConnectorTableHandle {
    private static final long serialVersionUID = 1L;

    private final String database;
    private final String table;
    private final DeltaLakeTableReference reference;
    // The owner of the statement pin can differ from the historical metadata after REPLACE TABLE.
    private final String tableId;
    private final String snapshotTableId;
    private final long version;
    private final DeltaLakeTableKind kind;
    private final transient Snapshot snapshot;
    private final DeltaLakeCdfRange cdf;
    private final boolean timeTravel;
    private final Set<String> rewriteFileScope;
    private final boolean rewriteRowTracking;

    DeltaLakeTableHandle(String database, String table, Snapshot snapshot) {
        this(database, table, DeltaLakeTableReference.filesystem(snapshot.getPath()), snapshot);
    }

    DeltaLakeTableHandle(String database, String table, DeltaLakeTableReference reference, Snapshot snapshot) {
        this(database, table, reference, DeltaKernelCompat.tableId(snapshot), DeltaKernelCompat.tableId(snapshot),
                snapshot.getVersion(), snapshot, DeltaLakeTableKind.DATA, null, false, null, false);
    }

    private DeltaLakeTableHandle(String database, String table, DeltaLakeTableReference reference, String tableId,
            String snapshotTableId, long version, Snapshot snapshot, DeltaLakeTableKind kind, DeltaLakeCdfRange cdf,
            boolean timeTravel) {
        this(database, table, reference, tableId, snapshotTableId, version, snapshot, kind, cdf, timeTravel,
                null, false);
    }

    private DeltaLakeTableHandle(String database, String table, DeltaLakeTableReference reference, String tableId,
            String snapshotTableId, long version, Snapshot snapshot, DeltaLakeTableKind kind, DeltaLakeCdfRange cdf,
            boolean timeTravel, Set<String> rewriteFileScope, boolean rewriteRowTracking) {
        this.snapshotTableId = snapshotTableId;
        this.cdf = cdf;
        this.timeTravel = timeTravel;
        this.database = database;
        this.table = table;
        this.reference = reference;
        this.tableId = tableId;
        this.version = version;
        this.snapshot = snapshot;
        this.kind = kind;
        this.rewriteFileScope = rewriteFileScope == null || rewriteFileScope.isEmpty()
                ? null : Set.copyOf(rewriteFileScope);
        this.rewriteRowTracking = rewriteRowTracking;
    }

    // Queued statistics work retains coordinates, not a potentially large cached snapshot.
    DeltaLakeTableHandle withoutSnapshot() {
        DeltaLakeTableReference coordinates =
                new DeltaLakeTableReference(reference.path, reference.registrationId, reference.managed);
        return new DeltaLakeTableHandle(database, table, coordinates, tableId, getSnapshotTableId(), version, null,
                kind, cdf, timeTravel);
    }

    DeltaLakeTableHandle asSystemTable(DeltaLakeTableKind systemTableKind) {
        return new DeltaLakeTableHandle(database, table, reference, tableId, getSnapshotTableId(), version,
                snapshot, systemTableKind, cdf, timeTravel);
    }

    boolean hasCdfRange() {
        return cdf != null;
    }

    DeltaLakeCdfRange cdf() {
        if (cdf == null) {
            throw new DorisConnectorException("Delta $changes requires @incr with a start boundary"
                    + " and does not support FOR VERSION/TIME AS OF");
        }
        return cdf;
    }

    DeltaLakeTableHandle withCdf(DeltaLakeCdfRange range) {
        if (Objects.equals(cdf, range)) {
            return this;
        }
        return new DeltaLakeTableHandle(database, table, reference, tableId, getSnapshotTableId(), version,
                snapshot, kind, range, timeTravel);
    }

    boolean isTimeTravel() {
        return timeTravel;
    }

    DeltaLakeTableHandle withTimeTravel(boolean explicit) {
        if (timeTravel == explicit) {
            return this;
        }
        return new DeltaLakeTableHandle(database, table, reference, tableId, getSnapshotTableId(), version,
                snapshot, kind, cdf, explicit, rewriteFileScope, rewriteRowTracking);
    }

    DeltaLakeTableHandle withRewriteScope(Snapshot pinned, Set<String> rawDataFilePaths, boolean trackRows) {
        verifyId(tableId, DeltaKernelCompat.tableId(pinned));
        DeltaKernelCompat.prepareForConcurrentReads(pinned);
        return new DeltaLakeTableHandle(database, table, reference, tableId, DeltaKernelCompat.tableId(pinned),
                pinned.getVersion(), pinned, kind, cdf, timeTravel, rawDataFilePaths, trackRows);
    }

    boolean hasRewriteScope() {
        return rewriteFileScope != null && !rewriteFileScope.isEmpty();
    }

    Set<String> rewriteFileScope() {
        return rewriteFileScope == null ? Set.of() : rewriteFileScope;
    }

    boolean rewriteRowTracking() {
        return rewriteRowTracking;
    }

    DeltaLakeTableKind kind() {
        // Handles serialized by the original base-table connector have no kind field.
        return kind == null ? DeltaLakeTableKind.DATA : kind;
    }

    String getDatabase() {
        return database;
    }

    String getTable() {
        return table;
    }

    String getPath() {
        return reference.path;
    }

    DeltaLakeTableReference reference() {
        return reference;
    }

    String getTableId() {
        return tableId;
    }

    String getSnapshotTableId() {
        // Older serialized handles always pointed to a snapshot with the owner's ID.
        return snapshotTableId == null ? tableId : snapshotTableId;
    }

    long getVersion() {
        return version;
    }

    CommitRange commitRange(DeltaLakeRuntime runtime, Engine engine, long start, long end) {
        return reference.managed
                ? runtime.resolver.managedCommitRange(engine, database, table, reference, start, end)
                : TableManager.loadCommitRange(reference.path, CommitBoundary.atVersion(start))
                        .withEndBoundary(CommitBoundary.atVersion(end)).build(engine);
    }

    DeltaLakeTableHandle atVersion(DeltaLakeRuntime runtime, long requestedVersion) {
        Engine engine = runtime.engine(reference);
        Snapshot pinned = reference.load(engine, runtime.resolver, database, table, Optional.of(requestedVersion));
        if (!tableId.equals(DeltaKernelCompat.tableId(pinned))) {
            loadLatest(runtime, engine);
        }
        return wrap(pinned);
    }

    DeltaLakeTableHandle timeTravel(DeltaLakeRuntime runtime, ConnectorTimeTravelSpec.Kind kind, long coordinate) {
        Engine engine = runtime.engine(reference);
        // The catalog cache may predate an append or a change to the retention property.
        Snapshot latest = loadLatest(runtime, engine);
        Snapshot target;
        if (kind == ConnectorTimeTravelSpec.Kind.TIMESTAMP) {
            target = reference.loadAtTimestamp(engine, runtime.resolver, database, table, coordinate, latest);
        } else if (coordinate == latest.getVersion()) {
            return wrap(latest);
        } else {
            target = reference.load(engine, runtime.resolver, database, table, Optional.of(coordinate));
        }
        // A version load or a UC timestamp load can observe a commit ratified after our latest read.
        if (target.getVersion() > latest.getVersion() || !tableId.equals(DeltaKernelCompat.tableId(target))) {
            latest = loadLatest(runtime, engine);
        }
        DeltaLakeTimeTravel.checkRetention(engine, latest, target, System.currentTimeMillis());
        return wrap(target);
    }

    Snapshot loadLatest(DeltaLakeRuntime runtime, Engine engine) {
        Snapshot latest = reference.load(engine, runtime.resolver, database, table, Optional.empty());
        verifyId(tableId, DeltaKernelCompat.tableId(latest));
        return latest;
    }

    void verifySnapshotTableId(String expected) {
        verifyId(expected, getSnapshotTableId());
    }

    private void verifyId(String expected, String actual) {
        if (!expected.equals(actual)) {
            throw new DorisConnectorException("Delta table was recreated during the statement: " + getPath());
        }
    }

    private DeltaLakeTableHandle wrap(Snapshot pinned) {
        DeltaKernelCompat.prepareForConcurrentReads(pinned);
        return new DeltaLakeTableHandle(database, table, reference, tableId, DeltaKernelCompat.tableId(pinned),
                pinned.getVersion(), pinned, kind, null, timeTravel, rewriteFileScope, rewriteRowTracking);
    }

    DeltaLakeTableHandle withSnapshot(Snapshot pinned) {
        verifyId(tableId, DeltaKernelCompat.tableId(pinned));
        return wrap(pinned);
    }

    Snapshot snapshot(DeltaLakeRuntime runtime) {
        Snapshot pinned = snapshot == null ? snapshot(runtime.engine(reference), runtime.resolver) : snapshot;
        if (kind() == DeltaLakeTableKind.DATA) {
            DeltaLakeCollations.checkAccess(pinned, runtime.properties);
        }
        return pinned;
    }

    Snapshot snapshot(Engine engine, DeltaLakeTableResolver resolver) {
        if (snapshot != null) {
            return snapshot;
        }
        Snapshot reloaded = reference.load(engine, resolver, database, table, Optional.of(version));
        // A recreated table can reuse version 0 at the same path; it is not the statement's table.
        verifyId(getSnapshotTableId(), DeltaKernelCompat.tableId(reloaded));
        return reloaded;
    }
}
