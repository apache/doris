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

package org.apache.iceberg;

import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;

import org.apache.doris.connector.iceberg.IcebergV4FileIO;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Uses the pinned SDK's package-private constructor to isolate mutable snapshot caches for read-only operations. */
public final class DorisReadTableMetadata extends TableMetadata implements IcebergV4FileIO.ManifestListLookup {
    private final transient TableMetadata source;
    private final transient AtomicReference<List<Snapshot>> available;

    private DorisReadTableMetadata(TableMetadata metadata, AtomicReference<List<Snapshot>> available,
            Snapshot current) {
        // buildFrom/toJson eagerly fetch all snapshots; suppressHistoricalSnapshots also drops their statistics.
        // Copy only referenced snapshot records now and preserve the catalog's lazy history supplier and metadata.
        super(metadata.metadataFileLocation(), metadata.formatVersion(), metadata.uuid(),
                metadata.location(), metadata.lastSequenceNumber(), metadata.lastUpdatedMillis(),
                metadata.lastColumnId(),
                metadata.currentSchemaId(), metadata.schemas(), metadata.defaultSpecId(), metadata.specs(),
                metadata.lastAssignedPartitionId(), metadata.defaultSortOrderId(), metadata.sortOrders(),
                metadata.properties(), current == null ? -1 : current.snapshotId(), available.get(),
                () -> {
                    List<Snapshot> history = metadata.snapshots().stream().map(DorisReadTableMetadata::copySnapshot)
                            .collect(Collectors.toUnmodifiableList());
                    available.set(history);
                    return history;
                },
                metadata.snapshotLog(), metadata.previousFiles(), metadata.refs(), metadata.statisticsFiles(),
                metadata.partitionStatisticsFiles(), metadata.nextRowId(), metadata.encryptionKeys(), List.of());
        this.source = metadata;
        this.available = available;
    }

    /** Copies trusted catalog metadata without sharing decrypted snapshot state or eagerly fetching history. */
    public static TableMetadata copy(TableMetadata metadata) {
        Snapshot current = metadata.currentSnapshot();
        // Explicit refs can omit main. The SDK still requires the current snapshot in the initial list.
        Stream<Long> named = metadata.refs().values().stream().map(SnapshotRef::snapshotId);
        List<Snapshot> references = Stream.concat(Stream.ofNullable(current).map(Snapshot::snapshotId), named)
                .distinct().map(metadata::snapshot).map(DorisReadTableMetadata::copySnapshot)
                .collect(Collectors.toUnmodifiableList());
        return new DorisReadTableMetadata(metadata, new AtomicReference<>(references), current);
    }

    @Override
    public Iterable<Snapshot> availableSnapshots() {
        return available == null ? snapshots() : available.get();
    }

    @Override
    public ManifestListFile manifestList(long snapshotId) {
        // Inherited files often predate every ref. Only the producer's list path and key ID are needed,
        // so a single lookup must not trigger a private JSON copy of the entire retained history.
        Snapshot producer = (source == null ? this : source).snapshot(snapshotId);
        return producer == null || producer.manifestListLocation() == null
                ? null : DorisRelocatedFiles.manifestList(producer);
    }

    @Override
    public Map<String, Long> latestListProducers(boolean hadoop) {
        // Index references only. Looking up a producer must not clone the entire private history.
        return IcebergV4FileIO.indexListProducers(source == null ? this : source, hadoop);
    }

    /** Snapshot fields needed to trace statistics through data-preserving rewrites. */
    public record SnapshotLineage(long snapshotId, long timestampMillis, String operation, Long parentId) {
        public static SnapshotLineage from(Snapshot snapshot) {
            return snapshot == null ? null : new SnapshotLineage(snapshot.snapshotId(), snapshot.timestampMillis(),
                    snapshot.operation(), snapshot.parentId());
        }
    }

    public SnapshotLineage lineageForStatistics(long id, Predicate<TableMetadata> loaded) {
        // A lazy private copy can wrap a fully loaded REST response. Keep only the lineage fields:
        // serializing each ancestor also visits summaries and can materialize inline manifests.
        return source != null && loaded.test(source) ? SnapshotLineage.from(source.snapshot(id)) : null;
    }

    /** ALL_FILES and ALL_ENTRIES open lists during planning, before individual tasks exist. */
    public static Table forManifestHistory(BaseTable base, BiFunction<FileIO, Snapshot, FileIO> bind) {
        return new BaseTable(base.operations(), base.name(), base.reporter(), base.labels()) {
            @Override
            public Iterable<Snapshot> snapshots() {
                Map<String, ManifestFile> rooted = new ConcurrentHashMap<>();
                return Iterables.transform(super.snapshots(), snapshot -> {
                    String path = snapshot.manifestListLocation();
                    if (path == null) {
                        return snapshot;
                    }
                    // Bind each worker's IO, but keep the list cache on the frozen snapshot so other
                    // history scans in this statement can reuse the decoded descriptors.
                    return new BaseSnapshot(snapshot.sequenceNumber(), snapshot.snapshotId(), snapshot.parentId(),
                            snapshot.timestampMillis(), snapshot.operation(), snapshot.summary(), snapshot.schemaId(),
                            path, snapshot.firstRowId(), snapshot.addedRows(), snapshot.keyId()) {
                        private FileIO listIO(FileIO io) {
                            return path.startsWith("/") ? bind.apply(io, snapshot) : io;
                        }

                        @Override
                        public List<ManifestFile> allManifests(FileIO io) {
                            return checked(snapshot.allManifests(listIO(io)), rooted);
                        }

                        @Override
                        public List<ManifestFile> dataManifests(FileIO io) {
                            return checked(snapshot.dataManifests(listIO(io)), rooted);
                        }

                        @Override
                        public List<ManifestFile> deleteManifests(FileIO io) {
                            return checked(snapshot.deleteManifests(listIO(io)), rooted);
                        }
                    };
                });
            }
        };
    }

    private static List<ManifestFile> checked(List<ManifestFile> files, Map<String, ManifestFile> rooted) {
        // The SDK deduplicates history by path alone. Reject distinct producers before one disappears,
        // while allowing the same manifest inherited by multiple snapshots.
        for (ManifestFile file : files) {
            if (file.path().startsWith("/")) {
                ManifestFile previous = rooted.putIfAbsent(file.path(), file);
                if (previous != null && !Objects.equals(previous.snapshotId(), file.snapshotId())) {
                    throw new IllegalArgumentException("Ambiguous legacy and V4 manifest reference: " + file.path());
                }
            }
        }
        return files;
    }

    private static Snapshot copySnapshot(Snapshot snapshot) {
        // Snapshot JSON stores manifest-list references, never the SDK's memoized decrypted manifest descriptors.
        return SnapshotParser.fromJson(SnapshotParser.toJson(snapshot));
    }
}
