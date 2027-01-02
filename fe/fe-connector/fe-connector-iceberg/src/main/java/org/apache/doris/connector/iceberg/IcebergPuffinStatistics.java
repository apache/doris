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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics.ColumnNdv;

import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DorisReadTableMetadata;
import org.apache.iceberg.DorisReadTableMetadata.SnapshotLineage;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongFunction;

/** Reads only the statistics descriptors in table metadata, without opening a Puffin file or a manifest. */
final class IcebergPuffinStatistics {
    private static final Logger LOG = LogManager.getLogger(IcebergPuffinStatistics.class);

    private IcebergPuffinStatistics() {
    }

    static ConnectorSnapshotStatistics read(Table table, Snapshot snapshot) {
        if (snapshot == null) {
            return ConnectorSnapshotStatistics.EMPTY;
        }
        try {
            List<StatisticsFile> files = table.statisticsFiles();
            if (files.isEmpty()) {
                return ConnectorSnapshotStatistics.EMPTY;
            }
            Map<Integer, ColumnNdv> ndvs = new HashMap<>();
            if (!DataOperations.REPLACE.equals(snapshot.operation()) || snapshot.parentId() == null) {
                // Different descriptors for the same snapshot can cover disjoint sets of fields.
                Map<Long, Long> source = Map.of(snapshot.snapshotId(), snapshot.timestampMillis());
                for (StatisticsFile file : files) {
                    if (file.snapshotId() == snapshot.snapshotId()) {
                        collect(file, source, ndvs);
                    }
                }
            } else {
                collectRewrites(table, snapshot, files, ndvs);
            }
            return ndvs.isEmpty() ? ConnectorSnapshotStatistics.EMPTY
                    : new ConnectorSnapshotStatistics(IcebergConnectorMetadata.computeRowCount(snapshot), ndvs);
        } catch (RuntimeException e) {
            LOG.debug("Cannot read optional statistics for snapshot {}", snapshot.snapshotId(), e);
            return ConnectorSnapshotStatistics.EMPTY;
        }
    }

    private static LongFunction<SnapshotLineage> loadedHistory(Table table) {
        if (!(table instanceof HasTableOperations)) {
            return id -> SnapshotLineage.from(table.snapshot(id));
        }
        TableMetadata metadata = ((HasTableOperations) table).operations().current();
        if (IcebergCacheSizeEstimator.areSnapshotsLoaded(metadata)) {
            return id -> SnapshotLineage.from(metadata.snapshot(id));
        }
        if (metadata instanceof DorisReadTableMetadata) {
            return id -> ((DorisReadTableMetadata) metadata).lineageForStatistics(id,
                    IcebergCacheSizeEstimator::areSnapshotsLoaded);
        }
        // Resolving an unreferenced parent on a refs-only table would fetch the entire history.
        return id -> null;
    }

    private static void collectRewrites(Table table, Snapshot snapshot, List<StatisticsFile> files,
            Map<Integer, ColumnNdv> ndvs) {
        // Keep only the data-preserving chain, newest first. The first data change ends inheritance.
        Map<Long, Long> sourceTimes = new LinkedHashMap<>();
        LongFunction<SnapshotLineage> history = loadedHistory(table);
        for (SnapshotLineage current = SnapshotLineage.from(snapshot); current != null;
                current = history.apply(current.parentId())) {
            if (sourceTimes.put(current.snapshotId(), current.timestampMillis()) != null) {
                return;
            }
            if (!DataOperations.REPLACE.equals(current.operation()) || current.parentId() == null) {
                break;
            }
        }
        Map<Long, List<StatisticsFile>> eligible = new HashMap<>();
        for (StatisticsFile file : files) {
            if (sourceTimes.containsKey(file.snapshotId())) {
                eligible.computeIfAbsent(file.snapshotId(), ignored -> new ArrayList<>()).add(file);
            }
        }
        for (Long id : sourceTimes.keySet()) {
            for (StatisticsFile file : eligible.getOrDefault(id, List.of())) {
                collect(file, sourceTimes, ndvs);
            }
        }
    }

    private static void collect(StatisticsFile file, Map<Long, Long> sourceTimes, Map<Integer, ColumnNdv> ndvs) {
        for (BlobMetadata blob : file.blobMetadata()) {
            if (!StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1.equals(blob.type()) || blob.fields().size() != 1) {
                continue;
            }
            // A copied sketch keeps the timestamp of the snapshot it actually measured.
            Long timestamp = sourceTimes.get(blob.sourceSnapshotId());
            String value = blob.properties().get("ndv");
            if (timestamp == null || value == null) {
                continue;
            }
            try {
                long ndv = Long.parseLong(value);
                if (ndv > 0) {
                    // A newer descriptor can carry a copy of an older sketch. Compare the measured snapshots.
                    ndvs.merge(blob.fields().get(0), new ColumnNdv(ndv, timestamp),
                            (old, next) -> next.sourceTimestampMillis() > old.sourceTimestampMillis() ? next : old);
                }
            } catch (NumberFormatException ignored) {
                // A malformed optional property must not mask a valid inherited estimate.
            }
        }
    }
}
