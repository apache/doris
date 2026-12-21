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
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
            Map<Long, StatisticsFile> bySnapshot = new HashMap<>();
            for (StatisticsFile file : files) {
                bySnapshot.put(file.snapshotId(), file);
            }
            // A replace rewrites files without changing the rows. Any other operation breaks inheritance.
            Map<Long, Long> sourceTimes = new HashMap<>();
            StatisticsFile nearest = null;
            for (Snapshot current = snapshot; current != null; current = table.snapshot(current.parentId())) {
                if (sourceTimes.put(current.snapshotId(), current.timestampMillis()) != null) {
                    return ConnectorSnapshotStatistics.EMPTY;
                }
                if (nearest == null) {
                    nearest = bySnapshot.get(current.snapshotId());
                }
                if (!DataOperations.REPLACE.equals(current.operation()) || current.parentId() == null) {
                    break;
                }
            }
            if (nearest == null) {
                return ConnectorSnapshotStatistics.EMPTY;
            }
            Map<Integer, ColumnNdv> ndvs = new HashMap<>();
            for (BlobMetadata blob : nearest.blobMetadata()) {
                if (!StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1.equals(blob.type())
                        || blob.fields().size() != 1) {
                    continue;
                }
                // A writer can copy a sketch into a newer file. Only its own source dates the estimate.
                Long timestamp = sourceTimes.get(blob.sourceSnapshotId());
                String value = blob.properties().get("ndv");
                if (timestamp == null || value == null) {
                    continue;
                }
                try {
                    long ndv = Long.parseLong(value);
                    if (ndv > 0) {
                        ndvs.put(blob.fields().get(0), new ColumnNdv(ndv, timestamp));
                    }
                } catch (NumberFormatException ignored) {
                    // Ignore a malformed optional property without losing other columns.
                }
            }
            return ndvs.isEmpty() ? ConnectorSnapshotStatistics.EMPTY
                    : new ConnectorSnapshotStatistics(IcebergConnectorMetadata.computeRowCount(snapshot), ndvs);
        } catch (RuntimeException e) {
            LOG.debug("Cannot read optional statistics for snapshot {}", snapshot.snapshotId(), e);
            return ConnectorSnapshotStatistics.EMPTY;
        }
    }
}
