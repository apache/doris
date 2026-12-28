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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.CommitRange;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.net.URI;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/** Serializable validation of a pinned row change. Never extend the write set on retry. */
final class DeltaLakeDeleteConflictChecker {
    private static final String ROW_TRACKING = "delta.rowTracking";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final StructType FILE = new StructType().add("path", StringType.STRING)
            .add("partitionValues", new MapType(StringType.STRING, StringType.STRING, true))
            .add("dataChange", BooleanType.BOOLEAN)
            .add("deletionVector", DeltaKernelCompat.deletionVectorSchema());
    private static final StructType CHANGES = new StructType()
            .add("add", FILE.add("baseRowId", LongType.LONG).add("stats", StringType.STRING))
            .add("remove", FILE)
            .add("metaData", new StructType().add("id", StringType.STRING))
            .add("protocol", new StructType().add("minWriterVersion", IntegerType.INTEGER))
            .add("domainMetadata", new StructType().add("domain", StringType.STRING)
                    .add("configuration", StringType.STRING).add("removed", BooleanType.BOOLEAN))
            .add("cdc", new StructType().add("path", StringType.STRING));

    record ReadSet(Set<String> paths, Predicate<Map<String, String>> partitions, boolean additionalRead) {
    }

    private final DeltaKernelCompat.RowChanges changes;
    private final ReadSet reads;
    private final Set<URI> removed = new HashSet<>();
    private final Set<URI> scanned = new HashSet<>();

    DeltaLakeDeleteConflictChecker(DeltaKernelCompat.RowChanges changes, ReadSet reads) {
        this.changes = changes;
        this.reads = reads;
        // Only build normalized membership sets after observing an actual concurrent version.
        changes.expectedRemovals().forEach(file -> removed.add(fileUri(file.path())));
        reads.paths().forEach(path -> scanned.add(fileUri(path)));
    }

    private URI fileUri(String path) {
        return DeltaKernelCompat.logicalFileUri(changes.tablePath, path);
    }

    void check(Engine engine, Snapshot previous, Snapshot latest, CommitRange history) throws IOException {
        long expected = Math.incrementExact(previous.getVersion());
        if (reads.additionalRead()) {
            // A join or a subquery can change its result even if the files we wrote did not change.
            throw conflict(expected, "additional self-read");
        }
        boolean tracking = DeltaKernelCompat.supportsRowTracking(previous);
        long watermark = tracking ? highWatermark(previous) : -1;
        for (FileStatus file : history.getDeltaFiles()) {
            changes.checkCancelled();
            long version = DeltaKernelCompat.commitVersion(file);
            if (version != expected || version > latest.getVersion()) {
                throw conflict(expected, "incomplete commit history");
            }
            boolean nonempty = false;
            long lastAssigned = -1;
            try (var batches = engine.getJsonHandler().readJsonFiles(
                    DeltaKernelCompat.singleLogFile(file), CHANGES, Optional.empty())) {
                while (batches.hasNext()) {
                    changes.checkCancelled();
                    try (var rows = batches.next().getRows()) {
                        while (rows.hasNext()) {
                            nonempty = true;
                            Row row = rows.next();
                            if (!row.isNullAt(2) || !row.isNullAt(3)) {
                                throw conflict(version, "metadata or protocol changed");
                            }
                            if (!row.isNullAt(4)) {
                                watermark = checkDomain(row.getStruct(4), version, tracking, watermark);
                            }
                            if (!row.isNullAt(1)) {
                                checkFile(row.getStruct(1), version, false);
                            }
                            if (!row.isNullAt(0)) {
                                Row add = row.getStruct(0);
                                checkFile(add, version, true);
                                if (tracking) {
                                    lastAssigned = Math.max(lastAssigned, lastRowId(add, version));
                                }
                            }
                            if (!row.isNullAt(5) && changes.referencesOutput(row.getStruct(5))) {
                                throw conflict(version, "concurrent reference to a CDC output");
                            }
                        }
                    }
                }
            }
            if (!nonempty) {
                throw conflict(version, "empty commit");
            }
            // Domain actions can appear after the files. Allocating from a lower watermark
            // would reuse a row ID belonging to a concurrent file, even in a disjoint partition.
            if (lastAssigned > watermark) {
                throw conflict(version, "new row IDs exceed the row tracking high watermark");
            }
            expected = Math.incrementExact(version);
        }
        if (expected - 1 != latest.getVersion()) {
            throw conflict(expected, "missing commit");
        }
        if (tracking && watermark != highWatermark(latest)) {
            throw conflict(latest.getVersion(), "row tracking high watermark differs from the commit range");
        }
    }

    private long lastRowId(Row add, long version) {
        if (add.isNullAt(4) || add.getLong(4) < 0 || add.isNullAt(5)) {
            throw conflict(version, "missing row tracking range for " + add.getString(0));
        }
        long count = DataFileStatistics.getNumRecords(add.getString(5)).orElse(-1L);
        long first = add.getLong(4);
        if (count < 0 || count - 1 > Long.MAX_VALUE - first) {
            throw conflict(version, "invalid row tracking range for " + add.getString(0));
        }
        return count == 0 ? -1 : first + (count - 1);
    }

    private void checkFile(Row file, long version, boolean add) {
        if (file.isNullAt(0) || file.getString(0).isEmpty()) {
            throw conflict(version, "missing file identity");
        }
        String path = file.getString(0);
        URI identity = fileUri(path);
        if (removed.contains(identity)) {
            // A DV change reuses the physical path. An OPTIMIZE remove can be dataChange=false.
            throw conflict(version, "file selected for removal was replaced: " + path);
        }
        if (scanned.contains(identity)) {
            throw conflict(version, "a file read by " + changes.operation + " was replaced: " + path);
        }
        if (changes.referencesOutput(file)) {
            throw conflict(version, "concurrent reference to a " + changes.operation + " output");
        }
        if (add && (file.isNullAt(2) || file.getBoolean(2))) {
            // Serializable applies to blind appends as well. A missing partition map is never
            // evidence that an addition is outside the original predicate.
            if (file.isNullAt(1) || reads.partitions().test(DeltaKernelCompat.stringMap(file.getMap(1)))) {
                throw conflict(version, "new file may match the read predicate: " + path);
            }
        }
    }

    private long checkDomain(Row domain, long version, boolean tracking, long watermark) throws IOException {
        if (!tracking || domain.isNullAt(0) || !ROW_TRACKING.equals(domain.getString(0))
                || domain.isNullAt(1) || domain.isNullAt(2) || domain.getBoolean(2)) {
            throw conflict(version, "conflicting domain metadata");
        }
        long next = parseWatermark(domain.getString(1), version);
        if (next < watermark) {
            throw conflict(version, "row tracking high watermark decreased");
        }
        // Kernel assigns new defaults from the validated snapshot on each attempt.
        return next;
    }

    static long highWatermark(Snapshot snapshot) throws IOException {
        var config = snapshot.getDomainMetadata(ROW_TRACKING);
        return config.isPresent() ? parseWatermark(config.get(), snapshot.getVersion()) : -1;
    }

    private static long parseWatermark(String text, long version) throws IOException {
        JsonNode config = JSON.readTree(text);
        JsonNode high = config.path("rowIdHighWaterMark");
        if (!high.isIntegralNumber() || !high.canConvertToLong() || high.longValue() < -1
                || config.size() != (config.has("domainName") ? 2 : 1)
                || config.has("domainName") && !ROW_TRACKING.equals(config.get("domainName").asText())) {
            throw new DorisConnectorException("Delta version " + version + " has an invalid row tracking domain");
        }
        return high.longValue();
    }

    private DorisConnectorException conflict(long version, String reason) {
        return new DorisConnectorException("Delta " + changes.operation + " conflicts with version " + version + ": "
                + reason + ". Retry the statement");
    }
}
