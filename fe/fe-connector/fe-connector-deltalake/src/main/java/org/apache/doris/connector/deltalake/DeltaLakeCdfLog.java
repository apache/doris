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

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/** The numbered and catalog-ratified files from one listing at the statement's latest version. */
final class DeltaLakeCdfLog {
    private static final StructType ICT = new StructType().add("commitInfo",
            new StructType().add("inCommitTimestamp", LongType.LONG));
    private static final StructType DEFINITION = new StructType()
            .add("commitInfo", new StructType().add("inCommitTimestamp", LongType.LONG)
                    .add("operation", StringType.STRING)
                    .add("operationMetrics", new MapType(StringType.STRING, StringType.STRING, true)))
            .add("metaData", new StructType().add("schemaString", StringType.STRING))
            .add("protocol", new StructType().add("minReaderVersion", IntegerType.INTEGER));
    private static final StructType CONTROL = DEFINITION.add("cdc", new StructType().add("path", StringType.STRING))
            .add("remove", new StructType().add("dataChange", BooleanType.BOOLEAN));

    // path and partitionValues share their ordinals with the cached full file actions.
    private static final StructType PARTITION_ACTION = new StructType().add("path", StringType.STRING)
            .add("partitionValues", new MapType(StringType.STRING, StringType.STRING, true))
            .add("dataChange", BooleanType.BOOLEAN);
    private static final StructType REMOVE_PARTITIONS = new StructType().add("remove", PARTITION_ACTION);
    private static final StructType ADD_PARTITIONS = new StructType().add("add", PARTITION_ACTION);

    // Keep the file actions of a single selected commit for the scan. Wide intervals stream files per commit.
    private static final StructType WITH_FILES = DEFINITION.add("cdc", DeltaLakeChangesSystemTable.FILE)
            .add("remove", DeltaLakeChangesSystemTable.FILE).add("add", DeltaLakeChangesSystemTable.FILE);

    record Commit(long version, long timestamp, FileStatus file, boolean definitionChanged, boolean hasCdc,
            boolean skipInferred, boolean hasRemove, List<Row> fileActions) {
        void readFileActions(Engine engine, StructType projection, Consumer<Row> consumer) throws IOException {
            if (fileActions != null) {
                fileActions.forEach(consumer);
            } else {
                DeltaLakeCdfRange.readActions(engine, file, projection, consumer);
            }
        }

        // Read adds only when a non-extended remove needs the partition keys of the same file.
        Set<String> removedPartitionKeys(Engine engine, UnaryOperator<String> fileKey) {
            Set<String> keys = new HashSet<>();
            Set<String> removesWithoutKeys = new HashSet<>();
            // Cached inferred rows have the remove in slot 1. The narrow projection puts it first.
            int removeOrdinal = fileActions == null ? 0 : 1;
            try {
                readFileActions(engine, REMOVE_PARTITIONS, row -> {
                    if (row.isNullAt(removeOrdinal)) {
                        return;
                    }
                    Row remove = row.getStruct(removeOrdinal);
                    if (!dataChange(remove)) {
                        return;
                    }
                    if (remove.isNullAt(1)) {
                        removesWithoutKeys.add(fileKey.apply(remove.getString(0)));
                    } else {
                        addPartitionKeys(remove, keys);
                    }
                });
                if (removesWithoutKeys.isEmpty()) {
                    return keys;
                }
                readFileActions(engine, ADD_PARTITIONS, row -> {
                    if (removesWithoutKeys.isEmpty() || row.isNullAt(0)) {
                        return;
                    }
                    Row add = row.getStruct(0);
                    if (dataChange(add) && !add.isNullAt(1)
                            && removesWithoutKeys.remove(fileKey.apply(add.getString(0)))) {
                        addPartitionKeys(add, keys);
                    }
                });
            } catch (IOException e) {
                throw new DorisConnectorException("Cannot read removed partition keys from " + file.getPath(), e);
            }
            if (!removesWithoutKeys.isEmpty()) {
                throw new DorisConnectorException("Missing CDF partition values on remove at version " + version
                        + " after previous snapshot expired: " + removesWithoutKeys.iterator().next());
            }
            return keys;
        }

        private static void addPartitionKeys(Row action, Set<String> keys) {
            var names = action.getMap(1).getKeys();
            for (int i = 0; i < names.getSize(); i++) {
                keys.add(names.getString(i));
            }
        }

        private boolean dataChange(Row action) {
            int changed = action.getSchema().indexOf("dataChange");
            if (action.isNullAt(changed)) {
                throw new DorisConnectorException("Missing dataChange at Delta version " + version);
            }
            return action.getBoolean(changed);
        }
    }

    private final Engine engine;
    private final List<FileStatus> files;
    private final long[] versions;
    private final long[] mtimes;
    private final OptionalLong ictBoundaryTime;
    private final ConcurrentMap<Integer, Long> probed = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, Commit> controls = new ConcurrentHashMap<>();

    DeltaLakeCdfLog(Engine engine, List<FileStatus> files, Snapshot snapshot) {
        OptionalLong ictStart = DeltaKernelCompat.historyIctStart(snapshot);
        this.engine = engine;
        this.files = List.copyOf(files);
        versions = new long[files.size()];
        int prefix = 0;
        for (int i = 0; i < files.size(); i++) {
            versions[i] = DeltaKernelCompat.commitVersion(files.get(i));
            if (ictStart.isEmpty() || versions[i] < ictStart.getAsLong()) {
                prefix++;
            }
        }
        ictBoundaryTime = prefix < files.size() && ictStart.isPresent() && versions[prefix] == ictStart.getAsLong()
                ? DeltaKernelCompat.ictEnablementTimestamp(snapshot) : OptionalLong.empty();
        mtimes = new long[prefix];
        long previous = Long.MIN_VALUE;
        for (int i = 0; i < prefix; i++) {
            previous = DeltaKernelCompat.monotonicMtime(previous, files.get(i).getModificationTime());
            mtimes[i] = previous;
        }
    }

    long first() {
        return versions[0];
    }

    long last() {
        return versions[versions.length - 1];
    }

    int size() {
        return versions.length;
    }

    long versionAt(int index) {
        return versions[index];
    }

    FileStatus fileAt(int index) {
        return files.get(index);
    }

    int firstIndexAtOrAfter(long millis) {
        return bound(millis, false);
    }

    long startAt(long millis, boolean endsAtLatestVersion) {
        if (endsAtLatestVersion && mtimes.length < versions.length
                && (mtimes.length == 0 || millis > mtimes[mtimes.length - 1])) {
            long latest = timestamp(versions.length - 1);
            if (millis == latest) {
                return last();
            }
            if (millis > latest) {
                throw new DorisConnectorException("CDF start timestamp is after the latest commit");
            }
        }
        int i = bound(millis, false);
        if (i == versions.length) {
            throw new DorisConnectorException("CDF start timestamp is after the latest commit");
        }
        return versions[i];
    }

    long endAt(long millis) {
        int i = bound(millis, true);
        if (i == 0) {
            throw new DorisConnectorException("CDF end timestamp is before the earliest commit");
        }
        if (i == versions.length && millis > timestamp(i - 1)) {
            throw new DorisConnectorException("CDF end timestamp is after the latest commit");
        }
        return versions[i - 1];
    }

    // Lower bound for a start, upper bound for an end. A pre-ICT coordinate never probes the ICT suffix.
    private int bound(long millis, boolean upper) {
        boolean preIct = mtimes.length > 0 && millis <= mtimes[mtimes.length - 1];
        if (upper && mtimes.length > 0 && mtimes.length < versions.length) {
            // At a transition only each segment is independently monotonic: copied pre-ICT files can
            // have newer mtimes. Starts take the first qualifying version and ends take the last.
            long firstIct = timestamp(mtimes.length);
            if (millis == firstIct) {
                return mtimes.length + 1;
            }
            preIct = millis < firstIct;
        }
        if (!preIct && ictBoundaryTime.isPresent() && millis <= ictBoundaryTime.getAsLong()) {
            return mtimes.length + (upper && millis == ictBoundaryTime.getAsLong() ? 1 : 0);
        }
        int low = preIct ? 0 : mtimes.length;
        int high = preIct ? mtimes.length : versions.length;
        while (low < high) {
            int mid = low + (high - low) / 2;
            long stamp = timestamp(mid);
            if (stamp == millis) {
                return upper ? mid + 1 : mid;
            }
            if (stamp < millis) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    private long timestamp(int index) {
        if (index < mtimes.length) {
            return mtimes[index];
        }
        if (index == mtimes.length && ictBoundaryTime.isPresent()) {
            return ictBoundaryTime.getAsLong();
        }
        Commit known = controls.get(index);
        return known != null ? known.timestamp() : probed.computeIfAbsent(index, this::probeIct);
    }

    private long probeIct(int index) {
        FileStatus file = files.get(index);
        try (CloseableIterator<ColumnarBatch> batches = engine.getJsonHandler()
                .readJsonFiles(DeltaKernelCompat.singleLogFile(file), ICT, Optional.empty())) {
            while (batches.hasNext()) {
                try (CloseableIterator<Row> rows = batches.next().getRows()) {
                    while (rows.hasNext()) {
                        Row row = rows.next();
                        if (!row.isNullAt(0) && !row.getStruct(0).isNullAt(0)) {
                            return row.getStruct(0).getLong(0);
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new DorisConnectorException("Cannot read Delta commit timestamp from " + file.getPath(), e);
        }
        throw missingIct(file);
    }

    private static DorisConnectorException missingIct(FileStatus file) {
        return new DorisConnectorException("Missing Delta in-commit timestamp in " + file.getPath());
    }

    List<Commit> commits(long start, long end) {
        int from = Arrays.binarySearch(versions, start);
        if (from < 0) {
            throw new DorisConnectorException("Missing Delta change log at version " + start);
        }
        List<Commit> result = new ArrayList<>();
        long expected = start;
        for (int i = from; i < files.size() && versions[i] <= end; i++) {
            if (versions[i] != expected) {
                throw new DorisConnectorException("Missing Delta change log at version " + expected);
            }
            result.add(control(i, start == end));
            expected++;
        }
        if (expected <= end) {
            throw new DorisConnectorException("Missing Delta change log at version " + expected);
        }
        return List.copyOf(result);
    }

    private Commit control(int index, boolean withFiles) {
        return controls.computeIfAbsent(index, i -> readControl(i, withFiles));
    }

    private Commit readControl(int index, boolean withFiles) {
        FileStatus file = files.get(index);
        Control fields = new Control(withFiles);
        try {
            DeltaLakeCdfRange.readActions(engine, file, withFiles ? WITH_FILES : CONTROL, fields::accept);
        } catch (IOException e) {
            throw new DorisConnectorException("Cannot read Delta change log " + file.getPath(), e);
        }
        if (index >= mtimes.length && fields.ict == null) {
            throw missingIct(file);
        }
        long stamp = index < mtimes.length ? mtimes[index] : fields.ict;
        return new Commit(versions[index], stamp, file, fields.changed, fields.cdc, fields.skip, fields.remove,
                withFiles ? List.copyOf(fields.actions) : null);
    }

    private static final class Control {
        private final List<Row> actions;
        private Long ict;
        private boolean changed;
        private boolean cdc;
        private boolean skip;
        private boolean remove;

        Control(boolean withFiles) {
            actions = withFiles ? new ArrayList<>() : null;
        }

        void accept(Row row) {
            if (!row.isNullAt(0)) {
                Row info = row.getStruct(0);
                if (!info.isNullAt(0)) {
                    ict = info.getLong(0);
                }
                skip = isZeroRowMerge(info);
                if (actions != null && skip && !cdc) {
                    actions.clear();
                }
            } else if (!row.isNullAt(1) || !row.isNullAt(2)) {
                changed = true;
            } else if (!row.isNullAt(3)) {
                if (actions != null) {
                    if (!cdc) {
                        actions.clear();
                    }
                    actions.add(DeltaKernelCompat.fileActionRow(DeltaLakeChangesSystemTable.CDC, 0, row.getStruct(3)));
                }
                cdc = true;
            } else if (!row.isNullAt(4)) {
                Row file = row.getStruct(4);
                int dataChange = actions == null ? 0 : 3;
                remove |= !file.isNullAt(dataChange) && file.getBoolean(dataChange);
                captureInferred(file, 1);
            } else if (actions != null && !row.isNullAt(5)) {
                captureInferred(row.getStruct(5), 0);
            }
        }

        private void captureInferred(Row file, int ordinal) {
            if (actions != null && !cdc && !skip && (file.isNullAt(3) || file.getBoolean(3))) {
                actions.add(DeltaKernelCompat.fileActionRow(DeltaLakeChangesSystemTable.INFERRED, ordinal, file));
            }
        }
    }

    private static boolean isZeroRowMerge(Row info) {
        if (info.isNullAt(1) || !"MERGE".equals(info.getString(1)) || info.isNullAt(2)) {
            return false;
        }
        Map<String, String> metrics = DeltaKernelCompat.stringMap(info.getMap(2));
        return "0".equals(metrics.get("numTargetRowsInserted"))
                && "0".equals(metrics.get("numTargetRowsUpdated"))
                && "0".equals(metrics.get("numTargetRowsDeleted"));
    }

}
