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

import org.apache.doris.connector.deltalake.DeltaLakeCdfLog.Commit;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.io.Serializable;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Inclusive, statement-bound change interval. The schema snapshot is a separate coordinate. */
record DeltaLakeCdfRange(long start, long end, long schemaVersion) implements Serializable {
    static final String START = "deltalake.cdf.start";
    private static final Set<String> KEYS = Set.of("start_version", "start_timestamp", "end_version", "end_timestamp");

    private ConnectorMvccSnapshot pin(String tableId, Snapshot output, boolean fixedEnd) {
        return ConnectorMvccSnapshot.builder().snapshotId(end).schemaId(schemaVersion).retainSchema(true)
                .property(DeltaLakeConnectorMetadata.TABLE_ID, tableId)
                .property(DeltaLakeConnectorMetadata.SNAPSHOT_TABLE_ID, DeltaKernelCompat.tableId(output))
                .property(START, Long.toString(start))
                .property(DeltaLakeConnectorMetadata.READ_MODE, fixedEnd ? "time-travel" : "ordinary").build();
    }

    static DeltaLakeCdfRange fromPin(ConnectorMvccSnapshot pin) {
        return new DeltaLakeCdfRange(Long.parseLong(pin.getProperties().get(START)), pin.getSnapshotId(),
                pin.getSchemaId());
    }

    static ConnectorMvccSnapshot resolve(ConnectorSession session, DeltaLakeRuntime runtime,
            DeltaLakeTableHandle handle, Map<String, String> arguments) throws IOException {
        Map<String, String> bounds = new TreeMap<>();
        arguments.forEach((key, value) -> {
            String lower = key.toLowerCase(Locale.ROOT);
            if (!KEYS.contains(lower) || bounds.putIfAbsent(lower, value) != null) {
                throw new DorisConnectorException("Unknown or duplicate Delta @incr boundary: " + key);
            }
        });
        if (bounds.containsKey("start_version") == bounds.containsKey("start_timestamp")
                || (bounds.containsKey("end_version") && bounds.containsKey("end_timestamp"))) {
            throw new DorisConnectorException(
                    "Delta $changes requires one start boundary and at most one end boundary");
        }
        // All CDF aliases (including open-ended ranges) share one latest generation per statement.
        Snapshot latest = ConnectorStatementScopes.resolveInStatement(session, "deltalake.cdf.latest",
                handle.getDatabase(), handle.getPath() + ":" + handle.getTableId(),
                () -> handle.loadLatest(runtime, runtime.engine(handle.reference())));
        DeltaLakeCdfLog log = log(session, runtime, handle, latest);
        long last = log.last();
        long first = log.first();
        Long startTime = timestamp(session, bounds.get("start_timestamp"));
        Long endTime = timestamp(session, bounds.get("end_timestamp"));
        long versionEnd = bounds.containsKey("end_version")
                ? Math.min(last, version(bounds.get("end_version"))) : last;
        long start = startTime == null ? version(bounds.get("start_version"))
                : log.startAt(startTime, endTime == null && versionEnd == last);
        long end = endTime == null ? versionEnd : log.endAt(endTime);
        if (start < first || start > last) {
            throw new DorisConnectorException("CDF start version " + start + " outside retained log [" + first
                    + ", " + last + "]");
        }
        if ((startTime != null && endTime != null && startTime > endTime)
                || (start > end && (startTime == null || endTime == null))) {
            throw new DorisConnectorException("Invalid CDF range: end cannot be before start");
        }
        // Use the end schema for all mapping modes, including an unmapped table that later adds columns.
        long schemaVersion = end;
        Snapshot output = snapshot(runtime, handle, schemaVersion, latest);
        DeltaLakeCdfRange range = new DeltaLakeCdfRange(start, end, schemaVersion);
        // Future version ends are clamped and still depend on latest; endAt rejects future timestamp ends.
        boolean fixedEnd = bounds.containsKey("end_version") && version(bounds.get("end_version")) <= last
                || endTime != null;
        if (start > end) {
            // For a gap between commits, validate the snapshot that supplies the output schema.
            validateCdfSnapshot(output, handle.reference().managed);
            return range.pin(handle.getTableId(), output, fixedEnd);
        }
        range.window(session, handle, () -> range.buildWindow(runtime, handle, latest, output, log));
        return range.pin(handle.getTableId(), output, fixedEnd);
    }

    private static void validateCdfSnapshot(Snapshot snapshot, boolean managed) {
        DeltaLakeFeatureCheck.check(snapshot, managed);
        if (!DeltaKernelCompat.changeDataFeedEnabled(snapshot)) {
            throw new DorisConnectorException("Change data feed was not enabled at version " + snapshot.getVersion());
        }
    }

    private static Snapshot snapshot(DeltaLakeRuntime runtime, DeltaLakeTableHandle handle,
            long version, Snapshot latest) {
        return latest.getVersion() == version ? latest : handle.atVersion(runtime, version).snapshot(runtime);
    }

    private static long version(String raw) {
        try {
            long value = Long.parseLong(raw);
            if (value >= 0) {
                return value;
            }
        } catch (NumberFormatException ignored) {
            // Report a single diagnostic for both malformed and negative coordinates.
        }
        throw new DorisConnectorException("CDF version must be a non-negative 64-bit integer: " + raw);
    }

    private static Long timestamp(ConnectorSession session, String value) {
        return value == null ? null : DeltaLakeTimeTravel.parseTimestampMillis(session,
                ConnectorTimeTravelSpec.timestamp(value, false));
    }

    private static DeltaLakeCdfLog log(ConnectorSession session, DeltaLakeRuntime runtime, DeltaLakeTableHandle handle,
            Snapshot latest) {
        String key = String.join("\0", handle.getPath(), handle.getTableId(), Long.toString(latest.getVersion()));
        return ConnectorStatementScopes.resolveInStatement(session, "deltalake.cdf.log", handle.getDatabase(),
                key, () -> runtime.execute(() -> {
                    Engine engine = runtime.engine(handle.reference());
                    long first = DeltaKernelCompat.earliestHistoryVersion(engine, latest)
                            .orElseThrow(() -> new DorisConnectorException("No retained Delta change log for "
                                    + handle.getPath()));
                    if (first > latest.getVersion()) {
                        throw new DorisConnectorException("Missing Delta change log at version " + latest.getVersion());
                    }
                    var files = handle.commitRange(runtime, engine, first, latest.getVersion()).getDeltaFiles();
                    if (files.isEmpty() || DeltaKernelCompat.commitVersion(files.get(files.size() - 1))
                            != latest.getVersion()) {
                        throw new DorisConnectorException("Missing Delta change log at version " + latest.getVersion());
                    }
                    return new DeltaLakeCdfLog(engine, files, latest);
                }));
    }

    record Layout(Map<String, String> requiredKeys, StructType schema, List<String> columns, boolean mapped,
            boolean fromRemoveKeys) {
        private static final Layout UNPARTITIONED = new Layout(Map.of(), new StructType(), List.of(), false, false);

        static Layout of(Snapshot owner, Snapshot output) {
            DeltaLakePartitionValues.fields(owner);
            DeltaLakePartitionValues.fields(output);
            if (owner.getPartitionColumnNames().isEmpty()) {
                return UNPARTITIONED;
            }
            boolean ownerMapped = DeltaLakeSchemaBuilder.hasColumnMapping(owner);
            boolean outputMapped = DeltaLakeSchemaBuilder.hasColumnMapping(output);
            Map<String, StructField> outputByKey = new HashMap<>();
            output.getSchema().fields().forEach(field ->
                    outputByKey.put(DeltaLakePartitionValues.logKey(field, outputMapped), field));
            Map<String, String> keys = new LinkedHashMap<>();
            List<StructField> visible = new ArrayList<>();
            for (String name : owner.getPartitionColumnNames()) {
                StructField field = DeltaLakePartitionValues.field(owner.getSchema(), name);
                String key = DeltaLakePartitionValues.logKey(field, ownerMapped);
                keys.put(name, key);
                // A historical partition may have been renamed or dropped at the start boundary.
                StructField bound = outputByKey.get(key);
                if (bound != null && (!ownerMapped || !outputMapped || sameColumnId(field, bound))) {
                    visible.add(bound);
                }
            }
            return new Layout(Map.copyOf(keys), new StructType(visible),
                    visible.stream().map(StructField::getName).toList(), outputMapped, false);
        }

        static Layout fromRemoveKeys(Snapshot output, Set<String> keys) {
            DeltaLakePartitionValues.fields(output);
            boolean mapped = DeltaLakeSchemaBuilder.hasColumnMapping(output);
            List<String> visible = output.getSchema().fields().stream()
                    .filter(field -> keys.contains(DeltaLakePartitionValues.logKey(field, mapped)))
                    .map(StructField::getName).toList();
            return new Layout(Map.of(), output.getSchema(), visible, mapped, true);
        }

        Map<String, String> values(Map<String, String> raw, ZoneId zone, String path) {
            if (fromRemoveKeys) {
                // The window advertises the union. Only keys present on this file are partition constants.
                List<String> present = columns.stream()
                        .filter(name -> raw.containsKey(DeltaLakePartitionValues.logKey(
                                DeltaLakePartitionValues.field(schema, name), mapped)))
                        .toList();
                return DeltaLakePartitionValues.normalize(schema, present, mapped, raw, zone, ignored -> { });
            }
            for (var key : requiredKeys.entrySet()) {
                if (raw == null || !raw.containsKey(key.getValue())) {
                    throw new DorisConnectorException("Missing CDF partition value " + key.getKey() + " for " + path);
                }
            }
            return DeltaLakePartitionValues.normalize(schema, columns, mapped, raw == null ? Map.of() : raw,
                    zone, ignored -> { });
        }
    }

    record Window(List<Commit> commits, NavigableMap<Long, Layout> layouts, List<String> partitionColumns) {
        Layout layout(Commit commit, boolean remove) {
            var entry = layouts.floorEntry(commit.version());
            if (remove && commit.definitionChanged() && commit.version() > 0) {
                var previous = layouts.lowerEntry(commit.version());
                if (previous != null) {
                    return previous.getValue();
                }
            }
            return entry.getValue();
        }
    }

    Window scanWindow(ConnectorSession session, DeltaLakeRuntime runtime, DeltaLakeTableHandle handle,
            Snapshot output) {
        Window cached = ConnectorStatementScopes.getIfPresent(session, "deltalake.cdf.commits", handle.getDatabase(),
                windowKey(handle));
        if (cached != null) {
            return cached;
        }
        if (start > end) {
            return new Window(List.of(), Collections.emptyNavigableMap(), List.of());
        }
        DeltaLakeCdfLog listed = log(session, runtime, handle, output);
        return window(session, handle, () -> buildWindow(runtime, handle, output, output, listed));
    }

    private String windowKey(DeltaLakeTableHandle handle) {
        return String.join("\0", handle.getPath(), handle.getTableId(), Long.toString(start), Long.toString(end));
    }

    private Window window(ConnectorSession session, DeltaLakeTableHandle handle, Supplier<Window> loader) {
        return ConnectorStatementScopes.resolveInStatement(session, "deltalake.cdf.commits", handle.getDatabase(),
                windowKey(handle), loader);
    }

    private Window buildWindow(DeltaLakeRuntime runtime, DeltaLakeTableHandle handle, Snapshot latest, Snapshot output,
            DeltaLakeCdfLog log) {
        List<Commit> commits = log.commits(start, end);
        NavigableMap<Long, Layout> layouts = new TreeMap<>();
        Commit first = commits.get(0);
        if (start > 0 && first.definitionChanged() && first.hasRemove() && !first.hasCdc() && !first.skipInferred()) {
            Engine engine = runtime.engine(handle.reference());
            Layout previous = log.first() == 0 || DeltaKernelCompat.earliestRecreatableVersion(engine, latest) < start
                    ? Layout.of(snapshot(runtime, handle, start - 1, latest), output)
                    : Layout.fromRemoveKeys(output, first.removedPartitionKeys(engine, path ->
                            runtime.storageContext.getStorageContext().normalizeStorageUri(
                                    DeltaKernelCompat.dataPath(handle.getPath(), path))));
            layouts.put(start - 1, previous);
        }
        for (Commit commit : commits) {
            if (commit.version() == start || commit.definitionChanged()) {
                Snapshot state = commit.version() == end ? output : snapshot(runtime, handle, commit.version(), latest);
                validateCdfSnapshot(state, handle.reference().managed);
                if (!compatible(state.getSchema(), output.getSchema(), DeltaLakeSchemaBuilder.hasColumnMapping(state)
                        && DeltaLakeSchemaBuilder.hasColumnMapping(output))) {
                    throw new DorisConnectorException("Incompatible change data feed schema at version "
                            + commit.version());
                }
                layouts.put(commit.version(), Layout.of(state, output));
            }
        }
        List<String> columns = layouts.values().stream().flatMap(layout -> layout.columns().stream())
                .distinct().toList();
        return new Window(commits, Collections.unmodifiableNavigableMap(layouts), columns);
    }

    static void readActions(Engine engine, FileStatus file, StructType schema, Consumer<Row> consumer)
            throws IOException {
        try (CloseableIterator<ColumnarBatch> batches = engine.getJsonHandler()
                .readJsonFiles(DeltaKernelCompat.singleLogFile(file), schema, Optional.empty())) {
            while (batches.hasNext()) {
                try (CloseableIterator<Row> rows = batches.next().getRows()) {
                    while (rows.hasNext()) {
                        consumer.accept(rows.next());
                    }
                }
            }
        }
    }

    private static boolean sameColumnId(StructField oldField, StructField newField) {
        return Objects.equals(oldField.getMetadata().getLong("delta.columnMapping.id"),
                newField.getMetadata().getLong("delta.columnMapping.id"));
    }

    // Spark accepts additive changes. Crossing a rename, drop, physical re-add, or retype is incompatible.
    static boolean compatible(DataType oldType, DataType target, boolean mapped) {
        if (oldType instanceof StructType oldStruct && target instanceof StructType newStruct) {
            for (StructField oldField : oldStruct.fields()) {
                Optional<StructField> match = newStruct.fields().stream()
                        .filter(f -> f.getName().equals(oldField.getName())).findFirst();
                if (match.isEmpty() || (oldField.isNullable() && !match.get().isNullable())
                        || (mapped && (!sameColumnId(oldField, match.get()) || !Objects.equals(
                                DeltaLakePartitionValues.logKey(oldField, true),
                                DeltaLakePartitionValues.logKey(match.get(), true))))
                        || !compatible(oldField.getDataType(), match.get().getDataType(), mapped)) {
                    return false;
                }
            }
            return true;
        }
        if (oldType instanceof ArrayType a && target instanceof ArrayType b) {
            return (!a.containsNull() || b.containsNull())
                    && compatible(a.getElementType(), b.getElementType(), mapped);
        }
        if (oldType instanceof MapType a && target instanceof MapType b) {
            return (!a.isValueContainsNull() || b.isValueContainsNull())
                    && compatible(a.getKeyType(), b.getKeyType(), mapped)
                    && compatible(a.getValueType(), b.getValueType(), mapped);
        }
        return oldType.equals(target);
    }
}
