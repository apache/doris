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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.Splits;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.RowType;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/** Physical layout checks and SDK split handling for Paimon primary-key Row files. */
final class PaimonRowScan {
    private final PaimonScanTableResolver tables;
    private final Table table;
    private final PaimonTableHandle handle;
    private final boolean fallback;
    private final Supplier<Table> source;

    PaimonRowScan(PaimonScanTableResolver tables, Table table, PaimonTableHandle handle) {
        this.tables = tables;
        this.table = table;
        this.handle = handle;
        fallback = PaimonScanUtils.usesFallbackRead(table, handle);
        source = com.google.common.base.Suppliers.memoize(
                () -> tables.withSchemaHistoryAuthentication(() -> tables.resolveTimestampHistoryTable(table, handle)));
    }

    // A fallback split may belong to a primary-key branch even when the main table is append-only.
    Table splitSource(Split split) {
        return fallback && source.get() instanceof FileStoreTable pair
                ? PaimonNativeReadChecks.resolveSplitTable(pair, split) : table;
    }

    DataSplit jniSplit(DataSplit split, boolean metadata, PaimonScanProjection projection) {
        DataSplit converted = jniDataSplit(splitSource(split), split);
        if (!metadata || converted == split || !projection.needsNanosecondReader
                || !(tables.resolveSchemaDictTable(table, handle) instanceof FileStoreTable source)) {
            return converted;
        }
        // All-null projections of newly added fields need no physical Row offsets.
        // Keep the raw iterator to provide the file path and row position.
        FileStoreTable branch = PaimonNativeReadChecks.resolveSplitTable(source, split);
        RowType readType = PaimonNativeReadChecks.branchReadType(table.rowType(), branch, projection.readFieldIds);
        PaimonTableHandle history = handle.isSystemTable() || fallback
                ? null : handle;
        boolean absent = split.dataFiles().stream().allMatch(file -> file.schemaId() != branch.schema().id()
                && tables.withSchemaHistoryAuthentication(() -> tables.historicalType(history, branch, file.schemaId()))
                        .getFields().stream().noneMatch(field -> readType.containsField(field.id())));
        return absent ? split : converted;
    }

    Table withoutRowIndex() {
        Table resolved = tables.resolveTimestampHistoryTable(table, handle);
        if (!(resolved instanceof FileStoreTable source)) {
            throw new DorisConnectorException("Cannot resolve the source of an indexed Paimon Row scan");
        }
        FileStoreTable plain = source.copyWithoutTimeTravel(Map.of(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "false"));
        return handle.isSystemTable() ? SystemTableLoader.load(handle.getSysTableName(), plain) : plain;
    }

    void validateRowLayouts(List<? extends Split> splits) {
        if (table.primaryKeys().isEmpty() && !handle.isSystemTable() && !fallback) {
            return;
        }
        // A thin file omits the key prefix. Both SDKs can interpret a value as a key.
        // Per-write overrides in either direction keep the schema ID unchanged.
        // The physical record is authoritative, even if the table defaults to thin.
        Map<FileStoreTable, Map<Long, TableSchema>> schemas = new java.util.IdentityHashMap<>();
        Set<Path> checked = new HashSet<>();
        Supplier<PaimonRowLayout> layout = com.google.common.base.Suppliers.memoize(PaimonRowLayout::new);
        for (Split split : splits) {
            Split underlying = Splits.underlying(split);
            Iterable<DataFileMeta> files;
            if (underlying instanceof DataSplit data) {
                files = data.dataFiles();
            } else if (underlying instanceof IncrementalSplit diff) {
                // A diff decodes both sides, including files no longer in the final snapshot.
                files = com.google.common.collect.Iterables.concat(diff.beforeFiles(), diff.afterFiles());
            } else {
                continue;
            }
            for (DataFileMeta file : files) {
                if (!"row".equalsIgnoreCase(file.fileFormat()) || !(source.get() instanceof FileStoreTable base)) {
                    continue;
                }
                FileStoreTable branch = PaimonNativeReadChecks.resolveSplitTable(base, split);
                if (branch.primaryKeys().isEmpty()) {
                    continue;
                }
                tables.withSchemaHistoryAuthentication(() -> {
                    TableSchema schema = schemas.computeIfAbsent(branch, ignored -> new HashMap<>())
                            .computeIfAbsent(file.schemaId(), id -> id == branch.schema().id()
                                    ? branch.schema() : branch.schemaManager().schema(id));
                    Path path = file.externalPath().map(Path::new).orElseGet(() -> {
                        if (underlying instanceof DataSplit data) {
                            return new Path(data.bucketPath(), file.fileName());
                        }
                        IncrementalSplit diff = (IncrementalSplit) underlying;
                        return new Path(branch.store().pathFactory().bucketPath(diff.partition(), diff.bucket()),
                                file.fileName());
                    });
                    if (checked.add(path)) {
                        layout.get().validate(branch.fileIO(), path, schema, branch.coreOptions(), file);
                    }
                    return null;
                });
            }
        }
    }

    static boolean indexedRowSplit(Split split) {
        if (split instanceof QueryAuthSplit auth) {
            return indexedRowSplit(auth.split());
        }
        if (!(split instanceof DataSplit) && split instanceof FallbackReadFileStoreTable.FallbackSplit fallback) {
            return indexedRowSplit(fallback.wrapped());
        }
        return split instanceof IndexedSplit indexed && indexed.dataSplit().dataFiles().stream()
                .anyMatch(file -> "row".equalsIgnoreCase(file.fileFormat()));
    }

    static Split jniWrappedSplit(Table table, Split split) {
        if (split instanceof DataSplit data) {
            return jniDataSplit(table, data);
        }
        // Authorization and fallback routing must survive the switch to the key-value reader.
        if (split instanceof QueryAuthSplit auth) {
            Split inner = jniWrappedSplit(table, auth.split());
            return inner == auth.split() ? split : new QueryAuthSplit(inner, auth.authResult());
        }
        if (split instanceof FallbackReadFileStoreTable.FallbackSplit fallback) {
            Split inner = jniWrappedSplit(table, fallback.wrapped());
            return inner == fallback.wrapped() ? split
                    : FallbackReadFileStoreTable.toFallbackSplit(inner, fallback.isFallback());
        }
        return split;
    }

    static DataSplit jniDataSplit(Table table, DataSplit split) {
        if (!split.rawConvertible() || split.isStreaming() || table.primaryKeys().isEmpty()
                || split.dataFiles().stream().noneMatch(file -> "row".equalsIgnoreCase(file.fileFormat()))) {
            return split;
        }
        // Paimon 2.1 projects Row by position. Its raw reader skips the key-value
        // schema and can return the internal sequence number as a user column.
        return keyValueSplit(split);
    }

    static Split normalizePrimaryKeySplit(Split split) {
        if (split instanceof IndexedSplit indexed) {
            DataSplit data = normalizePrimaryKeySplit(indexed.dataSplit());
            return data == indexed.dataSplit() ? indexed
                    : new IndexedSplit(data, indexed.rowRanges(), indexed.scores());
        }
        // FallbackDataSplit wraps itself. Handle it before descending into other branch wrappers.
        if (split instanceof DataSplit data) {
            return normalizePrimaryKeySplit(data);
        }
        if (split instanceof QueryAuthSplit auth) {
            Split inner = normalizePrimaryKeySplit(auth.split());
            return inner == auth.split() ? auth : new QueryAuthSplit(inner, auth.authResult());
        }
        if (split instanceof FallbackReadFileStoreTable.FallbackSplit fallback) {
            Split inner = normalizePrimaryKeySplit(fallback.wrapped());
            return inner == fallback.wrapped() ? fallback
                    : FallbackReadFileStoreTable.toFallbackSplit(inner, fallback.isFallback());
        }
        return split;
    }

    // Both SDKs trust the raw flag when delete counts are present, even if positive.
    // Require proof of zero deletes before COUNT, native file splitting or SDK dispatch.
    static DataSplit normalizePrimaryKeySplit(DataSplit split) {
        if (split.isStreaming() || !split.rawConvertible()
                || split.dataFiles().stream().allMatch(file -> file.deleteRowCount().orElse(-1L) == 0L)) {
            return split;
        }
        return keyValueSplit(split);
    }

    // Row layout and delete reconciliation must preserve the same branch and DV metadata.
    private static DataSplit keyValueSplit(DataSplit split) {
        DataSplit.Builder builder = DataSplit.builder()
                .withSnapshot(split.snapshotId()).withPartition(split.partition())
                .withBucket(split.bucket()).withBucketPath(split.bucketPath()).withTotalBuckets(split.totalBuckets())
                .withDataFiles(split.dataFiles()).rawConvertible(false);
        split.deletionFiles().ifPresent(builder::withDataDeletionFiles);
        // Fallback reads select the branch from the split wrapper, including after serialization.
        DataSplit converted = builder.build();
        return split instanceof FallbackReadFileStoreTable.FallbackSplit fallback
                ? (DataSplit) FallbackReadFileStoreTable.toFallbackSplit(converted, fallback.isFallback())
                : converted;
    }
}
