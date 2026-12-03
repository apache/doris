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

import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.iceberg.util.StructProjection;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Comparator;

/** Bounds encrypted partition aggregation before the SDK can materialize its static result. */
public final class DorisPartitionsTable extends PartitionsTable {
    public static final long MAX_AGGREGATION_BYTES = 64L << 20;
    private final long maximumRetainedBytes;
    private final Runnable checkCancelled;

    public DorisPartitionsTable(Table table, long maximumRetainedBytes, Runnable checkCancelled) {
        super(table);
        this.maximumRetainedBytes = maximumRetainedBytes;
        this.checkCancelled = checkCancelled;
    }

    @Override
    public TableScan newScan() {
        return new StaticTableScan(table(), schema(), MetadataTableType.PARTITIONS, this::boundedTask);
    }

    private DataTask boundedTask(StaticTableScan scan) {
        Types.StructType partitionType = Partitioning.partitionType(table());
        PartitionData template = new PartitionData(partitionType);
        Comparator<StructLike> values = Comparators.forType(partitionType);
        StructLikeMap<Aggregate> partitions = StructLikeMap.create(partitionType, (left, right) -> {
            // Evolved specs can project different numbers of fields into the same union type.
            if (left instanceof StructProjection && right instanceof StructProjection) {
                int width = Integer.compare(((StructProjection) left).projectedFields(),
                        ((StructProjection) right).projectedFields());
                if (width != 0) {
                    return width;
                }
            }
            return values.compare(left, right);
        });
        int evaluatedSpecId = -1;
        ManifestEvaluator evaluator = null;
        long retained = 0;
        checkCancelled.run();
        for (ManifestFile manifest : scan.snapshot().allManifests(table().io())) {
            checkCancelled.run();
            // Keep one evaluator so a long partition-spec history cannot grow an unbounded derived cache.
            if (evaluatedSpecId != manifest.partitionSpecId()) {
                evaluatedSpecId = manifest.partitionSpecId();
                evaluator = ManifestEvaluator.forRowFilter(scan.filter(),
                        transformSpec(scan.tableSchema(), table().specs().get(evaluatedSpecId)),
                        scan.isCaseSensitive());
            }
            if (!evaluator.eval(manifest)) {
                continue;
            }
            // A parallel entry queue is count-bounded rather than byte-bounded. Read one manifest at a time.
            try (ManifestReader<?> reader = ManifestFiles.open(manifest, table().io(),
                    ManifestReaderAccess.readSpecs(manifest, table(), table().io()))) {
                reader.caseSensitive(scan.isCaseSensitive()).select(BaseScan.scanColumns(manifest.content()));
                for (ManifestEntry<?> entry : reader.liveEntries()) {
                    checkCancelled.run();
                    ContentFile<?> file = entry.file();
                    PartitionSpec spec = table().specs().get(file.specId());
                    StructLike key = PartitionUtil.coercePartition(partitionType, spec, file.partition());
                    Aggregate aggregate = partitions.get(key);
                    if (aggregate == null) {
                        long charge = partitionCharge(key, partitionType);
                        // Account for both owned keys, aggregate state and static-row materialization overlap.
                        if (charge > maximumRetainedBytes - retained) {
                            throw new IllegalStateException("Iceberg encryption [METADATA_PLAN_TOO_LARGE]: "
                                    + "partition aggregation exceeds the supported byte limit");
                        }
                        retained += charge;
                        // The manifest reader reuses its partition; only owned copies may enter the map.
                        ContentFile<?> owned = (ContentFile<?>) file.copyWithoutStats();
                        key = PartitionUtil.coercePartition(partitionType, spec, owned.partition());
                        aggregate = new Aggregate(template.copyFor(key));
                        partitions.put(key, aggregate);
                    }
                    aggregate.update(file, table().snapshot(entry.snapshotId()));
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
        checkCancelled.run();
        boolean unpartitioned = partitionType.fields().isEmpty();
        return StaticDataTask.of(table().io().newInputFile(table().operations().current().metadataFileLocation()),
                schema(), scan.schema(), partitions.values(), value -> value.row(unpartitioned));
    }

    private static long partitionCharge(StructLike key, Types.StructType type) {
        long bytes = 1024L + 64L * type.fields().size();
        for (int index = 0; index < type.fields().size(); index++) {
            Object value = key.get(index, Object.class);
            if (value instanceof CharSequence) {
                bytes += 8L * ((CharSequence) value).length();
            } else if (value instanceof ByteBuffer) {
                bytes += 4L * ((ByteBuffer) value).remaining();
            } else if (value instanceof byte[]) {
                bytes += 4L * ((byte[]) value).length;
            }
        }
        return bytes;
    }

    private static final class Aggregate {
        private final PartitionData partition;
        private int specId;
        private long records;
        private int files;
        private long bytes;
        private long positionRecords;
        private int positionFiles;
        private long equalityRecords;
        private int equalityFiles;
        private Long updatedAt;
        private Long snapshotId;

        private Aggregate(PartitionData partition) {
            this.partition = partition;
        }

        private void update(ContentFile<?> file, Snapshot snapshot) {
            if (snapshot != null && (updatedAt == null || snapshot.timestampMillis() * 1000 > updatedAt)) {
                updatedAt = snapshot.timestampMillis() * 1000;
                snapshotId = snapshot.snapshotId();
                specId = file.specId();
            }
            switch (file.content()) {
                case DATA:
                    records += file.recordCount();
                    files++;
                    bytes += file.fileSizeInBytes();
                    break;
                case POSITION_DELETES:
                    positionRecords += file.recordCount();
                    positionFiles++;
                    break;
                case EQUALITY_DELETES:
                    equalityRecords += file.recordCount();
                    equalityFiles++;
                    break;
                default:
                    throw new UnsupportedOperationException("Unsupported file content type: " + file.content());
            }
        }

        private StaticDataTask.Row row(boolean unpartitioned) {
            if (unpartitioned) {
                return StaticDataTask.Row.of(records, files, bytes, positionRecords, positionFiles,
                        equalityRecords, equalityFiles, updatedAt, snapshotId);
            }
            return StaticDataTask.Row.of(partition, specId, records, files, bytes, positionRecords, positionFiles,
                    equalityRecords, equalityFiles, updatedAt, snapshotId);
        }
    }
}
