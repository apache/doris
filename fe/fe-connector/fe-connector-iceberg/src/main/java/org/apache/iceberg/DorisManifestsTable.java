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

import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructProjection;

import org.apache.doris.connector.iceberg.IcebergAvroInputFile;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.AbstractList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

/** Streams encrypted manifest descriptors before the SDK can collect and format every metadata row. */
public final class DorisManifestsTable extends ManifestsTable {
    private final FileIO inlineIO;
    private final Runnable checkCancelled;

    public DorisManifestsTable(Table table, FileIO inlineIO, Runnable checkCancelled) {
        super(table);
        this.inlineIO = inlineIO;
        this.checkCancelled = checkCancelled;
    }

    @Override
    public TableScan newScan() {
        return new StaticTableScan(table(), schema(), MetadataTableType.MANIFESTS, this::streamingTask);
    }

    /** Encrypted ALL_MANIFESTS consumes SDK tasks on the FE, without the serialized task binding. */
    public static CloseableIterable<FileScanTask> planHistory(TableScan scan,
            BiFunction<FileIO, Snapshot, FileIO> bind) {
        return CloseableIterable.transform(scan.planFiles(), task -> {
            if (!(task instanceof AllManifestsTable.ManifestListReadTask list)
                    || !list.manifestList().location().startsWith("/")) {
                return task;
            }
            // Resolve only tasks that survived the SDK's reference_snapshot_id filter.
            FileIO io = bind.apply(list.io(), scan.table().snapshot(list.referenceSnapshotId()));
            return new AllManifestsTable.ManifestListReadTask(list.dataTableSchema(), io, list.schema(),
                    list.specsById(), list.manifestList(), list.residual(), list.referenceSnapshotId());
        });
    }

    private DataTask streamingTask(StaticTableScan scan) {
        checkCancelled.run();
        Snapshot snapshot = scan.snapshot();
        InputFile input = snapshot.manifestListLocation() == null ? null
                : table().io().newInputFile(DorisRelocatedFiles.manifestList(snapshot));
        Schema fullSchema = schema();
        Schema projectedSchema = scan.schema();
        Map<Integer, PartitionSpec> specs = Map.copyOf(table().specs());
        // Only FE consumes this lazy task. DorisMetadataRows assigns the exact row count to each
        // detached transport batch, so planning must not enumerate the list to count its rows here.
        // Inline V1 lists already live in the snapshot. REST need not supply a readable metadata JSON.
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(input == null ? "inline-manifests-" + snapshot.snapshotId() : input.location())
                .withFileSizeInBytes(input == null ? 0 : input.getLength())
                .withRecordCount(1).withFormat(FileFormat.METADATA).build();
        return new DataTask() {
            @Override
            public Schema schema() {
                return fullSchema;
            }

            @Override
            public List<DeleteFile> deletes() {
                return List.of();
            }

            @Override
            public CloseableIterable<StructLike> rows() {
                checkCancelled.run();
                // Validate before opening inputs: an unsupported partial-list projection must not
                // strand an iterable whose ownership has not yet reached the split source.
                StructProjection projection = StructProjection.create(fullSchema, projectedSchema);
                // V1 snapshots can embed the list in table JSON. It is already loaded, but their
                // metadata rows must still be projected/formatted lazily like external lists.
                CloseableIterable<ManifestFile> manifests = input == null
                        ? inlineManifests(snapshot)
                        : openManifests(input);
                return CloseableIterable.transform(manifests, manifest -> {
                    checkCancelled.run();
                    return projection.wrap(new ManifestRow(manifest, specs, checkCancelled));
                });
            }

            @Override
            public DataFile file() {
                return file;
            }

            @Override
            public PartitionSpec spec() {
                return PartitionSpec.unpartitioned();
            }

            @Override
            public long start() {
                return 0;
            }

            @Override
            public long length() {
                return file.fileSizeInBytes();
            }

            @Override
            public Expression residual() {
                return Expressions.alwaysTrue();
            }

            @Override
            public Iterable<FileScanTask> split(long splitSize) {
                return List.of(this);
            }
        };
    }

    private CloseableIterable<ManifestFile> inlineManifests(Snapshot snapshot) {
        // BaseSnapshot caches the first IO, which can be SnapshotParser's dummy or a V4 resolver.
        // Only the original V1 paths survive both cases. Read them without copying the entire snapshot.
        String[] locations;
        try {
            Field paths = BaseSnapshot.class.getDeclaredField("v1ManifestLocations");
            paths.setAccessible(true);
            locations = (String[]) paths.get(snapshot);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read Iceberg V1 inline manifest paths", e);
        }
        return CloseableIterable.transform(CloseableIterable.withNoopClose(Arrays.asList(locations)), path -> {
            checkCancelled.run();
            // Embedded V1 manifests always use the initial partition spec.
            return new GenericManifestFile(inlineIO.newInputFile(path), TableMetadata.INITIAL_SPEC_ID,
                    snapshot.snapshotId());
        });
    }

    private static CloseableIterable<ManifestFile> openManifests(InputFile input) {
        IcebergAvroInputFile owned = new IcebergAvroInputFile(input);
        CloseableIterable<ManifestFile> manifests = InternalData.read(FileFormat.AVRO, owned)
                .setRootType(GenericManifestFile.class)
                .setCustomType(ManifestFile.PARTITION_SUMMARIES_ELEMENT_ID, GenericPartitionFieldSummary.class)
                .project(ManifestFile.schema()).build();
        return CloseableIterable.combine(manifests, () -> {
            try (IcebergAvroInputFile ignored = owned) {
                manifests.close();
            }
        });
    }

    private static final class ManifestRow implements StructLike {
        private final ManifestFile manifest;
        private final Map<Integer, PartitionSpec> specs;
        private final Runnable checkCancelled;

        private ManifestRow(ManifestFile manifest, Map<Integer, PartitionSpec> specs, Runnable checkCancelled) {
            this.manifest = manifest;
            this.specs = specs;
            this.checkCancelled = checkCancelled;
        }

        @Override
        public int size() {
            return 12;
        }

        @Override
        public <T> T get(int position, Class<T> javaClass) {
            checkCancelled.run();
            Object value;
            boolean data = manifest.content() == ManifestContent.DATA;
            switch (position) {
                case 0:
                    value = manifest.content().id();
                    break;
                case 1:
                    value = manifest.path();
                    break;
                case 2:
                    value = manifest.length();
                    break;
                case 3:
                    value = manifest.partitionSpecId();
                    break;
                case 4:
                    value = manifest.snapshotId();
                    break;
                // V1 counts can be unknown. Keep both operands boxed to avoid unboxing null.
                case 5:
                    value = data ? manifest.addedFilesCount() : Integer.valueOf(0);
                    break;
                case 6:
                    value = data ? manifest.existingFilesCount() : Integer.valueOf(0);
                    break;
                case 7:
                    value = data ? manifest.deletedFilesCount() : Integer.valueOf(0);
                    break;
                case 8:
                    value = data ? Integer.valueOf(0) : manifest.addedFilesCount();
                    break;
                case 9:
                    value = data ? Integer.valueOf(0) : manifest.existingFilesCount();
                    break;
                case 10:
                    value = data ? Integer.valueOf(0) : manifest.deletedFilesCount();
                    break;
                case 11:
                    value = partitionSummaries();
                    break;
                default: throw new IndexOutOfBoundsException(position);
            }
            return javaClass.cast(value);
        }

        private List<StructLike> partitionSummaries() {
            List<ManifestFile.PartitionFieldSummary> summaries = manifest.partitions();
            if (summaries == null) {
                return null;
            }
            PartitionSpec spec = specs.get(manifest.partitionSpecId());
            Types.StructType type = spec.partitionType();
            // A path-only projection must not format summaries. When summaries are requested,
            // leave each bound to the detached-row copy instead of eagerly formatting the whole list.
            return new AbstractList<StructLike>() {
                @Override
                public StructLike get(int index) {
                    ManifestFile.PartitionFieldSummary summary = summaries.get(index);
                    return new StructLike() {
                        @Override
                        public int size() {
                            return 4;
                        }

                        @Override
                        public <T> T get(int position, Class<T> javaClass) {
                            checkCancelled.run();
                            Object value;
                            switch (position) {
                                case 0:
                                    value = summary.containsNull();
                                    break;
                                case 1:
                                    value = summary.containsNaN();
                                    break;
                                case 2:
                                    value = bound(summary.lowerBound());
                                    break;
                                case 3:
                                    value = bound(summary.upperBound());
                                    break;
                                default: throw new IndexOutOfBoundsException(position);
                            }
                            return javaClass.cast(value);
                        }

                        private String bound(ByteBuffer value) {
                            return spec.fields().get(index).transform().toHumanString(
                                    type.fields().get(index).type(),
                                    Conversions.fromByteBuffer(type.fields().get(index).type(), value));
                        }

                        @Override
                        public <T> void set(int position, T value) {
                            throw new UnsupportedOperationException("Manifest summaries are read-only");
                        }
                    };
                }

                @Override
                public int size() {
                    return summaries.size();
                }
            };
        }

        @Override
        public <T> void set(int position, T value) {
            throw new UnsupportedOperationException("Manifest rows are read-only");
        }
    }
}
