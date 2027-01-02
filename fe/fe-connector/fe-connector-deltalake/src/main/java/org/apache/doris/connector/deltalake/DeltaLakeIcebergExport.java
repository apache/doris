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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.BaseRowDelta;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.hadoop.HadoopOutputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.OutputFileFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** An immutable Iceberg snapshot. Never move the native table's catalog pointer or copy a data file. */
final class DeltaLakeIcebergExport {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final List<ConnectorColumn> RESULT = List.of(
            new ConnectorColumn("delta_version", ConnectorType.of("BIGINT"), "", false, null),
            new ConnectorColumn("data_files", ConnectorType.of("BIGINT"), "", false, null),
            new ConnectorColumn("metadata_location", ConnectorType.of("STRING"), "", false, null));

    private DeltaLakeIcebergExport() {
    }

    static ConnectorProcedureResult execute(DeltaLakeRuntime runtime, DeltaLakeTableHandle table) {
        // UC access grants and registered catalog pointers have a lifecycle distinct from static exports.
        if (runtime.properties.getCatalogType() == DeltaLakeCatalogType.UC || table.isTimeTravel()) {
            throw new DorisConnectorException("Delta Iceberg export requires a current filesystem or Glue table");
        }
        try {
            runtime.resolver.writableTablePath(table);
            var storage = runtime.writeStorage(table.reference());
            Snapshot snapshot = table.loadLatest(runtime, storage.engine());
            if (!table.getTableId().equals(DeltaKernelCompat.tableId(snapshot))
                    || table.getVersion() != snapshot.getVersion()) {
                throw new DorisConnectorException("Delta table changed before Iceberg export. Refresh and retry");
            }
            DeltaKernelCompat.validateAppend(snapshot, runtime.properties.getCatalogType());
            if (!DeltaLakeIcebergCompat.active(snapshot.getTableProperties())) {
                throw new DorisConnectorException("Delta export requires icebergCompatV2 or icebergCompatV3");
            }
            boolean v3 = Boolean.parseBoolean(snapshot.getTableProperties().get(DeltaLakeIcebergCompat.V3));
            var schema = new DeltaLakeIcebergSchema(snapshot);
            String root = new Path(snapshot.getPath(), "_delta_log/_iceberg/" + snapshot.getVersion()
                    + "-" + UUID.randomUUID()).toString();
            var files = new ExportIO(storage.io(), root);
            boolean publishing = false;
            try {
                var operations = new ExportOperations(files, metadata(snapshot, schema, root, v3));
                var iceberg = new BaseTable(operations, table.getTable());
                RowDelta rows = v3 ? new ImportedRows(table.getTable(), operations) : iceberg.newRowDelta();
                var dvFiles = OutputFileFactory.builderFor(iceberg, 0, 0).format(FileFormat.PUFFIN).build();
                long[] count = {0};
                DeltaKernelCompat.exportFiles(storage.engine(), storage.io(), snapshot, v3, source -> {
                    PartitionData partition = schema.partition(source.partitions());
                    var data = DataFiles.builder(schema.spec()).withFormat(FileFormat.PARQUET)
                            .withPath(source.path()).withPartition(partition).withRecordCount(source.records())
                            .withFileSizeInBytes(source.size());
                    if (rows instanceof ImportedRows imported) {
                        var tracking = source.tracking();
                        imported.addTrackedRows(data.withFirstRowId(tracking.baseRowId()).build(),
                                tracking.defaultRowCommitVersion());
                    } else {
                        rows.addRows(data.build());
                    }
                    if (source.vector() != null) {
                        // Convert only the deleted positions. Iceberg records the exact referenced
                        // file path and stores the new vector as a Puffin blob.
                        var writer = new BaseDVFileWriter(dvFiles, ignored -> null);
                        try (writer) {
                            DeltaLakeIcebergDeletes.visit(storage.io(), source.vector(), source.records(),
                                    position -> writer.delete(source.path(), position, schema.spec(), partition));
                        }
                        writer.result().deleteFiles().forEach(rows::addDeletes);
                    }
                    count[0]++;
                });
                if (count[0] > 0) {
                    rows.commit();
                }
                String location = operations.metadataFileLocation("snapshot.metadata.json");
                String json = TableMetadataParser.toJson(operations.current());
                if (v3) {
                    // The snapshot may have holes after DELETE. Do not replace the source's next ID with
                    // just the current physical row count computed by a fresh Iceberg append.
                    long next = Math.incrementExact(DeltaLakeDeleteConflictChecker.highWatermark(snapshot));
                    ObjectNode metadata = (ObjectNode) JSON.readTree(json);
                    metadata.put("next-row-id", Math.max(next, operations.current().nextRowId()));
                    json = metadata.toString();
                }
                TableMetadataParser.fromJson(location, json);
                publishing = true;
                DeltaKernelCompat.publishIcebergMetadata(storage.io(), location, json);
                return new ConnectorProcedureResult(RESULT, List.of(List.of(Long.toString(snapshot.getVersion()),
                        Long.toString(count[0]), location)));
            } catch (IOException | RuntimeException failure) {
                // After publication starts a lost response can mean success. Deleting manifests then
                // would invalidate a complete snapshot. Never clean up Delta data paths.
                if (!publishing) {
                    files.cleanup(failure);
                }
                throw failure;
            }
        } catch (DorisConnectorException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new DorisConnectorException("Cannot export Delta snapshot as Iceberg: " + e.getMessage(), e);
        }
    }

    // Iceberg's normal RowDelta writes ADDED entries and discards explicit row IDs. These files
    // already belong to Delta and can have gaps between their ID ranges after a DELETE. Write
    // EXISTING entries with the original IDs while keeping Iceberg's snapshot and delete handling.
    private static final class ImportedRows extends BaseRowDelta {
        private record Original(DataFile file, long rowCommitVersion) {
        }

        private final Map<String, Original> originals = new HashMap<>();

        private ImportedRows(String table, TableOperations operations) {
            super(table, operations);
        }

        private void addTrackedRows(DataFile file, long rowCommitVersion) {
            originals.put(file.location(), new Original(file, rowCommitVersion));
            super.addRows(file);
        }

        @Override
        protected List<ManifestFile> writeDataManifests(Collection<DataFile> files, Long dataSequence,
                PartitionSpec spec) {
            long fileSequence = ops().current().nextSequenceNumber();
            var writer = newRollingManifestWriter(spec);
            try (writer) {
                for (DataFile file : files) {
                    // Iceberg inherits _last_updated_sequence_number from the data sequence when
                    // the row has no materialized version. Only the file import happens at export.
                    Original original = originals.get(file.location());
                    writer.existing(original.file(), snapshotId(), original.rowCommitVersion(), fileSequence);
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to write Delta row IDs to Iceberg manifest", e);
            }
            return writer.toManifestFiles();
        }
    }

    private static TableMetadata metadata(Snapshot source, DeltaLakeIcebergSchema schema, String root, boolean v3)
            throws IOException {
        int highest = Integer.parseInt(source.getTableProperties().get("delta.columnMapping.maxColumnId"));
        TableMetadata result = TableMetadata.buildFromEmpty(v3 ? 3 : 2).assignUUID()
                .setCurrentSchema(schema.schema(), highest)
                .setDefaultPartitionSpec(schema.spec()).setDefaultSortOrder(SortOrder.unsorted())
                .setLocation(root).setProperties(Map.of("gc.enabled", "false",
                        "delta.source.version", Long.toString(source.getVersion()))).build();
        if (v3) {
            ObjectNode metadata = (ObjectNode) JSON.readTree(TableMetadataParser.toJson(result));
            metadata.put("last-sequence-number", source.getVersion());
            return TableMetadataParser.fromJson(metadata.toString());
        }
        return result;
    }

    // All changes before the final JSON are private to a new UUID directory. This is deliberately
    // not a writable catalog implementation and no existing Iceberg metadata is used as a base.
    private static final class ExportOperations implements TableOperations {
        private final ExportIO files;
        private TableMetadata current;

        private ExportOperations(ExportIO files, TableMetadata initial) {
            this.files = files;
            this.current = initial;
        }

        @Override
        public TableMetadata current() {
            return current;
        }

        @Override
        public TableMetadata refresh() {
            return current;
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            if (current != base) {
                throw new IllegalStateException("Stale Iceberg export metadata");
            }
            current = metadata;
        }

        @Override
        public FileIO io() {
            return files;
        }

        @Override
        public String metadataFileLocation(String name) {
            return new Path(current.location(), "metadata/" + name).toString();
        }

        @Override
        public LocationProvider locationProvider() {
            return LocationProviders.locationsFor(current.location(), current.properties());
        }
    }

    private static final class ExportIO implements FileIO {
        private final transient DeltaLakeFileIO io;
        private final String prefix;
        private final Set<String> owned = ConcurrentHashMap.newKeySet();

        private ExportIO(DeltaLakeFileIO io, String root) {
            this.io = io;
            prefix = root + "/";
        }

        @Override
        public Map<String, String> properties() {
            return Map.of();
        }

        @Override
        public InputFile newInputFile(String path) {
            Path file = new Path(path);
            try {
                return HadoopInputFile.fromPath(file, io.fileSystem(file));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public OutputFile newOutputFile(String path) {
            Path file = new Path(path);
            if (!file.toString().startsWith(prefix)) {
                throw new IllegalArgumentException("Iceberg metadata outside the export directory");
            }
            try {
                OutputFile output = HadoopOutputFile.fromPath(file, io.fileSystem(file));
                owned.add(path);
                return output;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void deleteFile(String path) {
            if (owned.contains(path)) {
                try {
                    io.delete(path);
                    owned.remove(path);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }

        private void cleanup(Throwable primary) {
            for (String path : Set.copyOf(owned)) {
                try {
                    deleteFile(path);
                } catch (RuntimeException e) {
                    primary.addSuppressed(e);
                }
            }
        }
    }
}
