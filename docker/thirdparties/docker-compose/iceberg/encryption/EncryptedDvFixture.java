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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcReader;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.BlobMetadata;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.JsonUtil;

/** SDK-produced encrypted Puffin DVs, with independent data keys and immutable history. */
public final class EncryptedDvFixture {
    static final String DB = "iceberg_encryption_dv_db";
    private static final String WAREHOUSE = "s3://iceberg-encryption/dv";
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    private static final List<String> MODES = List.of("encrypted", "plain_data", "orc_data", "plain_dv",
            "plain_payloads", "cross_block", "relative", "upgraded");
    private static final List<Integer> EXPECTED = List.of(1, 3, 4, 5, 6, 7, 8, 102, 103, 104);

    private EncryptedDvFixture() {
    }

    public static void reset(HiveCatalog catalog, S3FileIO cleanup, String wrappingKeyId) throws Exception {
        Namespace namespace = Namespace.of(DB);
        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + DB));
        }
        for (int version : new int[] {3, 4}) {
            for (String mode : MODES) {
                if (version == 3 && (mode.equals("relative") || mode.equals("upgraded"))) {
                    continue;
                }
                String name = mode + "_v" + version;
                TableIdentifier id = TableIdentifier.of(DB, name);
                catalog.dropTable(id, false);
                String location = WAREHOUSE + "/" + name;
                cleanup.deletePrefix(location + "/");
                Table table = catalog.buildTable(id, SCHEMA).withLocation(location).withProperties(Map.of(
                        TableProperties.FORMAT_VERSION, mode.equals("upgraded") ? "3" : Integer.toString(version),
                        TableProperties.ENCRYPTION_TABLE_KEY, wrappingKeyId)).create();
                boolean encryptedData = encryptedData(mode);
                DataFile first = writeData(table, 1, 8, encryptedData, mode.equals("orc_data"));
                if (mode.equals("relative")) {
                    first = relative(table, first);
                }
                table.newFastAppend().appendFile(first).commit();
                if (mode.equals("upgraded")) {
                    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
                }
                DataFile second = writeData(table, 101, 104, encryptedData, mode.equals("orc_data"));
                if (mode.equals("relative")) {
                    second = relative(table, second);
                }
                table.newFastAppend().appendFile(second).commit();
                if (mode.equals("cross_block")) {
                    writePaddedDvs(table, first, second);
                    continue;
                }
                boolean encryptedDv = !mode.equals("plain_dv") && !mode.equals("plain_payloads");
                // The factory invokes the table's encryption manager; the supplier overload deliberately
                // produces plaintext. Both use the official writer and share one Puffin for two DVs.
                BaseDVFileWriter writer = encryptedDv
                        ? new BaseDVFileWriter(OutputFileFactory.builderFor(table, 0, 0)
                                .format(FileFormat.PUFFIN).build(), path -> null)
                        : new BaseDVFileWriter(() -> table.io().newOutputFile(
                                table.location() + "/data/" + UUID.randomUUID() + ".puffin"), path -> null);
                try (BaseDVFileWriter closeable = writer) {
                    closeable.delete(first.location(), 1, table.spec(), first.partition());
                    closeable.delete(second.location(), 0, table.spec(), second.partition());
                }
                RowDelta delta = table.newRowDelta();
                for (DeleteFile file : writer.result().deleteFiles()) {
                    delta.addDeletes(mode.equals("relative") ? FileMetadata.deleteFileBuilder(table.spec()).copy(file)
                            .withPath(file.location().substring(table.location().length() + 1)).build() : file);
                }
                delta.commit();
            }
        }
    }

    private static boolean encryptedData(String mode) {
        return mode.equals("encrypted") || mode.equals("plain_dv") || mode.equals("cross_block")
                || mode.equals("relative") || mode.equals("upgraded");
    }

    private static DataFile relative(Table table, DataFile file) {
        return DataFiles.builder(table.spec()).copy(file)
                .withPath(file.location().substring(table.location().length() + 1)).build();
    }

    private static String physical(Table table, String location) {
        return location.contains("://") ? location : table.location() + "/" + location;
    }

    private static void writePaddedDvs(Table table, DataFile first, DataFile second) throws Exception {
        String path = table.location() + "/data/" + UUID.randomUUID() + ".puffin";
        EncryptedOutputFile output = table.encryption().encrypt(table.io().newOutputFile(path));
        PuffinWriter writer = Puffin.write(output).compressBlobs(PuffinCompressionCodec.NONE).build();
        List<BlobMetadata> blobs = new ArrayList<>();
        try (PuffinWriter closeable = writer) {
            // Four header bytes plus this padding place the first DV at P-8, across the 1 MiB AGS boundary.
            closeable.write(new Blob("fixture-padding", List.of(), -1, -1, ByteBuffer.allocate((1 << 20) - 12)));
            for (DataFile data : List.of(first, second)) {
                PositionDeleteIndex index = Deletes.toPositionIndex(CloseableIterable.withNoopClose(
                        List.of(data == first ? 1L : 0L)));
                blobs.add(closeable.write(new Blob(StandardBlobTypes.DV_V1,
                        List.of(MetadataColumns.ROW_POSITION.fieldId()), -1, -1, index.serialize(),
                        PuffinCompressionCodec.NONE, Map.of("referenced-data-file", data.location(), "cardinality", "1"))));
            }
        }
        RowDelta delta = table.newRowDelta();
        int index = 0;
        for (DataFile data : List.of(first, second)) {
            BlobMetadata blob = blobs.get(index++);
            delta.addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes().withPath(path)
                    .withFormat(FileFormat.PUFFIN).withFileSizeInBytes(writer.fileSize()).withRecordCount(1)
                    .withReferencedDataFile(data.location()).withContentOffset(blob.offset())
                    .withContentSizeInBytes(blob.length())
                    .withEncryptionKeyMetadata(EncryptionUtil.setFileLength(output.keyMetadata().buffer(), writer.fileSize()))
                    .build());
        }
        require(blobs.get(0).offset() == (1 << 20) - 8 && blobs.get(0).length() > 8,
                "First DV must intersect two authenticated blocks");
        delta.commit();
    }

    static DataFile writeData(Table table, int first, int last, boolean encrypted, boolean orc)
            throws Exception {
        String path = table.location() + "/data/" + UUID.randomUUID() + (orc ? ".orc" : ".parquet");
        DataWriter<Record> writer;
        if (orc) {
            writer = ORC.writeData(table.io().newOutputFile(path)).forTable(table)
                    .createWriterFunc(GenericOrcWriter::buildWriter).build();
        } else {
            EncryptedOutputFile output = encrypted ? table.encryption().encrypt(table.io().newOutputFile(path))
                    : EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(path));
            writer = Parquet.writeData(output).forTable(table).withKeyMetadata(output.keyMetadata())
                    .createWriterFunc(GenericParquetWriter::create).build();
        }
        try (DataWriter<Record> closeable = writer) {
            for (int id = first; id <= last; id++) {
                GenericRecord row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                closeable.write(row);
            }
        }
        return writer.toDataFile();
    }

    public static String verify(HiveCatalog catalog) throws Exception {
        return JsonUtil.generate(json -> {
            json.writeStartObject();
            json.writeArrayFieldStart("tables");
            for (int version : new int[] {3, 4}) {
                for (String mode : MODES) {
                    if (version == 3 && (mode.equals("relative") || mode.equals("upgraded"))) {
                        continue;
                    }
                    String name = mode + "_v" + version;
                    Table table = catalog.loadTable(TableIdentifier.of(DB, name));
                    boolean encryptedData = encryptedData(mode);
                    boolean encryptedDv = !mode.equals("plain_dv") && !mode.equals("plain_payloads");
                    Set<String> dataKeys = new HashSet<>();
                    Set<String> dvKeys = new HashSet<>();
                    Set<String> puffins = new HashSet<>();
                    int files = 0;
                    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
                        for (FileScanTask task : tasks) {
                            files++;
                            require((task.file().keyMetadata() != null) == encryptedData, "Data encryption differs");
                            collectKey(dataKeys, task.file().keyMetadata());
                            require(task.deletes().size() == 1, "Expected one DV per data file");
                            DeleteFile delete = task.deletes().get(0);
                            require(delete.format() == FileFormat.PUFFIN, "Expected real Puffin DV");
                            require((delete.keyMetadata() != null) == encryptedDv, "DV encryption differs");
                            require(delete.contentOffset() != null && delete.contentSizeInBytes() > 0,
                                    "Expected real DV byte range");
                            collectKey(dvKeys, delete.keyMetadata());
                            puffins.add(delete.location());
                        }
                    }
                    require(files == 2 && puffins.size() == 1, "Expected two DVs in one shared Puffin");
                    require(!encryptedData || dataKeys.size() == 2, "Data files must use independent keys");
                    require(!encryptedDv || dvKeys.size() == 1, "Shared Puffin must use one key");
                    require(java.util.Collections.disjoint(dataKeys, dvKeys), "Data and DV keys must differ");
                    List<Integer> rows = read(table, table.currentSnapshot().snapshotId());
                    require(rows.equals(EXPECTED), "Official SDK live rows differ");
                    json.writeStartObject();
                    json.writeStringField("name", name);
                    json.writeArrayFieldStart("history");
                    int snapshotIndex = 0;
                    for (Snapshot snapshot : table.snapshots()) {
                        List<Integer> historical = read(table, snapshot.snapshotId());
                        int expectedCount = snapshotIndex == 0 ? 8 : snapshotIndex == 1 ? 12 : 10;
                        require(historical.size() == expectedCount, "Official SDK history differs");
                        json.writeStartObject();
                        json.writeNumberField("snapshotId", snapshot.snapshotId());
                        json.writeArrayFieldStart("rows");
                        for (int value : historical) {
                            json.writeNumber(value);
                        }
                        json.writeEndArray();
                        json.writeEndObject();
                        snapshotIndex++;
                    }
                    require(snapshotIndex == 3, "Expected append, append, and delete history");
                    json.writeEndArray();
                    json.writeEndObject();
                }
            }
            json.writeEndArray();
            json.writeBooleanField("independentFileKeys", true);
            json.writeBooleanField("sharedEncryptedPuffin", true);
            json.writeEndObject();
        }, false);
    }

    static List<Integer> read(Table table, long snapshot) throws java.io.IOException {
        List<Integer> result = new ArrayList<>();
        // GenericDeleteFilter in SDK 1.12 opens deletes by location, losing their key metadata.
        // Use the public typed loader and physical readers so the reference authenticates each DV.
        BaseDeleteLoader loader = new BaseDeleteLoader(delete -> table.io().newInputFile(
                FileMetadata.deleteFileBuilder(table.spec()).copy(delete)
                        .withPath(physical(table, delete.location())).build()));
        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (FileScanTask task : tasks) {
                PositionDeleteIndex deletes = loader.loadPositionDeletes(task.deletes(), task.file().location());
                DataFile resolved = DataFiles.builder(table.spec()).copy(task.file())
                        .withPath(physical(table, task.file().location())).build();
                CloseableIterable<Record> physical = task.file().format() == FileFormat.ORC
                        ? ORC.read(table.io().newInputFile(resolved)).project(SCHEMA)
                                .createReaderFunc(type -> GenericOrcReader.buildReader(SCHEMA, type)).build()
                        : Parquet.read(table.io().newInputFile(resolved)).project(SCHEMA)
                                .createReaderFunc(type -> GenericParquetReaders.buildReader(SCHEMA, type)).build();
                long position = 0;
                try (CloseableIterable<Record> rows = physical) {
                    for (Record row : rows) {
                        if (!deletes.isDeleted(position)) {
                            result.add((Integer) row.getField("id"));
                        }
                        position++;
                    }
                }
            }
        }
        result.sort(Integer::compareTo);
        return result;
    }

    private static void collectKey(Set<String> keys, ByteBuffer key) {
        if (key != null) {
            keys.add(Base64.getEncoder().encodeToString(ByteBuffers.toByteArray(key)));
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
