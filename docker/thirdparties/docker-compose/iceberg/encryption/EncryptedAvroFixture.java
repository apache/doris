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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.AesGcmInputFile;
import org.apache.iceberg.encryption.AesGcmOutputFile;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;

/** SDK-produced AGS1 inputs with public synthetic keys, independent for each file role. */
public final class EncryptedAvroFixture {
    static final String DB = "iceberg_encryption_avro_db";
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "payload", Types.StringType.get()));
    private static final Schema EQUALITY = SCHEMA.select("id");

    public static void reset(HiveCatalog catalog, S3FileIO cleanup, String wrappingKeyId) throws Exception {
        Namespace namespace = Namespace.of(DB);
        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + DB));
        }
        for (int version : new int[] {3, 4}) {
            for (int mode = 0; mode < 8; mode++) {
                String name = "avro_deletes_" + mode + "_v" + version;
                String location = "s3://iceberg-encryption/avro/" + name;
                TableIdentifier identifier = TableIdentifier.of(DB, name);
                catalog.dropTable(identifier, false);
                cleanup.deletePrefix(location + "/");
                Table table = catalog.buildTable(identifier, SCHEMA).withLocation(location)
                        .withProperties(Map.of(TableProperties.FORMAT_VERSION, "2",
                                TableProperties.DEFAULT_FILE_FORMAT, "avro")).create();
                writeFiles(table, mode);
                if (version >= 3) {
                    // Retain legacy Avro deletes while encrypting the upgraded snapshot's metadata via KMS.
                    table.updateProperties().set(TableProperties.FORMAT_VERSION, Integer.toString(version)).commit();
                    TableMetadata current = ((HasTableOperations) table).operations().current();
                    Map<String, String> properties = new HashMap<>(current.properties());
                    properties.put(TableProperties.ENCRYPTION_TABLE_KEY, wrappingKeyId);
                    String seed = location + "/metadata/fixture-seed.metadata.json";
                    TableMetadataParser.write(current.replaceProperties(properties), table.io().newOutputFile(seed));
                    catalog.dropTable(identifier, false);
                    table = catalog.registerTable(identifier, seed);
                    table.rewriteManifests().clusterBy(file -> 0).rewriteIf(manifest -> true).commit();
                    NativeDeleteFixture.encryptRetainedDeleteManifests(table);
                }
            }
        }
    }

    static void writeFiles(Table table, int mode) throws Exception {
        EncryptedOutputFile output = output(table, "data", (mode & 1) != 0, 'd', 16);
        org.apache.iceberg.io.DataWriter<Record> writer = Avro.writeData(output).forTable(table)
                .withKeyMetadata(output.keyMetadata()).createWriterFunc(DataWriter::create).build();
        try (writer) {
            for (int id = 1; id <= 8; id++) {
                GenericRecord row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                row.setField("payload", "row-" + id);
                writer.write(row);
            }
        }
        DataFile data = writer.toDataFile();
        table.newAppend().appendFile(data).commit();
        output = output(table, "position", (mode & 2) != 0, 'p', 24);
        PositionDeleteWriter<Record> position = Avro.writeDeletes(output).forTable(table)
                .withKeyMetadata(output.keyMetadata()).createWriterFunc(DataWriter::create)
                .rowSchema(null).buildPositionWriter();
        try (position) {
            position.write(PositionDelete.<Record>create().set(data.location(), 1));
            position.write(PositionDelete.<Record>create().set(data.location(), 4));
        }
        output = output(table, "equality", (mode & 4) != 0, 'e', 32);
        EqualityDeleteWriter<Record> equality = Avro.writeDeletes(output).forTable(table)
                .withKeyMetadata(output.keyMetadata()).createWriterFunc(DataWriter::create)
                .rowSchema(EQUALITY).equalityFieldIds(1).buildEqualityWriter();
        try (equality) {
            GenericRecord row = GenericRecord.create(EQUALITY);
            row.setField("id", 7);
            equality.write(row);
        }
        table.newRowDelta().addDeletes(position.toDeleteFile()).addDeletes(equality.toDeleteFile()).commit();
    }

    private static EncryptedOutputFile output(Table table, String role, boolean encrypted, char value, int bytes) {
        OutputFile physical = table.io().newOutputFile(
                table.location() + "/data/" + role + "-" + UUID.randomUUID() + ".avro");
        if (!encrypted) {
            return EncryptedFiles.plainAsEncryptedOutput(physical);
        }
        SyntheticMetadata metadata = new SyntheticMetadata(value, bytes);
        return EncryptedFiles.encryptedOutput(new AesGcmOutputFile(physical, metadata.key, metadata.aad), metadata);
    }

    private static List<Record> records(Table table, String path, long storedSize, Schema schema,
            ByteBuffer metadata, boolean encrypted, char value, int bytes) throws Exception {
        InputFile input = table.io().newInputFile(path);
        if (encrypted) {
            SyntheticMetadata expected = new SyntheticMetadata(value, bytes);
            if (metadata == null || !EncryptionUtil.setFileLength(expected.buffer(), storedSize).equals(metadata)) {
                throw new IllegalStateException("Avro independent key or trusted length changed");
            }
            input = new AesGcmInputFile(input, expected.key, expected.aad, storedSize);
        } else if (metadata != null) {
            throw new IllegalStateException("Plain Avro file unexpectedly has key metadata");
        }
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> reader = Avro.read(input).project(schema)
                .createReaderFunc(written -> PlannedDataReader.<Record>create(schema)).build()) {
            for (Record row : reader) {
                rows.add(row.copy());
            }
        }
        return rows;
    }

    public static String verify(HiveCatalog catalog) throws Exception {
        int tables = 0;
        for (int version : new int[] {3, 4}) {
            for (int mode = 0; mode < 8; mode++) {
                Table table = catalog.loadTable(TableIdentifier.of(DB, "avro_deletes_" + mode + "_v" + version));
                if (version >= 3 && (table.currentSnapshot().keyId() == null
                        || table.currentSnapshot().allManifests(table.io()).stream()
                                .anyMatch(manifest -> manifest.keyMetadata() == null))) {
                    throw new IllegalStateException("V3 Avro snapshot metadata must be encrypted");
                }
                int files = 0;
                try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
                    for (FileScanTask task : tasks) {
                        files++;
                        if (task.file().format() != FileFormat.AVRO || task.deletes().size() != 2) {
                            throw new IllegalStateException("Expected Avro data and two independent deletes");
                        }
                        List<Record> data = records(table, task.file().location(), task.file().fileSizeInBytes(),
                                SCHEMA, task.file().keyMetadata(), (mode & 1) != 0, 'd', 16);
                        Set<Long> positions = new TreeSet<>();
                        Set<Integer> equalities = new TreeSet<>();
                        for (DeleteFile delete : task.deletes()) {
                            if (delete.format() != FileFormat.AVRO) {
                                throw new IllegalStateException("Delete file must remain Avro");
                            }
                            boolean position = delete.content() == FileContent.POSITION_DELETES;
                            for (Record row : records(table, delete.location(), delete.fileSizeInBytes(),
                                    position ? DeleteSchemaUtil.pathPosSchema() : EQUALITY, delete.keyMetadata(),
                                    (mode & (position ? 2 : 4)) != 0, position ? 'p' : 'e', position ? 24 : 32)) {
                                if (position) {
                                    if (!row.get(0, Object.class).toString().equals(task.file().location())) {
                                        throw new IllegalStateException("Avro position delete targets another file");
                                    }
                                    positions.add(row.get(1, Long.class));
                                } else {
                                    equalities.add(row.get(0, Integer.class));
                                }
                            }
                        }
                        List<Integer> surviving = new ArrayList<>();
                        for (int index = 0; index < data.size(); index++) {
                            int id = data.get(index).get(0, Integer.class);
                            if (!data.get(index).get(1, Object.class).toString().equals("row-" + id)) {
                                throw new IllegalStateException("Avro payload changed");
                            }
                            if (!positions.contains((long) index) && !equalities.contains(id)) {
                                surviving.add(id);
                            }
                        }
                        if (!surviving.equals(List.of(1, 3, 4, 6, 8)) || !positions.equals(Set.of(1L, 4L))) {
                            throw new IllegalStateException("SDK Avro reference rows differ");
                        }
                    }
                }
                if (files != 1) {
                    throw new IllegalStateException("Expected one Avro data file");
                }
                tables++;
            }
        }
        return "{\"tables\":" + tables + ",\"rows\":[1,3,4,6,8],\"independentFileKeys\":true}";
    }

    private static final class SyntheticMetadata implements NativeEncryptionKeyMetadata {
        private final byte[] key;
        private final byte[] aad;

        private SyntheticMetadata(char value, int bytes) {
            key = new byte[bytes];
            Arrays.fill(key, (byte) value);
            aad = ("synthetic-avro-" + value).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public ByteBuffer encryptionKey() { return ByteBuffer.wrap(key.clone()); }

        @Override
        public ByteBuffer aadPrefix() { return ByteBuffer.wrap(aad.clone()); }

        @Override
        public ByteBuffer buffer() {
            // StandardKeyMetadata V1 with public test keys; writers append the trusted physical size.
            ByteBuffer encoded = ByteBuffer.allocate(5 + key.length + aad.length);
            encoded.put((byte) 1).put((byte) (key.length * 2)).put(key).put((byte) 2)
                    .put((byte) (aad.length * 2)).put(aad).put((byte) 0);
            return encoded.flip();
        }

        @Override
        public NativeEncryptionKeyMetadata copy() {
            return new SyntheticMetadata((char) key[0], key.length);
        }
    }
}
