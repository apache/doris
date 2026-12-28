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

import java.nio.file.Files;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.shaded.org.apache.avro.SchemaBuilder;
import org.apache.iceberg.shaded.org.apache.avro.file.DataFileWriter;
import org.apache.iceberg.shaded.org.apache.avro.generic.GenericData;
import org.apache.iceberg.shaded.org.apache.avro.generic.GenericDatumWriter;
import org.apache.iceberg.shaded.org.apache.orc.OrcFile;
import org.apache.iceberg.shaded.org.apache.orc.TypeDescription;
import org.apache.iceberg.shaded.org.apache.orc.storage.ql.exec.vector.LongColumnVector;
import org.apache.iceberg.shaded.org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.iceberg.shaded.org.apache.parquet.schema.MessageTypeParser;
import org.apache.iceberg.types.Types;

/** Exercise file layouts that ordinary Iceberg INSERTs cannot produce. */
final class MappingReadFixtures {
    private static final Types.IntegerType INT = Types.IntegerType.get();

    private MappingReadFixtures() {
    }

    static void create(Catalog catalog, String db) throws Exception {
        Schema schema = new Schema(Types.NestedField.optional(1, "rid", INT),
                Types.NestedField.optional(2, "part_key", INT),
                Types.NestedField.optional(3, "zone,key", INT),
                Types.NestedField.optional(4, "zone", INT),
                Types.NestedField.optional(5, "key", INT));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("zone,key").identity("part_key").build();
        TableIdentifier id = TableIdentifier.of(db, "identity_only");
        catalog.dropTable(id, true);
        Table table = catalog.createTable(id, schema, spec, Map.of("format-version", "2"));
        AppendFiles append = table.newAppend();
        PartitionKey first = addRows(table, append, 41, 13, 1);
        PartitionKey second = addRows(table, append, 42, null, 2, 3);
        addRows(table, append, 43, 17, 4);
        append.commit();
        // The first delete removes a whole partition. The second must leave the other NULL key intact.
        delete(table, first, 13, null);
        delete(table, second, null, 2);
        addBinaryIdentity(catalog, db);

        // Exercise every data/delete encoding pair, with NULL as part of a composite equality key.
        for (FileFormat data : new FileFormat[] {FileFormat.PARQUET, FileFormat.ORC, FileFormat.AVRO}) {
            for (FileFormat tombstone : new FileFormat[] {FileFormat.PARQUET, FileFormat.ORC, FileFormat.AVRO}) {
                createDeletePair(catalog, db, data, tombstone);
            }
        }

        Schema imported = new Schema(Types.NestedField.optional(1, "rid", INT),
                Types.NestedField.optional(2, "score", INT), Types.NestedField.optional(3, "metric", INT));
        TableIdentifier partial = TableIdentifier.of(db, "partial_ids");
        catalog.dropTable(partial, true);
        Table sparse = catalog.createTable(partial, imported, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        addImportedFile(sparse, "parquet", true);

        for (String format : new String[] {"parquet", "orc", "avro"}) {
            TableIdentifier name = TableIdentifier.of(db, "imported_" + format);
            catalog.dropTable(name, true);
            Table mixed = catalog.createTable(name, imported, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2"));
            addImportedFile(mixed, format, false);
            // Embedded IDs in the next file must win for every mapping of the imported row.
            DataWriter<Record> writer = new GenericAppenderFactory(mixed.schema()).newDataWriter(
                    EncryptedFiles.plainAsEncryptedOutput(output(mixed, "parquet")), FileFormat.PARQUET, null);
            try (writer) {
                GenericRecord row = GenericRecord.create(mixed.schema());
                row.setField("rid", 2);
                row.setField("score", 51);
                row.setField("metric", 63);
                writer.write(row);
            }
            mixed.newAppend().appendFile(writer.toDataFile()).commit();
        }
    }

    private static void createDeletePair(Catalog catalog, String db, FileFormat data, FileFormat tombstone)
            throws Exception {
        String name = "delete_" + data.name().toLowerCase(java.util.Locale.ROOT) + "_"
                + tombstone.name().toLowerCase(java.util.Locale.ROOT);
        TableIdentifier id = TableIdentifier.of(db, name);
        catalog.dropTable(id, true);
        Schema schema = new Schema(Types.NestedField.optional(1, "rid", INT),
                Types.NestedField.optional(2, "grp", INT), Types.NestedField.optional(3, "marker", INT));
        Table table = catalog.createTable(id, schema, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        appendRows(table, data, 1, 2, 3);
        Schema key = table.schema().select("grp", "marker");
        int[] ids = key.columns().stream().mapToInt(Types.NestedField::fieldId).toArray();
        EqualityDeleteWriter<Record> writer = new GenericAppenderFactory(table.schema(), table.spec(), ids, key, null)
                .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(output(table,
                        tombstone.name().toLowerCase(java.util.Locale.ROOT))), tombstone, null);
        try (writer) {
            GenericRecord row = GenericRecord.create(key);
            row.setField("grp", 7);
            row.setField("marker", null);
            writer.write(row);
        }
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
        // A newer row with exactly the deleted key must survive.
        appendRows(table, data, 4);
        if (data == FileFormat.PARQUET && tombstone == FileFormat.PARQUET) {
            table.updateProperties().set("format-version", "3").commit();
            table.updateSchema().addColumn("clock_time", Types.TimeType.get())
                    .addColumn("zoned_ns", Types.TimestampNanoType.withZone())
                    .addColumn("nested_clock", Types.StructType.of(
                            Types.NestedField.optional(7, "clock_time", Types.TimeType.get()))).commit();
        }
    }

    private static void appendRows(Table table, FileFormat format, int... rows) throws Exception {
        DataWriter<Record> writer = new GenericAppenderFactory(table.schema()).newDataWriter(
                EncryptedFiles.plainAsEncryptedOutput(output(table, format.name().toLowerCase(java.util.Locale.ROOT))),
                format, null);
        try (writer) {
            for (int id : rows) {
                GenericRecord row = GenericRecord.create(table.schema());
                row.setField("rid", id);
                row.setField("grp", id == 2 ? 8 : 7);
                row.setField("marker", id == 3 ? 99 : null);
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static OutputFile output(Table table, String format) {
        return table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + "." + format);
    }

    private static void addBinaryIdentity(Catalog catalog, String db) throws Exception {
        Schema schema = new Schema(Types.NestedField.optional(1, "rid", INT),
                Types.NestedField.optional(2, "part_key", Types.BinaryType.get()));
        TableIdentifier name = TableIdentifier.of(db, "identity_binary");
        catalog.dropTable(name, true);
        Table table = catalog.createTable(name, schema, PartitionSpec.builderFor(schema).identity("part_key").build(),
                Map.of("format-version", "2"));
        PartitionKey key = new PartitionKey(table.spec(), table.schema());
        java.nio.ByteBuffer bytes = java.nio.ByteBuffer.wrap(new byte[] {(byte) 0xab, 0});
        key.set(0, bytes.duplicate());
        // The equality key cannot be recovered from the Avro record or round-tripped through UTF-8.
        Schema physical = table.schema().select("rid");
        DataWriter<Record> writer = new GenericAppenderFactory(physical, table.spec()).newDataWriter(
                EncryptedFiles.plainAsEncryptedOutput(output(table, "avro")), FileFormat.AVRO, key);
        try (writer) {
            for (int id : new int[] {1, 2}) {
                GenericRecord row = GenericRecord.create(physical);
                row.setField("rid", id);
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        delete(table, key, bytes, 1);
    }

    private static PartitionKey addRows(Table table, AppendFiles append, int zone, Integer part, int... ids)
            throws Exception {
        PartitionKey key = new PartitionKey(table.spec(), table.schema());
        key.set(0, zone);
        key.set(1, part);
        // Both identity values exist only in the manifest, including the name containing a comma.
        Schema physical = table.schema().select("rid", "zone", "key");
        DataWriter<Record> writer = new GenericAppenderFactory(physical, table.spec()).newDataWriter(
                EncryptedFiles.plainAsEncryptedOutput(output(table, "parquet")), FileFormat.PARQUET, key);
        try (writer) {
            for (int id : ids) {
                GenericRecord row = GenericRecord.create(physical);
                row.setField("rid", id);
                row.setField("zone", id * 10);
                row.setField("key", id * 100);
                writer.write(row);
            }
        }
        append.appendFile(writer.toDataFile());
        return key;
    }

    private static void delete(Table table, PartitionKey partition, Object part, Integer id) throws Exception {
        Schema keys = id == null ? table.schema().select("part_key") : table.schema().select("rid", "part_key");
        int[] ids = keys.columns().stream().mapToInt(Types.NestedField::fieldId).toArray();
        EqualityDeleteWriter<Record> writer = new GenericAppenderFactory(table.schema(), table.spec(), ids, keys, null)
                .newEqDeleteWriter(EncryptedFiles.plainAsEncryptedOutput(output(table, "parquet")),
                        FileFormat.PARQUET, partition);
        try (writer) {
            GenericRecord row = GenericRecord.create(keys);
            row.setField("part_key", part);
            if (id != null) {
                row.setField("rid", id);
            }
            writer.write(row);
        }
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
    }

    private static void addImportedFile(Table table, String format, boolean partialIds) throws Exception {
        // Position, current name and historical name select different values.
        java.nio.file.Path dir = Files.createTempDirectory("imported");
        java.nio.file.Path file = dir.resolve("data." + format);
        OutputFile target = output(table, format);
        Configuration conf = new Configuration();
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        conf.setBoolean("fs.file.impl.disable.cache", true);
        Path path = new Path(file.toUri());
        try {
            if ("parquet".equals(format)) {
                // A real ID on any field suppresses both name and position fallback for the file.
                var type = MessageTypeParser.parseMessageType(partialIds
                        ? "message data { optional int32 rid = 1; optional int32 metric; optional int32 Legacy = 2; }"
                        : "message data { optional int32 rid; optional int32 metric; optional int32 Legacy; }");
                try (var writer = ExampleParquetWriter.builder(path).withConf(conf).withType(type).build()) {
                    writer.write(new SimpleGroupFactory(type).newGroup()
                            .append("rid", 1).append("metric", 27).append("Legacy", 39));
                }
            } else if ("orc".equals(format)) {
                var type = TypeDescription.fromString("struct<rid:int,metric:int,Legacy:int>");
                try (var writer = OrcFile.createWriter(path, OrcFile.writerOptions(conf).setSchema(type))) {
                    var batch = type.createRowBatch();
                    ((LongColumnVector) batch.cols[0]).vector[0] = 1;
                    ((LongColumnVector) batch.cols[1]).vector[0] = 27;
                    ((LongColumnVector) batch.cols[2]).vector[0] = 39;
                    batch.size = 1;
                    writer.addRowBatch(batch);
                }
            } else {
                var type = SchemaBuilder.record("data").fields()
                        .requiredInt("rid").requiredInt("metric").requiredInt("Legacy").endRecord();
                try (var writer = new DataFileWriter<>(new GenericDatumWriter<GenericData.Record>(type))) {
                    writer.create(type, file.toFile());
                    var row = new GenericData.Record(type);
                    row.put("rid", 1);
                    row.put("metric", 27);
                    row.put("Legacy", 39);
                    writer.append(row);
                }
            }
            try (var stream = target.create()) {
                Files.copy(file, stream);
            }
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(target.location())
                    .withFileSizeInBytes(Files.size(file)).withRecordCount(1).build()).commit();
        } finally {
            Files.deleteIfExists(file);
            Files.deleteIfExists(dir);
        }
    }
}
