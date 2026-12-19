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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;

/** Matched plaintext/encrypted rich records before and after schema and partition evolution. */
public final class PmeEvolutionFixture {
    static final String DB = "iceberg_encryption_evolution_db";
    private static final String WAREHOUSE = "s3://iceberg-encryption/evolution";
    private static final Types.StructType NESTED = Types.StructType.of(
            Types.NestedField.optional(22, "name", Types.StringType.get()),
            Types.NestedField.optional(23, "numbers", Types.ListType.ofOptional(24, Types.IntegerType.get())));
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "flag", Types.BooleanType.get()),
            Types.NestedField.optional(3, "fraction", Types.FloatType.get()),
            Types.NestedField.optional(4, "amount", Types.DecimalType.of(18, 4)),
            Types.NestedField.optional(5, "event_date", Types.DateType.get()),
            Types.NestedField.optional(6, "event_time", Types.TimeType.get()),
            Types.NestedField.optional(7, "event_ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(8, "event_tz", Types.TimestampType.withZone()),
            Types.NestedField.optional(9, "payload", Types.StringType.get()),
            Types.NestedField.optional(10, "bytes", Types.BinaryType.get()),
            Types.NestedField.optional(11, "fixed_bytes", Types.FixedType.ofLength(8)),
            Types.NestedField.optional(12, "uuid_value", Types.UUIDType.get()),
            Types.NestedField.optional(13, "labels", Types.ListType.ofOptional(14, Types.StringType.get())),
            Types.NestedField.optional(15, "attributes", Types.MapType.ofOptional(
                    16, 17, Types.StringType.get(), Types.LongType.get())),
            Types.NestedField.optional(21, "nested", NESTED));

    private PmeEvolutionFixture() {
    }

    public static void reset(HiveCatalog catalog, S3FileIO cleanup, String keyId) throws Exception {
        Namespace namespace = Namespace.of(DB);
        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + DB));
        }
        for (int version : new int[] {3, 4}) {
            for (boolean encrypted : List.of(false, true)) {
                String name = (encrypted ? "encrypted" : "plain") + "_v" + version;
                TableIdentifier id = TableIdentifier.of(DB, name);
                catalog.dropTable(id, false);
                String location = WAREHOUSE + "/" + name;
                cleanup.deletePrefix(location + "/");
                Map<String, String> properties = new HashMap<>();
                properties.put(TableProperties.FORMAT_VERSION, Integer.toString(version));
                if (encrypted) {
                    properties.put(TableProperties.ENCRYPTION_TABLE_KEY, keyId);
                }
                Table table = catalog.buildTable(id, SCHEMA).withLocation(location)
                        .withPartitionSpec(PartitionSpec.builderFor(SCHEMA).day("event_ts").build())
                        .withProperties(properties).create();
                append(table, 1, 3, encrypted, false);
                table.updateSchema().updateColumn("id", Types.LongType.get())
                        .renameColumn("id", "record_id")
                        .updateColumn("fraction", Types.DoubleType.get())
                        .renameColumn("payload", "renamed_payload")
                        .addColumn("added_text", Types.StringType.get(), "Schema evolution fixture",
                                Literal.of("initial-default")).commit();
                table.updateSpec().removeField("event_ts_day")
                        .addField(Expressions.bucket("record_id", 4)).commit();
                append(table, 4, 6, encrypted, true);
            }
        }
    }

    private static void append(Table table, int first, int last, boolean encrypted, boolean evolved) throws Exception {
        org.apache.iceberg.AppendFiles append = table.newFastAppend();
        for (int id = first; id <= last; id++) {
            GenericRecord record = record(table.schema(), id, evolved);
            PartitionKey partition = new PartitionKey(table.spec(), table.schema());
            partition.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(record));
            String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
            EncryptedOutputFile output = encrypted ? table.encryption().encrypt(table.io().newOutputFile(path))
                    : EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(path));
            DataWriter<Record> writer = Parquet.writeData(output).forTable(table).withPartition(partition)
                    .withKeyMetadata(output.keyMetadata()).createWriterFunc(GenericParquetWriter::create).build();
            try (DataWriter<Record> closeable = writer) {
                closeable.write(record);
            }
            append.appendFile(writer.toDataFile());
        }
        append.commit();
    }

    private static GenericRecord record(Schema schema, int id, boolean evolved) {
        GenericRecord row = GenericRecord.create(schema);
        if (evolved) {
            row.setField("record_id", (long) id);
            row.setField("added_text", "added-" + id);
        } else {
            row.setField("id", id);
        }
        if (id % 3 == 0) {
            return row;
        }
        row.setField("flag", id % 2 == 0);
        row.setField("fraction", evolved ? (Object) (id + 0.5d) : (Object) (id + 0.5f));
        row.setField("amount", BigDecimal.valueOf(id * 12345L, 4));
        LocalDate date = LocalDate.of(2025, 1, id);
        LocalTime time = LocalTime.of(12, id, 0, 123456000);
        row.setField("event_date", date);
        row.setField("event_time", time);
        row.setField("event_ts", LocalDateTime.of(date, time));
        row.setField("event_tz", OffsetDateTime.of(date, time, ZoneOffset.UTC));
        row.setField(evolved ? "renamed_payload" : "payload", "payload-" + id);
        row.setField("bytes", ByteBuffer.wrap(new byte[] {0, (byte) 255, (byte) id}));
        row.setField("fixed_bytes", new byte[] {0, 1, 2, 3, 4, 5, 6, (byte) id});
        row.setField("uuid_value", new UUID(1, id));
        row.setField("labels", Arrays.asList("first-" + id, null, "last-" + id));
        Map<String, Long> attributes = new LinkedHashMap<>();
        attributes.put("value", (long) id);
        attributes.put("missing", null);
        row.setField("attributes", attributes);
        GenericRecord nested = GenericRecord.create(NESTED);
        nested.setField("name", "nested-" + id);
        nested.setField("numbers", Arrays.asList(id, null, -id));
        row.setField("nested", nested);
        return row;
    }

    public static String verify(HiveCatalog catalog) throws java.io.IOException {
        return JsonUtil.generate(json -> {
            json.writeStartObject();
            json.writeArrayFieldStart("versions");
            for (int version : new int[] {3, 4}) {
                List<Record> plain = read(catalog.loadTable(TableIdentifier.of(DB, "plain_v" + version)));
                Table table = catalog.loadTable(TableIdentifier.of(DB, "encrypted_v" + version));
                List<Record> encrypted = read(table);
                require(encrypted.size() == 6 && table.specs().size() == 2, "Evolution fixture shape differs");
                require(plain.size() == encrypted.size(), "Rich reference row counts differ");
                for (int row = 0; row < plain.size(); row++) {
                    for (int field = 0; field < table.schema().columns().size(); field++) {
                        require(java.util.Objects.deepEquals(plain.get(row).get(field, Object.class),
                                encrypted.get(row).get(field, Object.class)), "Rich reference field differs");
                    }
                }
                require(table.schema().findField("record_id").fieldId() == 1
                        && table.schema().findField("renamed_payload").fieldId() == 9, "Renamed field IDs differ");
                for (int index = 0; index < encrypted.size(); index++) {
                    Record row = encrypted.get(index);
                    require(((Long) row.getField("record_id")) == index + 1L, "Promoted reference value differs");
                    require(row.getField("added_text").toString().equals(
                            index < 3 ? "initial-default" : "added-" + (index + 1)), "Initial default differs");
                }
                json.writeNumber(version);
            }
            json.writeEndArray();
            json.writeNumberField("rows", 6);
            json.writeBooleanField("fieldIdsPreserved", true);
            json.writeEndObject();
        }, false);
    }

    private static List<Record> read(Table table) throws java.io.IOException {
        List<Record> result = new ArrayList<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
            for (Record row : rows) {
                result.add(row.copy());
            }
        }
        result.sort(Comparator.comparingLong(row -> (Long) row.getField("record_id")));
        return result;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
