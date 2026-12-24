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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.iceberg.Schema;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.avro.GenericAvroReader;
import org.apache.iceberg.avro.GenericAvroWriter;
import org.apache.iceberg.encryption.AesGcmInputFile;
import org.apache.iceberg.encryption.AesGcmOutputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Produce encrypted OCFs and verify every value using the independent Iceberg SDK. */
public final class GenerateEncryptedAvro {
    private static final int PAYLOAD_BYTES = 384 * 1024;
    private static final Schema DATA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "payload", Types.StringType.get()));
    private static final Schema POSITION = new Schema(
            Types.NestedField.required(2147483546, "file_path", Types.StringType.get()),
            Types.NestedField.required(2147483545, "pos", Types.LongType.get()));
    private static final Schema EQUALITY = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

    private static byte[] key(int size, int seed) {
        byte[] value = new byte[size];
        for (int i = 0; i < size; i++) { value[i] = (byte) (seed + i); }
        return value;
    }

    private static GenericData.Record row(Schema schema, Object... fields) {
        GenericData.Record row = new GenericData.Record(AvroSchemaUtil.convert(schema, "encrypted_avro_fixture"));
        for (int i = 0; i < fields.length; i++) { row.put(i, fields[i]); }
        return row;
    }

    private static Map<String, Object> write(Path directory, String name, Schema schema,
            List<GenericData.Record> expected, byte[] key, String aad) throws Exception {
        Path path = directory.resolve(name);
        if (Files.exists(path)) { throw new IllegalStateException("Refusing to replace a fixture"); }
        OutputFile physical = org.apache.iceberg.Files.localOutput(path.toFile());
        OutputFile output = key == null ? physical
                : new AesGcmOutputFile(physical, key, aad.getBytes(StandardCharsets.UTF_8));
        try (FileAppender<GenericData.Record> writer = Avro.write(output).schema(schema)
                .named("encrypted_avro_fixture").set("write.avro.compression-codec", "uncompressed")
                .createWriterFunc(GenericAvroWriter::create).build()) {
            writer.addAll(expected);
        }
        long storedLength = Files.size(path);
        InputFile physicalInput = org.apache.iceberg.Files.localInput(path.toFile());
        InputFile input = key == null ? physicalInput
                : new AesGcmInputFile(physicalInput, key, aad.getBytes(StandardCharsets.UTF_8), storedLength);
        int count = 0;
        try (CloseableIterable<GenericRecord> reader = Avro.read(input).project(schema)
                .createReaderFunc(written -> GenericAvroReader.<GenericRecord>create(written)).build()) {
            for (GenericRecord actual : reader) {
                if (count >= expected.size()) { throw new IllegalStateException("Unexpected record"); }
                GenericData.Record wanted = expected.get(count++);
                for (int field = 0; field < schema.columns().size(); field++) {
                    if (!wanted.get(field).toString().equals(actual.get(field).toString())) {
                        throw new IllegalStateException("Changed fixture value");
                    }
                }
            }
        }
        if (count != expected.size()) { throw new IllegalStateException("Missing record"); }
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("file", name);
        manifest.put("physical_bytes", storedLength);
        manifest.put("logical_bytes", input.getLength());
        manifest.put("records", count);
        manifest.put("key_hex", key == null ? null : HexFormat.of().formatHex(key));
        manifest.put("aad_prefix", aad);
        manifest.put("sha256", HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path))));
        return manifest;
    }

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        Files.createDirectories(directory);
        List<GenericData.Record> data = new ArrayList<>();
        for (int id = 1; id <= 4; id++) {
            data.add(row(DATA, id, Character.toString((char) ('A' + id - 1)).repeat(PAYLOAD_BYTES)));
        }
        List<Map<String, Object>> files = new ArrayList<>();
        files.add(write(directory, "plain.avro", DATA, data, null, ""));
        files.add(write(directory, "data.avro", DATA, data, key(16, 0), "avro-data"));
        files.add(write(directory, "position.avro", POSITION,
                List.of(row(POSITION, "data.avro", 1L), row(POSITION, "data.avro", 2L)),
                key(24, 16), "avro-position"));
        files.add(write(directory, "equality.avro", EQUALITY,
                List.of(row(EQUALITY, 2), row(EQUALITY, 3)), key(32, 32), "avro-equality"));
        files.add(write(directory, "plain_position.avro", POSITION,
                List.of(row(POSITION, "data.avro", 1L), row(POSITION, "data.avro", 2L)), null, ""));
        files.add(write(directory, "plain_equality.avro", EQUALITY,
                List.of(row(EQUALITY, 2), row(EQUALITY, 3)), null, ""));
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("producer", "Apache Iceberg 1.12.0 Avro.write and AesGcmOutputFile");
        manifest.put("oracle", "Apache Iceberg 1.12.0 AesGcmInputFile and Avro.read; every field checked");
        manifest.put("test_keys", "Synthetic ascending bytes, never production keys; SDK generates random nonces");
        manifest.put("payload_bytes", PAYLOAD_BYTES);
        manifest.put("files", files);
        new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(directory.resolve("manifest.json").toFile(), manifest);
        System.out.println("PASS: six SDK fixtures independently verified, including cross-block encrypted OCF");
    }
}
