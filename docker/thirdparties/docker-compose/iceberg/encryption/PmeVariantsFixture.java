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
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionOutputFile;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.shaded.org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.iceberg.shaded.org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.iceberg.shaded.org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.iceberg.shaded.org.apache.parquet.crypto.ParquetCipher;
import org.apache.iceberg.shaded.org.apache.parquet.example.data.Group;
import org.apache.iceberg.shaded.org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.ParquetReader;
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.ParquetWriter;
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.iceberg.shaded.org.apache.parquet.schema.MessageType;
import org.apache.iceberg.shaded.org.apache.parquet.schema.MessageTypeParser;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.JsonUtil;

/** Foreign Parquet PME producers: GCM/CTR, signed/encrypted footer, and KMS-wrapped column keys. */
public final class PmeVariantsFixture {
    static final String DB = "iceberg_encryption_variants_db";
    private static final String WAREHOUSE = "s3://iceberg-encryption/variants";
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "nested", Types.StructType.of(
                    Types.NestedField.optional(3, "value", Types.StringType.get()))),
            Types.NestedField.optional(4, "literal.dot", Types.StringType.get()));
    private static final ColumnPath FIRST = ColumnPath.get("nested", "value");
    private static final ColumnPath SECOND = ColumnPath.get("literal.dot");

    private PmeVariantsFixture() {
    }

    private static MessageType parquetSchema(Schema schema) {
        // Table creation reassigns IDs. Keep physical dots, but bind every leaf to the created schema.
        return MessageTypeParser.parseMessageType(String.format(java.util.Locale.ROOT,
                "message schema { required int32 id = %d; optional group nested = %d { "
                        + "optional binary value (STRING) = %d; } optional binary literal.dot (STRING) = %d; }",
                schema.asStruct().field("id").fieldId(), schema.asStruct().field("nested").fieldId(),
                schema.asStruct().field("nested").type().asStructType().field("value").fieldId(),
                schema.asStruct().field("literal.dot").fieldId()));
    }

    public static void reset(HiveCatalog catalog, S3FileIO cleanup, String wrappingKeyId,
            Map<String, String> properties) throws Exception {
        Namespace namespace = Namespace.of(DB);
        if (!catalog.namespaceExists(namespace)) {
            catalog.createNamespace(namespace, Map.of("location", "file:/tmp/" + DB));
        }
        try (KeyManagementClient kms = EncryptionUtil.createKmsClient(properties)) {
            for (int version : new int[] {3, 4}) {
                for (boolean plaintext : List.of(false, true)) {
                    for (ParquetCipher cipher : ParquetCipher.values()) {
                        String name = name(version, plaintext, cipher);
                        TableIdentifier id = TableIdentifier.of(DB, name);
                        catalog.dropTable(id, false);
                        String location = WAREHOUSE + "/" + name;
                        cleanup.deletePrefix(location + "/");
                        Table table = catalog.buildTable(id, SCHEMA).withLocation(location).withProperties(Map.of(
                                TableProperties.FORMAT_VERSION, Integer.toString(version),
                                TableProperties.ENCRYPTION_TABLE_KEY, wrappingKeyId)).create();
                        MessageType parquetSchema = parquetSchema(table.schema());
                        String path = location + "/data/variants.parquet";
                        NativeEncryptionOutputFile encrypted = (NativeEncryptionOutputFile)
                                table.encryption().encrypt(table.io().newOutputFile(path));
                        NativeEncryptionKeyMetadata key = encrypted.keyMetadata();
                        byte[] firstKey = new byte[16];
                        byte[] secondKey = new byte[32];
                        new SecureRandom().nextBytes(firstKey);
                        new SecureRandom().nextBytes(secondKey);
                        FileEncryptionProperties.Builder encryption = FileEncryptionProperties.builder(
                                ByteBuffers.toByteArray(key.encryptionKey()))
                                .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix())).withoutAADPrefixStorage()
                                .withAlgorithm(cipher).withEncryptedColumns(Map.of(
                                        FIRST, ColumnEncryptionProperties.builder(FIRST).withKey(firstKey)
                                                .withKeyMetaData(wrap(kms, wrappingKeyId, firstKey)).build(),
                                        SECOND, ColumnEncryptionProperties.builder(SECOND).withKey(secondKey)
                                                .withKeyMetaData(wrap(kms, wrappingKeyId, secondKey)).build()));
                        if (plaintext) {
                            encryption.withPlaintextFooter();
                        }
                        Path temporary = Files.createTempFile("pme-variants-", ".parquet");
                        try {
                            Files.delete(temporary);
                            try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(
                                    new org.apache.hadoop.fs.Path(temporary.toUri()))
                                    .withConf(new Configuration(false)).withType(parquetSchema)
                                    .withEncryption(encryption.build()).withRowGroupRowCountLimit(4)
                                    .withMinRowCountForPageSizeCheck(1).withMaxRowCountForPageSizeCheck(1).build()) {
                                SimpleGroupFactory groups = new SimpleGroupFactory(parquetSchema);
                                for (int value = 1; value <= 32; value++) {
                                    Group row = groups.newGroup().append("id", value);
                                    if (value % 3 != 0) {
                                        row.addGroup("nested").append("value", "nested-" + value);
                                        row.append("literal.dot", "literal-" + value);
                                    }
                                    writer.write(row);
                                }
                            }
                            try (PositionOutputStream output = table.io().newOutputFile(path).create()) {
                                Files.copy(temporary, output);
                            }
                            long length = Files.size(temporary);
                            DataFile file = DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                                    .withFileSizeInBytes(length).withRecordCount(32)
                                    .withEncryptionKeyMetadata(key.copyWithLength(length)).build();
                            table.newFastAppend().appendFile(file).commit();
                        } finally {
                            java.util.Arrays.fill(firstKey, (byte) 0);
                            java.util.Arrays.fill(secondKey, (byte) 0);
                            Files.deleteIfExists(temporary);
                        }
                    }
                }
            }
        }
    }

    public static String verify(HiveCatalog catalog, Map<String, String> properties) throws Exception {
        try (KeyManagementClient kms = EncryptionUtil.createKmsClient(properties)) {
            return JsonUtil.generate(json -> {
                json.writeStartObject();
                json.writeArrayFieldStart("tables");
                for (int version : new int[] {3, 4}) {
                    for (boolean plaintext : List.of(false, true)) {
                        for (ParquetCipher cipher : ParquetCipher.values()) {
                            String name = name(version, plaintext, cipher);
                            Table table = catalog.loadTable(TableIdentifier.of(DB, name));
                            try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
                                int files = 0;
                                for (FileScanTask task : tasks) {
                                    files++;
                                    verifyFile(table, task.file(), kms);
                                }
                                require(files == 1, "Expected one foreign-producer file");
                            }
                            json.writeString(name);
                        }
                    }
                }
                json.writeEndArray();
                json.writeNumberField("rows", 32);
                json.writeBooleanField("independentColumnKeys", true);
                json.writeEndObject();
            }, false);
        }
    }

    private static void verifyFile(Table table, DataFile file, KeyManagementClient kms) throws java.io.IOException {
        NativeEncryptionKeyMetadata key = ((NativeEncryptionInputFile) table.io().newInputFile(file)).keyMetadata();
        FileDecryptionProperties decryption = FileDecryptionProperties.builder()
                .withFooterKey(ByteBuffers.toByteArray(key.encryptionKey()))
                .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix()))
                .withKeyRetriever(metadata -> unwrap(kms, metadata)).build();
        Path temporary = Files.createTempFile("pme-reference-", ".parquet");
        try {
            // Read physical ciphertext; the foreign Parquet reader owns footer and column decryption.
            try (java.io.InputStream input = ((NativeEncryptionInputFile) table.io().newInputFile(file))
                    .encryptedInputFile().newStream()) {
                Files.copy(input, temporary, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
            try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(),
                    new org.apache.hadoop.fs.Path(temporary.toUri())).withConf(new Configuration(false))
                    .withDecryption(decryption).build()) {
                int count = 0;
                Group row;
                while ((row = reader.read()) != null) {
                    require(row.getType().equals(parquetSchema(table.schema())),
                            "Reference Parquet field IDs differ from the Iceberg table");
                    int value = ++count;
                    require(row.getInteger("id", 0) == value, "Reference integer differs");
                    require(row.getFieldRepetitionCount("nested") == (value % 3 == 0 ? 0 : 1),
                            "Reference null differs");
                    if (value % 3 != 0) {
                        require(row.getGroup("nested", 0).getString("value", 0).equals("nested-" + value),
                                "Reference nested column differs");
                        require(row.getString("literal.dot", 0).equals("literal-" + value),
                                "Reference dotted column differs");
                    }
                }
                require(count == 32, "Reference row count differs");
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static byte[] wrap(KeyManagementClient kms, String keyId, byte[] key) {
        byte[] id = keyId.getBytes(StandardCharsets.UTF_8);
        byte[] wrapped = ByteBuffers.toByteArray(kms.wrapKey(ByteBuffer.wrap(key), keyId));
        return ByteBuffer.allocate(8 + id.length + wrapped.length).putInt(0x504d4531)
                .putInt(id.length).put(id).put(wrapped).array();
    }

    private static byte[] unwrap(KeyManagementClient kms, byte[] metadata) {
        ByteBuffer bytes = ByteBuffer.wrap(metadata);
        require(bytes.getInt() == 0x504d4531, "Unknown fixture key envelope");
        int length = bytes.getInt();
        require(length > 0 && length <= 4096 && length < bytes.remaining(), "Invalid fixture key envelope");
        byte[] id = new byte[length];
        bytes.get(id);
        return ByteBuffers.toByteArray(kms.unwrapKey(bytes.slice(), new String(id, StandardCharsets.UTF_8)));
    }

    private static String name(int version, boolean plaintext, ParquetCipher cipher) {
        return (cipher == ParquetCipher.AES_GCM_V1 ? "gcm" : "ctr")
                + (plaintext ? "_signed" : "_encrypted") + "_v" + version;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
