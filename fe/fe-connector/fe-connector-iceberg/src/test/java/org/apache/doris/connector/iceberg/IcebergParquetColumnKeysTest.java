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

package org.apache.doris.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.ColumnDecryptionProperties;
import org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class IcebergParquetColumnKeysTest {
    private static final byte[] FOOTER_KEY = "footer-key-12345".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FIRST_KEY = "column-key-12345".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SECOND_KEY = "column-key-67890".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PREFIX = "fixture-prefix!!".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FIRST_METADATA = {0, 1, (byte) 255};
    private static final ColumnPath FIRST_PATH = ColumnPath.get("nested", "value");
    private static final ColumnPath SECOND_PATH = ColumnPath.get("literal.dot");
    private static final MessageType SCHEMA = MessageTypeParser.parseMessageType(
            "message schema { required int32 id; optional group nested { optional binary value (STRING); } "
                    + "optional binary literal.dot (STRING); }");
    @TempDir
    Path temporary;

    @ParameterizedTest
    @CsvSource({"false,AES_GCM_V1", "true,AES_GCM_V1", "false,AES_GCM_CTR_V1", "true,AES_GCM_CTR_V1"})
    void nativeAndSignedFootersResolveIndependentKeysWithPhysicalPaths(boolean plaintext, ParquetCipher cipher)
            throws Exception {
        Path path = write(plaintext, cipher);
        IcebergParquetFooter footer = IcebergParquetFooter.read(Files.localInput(path.toFile()), FOOTER_KEY, PREFIX);
        try (RecordingProvider provider = new RecordingProvider()) {
            Map<Integer, byte[]> keys = IcebergParquetColumnKeys.resolve(footer, "fixture.parquet", provider,
                    (wrapped, keyId) -> {
                        throw new AssertionError("This provider resolves public fixture keys");
                    });
            Assertions.assertEquals(2 * footer.metadata().getRow_groupsSize(), keys.size());
            Assertions.assertEquals(2, provider.calls);
            for (int group = 0; group < footer.metadata().getRow_groupsSize(); group++) {
                Assertions.assertArrayEquals(FIRST_KEY, keys.get((group << 16) | 1));
                Assertions.assertArrayEquals(SECOND_KEY, keys.get((group << 16) | 2));
            }
        }
        FileDecryptionProperties decryption = FileDecryptionProperties.builder().withFooterKey(FOOTER_KEY)
                .withAADPrefix(PREFIX).withColumnKeys(Map.of(
                        FIRST_PATH, ColumnDecryptionProperties.builder(FIRST_PATH).withKey(FIRST_KEY).build(),
                        SECOND_PATH, ColumnDecryptionProperties.builder(SECOND_PATH).withKey(SECOND_KEY).build())).build();
        try (ParquetFileReader reference = ParquetFileReader.open(HadoopInputFile.fromPath(
                new org.apache.hadoop.fs.Path(path.toUri()), new Configuration(false)),
                ParquetReadOptions.builder().withDecryption(decryption).build())) {
            long rows = 0;
            for (org.apache.parquet.hadoop.metadata.BlockMetaData group : reference.getFooter().getBlocks()) {
                rows += group.getRowCount();
                group.getColumns().forEach(column -> Assertions.assertTrue(column.getTotalSize() > 0));
            }
            Assertions.assertEquals(8, rows);
        }
    }

    @Test
    void alteredFooterOrAadFailsBeforeAnyProviderCall() throws Exception {
        for (boolean plaintext : List.of(false, true)) {
            Path path = write(plaintext, ParquetCipher.AES_GCM_V1);
            byte[] bytes = java.nio.file.Files.readAllBytes(path);
            bytes[bytes.length - 9] ^= 1;
            Path corrupted = temporary.resolve("corrupted-" + plaintext + ".parquet");
            java.nio.file.Files.write(corrupted, bytes);
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergParquetFooter.read(Files.localInput(corrupted.toFile()), FOOTER_KEY, PREFIX));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergParquetFooter.read(Files.localInput(path.toFile()), FOOTER_KEY, new byte[] {1}));
        }
    }

    @Test
    void providerSelectionIsOperatorOnlyAndResourcesCloseAfterFailure() throws Exception {
        Path path = write(false, ParquetCipher.AES_GCM_V1);
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "unused", 16, new UnusedKms());
        NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(path.toFile())).keyMetadata();
        key.encryptionKey().duplicate().put(FOOTER_KEY);
        key.aadPrefix().duplicate().put(PREFIX);
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(path.toUri().toString())
                .withFileSizeInBytes(java.nio.file.Files.size(path)).withRecordCount(8)
                .withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(path))).build();
        RecordingConnectorContext context = new RecordingConnectorContext();
        try (HadoopFileIO raw = new HadoopFileIO(new Configuration(false))) {
            org.apache.iceberg.io.FileIO io = EncryptingFileIO.combine(raw, manager);
            Assertions.assertTrue(IcebergParquetColumnKeys.read(io, file, context).isEmpty());
            context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, RecordingProvider.class.getName());
            RecordingProvider.closed.set(0);
            Assertions.assertFalse(IcebergParquetColumnKeys.read(io, file, context).isEmpty());
            Assertions.assertEquals(1, RecordingProvider.closed.get());
            context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, FailingProvider.class.getName());
            RecordingProvider.closed.set(0);
            IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergParquetColumnKeys.read(io, file, context));
            Assertions.assertEquals("Iceberg encryption [COLUMN_KEY_RESOLUTION_FAILED]", failure.getMessage());
            Assertions.assertNull(failure.getCause());
            Assertions.assertEquals(1, RecordingProvider.closed.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void defaultHadoopIoRetainsCatalogKmsAndHonorsIoOverrides(boolean ioOverride) throws Exception {
        Path path = write(false, ParquetCipher.AES_GCM_V1);
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "unused", 16, new UnusedKms());
        NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(path.toFile())).keyMetadata();
        key.encryptionKey().duplicate().put(FOOTER_KEY);
        key.aadPrefix().duplicate().put(PREFIX);
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(path.toUri().toString())
                .withFileSizeInBytes(java.nio.file.Files.size(path)).withRecordCount(8)
                .withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(path))).build();
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, CallbackProvider.class.getName());
        CallbackKms.initialized.set(null);
        CallbackKms.closed.set(0);
        try (HadoopFileIO raw = new HadoopFileIO(new Configuration(false))) {
            Assertions.assertTrue(raw.properties().isEmpty(), "default HMS FileIO has no catalog KMS options");
            if (ioOverride) {
                raw.initialize(Map.of("fixture.kms.context", "io"));
            }
            org.apache.iceberg.io.FileIO io = EncryptingFileIO.combine(raw, manager);
            Map<Integer, byte[]> keys = IcebergParquetColumnKeys.read(io, file, context, Map.of(
                    "encryption.kms-impl", CallbackKms.class.getName(), "fixture.kms.context", "catalog"));
            Assertions.assertFalse(keys.isEmpty());
            Assertions.assertEquals(ioOverride ? "io" : "catalog",
                    CallbackKms.initialized.get().get("fixture.kms.context"));
            Assertions.assertEquals("urlconnection", CallbackKms.initialized.get().get("http-client.type"));
            Assertions.assertEquals(1, CallbackKms.closed.get());
        }
    }

    public static class CallbackProvider implements IcebergParquetColumnKeyProvider {
        public CallbackProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            byte[] wrapped = request.physicalPath().equals(List.of("nested", "value")) ? FIRST_KEY : SECOND_KEY;
            return kms.unwrap(wrapped, "fixture-wrapping-key");
        }
    }

    public static class CallbackKms implements KeyManagementClient {
        static final AtomicReference<Map<String, String>> initialized = new AtomicReference<>();
        static final AtomicInteger closed = new AtomicInteger();

        public CallbackKms() {
        }

        @Override
        public void initialize(Map<String, String> properties) {
            Assertions.assertNotNull(properties.get("fixture.kms.context"));
            initialized.set(Map.copyOf(properties));
        }

        @Override
        public ByteBuffer wrapKey(ByteBuffer value, String keyId) {
            throw new AssertionError("read-only callback");
        }

        @Override
        public ByteBuffer unwrapKey(ByteBuffer value, String keyId) {
            Assertions.assertEquals("fixture-wrapping-key", keyId);
            return value.duplicate();
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    @Test
    void requestPreservesAbsentMetadataAndOwnsBinaryAndPathSnapshots() {
        byte[] metadata = FIRST_METADATA.clone();
        IcebergParquetColumnKeyProvider.Request request = new IcebergParquetColumnKeyProvider.Request(
                "fixture.parquet", List.of("literal.dot"), metadata);
        metadata[0] = 99;
        Assertions.assertArrayEquals(FIRST_METADATA, request.metadata());
        request.metadata()[0] = 98;
        Assertions.assertArrayEquals(FIRST_METADATA, request.metadata());
        Assertions.assertEquals(List.of("literal.dot"), request.physicalPath());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> request.physicalPath().add("other"));
        Assertions.assertNull(new IcebergParquetColumnKeyProvider.Request("fixture", List.of("id"), null).metadata());
        Assertions.assertEquals(0, new IcebergParquetColumnKeyProvider.Request(
                "fixture", List.of("id"), new byte[0]).metadata().length);
        Assertions.assertEquals("IcebergParquetColumnKeyProvider.Request(<redacted>)", request.toString());
    }

    private Path write(boolean plaintext, ParquetCipher cipher) throws Exception {
        Path path = temporary.resolve("columns-" + plaintext + "-" + cipher + ".parquet");
        FileEncryptionProperties.Builder encryption = FileEncryptionProperties.builder(FOOTER_KEY)
                .withAADPrefix(PREFIX).withoutAADPrefixStorage().withAlgorithm(cipher)
                .withEncryptedColumns(Map.of(
                        FIRST_PATH, ColumnEncryptionProperties.builder(FIRST_PATH).withKey(FIRST_KEY)
                                .withKeyMetaData(FIRST_METADATA).build(),
                        SECOND_PATH, ColumnEncryptionProperties.builder(SECOND_PATH).withKey(SECOND_KEY)
                                .withKeyMetaData(new byte[0]).build()));
        if (plaintext) {
            encryption.withPlaintextFooter();
        }
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(path.toUri()))
                .withConf(new Configuration(false)).withType(SCHEMA).withEncryption(encryption.build())
                .withRowGroupRowCountLimit(2).withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1).build()) {
            SimpleGroupFactory groups = new SimpleGroupFactory(SCHEMA);
            for (int id = 1; id <= 8; id++) {
                Group row = groups.newGroup().append("id", id).append("literal.dot", "second");
                row.addGroup("nested").append("value", "first");
                writer.write(row);
            }
        }
        return path;
    }

    public static class RecordingProvider implements IcebergParquetColumnKeyProvider {
        static final AtomicInteger closed = new AtomicInteger();
        private int calls;

        public RecordingProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            calls++;
            if (request.physicalPath().equals(List.of("nested", "value"))) {
                Assertions.assertArrayEquals(FIRST_METADATA, request.metadata());
                return FIRST_KEY.clone();
            }
            Assertions.assertEquals(List.of("literal.dot"), request.physicalPath());
            Assertions.assertEquals(0, request.metadata().length);
            return SECOND_KEY.clone();
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    public static final class FailingProvider extends RecordingProvider {
        public FailingProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            throw new IllegalArgumentException("synthetic-secret-provider-message");
        }
    }

    private static final class UnusedKms implements KeyManagementClient {
        @Override
        public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
            throw new AssertionError("Fixture does not wrap keys");
        }

        @Override
        public ByteBuffer unwrapKey(ByteBuffer key, String wrappingKeyId) {
            throw new AssertionError("Fixture does not unwrap keys");
        }

        @Override
        public void initialize(Map<String, String> properties) {
        }
    }
}
