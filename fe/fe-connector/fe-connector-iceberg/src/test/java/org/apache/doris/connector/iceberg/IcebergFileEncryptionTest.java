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

import org.apache.doris.thrift.TFileEncryptionInfo;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class IcebergFileEncryptionTest {
    @Test
    void fileSplitsShareColumnKeyStorageWithoutExposingMutableKeys() throws Exception {
        StandardEncryptionManager manager = new StandardEncryptionManager(
                List.of(), "synthetic-key", 32, new UnusedKms());
        IcebergFileEncryption file = IcebergFileEncryption.fromMetadata(manager.encrypt(
                new InMemoryFileIO().newOutputFile("memory:///wide.parquet")).keyMetadata().buffer());
        Map<Integer, byte[]> keys = new LinkedHashMap<>();
        for (int group = 0; group < 256; group++) {
            for (int column = 0; column < 64; column++) {
                keys.put((group << 16) | column, new byte[32]);
            }
        }
        file = file.withColumnKeys(keys);
        TFileEncryptionInfo first = file.toThrift();
        TFileEncryptionInfo second = file.toThrift();
        Assertions.assertTrue(first.getColumnKeys() == second.getColumnKeys(),
                "A file's byte ranges must not retain another full map and key arrays");
        Arrays.fill(keys.get(0), (byte) 7);
        first.getColumnKeys().get(0).put(0, (byte) 9);
        Assertions.assertEquals(0, second.getColumnKeys().get(0).get(0));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> first.getColumnKeys().put(1, ByteBuffer.wrap(new byte[32])));
        for (TSerializer serializer : List.of(new TSerializer(new TBinaryProtocol.Factory()),
                new TSerializer(new TCompactProtocol.Factory()))) {
            byte[] expected = serializer.serialize(first);
            Assertions.assertArrayEquals(expected, serializer.serialize(second));
            Assertions.assertArrayEquals(expected, serializer.serialize(first));
        }
        java.util.concurrent.ExecutorService workers = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            for (boolean compact : List.of(false, true)) {
                byte[] expected = new TSerializer(compact ? new TCompactProtocol.Factory()
                        : new TBinaryProtocol.Factory()).serialize(first);
                List<java.util.concurrent.Future<byte[]>> results = new java.util.ArrayList<>();
                for (int index = 0; index < 4; index++) {
                    results.add(workers.submit(() -> new TSerializer(compact ? new TCompactProtocol.Factory()
                            : new TBinaryProtocol.Factory()).serialize(second)));
                }
                for (java.util.concurrent.Future<byte[]> result : results) {
                    Assertions.assertArrayEquals(expected, result.get(10, java.util.concurrent.TimeUnit.SECONDS));
                }
            }
        } finally {
            workers.shutdownNow();
            Assertions.assertTrue(workers.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {16, 24, 32})
    void matchesSdkCodecAndOwnsSplitBuffers(int keyLength) {
        StandardEncryptionManager manager = new StandardEncryptionManager(
                List.of(), "synthetic-key", keyLength, new UnusedKms());
        NativeEncryptionKeyMetadata metadata = manager.encrypt(
                new InMemoryFileIO().newOutputFile("memory://fixture/data.parquet")).keyMetadata();
        for (NativeEncryptionKeyMetadata source : List.of(metadata, metadata.copyWithLength(4096))) {
            ByteBuffer encoded = source.buffer();
            ByteBuffer direct = ByteBuffer.allocateDirect(encoded.remaining() + 8);
            direct.position(3);
            direct.put(encoded.duplicate()).flip().position(3);
            IcebergFileEncryption encryption = IcebergFileEncryption.fromMetadata(direct.asReadOnlyBuffer());
            TFileEncryptionInfo first = encryption.toThrift();
            Assertions.assertEquals(2, first.getVersion());
            Assertions.assertArrayEquals(ByteBuffers.toByteArray(source.encryptionKey()), first.getKey());
            Assertions.assertArrayEquals(ByteBuffers.toByteArray(source.aadPrefix()), first.getAadPrefix());
            Arrays.fill(first.getKey(), (byte) 0);
            Arrays.fill(first.getAadPrefix(), (byte) 0);
            Assertions.assertArrayEquals(ByteBuffers.toByteArray(source.encryptionKey()), encryption.toThrift().getKey());
            Assertions.assertArrayEquals(ByteBuffers.toByteArray(source.aadPrefix()), encryption.toThrift().getAadPrefix());
            Assertions.assertEquals(3, direct.position());
        }
    }

    @Test
    void dataAndIndependentDeleteKeysRequireTheNativeWireMarker() {
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "synthetic-key", 16, new UnusedKms());
        IcebergFileEncryption encryption = IcebergFileEncryption.fromMetadata(manager.encrypt(
                new InMemoryFileIO().newOutputFile("memory://fixture/data.parquet")).keyMetadata().buffer());
        for (int content : List.of(0, 1, 2)) {
            IcebergScanRange.Builder builder = new IcebergScanRange.Builder().fileFormat("parquet");
            if (content == 0) {
                builder.encryption(encryption);
            } else {
                IcebergScanRange.DeleteFile delete = content == 1
                        ? IcebergScanRange.DeleteFile.positionDelete("fixture.parquet", TFileFormatType.FORMAT_PARQUET,
                                null, null, 100)
                        : IcebergScanRange.DeleteFile.equalityDelete("fixture.parquet", TFileFormatType.FORMAT_PARQUET,
                                List.of(1), 100);
                builder.deleteFiles(List.of(delete.withEncryption(encryption)));
            }
            TFileRangeDesc range = new TFileRangeDesc().setFormatType(TFileFormatType.FORMAT_PARQUET);
            builder.build().populateRangeParams(new TTableFormatFileDesc(), range);
            Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET_PME, range.getFormatType());
        }
    }

    @Test
    void encryptedDeletesPreserveTheOrcDataReaderAndUseAProtectedMarker() {
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "synthetic-key", 16, new UnusedKms());
        IcebergFileEncryption encryption = IcebergFileEncryption.fromMetadata(manager.encrypt(
                new InMemoryFileIO().newOutputFile("memory://fixture/deletes.parquet")).keyMetadata().buffer());
        for (IcebergScanRange.DeleteFile delete : List.of(
                IcebergScanRange.DeleteFile.positionDelete("deletes.parquet", TFileFormatType.FORMAT_PARQUET,
                        null, null, 100),
                IcebergScanRange.DeleteFile.equalityDelete("deletes.parquet", TFileFormatType.FORMAT_PARQUET,
                        List.of(1), 100),
                IcebergScanRange.DeleteFile.deletionVector("deletes.puffin", null, null, 4L, 44L, 128))) {
            TFileRangeDesc range = new TFileRangeDesc();
            new IcebergScanRange.Builder().fileFormat("orc").formatVersion(3)
                    .deleteFiles(List.of(delete.withEncryption(encryption))).build()
                    .populateRangeParams(new TTableFormatFileDesc(), range);
            Assertions.assertEquals(23, range.getFormatType().getValue(),
                    "The protected wire marker must retain the ORC physical data reader");
        }
    }

    @Test
    void absentMetadataIsPlaintextButEmptyUnknownAndCorruptMetadataFail() throws IOException {
        Assertions.assertNull(IcebergFileEncryption.fromMetadata(null));
        for (byte[] bytes : List.of(new byte[0], new byte[] {1}, new byte[] {1, 32},
                encoded(15, 1, 1), encoded(16, 0, 0), encoded(16, 1, Integer.MAX_VALUE), new byte[65537])) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergFileEncryption.fromMetadata(ByteBuffer.wrap(bytes)));
            Assertions.assertEquals("Iceberg encryption [INVALID_KEY_METADATA]", error.getMessage());
            Assertions.assertNull(error.getCause());
        }
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> IcebergFileEncryption.fromMetadata(ByteBuffer.wrap(new byte[] {99})));
        Assertions.assertEquals("Iceberg encryption [UNSUPPORTED_KEY_METADATA_VERSION]", error.getMessage());
    }

    private static byte[] encoded(int keyLength, int aadBranch, long aadLength) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.write(1);
        Encoder encoder = EncoderFactory.get().directBinaryEncoder(bytes, null);
        encoder.writeBytes(new byte[keyLength]);
        encoder.writeIndex(aadBranch);
        if (aadBranch == 1) {
            encoder.writeLong(aadLength);
        }
        encoder.flush();
        return bytes.toByteArray();
    }

    private static class UnusedKms implements KeyManagementClient {
        @Override
        public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
            throw new AssertionError("Per-file metadata does not require KMS wrapping");
        }

        @Override
        public ByteBuffer unwrapKey(ByteBuffer key, String wrappingKeyId) {
            throw new AssertionError("Manifest processing already unwrapped the file metadata");
        }

        @Override
        public void initialize(Map<String, String> properties) {
        }
    }
}
