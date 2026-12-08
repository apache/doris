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

import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.parquet.crypto.AesCipher;
import org.apache.parquet.crypto.AesGcmEncryptor;
import org.apache.parquet.crypto.AesMode;
import org.apache.parquet.crypto.ModuleCipherFactory;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.EncryptionAlgorithm;
import org.apache.parquet.format.FileCryptoMetaData;
import org.apache.parquet.format.FileMetaData;
import shaded.parquet.org.apache.thrift.TBase;
import shaded.parquet.org.apache.thrift.TConfiguration;
import shaded.parquet.org.apache.thrift.TException;
import shaded.parquet.org.apache.thrift.protocol.TCompactProtocol;
import shaded.parquet.org.apache.thrift.protocol.TList;
import shaded.parquet.org.apache.thrift.protocol.TMap;
import shaded.parquet.org.apache.thrift.protocol.TProtocolException;
import shaded.parquet.org.apache.thrift.protocol.TSet;
import shaded.parquet.org.apache.thrift.protocol.TStruct;
import shaded.parquet.org.apache.thrift.transport.TIOStreamTransport;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.MessageDigest;
import java.util.Arrays;

/** Bounded, authenticated Parquet metadata for FE-side column-key resolution. */
final class IcebergParquetFooter {
    static final int MAX_METADATA_BYTES = 64 << 20;
    private final FileMetaData metadata;
    private final byte[] fileAad;

    private IcebergParquetFooter(FileMetaData metadata, byte[] fileAad) {
        this.metadata = metadata;
        this.fileAad = fileAad;
    }

    FileMetaData metadata() {
        return metadata;
    }

    static IcebergParquetFooter read(InputFile file, byte[] key, byte[] prefix) {
        try {
            long length = file.getLength();
            if (length < 12) {
                throw invalid();
            }
            byte[] tail = new byte[8];
            byte[] encoded;
            try (SeekableInputStream stream = file.newStream()) {
                stream.seek(length - tail.length);
                IOUtil.readFully(stream, tail, 0, tail.length);
                long footerLength = Integer.toUnsignedLong(
                        ByteBuffer.wrap(tail).order(ByteOrder.LITTLE_ENDIAN).getInt());
                if (footerLength == 0 || footerLength > MAX_METADATA_BYTES || footerLength > length - 12) {
                    throw invalid();
                }
                encoded = new byte[(int) footerLength];
                stream.seek(length - tail.length - footerLength);
                IOUtil.readFully(stream, encoded, 0, encoded.length);
            }
            Parser parser = new Parser(encoded);
            if (Arrays.equals(Arrays.copyOfRange(tail, 4, 8), new byte[] {'P', 'A', 'R', 'E'})) {
                FileCryptoMetaData crypto = new FileCryptoMetaData();
                parser.read(crypto);
                byte[] aad = fileAad(crypto.getEncryption_algorithm(), prefix);
                byte[] plaintext = decrypt(Arrays.copyOfRange(encoded, parser.consumed(), encoded.length),
                        key, AesCipher.createFooterAAD(aad));
                FileMetaData metadata = new FileMetaData();
                Parser plaintextParser = new Parser(plaintext);
                plaintextParser.read(metadata);
                plaintextParser.requireZeroPadding();
                return new IcebergParquetFooter(metadata, aad);
            }
            if (!Arrays.equals(Arrays.copyOfRange(tail, 4, 8), new byte[] {'P', 'A', 'R', '1'})) {
                throw invalid();
            }
            FileMetaData metadata = new FileMetaData();
            parser.read(metadata);
            int consumed = parser.consumed();
            if (encoded.length - consumed != 28 || !metadata.isSetEncryption_algorithm()) {
                throw invalid();
            }
            byte[] aad = fileAad(metadata.getEncryption_algorithm(), prefix);
            byte[] nonce = Arrays.copyOfRange(encoded, consumed, consumed + 12);
            // A plaintext footer is authenticated before any key-provider invocation or column lookup.
            AesGcmEncryptor signer = (AesGcmEncryptor) ModuleCipherFactory.getEncryptor(AesMode.GCM, key);
            byte[] signed = signer.encrypt(false, Arrays.copyOf(encoded, consumed), nonce,
                    AesCipher.createFooterAAD(aad));
            if (!MessageDigest.isEqual(Arrays.copyOfRange(encoded, consumed + 12, encoded.length),
                    Arrays.copyOfRange(signed, signed.length - 16, signed.length))) {
                throw invalid();
            }
            return new IcebergParquetFooter(metadata, aad);
        } catch (IOException | TException | RuntimeException failure) {
            // Parquet/Thrift failures may print key metadata. Never retain their message or cause.
            throw invalid();
        }
    }

    ColumnMetaData decryptColumn(byte[] encoded, byte[] key, int rowGroup, int column) {
        try {
            byte[] plaintext = decrypt(encoded, key, AesCipher.createModuleAAD(fileAad,
                    ModuleCipherFactory.ModuleType.ColumnMetaData, rowGroup, column, -1));
            Parser parser = new Parser(plaintext);
            ColumnMetaData metadata = new ColumnMetaData();
            parser.read(metadata);
            parser.requireZeroPadding();
            return metadata;
        } catch (TException | RuntimeException failure) {
            throw invalid();
        }
    }

    private static byte[] decrypt(byte[] encoded, byte[] key, byte[] aad) {
        if (encoded.length < 32 || encoded.length > MAX_METADATA_BYTES
                || Integer.toUnsignedLong(ByteBuffer.wrap(encoded).order(ByteOrder.LITTLE_ENDIAN).getInt())
                        != encoded.length - 4) {
            throw invalid();
        }
        return ModuleCipherFactory.getDecryptor(AesMode.GCM, key).decrypt(encoded, aad);
    }

    private static byte[] fileAad(EncryptionAlgorithm algorithm, byte[] prefix) {
        byte[] unique;
        byte[] stored;
        boolean supply;
        if (algorithm.isSetAES_GCM_V1()) {
            unique = algorithm.getAES_GCM_V1().getAad_file_unique();
            stored = algorithm.getAES_GCM_V1().getAad_prefix();
            supply = algorithm.getAES_GCM_V1().isSupply_aad_prefix();
        } else if (algorithm.isSetAES_GCM_CTR_V1()) {
            unique = algorithm.getAES_GCM_CTR_V1().getAad_file_unique();
            stored = algorithm.getAES_GCM_CTR_V1().getAad_prefix();
            supply = algorithm.getAES_GCM_CTR_V1().isSupply_aad_prefix();
        } else {
            throw invalid();
        }
        if (unique == null || unique.length != 8 || prefix.length > 65536
                || (supply && prefix.length == 0)
                || (stored != null && stored.length != 0 && !Arrays.equals(stored, prefix))
                || ((stored == null || stored.length == 0) && !supply && prefix.length != 0)) {
            throw invalid();
        }
        byte[] aad = Arrays.copyOf(prefix, prefix.length + unique.length);
        System.arraycopy(unique, 0, aad, prefix.length, unique.length);
        return aad;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Iceberg encryption [INVALID_PARQUET_METADATA]");
    }

    private static final class Parser {
        private final byte[] bytes;
        private final ByteArrayInputStream input;
        private final BoundedProtocol protocol;

        private Parser(byte[] bytes) throws TException {
            if (bytes.length == 0 || bytes.length > MAX_METADATA_BYTES) {
                throw invalid();
            }
            this.bytes = bytes;
            input = new ByteArrayInputStream(bytes);
            protocol = new BoundedProtocol(new TIOStreamTransport(
                    new TConfiguration(bytes.length, bytes.length, 64), input), bytes.length);
        }

        private void read(TBase<?, ?> value) throws TException {
            value.read(protocol);
        }

        private int consumed() {
            return bytes.length - input.available();
        }

        private void requireZeroPadding() {
            for (int index = consumed(); index < bytes.length; index++) {
                if (bytes[index] != 0) {
                    throw invalid();
                }
            }
        }
    }

    private static final class BoundedProtocol extends TCompactProtocol {
        private long remaining = MAX_METADATA_BYTES;
        private int depth;

        private BoundedProtocol(TIOStreamTransport transport, int length) {
            super(transport, length, 65536);
        }

        @Override
        public TList readListBegin() throws TException {
            TList list = super.readListBegin();
            charge(list.size, 256);
            return list;
        }

        @Override
        public TSet readSetBegin() throws TException {
            TSet set = super.readSetBegin();
            charge(set.size, 256);
            return set;
        }

        @Override
        public TMap readMapBegin() throws TException {
            TMap map = super.readMapBegin();
            charge(map.size, 512);
            return map;
        }

        @Override
        public TStruct readStructBegin() throws TException {
            if (++depth > 64) {
                throw new TProtocolException(TProtocolException.DEPTH_LIMIT);
            }
            return super.readStructBegin();
        }

        @Override
        public void readStructEnd() throws TException {
            super.readStructEnd();
            depth--;
        }

        private void charge(int count, int elementBytes) throws TProtocolException {
            // Encoded list types are untrusted; generated readers allocate their statically typed elements.
            if (count < 0 || count > remaining / elementBytes) {
                throw new TProtocolException(TProtocolException.SIZE_LIMIT);
            }
            remaining -= (long) count * elementBytes;
        }
    }
}
