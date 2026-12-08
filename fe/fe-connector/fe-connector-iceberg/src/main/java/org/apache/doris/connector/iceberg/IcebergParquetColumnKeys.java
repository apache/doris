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

import org.apache.doris.connector.spi.ConnectorConf;
import org.apache.doris.connector.spi.ConnectorContext;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.EncryptionWithColumnKey;
import org.apache.parquet.format.RowGroup;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Optional producer-specific column DEKs, resolved only inside the admitted statement's IO scope. */
final class IcebergParquetColumnKeys {
    static final String PROVIDER_CONFIG = "parquet_column_key_provider_class";
    static final int MAX_COLUMN_KEYS = 65536;

    private IcebergParquetColumnKeys() {
    }

    static Map<Integer, byte[]> read(FileIO io, ContentFile<?> file, ConnectorContext context) {
        return read(io, file, context, Collections.emptyMap());
    }

    static Map<Integer, byte[]> read(FileIO io, ContentFile<?> file, ConnectorContext context,
            Map<String, String> catalogProperties) {
        return read(io, file, context, catalogProperties, () -> { });
    }

    static Map<Integer, byte[]> read(FileIO io, ContentFile<?> file, ConnectorContext context,
            Map<String, String> catalogProperties, Runnable checkCancelled) {
        checkCancelled.run();
        try (Reader reader = new Reader(io, context, catalogProperties)) {
            return reader.read(file, checkCancelled);
        } catch (RuntimeException failure) {
            checkCancelled.run();
            throw failure();
        }
    }

    /** One serialized scan owns its provider and lazy KMS client, independent of file-key cache eviction. */
    static final class Reader implements AutoCloseable {
        private final FileIO io;
        private final IcebergParquetColumnKeyProvider provider;
        private final KeyUnwrapper kms;

        Reader(FileIO io, ConnectorContext context, Map<String, String> catalogProperties) {
            this.io = io;
            // Operator configuration is a separate namespace. Catalog/table/vended properties cannot load code.
            String implementation = context == null ? null : ConnectorConf.get(context, PROVIDER_CONFIG, null, null);
            try {
                kms = new KeyUnwrapper(implementation == null || implementation.isBlank()
                        ? Collections.emptyMap() : kmsProperties(catalogProperties, io));
                provider = implementation == null || implementation.isBlank() ? null
                        : Class.forName(implementation, true, IcebergParquetColumnKeys.class.getClassLoader())
                                .asSubclass(IcebergParquetColumnKeyProvider.class)
                                .getDeclaredConstructor().newInstance();
            } catch (ReflectiveOperationException | RuntimeException failure) {
                throw failure();
            }
        }

        Map<Integer, byte[]> read(ContentFile<?> file, Runnable checkCancelled) {
            checkCancelled.run();
            if (provider == null) {
                return Collections.emptyMap();
            }
            try {
                // Footer reads must observe this read's cancellation without replacing shared catalog IO.
                FileIO scanIO = new IcebergScanFileIO(io, checkCancelled);
                InputFile input = file instanceof DataFile ? scanIO.newInputFile((DataFile) file)
                        : scanIO.newInputFile((DeleteFile) file);
                if (!(input instanceof NativeEncryptionInputFile)) {
                    throw failure();
                }
                NativeEncryptionInputFile nativeInput = (NativeEncryptionInputFile) input;
                NativeEncryptionKeyMetadata key = nativeInput.keyMetadata();
                InputFile physical = nativeInput.encryptedInputFile();
                IcebergParquetFooter footer = IcebergParquetFooter.read(physical,
                        ByteBuffers.toByteArray(key.encryptionKey()), ByteBuffers.toByteArray(key.aadPrefix()));
                Map<Integer, byte[]> keys = resolve(footer, physical.location(), provider,
                        (wrapped, wrappingId) -> kms.unwrap(wrapped, wrappingId, checkCancelled), checkCancelled);
                checkCancelled.run();
                return keys;
            } catch (RuntimeException failure) {
                checkCancelled.run();
                // User implementations and SDK exceptions can include opaque metadata or credentials.
                throw failure();
            }
        }

        @Override
        public void close() {
            try (IcebergParquetColumnKeyProvider owned = provider) {
                kms.close();
            } catch (RuntimeException failure) {
                throw failure();
            }
        }
    }

    private static Map<String, String> kmsProperties(Map<String, String> catalogProperties, FileIO io) {
        // Default HMS HadoopFileIO has no properties; REST/vended IO overrides still take precedence.
        Map<String, String> properties = new LinkedHashMap<>(catalogProperties);
        properties.putAll(io.properties());
        IcebergCatalogFactory.applyDefaultAwsHttpClient(properties);
        return properties;
    }

    static Map<Integer, byte[]> resolve(IcebergParquetFooter footer, String location,
            IcebergParquetColumnKeyProvider provider, IcebergParquetColumnKeyProvider.KeyUnwrapper kms) {
        return resolve(footer, location, provider, kms, () -> { });
    }

    private static Map<Integer, byte[]> resolve(IcebergParquetFooter footer, String location,
            IcebergParquetColumnKeyProvider provider, IcebergParquetColumnKeyProvider.KeyUnwrapper kms,
            Runnable checkCancelled) {
        Map<Integer, byte[]> keys = new LinkedHashMap<>();
        Map<ColumnIdentity, byte[]> resolved = new LinkedHashMap<>();
        int index = 0;
        for (RowGroup group : footer.metadata().getRow_groups()) {
            checkCancelled.run();
            int ordinal = group.isSetOrdinal() ? group.getOrdinal() : index;
            if (ordinal < 0 || ordinal > Short.MAX_VALUE || group.getColumnsSize() > Short.MAX_VALUE + 1) {
                throw failure();
            }
            int column = 0;
            for (ColumnChunk chunk : group.getColumns()) {
                checkCancelled.run();
                if (chunk.isSetCrypto_metadata() && chunk.getCrypto_metadata().isSetENCRYPTION_WITH_COLUMN_KEY()) {
                    EncryptionWithColumnKey source = chunk.getCrypto_metadata().getENCRYPTION_WITH_COLUMN_KEY();
                    ByteBuffer metadata = source.bufferForKey_metadata();
                    if (metadata != null && metadata.remaining() > 65536) {
                        throw failure();
                    }
                    if (keys.size() >= MAX_COLUMN_KEYS || !chunk.isSetEncrypted_column_metadata()) {
                        throw failure();
                    }
                    byte[] encoded = metadata == null ? null : ByteBuffers.toByteArray(metadata);
                    ColumnIdentity identity = new ColumnIdentity(List.copyOf(source.getPath_in_schema()),
                            encoded == null ? null : ByteBuffer.wrap(encoded).asReadOnlyBuffer());
                    byte[] key = resolved.get(identity);
                    if (key == null) {
                        checkCancelled.run();
                        byte[] supplied = provider.keyFor(new IcebergParquetColumnKeyProvider.Request(location,
                                source.getPath_in_schema(), encoded), kms);
                        checkCancelled.run();
                        if (supplied == null
                                || (supplied.length != 16 && supplied.length != 24 && supplied.length != 32)) {
                            throw failure();
                        }
                        // Repeated row groups usually carry the same opaque key reference. Resolve it once
                        // per file, while still authenticating every group's column metadata independently.
                        key = supplied.clone();
                        resolved.put(identity, key);
                    }
                    ColumnMetaData authenticated = footer.decryptColumn(chunk.getEncrypted_column_metadata(),
                            key, ordinal, column);
                    if (!source.getPath_in_schema().equals(authenticated.getPath_in_schema())) {
                        throw failure();
                    }
                    // Both ordinals are authenticated by the module AAD; keys may differ between row groups.
                    if (keys.put((ordinal << 16) | column, key.clone()) != null) {
                        throw failure();
                    }
                }
                column++;
            }
            index++;
        }
        return keys;
    }

    private static final class ColumnIdentity {
        private final List<String> path;
        private final ByteBuffer metadata;

        private ColumnIdentity(List<String> path, ByteBuffer metadata) {
            this.path = path;
            this.metadata = metadata;
        }

        @Override
        public boolean equals(Object value) {
            if (!(value instanceof ColumnIdentity)) {
                return false;
            }
            ColumnIdentity other = (ColumnIdentity) value;
            return path.equals(other.path) && Objects.equals(metadata, other.metadata);
        }

        @Override
        public int hashCode() {
            return Objects.hash(path, metadata);
        }
    }

    private static IllegalArgumentException failure() {
        return new IllegalArgumentException("Iceberg encryption [COLUMN_KEY_RESOLUTION_FAILED]");
    }

    private static final class KeyUnwrapper implements AutoCloseable {
        private final Map<String, String> properties;
        private KeyManagementClient kms;

        private KeyUnwrapper(Map<String, String> properties) {
            this.properties = properties;
        }

        private byte[] unwrap(byte[] wrappedKey, String wrappingKeyId, Runnable checkCancelled) {
            // A provider can unwrap several keys in one callback; cancellation must stop its next request.
            checkCancelled.run();
            if (wrappedKey == null || wrappedKey.length > 65536 || wrappingKeyId == null
                    || wrappingKeyId.isEmpty() || wrappingKeyId.length() > 65536) {
                throw failure();
            }
            // Footer authentication and provider policy precede even KMS construction.
            if (kms == null) {
                kms = EncryptionUtil.createKmsClient(properties);
            }
            checkCancelled.run();
            ByteBuffer unwrapped = kms.unwrapKey(ByteBuffer.wrap(wrappedKey.clone()), wrappingKeyId);
            checkCancelled.run();
            if (unwrapped == null || (unwrapped.remaining() != 16 && unwrapped.remaining() != 24
                    && unwrapped.remaining() != 32)) {
                throw failure();
            }
            return ByteBuffers.toByteArray(unwrapped);
        }

        @Override
        public void close() {
            if (kms != null) {
                try {
                    kms.close();
                } finally {
                    kms = null;
                }
            }
        }
    }
}
