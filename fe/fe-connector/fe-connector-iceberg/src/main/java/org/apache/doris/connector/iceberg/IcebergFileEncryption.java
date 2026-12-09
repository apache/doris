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

import org.apache.iceberg.encryption.DorisKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.util.ByteBuffers;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Immutable, scan-local file key shared only by the byte-slices of that file. */
final class IcebergFileEncryption implements Serializable {
    private static final long serialVersionUID = 1L;
    private final byte[] key;
    private final byte[] aad;
    private final Map<Integer, byte[]> columnKeys;
    private final Map<Integer, ByteBuffer> thriftColumnKeys;

    private IcebergFileEncryption(NativeEncryptionKeyMetadata metadata) {
        key = ByteBuffers.toByteArray(metadata.encryptionKey());
        aad = ByteBuffers.toByteArray(metadata.aadPrefix());
        columnKeys = Collections.emptyMap();
        thriftColumnKeys = Collections.emptyMap();
    }

    private IcebergFileEncryption(IcebergFileEncryption file, Map<Integer, byte[]> keys) {
        key = file.key;
        aad = file.aad;
        Map<Integer, byte[]> snapshot = new LinkedHashMap<>();
        keys.forEach((ordinal, bytes) -> snapshot.put(ordinal, bytes.clone()));
        columnKeys = Collections.unmodifiableMap(snapshot);
        thriftColumnKeys = Collections.unmodifiableMap(new ColumnKeyMap(columnKeys));
    }

    IcebergFileEncryption withColumnKeys(Map<Integer, byte[]> keys) {
        return keys.isEmpty() ? this : new IcebergFileEncryption(this, keys);
    }

    int cacheWeight() {
        return 256 + key.length + aad.length + columnKeys.size() * 128;
    }

    static IcebergFileEncryption fromMetadata(ByteBuffer metadata) {
        // A null per-file descriptor denotes plaintext, including files in mixed snapshots.
        return metadata == null ? null : new IcebergFileEncryption(DorisKeyMetadata.parse(metadata));
    }

    TFileEncryptionInfo toThrift() {
        TFileEncryptionInfo info = new TFileEncryptionInfo();
        info.setVersion(2);
        // Thrift binary fields are mutable; one split's serialization must not mutate another's key.
        info.setKey(key.clone());
        info.setAadPrefix(aad.clone());
        if (!columnKeys.isEmpty()) {
            // Retaining a full map per byte range multiplies wide-file key storage by its split count.
            info.setColumnKeys(thriftColumnKeys);
        }
        return info;
    }

    /** Shared storage with disposable buffers: Thrift needs writable array-backed binary values. */
    private static final class ColumnKeyMap extends AbstractMap<Integer, ByteBuffer> implements Serializable {
        private static final long serialVersionUID = 1L;
        private final Map<Integer, byte[]> keys;

        private ColumnKeyMap(Map<Integer, byte[]> keys) {
            this.keys = keys;
        }

        @Override
        public int size() {
            return keys.size();
        }

        @Override
        public ByteBuffer get(Object ordinal) {
            byte[] key = keys.get(ordinal);
            return key == null ? null : ByteBuffer.wrap(key.clone());
        }

        @Override
        public Set<Entry<Integer, ByteBuffer>> entrySet() {
            return new AbstractSet<>() {
                @Override
                public int size() {
                    return keys.size();
                }

                @Override
                public Iterator<Entry<Integer, ByteBuffer>> iterator() {
                    Iterator<Entry<Integer, byte[]>> iterator = keys.entrySet().iterator();
                    return new Iterator<>() {
                        @Override
                        public boolean hasNext() {
                            return iterator.hasNext();
                        }

                        @Override
                        public Entry<Integer, ByteBuffer> next() {
                            Entry<Integer, byte[]> entry = iterator.next();
                            // Even a caller mutating buffer.array() cannot corrupt another range or retry.
                            return new SimpleImmutableEntry<>(
                                    entry.getKey(), ByteBuffer.wrap(entry.getValue().clone()));
                        }
                    };
                }
            };
        }
    }
}
