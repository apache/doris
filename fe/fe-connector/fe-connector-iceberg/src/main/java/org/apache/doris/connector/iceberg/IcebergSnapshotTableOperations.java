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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.rest.DorisRESTSessionCatalog;
import org.apache.iceberg.util.ByteBuffers;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Read-only operations that retain one immutable Iceberg metadata generation. */
final class IcebergSnapshotTableOperations implements TableOperations {

    private final TableOperations delegate;
    private final TableMetadata metadata;
    private final FileIO readIO;
    private Cache<FileKeyIdentity, IcebergFileEncryption> fileKeys;

    IcebergSnapshotTableOperations(TableOperations delegate, TableMetadata metadata) {
        this(delegate, metadata, null);
    }

    IcebergSnapshotTableOperations(TableOperations delegate, TableMetadata metadata, FileIO readIO) {
        this.readIO = readIO;
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.metadata = Objects.requireNonNull(metadata, "metadata");
    }

    /** The published metadata generation shared by the partition view token and caches. */
    static Optional<TableMetadata> publishedMetadata(Table table) {
        if (!(table instanceof BaseTable)) {
            return Optional.empty();
        }
        TableMetadata metadata = ((BaseTable) table).operations().current();
        return metadata.metadataFileLocation() == null ? Optional.empty() : Optional.of(metadata);
    }

    static Optional<String> partitionMetadataVersion(Table table) {
        // A location can be reused after a Hadoop table is dropped and recreated.
        return publishedMetadata(table)
                .filter(metadata -> metadata.uuid() != null && !DorisRESTSessionCatalog.hasLiveSnapshotHistory(
                        sourceOperations(((BaseTable) table).operations())))
                .map(metadata -> metadata.uuid() + ":" + metadata.metadataFileLocation());
    }

    private static TableOperations sourceOperations(TableOperations operations) {
        if (operations instanceof IcebergSnapshotTableOperations) {
            return sourceOperations(((IcebergSnapshotTableOperations) operations).delegate);
        }
        if (operations instanceof IcebergAuthenticatedTableOperations) {
            return sourceOperations(((IcebergAuthenticatedTableOperations) operations).delegate());
        }
        return operations;
    }

    static Table v4ReadTable(Table table) {
        if (!(table instanceof BaseTable)) {
            return table;
        }
        BaseTable base = (BaseTable) table;
        TableOperations operations = base.operations();
        TableMetadata metadata = operations.current();
        // Cache-bypass and authentication decorators must retain the already frozen resolver beneath them.
        if (metadata.formatVersion() < 4 || IcebergV4FileIO.find(table.io()) != null) {
            return table;
        }
        // Freeze the location with its metadata generation, including credential-dependent uncached tables.
        return new BaseTable(new IcebergSnapshotTableOperations(operations, metadata,
                new IcebergV4FileIO(table.io(), metadata.location(), metadata)),
                table.name(), base.reporter(), base.labels());
    }

    static IcebergFileEncryption fileEncryption(Table table, ContentFile<?> file,
            Supplier<IcebergFileEncryption> loader) {
        Table base = table instanceof BaseMetadataTable ? ((BaseMetadataTable) table).table() : table;
        TableOperations operations = base instanceof HasTableOperations
                ? ((HasTableOperations) base).operations() : null;
        while (operations instanceof IcebergAuthenticatedTableOperations) {
            operations = ((IcebergAuthenticatedTableOperations) operations).delegate();
        }
        if (!(operations instanceof IcebergSnapshotTableOperations)) {
            return loader.get();
        }
        // Frozen operations belong to this statement. A bounded cache avoids reauthorizing the same
        // independent delete key once per data file without retaining an entire lazy scan's key maps.
        return ((IcebergSnapshotTableOperations) operations).fileKeys().get(new FileKeyIdentity(
                file.location(), file.fileSizeInBytes(), ByteBuffer.wrap(ByteBuffers.toByteArray(file.keyMetadata()))),
                ignored -> loader.get());
    }

    private synchronized Cache<FileKeyIdentity, IcebergFileEncryption> fileKeys() {
        if (fileKeys == null) {
            fileKeys = Caffeine.newBuilder().maximumWeight(4L << 20)
                    .weigher((FileKeyIdentity identity, IcebergFileEncryption value) ->
                            value.cacheWeight() + identity.metadata.remaining() + identity.location.length() * 2)
                    .build();
        }
        return fileKeys;
    }

    private static final class FileKeyIdentity {
        private final String location;
        private final long length;
        private final ByteBuffer metadata;

        private FileKeyIdentity(String location, long length, ByteBuffer metadata) {
            this.location = location;
            this.length = length;
            this.metadata = metadata;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof FileKeyIdentity)) {
                return false;
            }
            FileKeyIdentity key = (FileKeyIdentity) other;
            return length == key.length && location.equals(key.location) && metadata.equals(key.metadata);
        }

        @Override
        public int hashCode() {
            return Objects.hash(location, length, metadata);
        }
    }

    @Override
    public TableMetadata current() {
        return metadata;
    }

    @Override
    public TableMetadata refresh() {
        // A statement's bound slots and later metadata rows must keep the same generation even if
        // a writable BaseTable sharing the catalog cache refreshes its own operations concurrently.
        return metadata;
    }

    @Override
    public void commit(TableMetadata base, TableMetadata updated) {
        throw new UnsupportedOperationException("Statement snapshot table is read-only");
    }

    @Override
    public FileIO io() {
        FileIO io = readIO != null ? readIO : delegate.io();
        // SDK byte caches hold decrypted manifests, including plaintext file-key metadata. The read view
        // must not leave those bytes in the catalog IO after its encrypted statement has ended.
        return IcebergEncryptionRead.hasEncryptionMetadata(metadata)
                ? new IcebergScanFileIO(io, () -> { }) : io;
    }

    @Override
    public EncryptionManager encryption() {
        return delegate.encryption();
    }

    @Override
    public String metadataFileLocation(String fileName) {
        return delegate.metadataFileLocation(fileName);
    }

    @Override
    public LocationProvider locationProvider() {
        return delegate.locationProvider();
    }
}
