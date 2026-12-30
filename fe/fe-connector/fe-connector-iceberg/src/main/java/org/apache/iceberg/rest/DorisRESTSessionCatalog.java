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

package org.apache.iceberg.rest;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DorisReadTableMetadata;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;

import org.apache.doris.connector.iceberg.IcebergRestEncryptionFileIO;
import org.apache.doris.connector.iceberg.IcebergVendedCredentials;

import java.lang.ref.WeakReference;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Adds renewable S3 and GCS credentials and encrypted metadata reads to the pinned SDK's REST operations.
 * The protected factory returns package-private RESTTableOperations, so it must be overridden here.
 */
public final class DorisRESTSessionCatalog extends RESTSessionCatalog {
    private final Function<RESTSessionCatalog, FileIO> catalogFileIO;
    private final IcebergVendedCredentials vendedCredentials;

    // newTableOps has the table client but no session ID or identifier. Capture the exact SDK
    // cache entry selected by this synchronous load, including the base table of a metadata scan.
    private final ThreadLocal<Runnable> invalidateResponse = new ThreadLocal<>();

    public DorisRESTSessionCatalog(Function<Map<String, String>, RESTClient> clientBuilder,
            Function<RESTSessionCatalog, FileIO> catalogFileIO, IcebergVendedCredentials vendedCredentials) {
        this(new AtomicReference<>(), clientBuilder, catalogFileIO, vendedCredentials);
    }

    private DorisRESTSessionCatalog(AtomicReference<DorisRESTSessionCatalog> self,
            Function<Map<String, String>, RESTClient> clientBuilder,
            Function<RESTSessionCatalog, FileIO> catalogFileIO, IcebergVendedCredentials vendedCredentials) {
        super(vendedCredentials == null ? clientBuilder
                : config -> wrapClient(clientBuilder.apply(config), self, vendedCredentials), null);
        self.set(this);
        this.catalogFileIO = catalogFileIO;
        this.vendedCredentials = vendedCredentials;
    }

    private static RESTClient wrapClient(RESTClient delegate, AtomicReference<DorisRESTSessionCatalog> self,
            IcebergVendedCredentials vendedCredentials) {
        return (RESTClient) Proxy.newProxyInstance(
                RESTClient.class.getClassLoader(),
                new Class<?>[] {RESTClient.class},
                (proxy, method, args) -> {
                    try {
                        Object result = method.invoke(delegate, args);
                        if ("withAuthSession".equals(method.getName()) && result instanceof RESTClient) {
                            return wrapClient((RESTClient) result, self, vendedCredentials);
                        }
                        if (result instanceof LoadTableResponse) {
                            DorisRESTSessionCatalog catalog = self.get();
                            vendedCredentials.validateLoadTableResponse(
                                    catalog != null ? catalog.properties() : Map.of(), (LoadTableResponse) result);
                        }
                        return result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Override
    protected RESTTableCache createTableCache(Map<String, String> props) {
        if (vendedCredentials == null) {
            return super.createTableCache(props);
        }
        return new RESTTableCache(props) {
            @Override
            public void put(String sessionId, TableIdentifier id, Supplier<BaseTable> supplier, String eTag) {
                SessionIdTableId key = SessionIdTableId.of(sessionId, id);
                TableWithETag entry = TableWithETag.of(supplier, eTag);
                cache().put(key, entry);
                track(key, entry);
            }

            @Override
            public TableWithETag getIfPresent(String sessionId, TableIdentifier id) {
                TableWithETag entry = super.getIfPresent(sessionId, id);
                if (entry != null) {
                    track(SessionIdTableId.of(sessionId, id), entry);
                } else {
                    invalidateResponse.remove();
                }
                return entry;
            }

            private void track(SessionIdTableId key, TableWithETag entry) {
                // A late 401 must never evict a newer 200 response for the same table.
                // The FileIO tracker can outlive the SDK entry. Do not retain its metadata supplier.
                WeakReference<TableWithETag> selected = new WeakReference<>(entry);
                invalidateResponse.set(() -> {
                    TableWithETag rejected = selected.get();
                    if (rejected != null) {
                        cache().asMap().remove(key, rejected);
                    }
                });
            }
        };
    }

    @Override
    public Table loadTable(SessionContext context, TableIdentifier id, LoadContext loadContext) {
        try {
            return super.loadTable(context, id, loadContext);
        } finally {
            invalidateResponse.remove();
        }
    }

    @Override
    protected RESTTableOperations newTableOps(RESTClient client, String path,
            Supplier<Map<String, String>> readHeaders, Supplier<Map<String, String>> mutationHeaders,
            FileIO io, TableMetadata metadata, Set<Endpoint> endpoints, Map<String, String> readQueryParams) {
        boolean encrypted = metadata.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
                || !metadata.encryptionKeys().isEmpty();
        FileIO shared = encrypted || vendedCredentials != null ? catalogFileIO.apply(this) : null;
        if (vendedCredentials != null && shared != null && io != shared) {
            // Keep the table's SDK auth session and encoded resource path, including the catalog prefix.
            String credentialsPath = path + "/credentials";
            Runnable invalidate = invalidateResponse.get();
            io = vendedCredentials.wrap(io, properties(), metadata, credentialsPath,
                    endpoints.contains(Endpoint.V1_TABLE_CREDENTIALS), () -> {
                        try {
                            return client.get(credentialsPath, readQueryParams, LoadCredentialsResponse.class,
                                    readHeaders, ErrorHandlers.tableErrorHandler()).credentials();
                        } catch (NotAuthorizedException e) {
                            // A 304 would recreate this same rejected table client on the next statement.
                            if (invalidate != null) {
                                invalidate.run();
                            }
                            throw e;
                        }
                    });
        }
        if (!encrypted) {
            return super.newTableOps(client, path, readHeaders, mutationHeaders, io, metadata,
                    endpoints, readQueryParams);
        }
        Objects.requireNonNull(shared, "REST catalog FileIO ownership");
        // SDK 304 suppliers share snapshots whose manifest descriptors retain decrypted keys across statements.
        TableMetadata privateMetadata = metadata.formatVersion() == 3
                ? DorisReadTableMetadata.copy(metadata) : metadata;
        return new EncryptedTableOperations(client, path, readHeaders, mutationHeaders, io,
                privateMetadata, endpoints, readQueryParams, io != shared);
    }

    private static final class EncryptedTableOperations extends RESTTableOperations {
        private final AtomicReference<TableMetadata> readMetadata;
        private final IcebergRestEncryptionFileIO encryptedIO;

        private EncryptedTableOperations(RESTClient client, String path,
                Supplier<Map<String, String>> readHeaders, Supplier<Map<String, String>> mutationHeaders,
                FileIO io, TableMetadata metadata, Set<Endpoint> endpoints, Map<String, String> readQueryParams,
                boolean ownsIO) {
            super(client, path, readHeaders, mutationHeaders, io, metadata, endpoints, readQueryParams);
            // The SDK's FileIOTracker has weak operation keys and strong FileIO values. Sharing only a metadata
            // holder, rather than passing this::current into the FileIO, keeps that tracker from retaining the key.
            readMetadata = new AtomicReference<>(metadata);
            encryptedIO = new IcebergRestEncryptionFileIO(io, readMetadata, ownsIO);
        }

        @Override
        public TableMetadata refresh() {
            TableMetadata refreshed = super.refresh();
            readMetadata.set(refreshed);
            return refreshed;
        }

        @Override
        public FileIO io() {
            return encryptedIO;
        }

        @Override
        public EncryptionManager encryption() {
            return encryptedIO.encryptionManager();
        }

        @Override
        public TableOperations temp(TableMetadata uncommittedMetadata) {
            // Enforce read-only semantics at transaction creation, before a caller can stage
            // mutable metadata or initialize the table's KMS client for a write.
            throw new UnsupportedOperationException("Encrypted Iceberg REST tables are read-only in Doris");
        }

        @Override
        public void commit(TableMetadata base, TableMetadata updated) {
            throw new UnsupportedOperationException("Encrypted Iceberg REST tables are read-only in Doris");
        }
    }
}
