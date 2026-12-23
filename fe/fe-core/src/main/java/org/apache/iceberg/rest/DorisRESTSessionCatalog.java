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
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;

import org.apache.doris.datasource.iceberg.IcebergVendedCredentials;

import java.lang.ref.WeakReference;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Adds renewable S3 credentials to the pinned SDK's REST operations.
 * The protected factory returns package-private RESTTableOperations, so it must be overridden here.
 */
public final class DorisRESTSessionCatalog extends RESTSessionCatalog {
    private final IcebergVendedCredentials vendedCredentials;

    // newTableOps has the table client but no session ID or identifier. Capture the exact SDK
    // cache entry selected by this synchronous load, including the base table of a metadata scan.
    private final ThreadLocal<Runnable> invalidateResponse = new ThreadLocal<>();

    public DorisRESTSessionCatalog(Function<Map<String, String>, RESTClient> clientBuilder,
            BiFunction<SessionContext, Map<String, String>, FileIO> ioBuilder,
            IcebergVendedCredentials vendedCredentials) {
        super(clientBuilder, ioBuilder);
        this.vendedCredentials = vendedCredentials;
    }

    @Override
    protected RESTTableCache createTableCache(Map<String, String> props) {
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
    public Table loadTable(SessionContext context, TableIdentifier id) {
        try {
            return super.loadTable(context, id);
        } finally {
            invalidateResponse.remove();
        }
    }

    @Override
    protected RESTTableOperations newTableOps(RESTClient client, String path,
            Supplier<Map<String, String>> readHeaders, Supplier<Map<String, String>> mutationHeaders,
            FileIO io, TableMetadata metadata, Set<Endpoint> endpoints) {
        // Keep the table's SDK auth session and encoded resource path, including the catalog prefix.
        String credentialsPath = path + "/credentials";
        Runnable invalidate = invalidateResponse.get();
        io = vendedCredentials.wrap(io, properties(), metadata, credentialsPath,
                endpoints.contains(Endpoint.V1_TABLE_CREDENTIALS), () -> {
                    try {
                        return client.get(credentialsPath, Collections.emptyMap(), LoadCredentialsResponse.class,
                                readHeaders, ErrorHandlers.tableErrorHandler()).credentials();
                    } catch (NotAuthorizedException e) {
                        // A 304 would recreate this same rejected table client on the next statement.
                        if (invalidate != null) {
                            invalidate.run();
                        }
                        throw e;
                    }
                });
        return super.newTableOps(client, path, readHeaders, mutationHeaders, io, metadata, endpoints);
    }
}
