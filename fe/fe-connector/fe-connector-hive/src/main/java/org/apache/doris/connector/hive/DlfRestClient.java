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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsClientException;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorTableNotFoundException;
import org.apache.doris.connector.spi.DorisConnectorException;

import com.aliyun.auth.credentials.Credential;
import com.aliyun.auth.credentials.provider.StaticCredentialProvider;
import com.aliyun.core.http.HttpClient;
import com.aliyun.core.utils.Configuration;
import com.aliyun.httpcomponent.httpclient.ApacheAsyncHttpClientBuilder;
import com.aliyun.sdk.service.dlfnext20250310.AsyncClient;
import com.aliyun.sdk.service.dlfnext20250310.models.GetCatalogRequest;
import com.aliyun.sdk.service.dlfnext20250310.models.GetDatabaseRequest;
import com.aliyun.sdk.service.dlfnext20250310.models.GetTableRequest;
import com.aliyun.sdk.service.dlfnext20250310.models.ListDatabasesRequest;
import com.aliyun.sdk.service.dlfnext20250310.models.ListTablesRequest;
import com.aliyun.shaded.org.apache.hc.client5.http.impl.async.HttpAsyncClientBuilder;
import com.aliyun.shaded.org.apache.hc.core5.reactor.IOReactorConfig;
import darabonba.core.client.ClientOverrideConfiguration;
import darabonba.core.exception.ClientException;
import darabonba.core.exception.ServerException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;
import java.util.function.Function;

/** DLFNext supplies names and table formats. The format plugins own schemas, partitions and scans. */
final class DlfRestClient implements HmsClient {
    private final AsyncClient client;
    private final String warehouse;
    private CompletableFuture<String> catalogId;

    DlfRestClient(DlfRestProperties properties) {
        this(properties, Duration.ofSeconds(30));
    }

    DlfRestClient(DlfRestProperties properties, Duration responseTimeout) {
        warehouse = properties.getWarehouse();
        Credential credential = Credential.builder().accessKeyId(properties.accessKey())
                .accessKeySecret(properties.secretKey()).securityToken(properties.token()).build();
        // The SDK otherwise creates one I/O thread per CPU per catalog and inherits host proxy settings.
        HttpClient http = new ApacheAsyncHttpClientBuilder(HttpAsyncClientBuilder.create()
                .setIOReactorConfig(IOReactorConfig.custom().setIoThreadCount(2).build()))
                .configuration(Configuration.NONE).connectionTimeout(Duration.ofSeconds(10))
                .build();
        try {
            client = AsyncClient.builder().region(properties.region()).httpClient(http)
                    .credentialsProvider(StaticCredentialProvider.create(credential))
                    // Each SDK request replaces the HTTP client defaults. A stalled GetCatalog
                    // would otherwise leave every later caller waiting on the same future.
                    .overrideConfiguration(ClientOverrideConfiguration.create()
                            .setResponseTimeout(responseTimeout)
                            .setProtocol(properties.endpoint().getScheme())
                            .setEndpointOverride(properties.endpoint().getAuthority()))
                    .build();
        } catch (RuntimeException | Error e) {
            http.close();
            throw e;
        }
    }

    // REST readers use the catalog name, but DLFNext needs its ID. Share the request, never
    // wait under the lock or let an interrupted caller cancel another statement's lookup.
    private String catalogId() {
        CompletableFuture<String> lookup;
        synchronized (this) {
            if (catalogId == null || catalogId.isCompletedExceptionally()) {
                catalogId = client.getCatalog(GetCatalogRequest.builder().catalog(warehouse).build())
                        .thenApply(response -> {
                            String id = response.getBody().getId();
                            if (id == null || id.isBlank()) {
                                throw new DorisConnectorException("DLF returned no catalog ID for " + warehouse);
                            }
                            return id;
                        });
            }
            lookup = catalogId.copy();
        }
        return await(lookup, "GetCatalog");
    }

    synchronized void invalidateCatalog() {
        catalogId = null;
    }

    @Override
    public List<String> listDatabases() {
        String id = catalogId();
        return listPages((token, names) -> {
            var page = await(client.listDatabases(ListDatabasesRequest.builder()
                    .catalogId(id).pageToken(token).build()), "ListDatabases").getBody();
            names.addAll(page.getDatabases());
            return page.getNextPageToken();
        });
    }

    @Override
    public HmsDatabaseInfo getDatabase(String dbName) {
        var db = await(client.getDatabase(GetDatabaseRequest.builder()
                .catalogId(catalogId()).database(dbName).build()), "GetDatabase",
                cause -> new HmsClientException("DLF GetDatabase returned 404", cause)).getBody();
        return new HmsDatabaseInfo(dbName, db.getLocation(), null, Map.of());
    }

    @Override
    public List<String> listTables(String dbName) {
        String id = catalogId();
        return listPages((token, names) -> {
            var page = await(client.listTables(ListTablesRequest.builder()
                    .catalogId(id).database(dbName).pageToken(token).build()), "ListTables").getBody();
            names.addAll(page.getTables());
            return page.getNextPageToken();
        });
    }

    private static List<String> listPages(BiFunction<String, List<String>, String> fetch) {
        List<String> names = new ArrayList<>();
        Set<String> tokens = new HashSet<>();
        String token = null;
        do {
            token = fetch.apply(token, names);
            if (!tokens.add(token)) {
                throw new DorisConnectorException("DLF returned a repeated page token");
            }
        } while (token != null && !token.isEmpty());
        return names;
    }

    @Override
    public Optional<HmsTableInfo> getTableIfExists(String dbName, String tableName) {
        try {
            return Optional.of(getTable(dbName, tableName));
        } catch (HmsClientException missing) {
            return Optional.empty();
        }
    }

    @Override
    public boolean tableExists(String dbName, String tableName) {
        return getTableIfExists(dbName, tableName).isPresent();
    }

    @Override
    public HmsTableInfo getTable(String dbName, String tableName) {
        var table = await(client.getTable(GetTableRequest.builder()
                .catalogId(catalogId()).database(dbName).table(tableName).build()), "GetTable",
                // Comment lookups need the typed cause to evict stale table names and IDs.
                cause -> new HmsClientException("DLF GetTable returned 404",
                        new ConnectorTableNotFoundException(dbName, tableName, cause))).getBody();
        // A PAIMON catalog may also contain ICEBERG tables. Only the table type selects a reader.
        String type = table.getType();
        if (!"PAIMON".equalsIgnoreCase(type) && !"ICEBERG".equalsIgnoreCase(type)) {
            throw new DorisConnectorException("Unsupported DLF REST table type " + type + " for "
                    + dbName + "." + tableName);
        }
        return HmsTableInfo.builder().dbName(dbName).tableName(tableName)
                .tableType("EXTERNAL_TABLE").parameters(Map.of("table_type", type)).build();
    }

    private static <T> T await(CompletableFuture<T> response, String operation) {
        return await(response, operation, null);
    }

    private static <T> T await(CompletableFuture<T> response, String operation,
            Function<Throwable, HmsClientException> notFound) {
        try {
            return response.get();
        } catch (InterruptedException e) {
            response.cancel(true);
            Thread.currentThread().interrupt();
            throw new DorisConnectorException("Interrupted during DLF " + operation, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            Integer status = cause instanceof ClientException ? ((ClientException) cause).getStatusCode() : null;
            if (cause instanceof ServerException) {
                status = ((ServerException) cause).getStatusCode();
            }
            // The Hive gateway treats HmsClientException as absence. Never hide a permission or transport error.
            if (Integer.valueOf(404).equals(status) && notFound != null) {
                throw notFound.apply(cause);
            }
            throw new DorisConnectorException("DLF " + operation + " failed"
                    + (status == null ? "" : " (HTTP " + status + ")"), cause);
        }
    }

    @Override
    public Map<String, String> getDefaultColumnValues(String dbName, String tableName) {
        return Map.of();
    }

    @Override
    public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
        throw new UnsupportedOperationException("DLF REST partitions belong to the table format connector");
    }

    @Override
    public List<HmsPartitionInfo> getPartitions(String dbName, String tableName, List<String> partNames) {
        throw new UnsupportedOperationException("DLF REST partitions belong to the table format connector");
    }

    @Override
    public HmsPartitionInfo getPartition(String dbName, String tableName, List<String> values) {
        throw new UnsupportedOperationException("DLF REST partitions belong to the table format connector");
    }

    @Override
    public void close() {
        client.close();
    }
}
