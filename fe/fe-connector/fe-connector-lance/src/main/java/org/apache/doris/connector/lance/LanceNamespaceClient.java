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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.filesystem.properties.StorageProperties;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.Ticker;
import org.apache.commons.lang3.StringUtils;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.NamespaceNotFoundException;
import org.lance.namespace.errors.TableAlreadyExistsException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.errors.TableVersionNotFoundException;
import org.lance.namespace.model.AddColumnsEntry;
import org.lance.namespace.model.AlterColumnsEntry;
import org.lance.namespace.model.AlterTableAddColumnsRequest;
import org.lance.namespace.model.AlterTableAlterColumnsRequest;
import org.lance.namespace.model.AlterTableDropColumnsRequest;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.CreateTableRequest;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DescribeTableVersionRequest;
import org.lance.namespace.model.DescribeTableVersionResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTableVersionsRequest;
import org.lance.namespace.model.ListTableVersionsResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.RegisterTableRequest;
import org.lance.namespace.model.RenameTableRequest;
import org.lance.namespace.model.TableExistsRequest;
import org.lance.namespace.model.TableVersion;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Namespace requests and table access resolution. The catalog client owns the native resources and holds
 * a lease throughout each call to this client.
 *
 * <p>Every metadata read starts from the table's access: the dataset URI and the storage options the namespace
 * describes. Those rarely change, while describing costs a REST request or a directory listing per read, so a
 * described access is reused for {@code lance.table_access_cache_ttl_seconds}, counted from the describe: a hit
 * never extends it, and any REFRESH drops them all with the generation this client belongs to. A table whose
 * options carry vended credentials, or whose URI may carry credentials, is described on every read: the BE
 * cannot renew credentials during a scan of any length, and no fixed margin covers every query. So is a table
 * whose versions the namespace manages, whose version list each read asks the namespace for.
 */
final class LanceNamespaceClient {
    /** Joins the components of a nested namespace into one Doris database name. */
    private static final String DATABASE_NAMESPACE_DELIMITER = ".";
    private static final int PAGE_SIZE = 1000;
    private static final int TABLE_ACCESS_CACHE_MAX_ENTRIES = 10_000;

    private final LanceNamespace namespace;
    /** Whether to ask the namespace for each table's storage credentials, as a REST namespace can vend them. */
    private final boolean vendCredentials;
    private final String warehouse;
    private final Map<String, String> namespaceStorageOptions;
    private final String rootDatabase;
    private final List<String> parentNamespace;
    private final List<StorageProperties> storageProperties;
    /**
     * Serializes the namespace and table listings and table existence checks. Table describes do not take
     * it: the namespaces are safe to call concurrently (lance-jni calls them through a shared reference on
     * its multi-threaded runtime), and a stalled describe must not hold up every other table of the
     * catalog.
     */
    private final Object namespaceLock = new Object();
    private final long tableAccessTtlNanos;
    private final Ticker ticker;
    /** Lives as long as this client: a refresh retires the client with its generation. */
    private final Cache<List<String>, CachedTableAccess> tableAccessCache;

    /**
     * @param tableAccessTtlSeconds how long a described access is reused; 0 describes the table on every read
     * @param ticker the clock the TTL is measured with
     */
    LanceNamespaceClient(LanceNamespace namespace, boolean vendCredentials, String rootDatabase,
            List<String> parentNamespace, List<StorageProperties> storageProperties, long tableAccessTtlSeconds,
            Ticker ticker) {
        this(namespace, vendCredentials, rootDatabase, parentNamespace, storageProperties, tableAccessTtlSeconds,
                ticker, "", Collections.emptyMap());
    }

    LanceNamespaceClient(LanceNamespace namespace, boolean vendCredentials, String rootDatabase,
            List<String> parentNamespace, List<StorageProperties> storageProperties, long tableAccessTtlSeconds,
            Ticker ticker, String warehouse, Map<String, String> namespaceStorageOptions) {
        this.warehouse = warehouse;
        this.namespaceStorageOptions = namespaceStorageOptions;
        this.namespace = namespace;
        this.vendCredentials = vendCredentials;
        this.rootDatabase = rootDatabase;
        this.parentNamespace = Collections.unmodifiableList(new ArrayList<>(parentNamespace));
        this.storageProperties = Collections.unmodifiableList(new ArrayList<>(storageProperties));
        this.tableAccessTtlNanos = TimeUnit.SECONDS.toNanos(tableAccessTtlSeconds);
        this.ticker = ticker;
        this.tableAccessCache = newTableAccessCache();
    }

    Map<String, String> tableProperties(String dbName, String tableName) {
        // The namespace instance is shared with mutations and its directory implementation is mutable.
        synchronized (namespaceLock) {
            DescribeTableResponse response = namespace.describeTable(new DescribeTableRequest()
                    .id(buildTableId(dbName, tableName)).withTableUri(false).vendCredentials(false));
            // Namespace table properties are independent of storage options and vended credentials.
            return response.getProperties() == null ? Collections.emptyMap()
                    : new java.util.HashMap<>(response.getProperties());
        }
    }

    void createDatabase(String dbName, Map<String, String> properties) {
        synchronized (namespaceLock) {
            namespace.createNamespace(new CreateNamespaceRequest().id(buildNamespaceId(dbName))
                    .mode("Create").properties(properties));
        }
    }

    void dropDatabase(String dbName, boolean ifExists, boolean force) {
        synchronized (namespaceLock) {
            namespace.dropNamespace(new DropNamespaceRequest().id(buildNamespaceId(dbName))
                    .mode(ifExists ? "Skip" : "Fail").behavior(force ? "Cascade" : "Restrict"));
        }
    }

    void createTable(String dbName, String tableName, Map<String, String> properties, byte[] arrowStream) {
        synchronized (namespaceLock) {
            namespace.createTable(new CreateTableRequest().id(buildTableId(dbName, tableName)).mode("Create")
                    .properties(properties).storageOptions(namespaceStorageOptions), arrowStream);
        }
    }

    void dropTable(String dbName, String tableName) {
        executeTableMutation(dbName, tableName,
                () -> namespace.dropTable(new DropTableRequest().id(buildTableId(dbName, tableName))));
    }

    void renameTable(String dbName, String oldName, String newName) {
        synchronized (namespaceLock) {
            namespace.renameTable(new RenameTableRequest().id(buildTableId(dbName, oldName)).newTableName(newName));
        }
    }

    void addColumns(String dbName, String tableName, List<AddColumnsEntry> columns) {
        executeTableMutation(dbName, tableName, () -> namespace.alterTableAddColumns(
                new AlterTableAddColumnsRequest().id(buildTableId(dbName, tableName)).newColumns(columns)));
    }

    void alterColumns(String dbName, String tableName, List<AlterColumnsEntry> columns) {
        executeTableMutation(dbName, tableName, () -> namespace.alterTableAlterColumns(
                new AlterTableAlterColumnsRequest().id(buildTableId(dbName, tableName)).alterations(columns)));
    }

    void dropColumns(String dbName, String tableName, List<String> columns) {
        executeTableMutation(dbName, tableName, () -> namespace.alterTableDropColumns(
                new AlterTableDropColumnsRequest().id(buildTableId(dbName, tableName)).columns(columns)));
    }

    private void executeTableMutation(String dbName, String tableName, Runnable mutation) {
        List<String> namespaceId = buildNamespaceId(dbName);
        List<String> tableId = buildTableId(dbName, tableName);
        synchronized (namespaceLock) {
            try {
                mutation.run();
                return;
            } catch (TableNotFoundException original) {
                // A directory listing discovers root datasets before the manifest registers them. Mutation
                // APIs require registration; a missing nested/REST table must never be registered implicitly.
                if (vendCredentials || !namespaceId.isEmpty()) {
                    throw original;
                }
                try {
                    namespace.tableExists(new TableExistsRequest().id(tableId));
                } catch (TableNotFoundException | NamespaceNotFoundException missing) {
                    throw original;
                }
                String relativeLocation = tableName + ".lance";
                try {
                    namespace.registerTable(new RegisterTableRequest().id(tableId)
                            .location(relativeLocation).mode("Create"));
                } catch (TableAlreadyExistsException concurrent) {
                    String expected = warehouseTableLocation(relativeLocation);
                    String location = namespace.describeTable(new DescribeTableRequest().id(tableId)
                            .withTableUri(true).vendCredentials(vendCredentials)).getLocation();
                    String actual = location != null && location.startsWith("/")
                            ? Paths.get(location).toUri().toString() : location;
                    // A concurrent registration must still identify the dataset we discovered, rather
                    // than redirecting a DROP or ALTER to an unrelated table.
                    if (!LanceManifestPaths.normalizedLocation(expected)
                            .equals(LanceManifestPaths.normalizedLocation(actual))) {
                        throw new DorisConnectorException("Concurrent Lance registration changed table location");
                    }
                }
                mutation.run();
            }
        }
    }

    private String warehouseTableLocation(String relativeLocation) {
        if (StringUtils.isBlank(warehouse)) {
            throw new DorisConnectorException("Cannot verify Lance registration without a warehouse");
        }
        try {
            String root = warehouse.startsWith("/") ? Paths.get(warehouse).toUri().toString() : warehouse;
            String path = new URI(null, null, "/" + relativeLocation, null).getRawPath().substring(1);
            return StringUtils.appendIfMissing(root, "/") + path;
        } catch (URISyntaxException e) {
            throw new DorisConnectorException("Invalid Lance warehouse URI", e);
        }
    }

    List<String> listDatabaseNames() {
        // The configured root database represents the empty relative Lance namespace.
        LinkedHashSet<String> databases = new LinkedHashSet<>();
        databases.add(rootDatabase);

        // Breadth-first traversal starts at the catalog's configured parent namespace.
        // Queue entries remain relative so they can be exposed as Doris database names.
        Queue<List<String>> queue = new ArrayDeque<>();
        queue.add(Collections.emptyList());
        Set<List<String>> visited = new HashSet<>();
        while (!queue.isEmpty()) {
            List<String> relativeParent = queue.remove();
            if (!visited.add(relativeParent)) {
                continue;
            }

            // The Lance API expects a full namespace, including the configured parent.
            List<String> fullParentNamespace = buildFullNamespace(relativeParent);
            for (String child : listChildNamespaces(fullParentNamespace)) {
                List<String> relativeChild = new ArrayList<>(relativeParent);
                relativeChild.add(child);

                // Doris exposes each hierarchical relative namespace as one flat database name.
                databases.add(LanceNamespaceName.namespaceToDorisDatabaseName(
                        relativeChild, DATABASE_NAMESPACE_DELIMITER, rootDatabase));

                // Visit this child later to discover namespaces nested below it.
                queue.add(relativeChild);
            }
        }
        return new ArrayList<>(databases);
    }

    /**
     * Lists all direct child namespace names under the given full Lance namespace.
     *
     * <p>Each request asks for at most {@link #PAGE_SIZE} children. If Lance returns a page token, this
     * method keeps requesting subsequent pages until all children are collected.
     */
    private List<String> listChildNamespaces(List<String> namespaceId) {
        List<String> result = new ArrayList<>();
        String pageToken = null;
        Set<String> consumedTokens = new HashSet<>();
        do {
            ListNamespacesRequest request = new ListNamespacesRequest().id(namespaceId).limit(PAGE_SIZE);
            if (pageToken != null) {
                request.pageToken(pageToken);
            }
            ListNamespacesResponse response;
            synchronized (namespaceLock) {
                response = namespace.listNamespaces(request);
            }
            if (response.getNamespaces() != null) {
                result.addAll(response.getNamespaces());
            }
            pageToken = response.getPageToken();
            if (StringUtils.isNotEmpty(pageToken) && !consumedTokens.add(pageToken)) {
                throw new IllegalStateException("Lance namespace repeated a pagination token");
            }
        } while (StringUtils.isNotEmpty(pageToken));
        return result;
    }

    List<String> listTableNames(String dbName) {
        List<String> namespaceId = buildNamespaceId(dbName);
        List<String> result = new ArrayList<>();
        String pageToken = null;
        Set<String> consumedTokens = new HashSet<>();
        do {
            ListTablesRequest request = new ListTablesRequest().id(namespaceId).limit(PAGE_SIZE);
            if (pageToken != null) {
                request.pageToken(pageToken);
            }
            ListTablesResponse response;
            synchronized (namespaceLock) {
                response = namespace.listTables(request);
            }
            if (response.getTables() != null) {
                result.addAll(response.getTables());
            }
            pageToken = response.getPageToken();
            if (StringUtils.isNotEmpty(pageToken) && !consumedTokens.add(pageToken)) {
                throw new IllegalStateException("Lance namespace repeated a pagination token");
            }
        } while (StringUtils.isNotEmpty(pageToken));
        return result;
    }

    /**
     * Whether the namespace holds the table. Only a namespace that says so is a "no": a failed request
     * propagates, because a table reported missing over an authentication or transport failure would be
     * dropped from the engine's name cache.
     */
    boolean tableExists(String dbName, String tblName) {
        List<String> tableId = buildTableId(dbName, tblName);
        TableExistsRequest request = new TableExistsRequest().id(tableId);
        try {
            synchronized (namespaceLock) {
                namespace.tableExists(request);
            }
            return true;
        } catch (TableNotFoundException | NamespaceNotFoundException e) {
            return false;
        }
    }

    /**
     * The URI and options both the FE and the BE open the table with: a cached access while its TTL lasts,
     * otherwise a new describe. Concurrent misses of one table share one describe; a failed describe is not
     * cached.
     */
    LanceTableAccess resolveTableAccess(String dbName, String tableName) {
        List<String> tableId = Collections.unmodifiableList(buildTableId(dbName, tableName));
        if (tableAccessTtlNanos == 0) {
            return describeTableAccess(tableId, dbName, tableName).access;
        }
        // A hit takes neither the namespace lock nor any filesystem or REST I/O.
        return tableAccessCache.get(tableId, id -> describeTableAccess(id, dbName, tableName)).access;
    }

    /** Resolves the current registration without using or populating the URI cache. */
    LanceTableAccess resolveTableAccessUncached(String dbName, String tableName) {
        return describeTableAccess(buildTableId(dbName, tableName), dbName, tableName).access;
    }

    private CachedTableAccess describeTableAccess(List<String> tableId, String dbName, String tableName) {
        DescribeTableResponse table = namespace.describeTable(
                new DescribeTableRequest().id(tableId).withTableUri(true).vendCredentials(vendCredentials));
        if (Boolean.TRUE.equals(table.getIsOnlyDeclared())) {
            throw new DorisConnectorException("Lance table is declared in the namespace but has no data yet");
        }
        String datasetUri = StringUtils.firstNonBlank(table.getTableUri(), table.getLocation());
        if (datasetUri == null) {
            throw new DorisConnectorException("Lance namespace returned no table URI for " + tableId);
        }
        // One option map serves both readers: the FE opens the dataset through the Lance Java SDK and the
        // BE through lance-c, so neither can end up with credentials the other lacks. The dataset URL picks
        // the option vocabulary, the same way Lance picks a provider from it.
        Map<String, String> vendedOptions = table.getStorageOptions();
        Map<String, String> storageOptions =
                LanceStorageOptions.fromDorisAndVendedStorageOptions(datasetUri, storageProperties, vendedOptions);
        boolean vended = vendedOptions != null && !vendedOptions.isEmpty();
        if (!Boolean.TRUE.equals(table.getManagedVersioning())) {
            LanceTableAccess access = new LanceTableAccess(datasetUri, storageOptions, vended);
            return new CachedTableAccess(access, cacheTtlNanos(access));
        }
        // The namespace decides which versions exist; the FE and the BE both read one of them by URI, which is
        // all lance-c supports. The manifest paths the namespace records are object-store paths under
        // `location`, so `table_uri` must name the same place; it may add a query, such as presigned
        // credentials, which Doris then opens it with.
        if (StringUtils.isBlank(table.getLocation())) {
            throw new DorisConnectorException("Lance namespace returned no location for managed table " + tableId);
        }
        // An s3+ddb URI commits through DynamoDB, whose handler records and finalizes versions itself, even on
        // read; the namespace already decides the versions of a managed table.
        if (StringUtils.startsWithIgnoreCase(datasetUri, "s3+ddb:")) {
            throw new DorisConnectorException("Lance namespace returned an s3+ddb URI for managed table " + tableId
                    + ", whose versions the namespace manages");
        }
        // Lance opens a URI by its path and drops a fragment, so a branch directory joined after one would stay on
        // the table root, and the branch would be read from the main chain.
        if (datasetUri.indexOf('#') >= 0) {
            throw new DorisConnectorException("Lance managed table URI must not contain a fragment: " + tableId);
        }
        if (StringUtils.isNotBlank(table.getTableUri())
                && !withoutQuery(table.getTableUri()).equals(withoutQuery(table.getLocation()))) {
            throw new DorisConnectorException("Lance namespace returned a table_uri that differs from location for"
                    + " managed table " + tableId);
        }
        // Not cached: the version list the read asks for next is the namespace's current one, and must be
        // checked against the location the namespace reports now, not against one it reported before moving
        // the table.
        return new CachedTableAccess(LanceTableAccess.managedByNamespace(datasetUri, storageOptions, vended,
                tableId), 0);
    }

    /** A location without its query and trailing slash. */
    private static String withoutQuery(String uri) {
        return StringUtils.removeEnd(StringUtils.substringBefore(uri, "?"), "/");
    }

    /**
     * Every version the namespace records for a managed chain. No page size is requested: Lance's Directory
     * namespace applies a limit without returning a page token, which would silently truncate the history, while
     * a namespace that pages on its own still returns one.
     */
    List<TableVersion> listManagedVersions(LanceTableAccess access, Optional<String> branch) {
        List<TableVersion> result = new ArrayList<>();
        String pageToken = null;
        Set<String> consumedTokens = new HashSet<>();
        do {
            ListTableVersionsRequest request = new ListTableVersionsRequest().id(access.getNamespaceTableId());
            branch.ifPresent(request::branch);
            if (pageToken != null) {
                request.pageToken(pageToken);
            }
            ListTableVersionsResponse response = namespace.listTableVersions(request);
            if (response.getVersions() != null) {
                result.addAll(response.getVersions());
            }
            pageToken = nextPageToken(response.getPageToken(), consumedTokens);
        } while (pageToken != null);
        return result;
    }

    /**
     * The newest version the namespace records for a managed chain, asked for the way the Lance SDK asks when it
     * opens the latest version: newest first, one entry. Empty when the chain records no version.
     */
    Optional<TableVersion> latestManagedVersion(LanceTableAccess access, Optional<String> branch) {
        String pageToken = null;
        Set<String> consumedTokens = new HashSet<>();
        do {
            ListTableVersionsRequest request = new ListTableVersionsRequest().id(access.getNamespaceTableId())
                    .descending(true).limit(1);
            branch.ifPresent(request::branch);
            if (pageToken != null) {
                request.pageToken(pageToken);
            }
            ListTableVersionsResponse response = namespace.listTableVersions(request);
            // The maximum rather than the first entry, in case a namespace ignores the limit. A limit is an
            // upper bound, so a page may be empty and the version on a later one.
            Optional<TableVersion> newest = response.getVersions() == null ? Optional.empty()
                    : response.getVersions().stream().filter(version -> version.getVersion() != null)
                            .max(Comparator.comparingLong(TableVersion::getVersion));
            if (newest.isPresent()) {
                return newest;
            }
            pageToken = nextPageToken(response.getPageToken(), consumedTokens);
        } while (pageToken != null);
        return Optional.empty();
    }

    /**
     * What the namespace records for one version of a managed chain.
     *
     * @throws TableVersionNotFoundException if the namespace does not record it
     */
    TableVersion describeManagedVersion(LanceTableAccess access, Optional<String> branch, long version) {
        DescribeTableVersionRequest request = new DescribeTableVersionRequest().id(access.getNamespaceTableId())
                .version(version);
        branch.ifPresent(request::branch);
        DescribeTableVersionResponse response = namespace.describeTableVersion(request);
        if (response.getVersion() == null || !Long.valueOf(version).equals(response.getVersion().getVersion())) {
            throw new DorisConnectorException("Lance namespace described another version than " + version
                    + " of table " + access.getNamespaceTableId());
        }
        return response.getVersion();
    }

    /** The next page's token; null after the last page. A token returned twice would page forever. */
    private static String nextPageToken(String pageToken, Set<String> consumedTokens) {
        if (StringUtils.isEmpty(pageToken)) {
            return null;
        }
        if (!consumedTokens.add(pageToken)) {
            throw new DorisConnectorException("Lance namespace repeated a pagination token");
        }
        return pageToken;
    }

    /** How long a described access may be reused: 0 when it may carry credentials. */
    private long cacheTtlNanos(LanceTableAccess access) {
        // The BE cannot renew credentials during a scan. A fixed expiry margin cannot cover arbitrary query
        // durations, so vended options are described again for every read, even with a reported deadline.
        if (access.hasVendedOptions()) {
            return 0;
        }
        try {
            URI uri = new URI(access.getDatasetUri().trim());
            // Presigned or SAS credentials may live in the URI even when the storage options are empty. A
            // registry-based authority holds user info that URI.getRawUserInfo() does not report.
            if (uri.isOpaque() || uri.getRawUserInfo() != null || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || (uri.getRawAuthority() != null && uri.getRawAuthority().contains("@"))) {
                return 0;
            }
            return tableAccessTtlNanos;
        } catch (URISyntaxException e) {
            // A locator that cannot be classified stays usable, but is not assumed credential-free.
            return 0;
        }
    }

    private Cache<List<String>, CachedTableAccess> newTableAccessCache() {
        return Caffeine.newBuilder().maximumSize(TABLE_ACCESS_CACHE_MAX_ENTRIES).ticker(ticker)
                .expireAfter(new Expiry<List<String>, CachedTableAccess>() {
                    @Override
                    public long expireAfterCreate(List<String> key, CachedTableAccess value, long currentTime) {
                        return value.ttlNanos;
                    }

                    @Override
                    public long expireAfterUpdate(List<String> key, CachedTableAccess value, long currentTime,
                            long currentDuration) {
                        return value.ttlNanos;
                    }

                    @Override
                    public long expireAfterRead(List<String> key, CachedTableAccess value, long currentTime,
                            long currentDuration) {
                        return currentDuration;
                    }
                }).build();
    }

    /** A described access and how long it may be reused; a TTL of 0 expires it at once. */
    private static final class CachedTableAccess {
        private final LanceTableAccess access;
        private final long ttlNanos;

        private CachedTableAccess(LanceTableAccess access, long ttlNanos) {
            this.access = access;
            this.ttlNanos = ttlNanos;
        }
    }

    private List<String> buildNamespaceId(String dbName) {
        List<String> relativeNamespace;
        try {
            relativeNamespace = LanceNamespaceName.dorisDatabaseNameToNamespace(
                    dbName, DATABASE_NAMESPACE_DELIMITER, rootDatabase);
        } catch (IllegalArgumentException e) {
            throw new DorisConnectorException(e.getMessage(), e);
        }
        return buildFullNamespace(relativeNamespace);
    }

    private List<String> buildTableId(String dbName, String tableName) {
        List<String> tableId = buildNamespaceId(dbName);
        tableId.add(tableName);
        return tableId;
    }

    /**
     * Prepends the configured parent namespace to a namespace relative to this catalog.
     *
     * <p>For example, if {@code parentNamespace} is {@code [company, analytics]} and
     * {@code relativeNamespace} is {@code [sales, daily]}, this method returns
     * {@code [company, analytics, sales, daily]}. The returned list is a new mutable list;
     * neither input list is modified.
     */
    private List<String> buildFullNamespace(List<String> relativeNamespace) {
        List<String> result = new ArrayList<>(parentNamespace.size() + relativeNamespace.size());
        result.addAll(parentNamespace);
        result.addAll(relativeNamespace);
        return result;
    }
}
