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

import org.apache.doris.connector.lance.LanceMetadataMetrics.Operation;
import org.apache.doris.connector.lance.LanceMetadataMetrics.Stage;
import org.apache.doris.connector.lance.LanceStatementScope.ZoneMapCache;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ColumnZoneMapStatistics;
import org.apache.doris.connector.lance.LanceZoneMapPruner.ZoneMapStatistics;
import org.apache.doris.connector.lance.LanceZoneMapStatisticsReader.ZoneMapIndexReadPlan;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.index.ConnectorIndex;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.filesystem.properties.StorageProperties;

import com.github.benmanes.caffeine.cache.Ticker;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.lance.BasePath;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.ReadOptions;
import org.lance.Ref;
import org.lance.Session;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.TableBranchNotFoundException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.errors.TableVersionNotFoundException;
import org.lance.namespace.model.AddColumnsEntry;
import org.lance.namespace.model.AlterColumnsEntry;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.TableVersion;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * One catalog's namespace access, snapshot reads and native resource lifetime.
 *
 * <p>The native resources form a generation: the namespace, the Arrow allocator the reads draw on, the Lance
 * {@link Session} every dataset FE opens shares, and the namespace client with its cache of described table
 * access. A generation is opened on first use, never while the connector is built: an FE replaying the edit log
 * builds every catalog, and loading the JNI library or reaching storage there could stop it from starting. Every
 * call runs on one generation from start to end, and pins the plugin's classloader as the thread context
 * classloader, because the engine does not pin it for metadata calls and lance-core resolves classes by name.
 *
 * <p>The Session caches the manifests and the fragment, file and index metadata of the versions FE reads, so a
 * later statement planning a version already read reads it from memory. {@link #refresh} (REFRESH CATALOG,
 * DATABASE or TABLE) retires the generation, and the next call opens a new one, whose cold Session reads afresh a
 * dataset replaced at the same URI. Closing retires it too and refuses new calls. A retired generation is released
 * by its last call in flight: the engine reclaims a replaced or dropped catalog's connector on a background thread
 * without waiting for its statements, and closing the namespace, the Session or the allocator under a running JNI
 * call is not safe.
 */
final class LanceCatalogClient implements AutoCloseable {

    private static final Logger LOG = LogManager.getLogger(LanceCatalogClient.class);
    /**
     * The capacities of each generation's Session, held in native memory outside the Arrow limit: manifests and
     * fragment and file metadata, and the index metadata that planning index segments reads. They belong to the
     * Session, not to each dataset opened with it.
     */
    static final long SESSION_METADATA_CACHE_BYTES = 64L * 1024 * 1024;
    static final long SESSION_INDEX_CACHE_BYTES = 128L * 1024 * 1024;
    private static final String TABLE_METADATA_FAILURE = "Failed to load Lance table metadata for ";
    private static final String INDEX_METADATA_FAILURE = "Failed to load Lance index metadata for ";
    /**
     * The metadata cache of a dataset opened with a Session of its own (see {@link #ownSessionOptions}). Planning
     * reads index metadata, not index pages, so such a dataset keeps no index cache.
     */
    private static final long OWN_SESSION_METADATA_CACHE_BYTES = 64L * 1024 * 1024;

    private final LanceCatalogProperties properties;
    private final Supplier<List<StorageProperties>> storageProperties;
    private final LongSupplier arrowMemoryLimitBytes;
    private final LongSupplier zoneMapPruningMaxBytes;
    private final ResourceFactory resources;
    private final Ticker ticker;
    /** The catalog's secrets to strip from provider errors: its REST credentials and credential headers. */
    private final List<String> catalogSecrets;

    /** The generation new calls run on; none before the first call and after a refresh. */
    private Generation current;
    private boolean closed;

    /**
     * @param storageProperties the catalog's storage keys bound by the engine; read on first use, like the
     *         memory limit, so that building the connector stays free of anything that can fail
     * @param arrowMemoryLimitBytes the Arrow memory each generation's metadata reads may use
     */
    LanceCatalogClient(LanceCatalogProperties properties, Supplier<List<StorageProperties>> storageProperties,
            LongSupplier arrowMemoryLimitBytes) {
        this(properties, storageProperties, arrowMemoryLimitBytes, new LanceResourceFactory(),
                Ticker.systemTicker());
    }

    LanceCatalogClient(LanceCatalogProperties properties, Supplier<List<StorageProperties>> storageProperties,
            LongSupplier arrowMemoryLimitBytes, LongSupplier zoneMapPruningMaxBytes) {
        this(properties, storageProperties, arrowMemoryLimitBytes, new LanceResourceFactory(),
                Ticker.systemTicker(), zoneMapPruningMaxBytes);
    }

    /**
     * @param resources where each generation's allocator, namespace and Session come from
     * @param ticker the clock of the table-access cache
     */
    LanceCatalogClient(LanceCatalogProperties properties, Supplier<List<StorageProperties>> storageProperties,
            LongSupplier arrowMemoryLimitBytes, ResourceFactory resources, Ticker ticker) {
        this(properties, storageProperties, arrowMemoryLimitBytes, resources, ticker,
                () -> LanceConf.DEFAULT_ZONEMAP_PRUNING_MAX_BYTES);
    }

    private LanceCatalogClient(LanceCatalogProperties properties, Supplier<List<StorageProperties>> storageProperties,
            LongSupplier arrowMemoryLimitBytes, ResourceFactory resources, Ticker ticker,
            LongSupplier zoneMapPruningMaxBytes) {
        this.properties = properties;
        this.storageProperties = storageProperties;
        this.arrowMemoryLimitBytes = arrowMemoryLimitBytes;
        this.zoneMapPruningMaxBytes = zoneMapPruningMaxBytes;
        this.resources = resources;
        this.ticker = ticker;
        this.catalogSecrets = properties.secretValues();
    }

    Map<String, String> tableProperties(String db, String table) {
        return call(generation -> generation.namespaceClient.tableProperties(db, table),
                "describe Lance table properties");
    }

    boolean isRootDatabase(String name) {
        return properties.getRootDatabase().equals(name);
    }

    void createDatabase(String name, Map<String, String> properties) {
        call(generation -> {
            generation.namespaceClient.createDatabase(name, properties);
            return null;
        }, "create Lance namespace");
    }

    void dropDatabase(String name, boolean ifExists, boolean force) {
        call(generation -> {
            generation.namespaceClient.dropDatabase(name, ifExists, force);
            return null;
        }, "drop Lance namespace");
    }

    void createTable(String db, String table, Schema schema, Map<String, String> properties) {
        call(generation -> {
            try (BufferAllocator allocator = generation.allocator.newChildAllocator("lance-create-table", 0,
                    generation.allocator.getLimit());
                    VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
                    ByteArrayOutputStream output = new ByteArrayOutputStream();
                    ArrowStreamWriter writer = new ArrowStreamWriter(root, null, output)) {
                writer.start();
                root.setRowCount(0);
                writer.writeBatch();
                writer.end();
                generation.namespaceClient.createTable(db, table, properties, output.toByteArray());
            }
            return null;
        }, "create Lance table");
    }

    void dropTable(String db, String table) {
        call(generation -> {
            generation.namespaceClient.dropTable(db, table);
            return null;
        }, "drop Lance table");
    }

    void renameTable(String db, String oldName, String newName) {
        call(generation -> {
            generation.namespaceClient.renameTable(db, oldName, newName);
            return null;
        }, "rename Lance table");
    }

    void addColumns(String db, String table, List<AddColumnsEntry> columns) {
        call(generation -> {
            generation.namespaceClient.addColumns(db, table, columns);
            return null;
        }, "add Lance columns");
    }

    void alterColumns(String db, String table, List<AlterColumnsEntry> columns) {
        call(generation -> {
            generation.namespaceClient.alterColumns(db, table, columns);
            return null;
        }, "alter Lance columns");
    }

    void dropColumns(String db, String table, List<String> columns) {
        call(generation -> {
            generation.namespaceClient.dropColumns(db, table, columns);
            return null;
        }, "drop Lance columns");
    }

    List<String> listDatabaseNames() {
        return call(generation -> generation.namespaceClient.listDatabaseNames(), "list Lance namespaces");
    }

    List<String> listTableNames(String dbName) {
        return call(generation -> generation.namespaceClient.listTableNames(dbName),
                "list the tables of Lance database " + dbName);
    }

    boolean tableExists(String dbName, String tableName) {
        return call(generation -> generation.namespaceClient.tableExists(dbName, tableName),
                "check Lance table " + dbName + "." + tableName);
    }

    /**
     * Lists one table and one child namespace under the catalog's parent namespace, which is what
     * {@code test_connection} asks of a Lance catalog: the namespace answers, with the configured
     * credentials.
     */
    void testConnection() {
        call(generation -> {
            List<String> parent = properties.getParentNamespace();
            generation.namespace.listTables(new ListTablesRequest().id(new ArrayList<>(parent)).limit(1));
            generation.namespace.listNamespaces(new ListNamespacesRequest().id(new ArrayList<>(parent)).limit(1));
            return null;
        }, "connect");
    }

    /**
     * Reads the planning metadata of the version of one table that {@code selector} selects. Every dataset is
     * read by its URI and a version, as the BE reads it.
     *
     * <p>The latest version of the main chain in storage is opened once as a handle, and the other selectors
     * are checkouts from it, except an explicit version on the main chain and a managed table's branch (below).
     * A tag is resolved first to the chain and version it points at, so a tag created on a branch selects that
     * branch.
     *
     * <p>For a managed table the namespace decides which versions exist. "Latest" is the newest version it
     * records, never the newest manifest in storage, and every version a read selects must be one it records,
     * at the manifest path Doris reads ({@link LanceManifestPaths}). A branch is read from its own directory, as
     * the BE reads it, so it does not depend on the main chain; the main handle only supplies tag files and the
     * manifest listing that FOR TIME AS OF on main takes commit times from.
     *
     * @param metrics the statement's totals of the table, which the read is timed into
     */
    LanceTableMetadata loadTableMetadata(String dbName, String tableName, LanceRefSelector selector,
            LanceMetadataMetrics metrics) {
        ReadState state = new ReadState(selector, dbName + "." + tableName);
        return readTable(dbName, tableName, state, metrics, (generation, readAllocator, timer) -> {
            OptionalLong direct = directMainVersion(generation, state, timer);
            if (state.access.isManagedVersioning() && state.branch.isPresent()) {
                return readManagedBranch(generation, readAllocator, state, timer);
            }
            if (direct.isPresent() || selector.isLatestMain()) {
                state.version = direct;
                try (Dataset dataset = openDataset(generation, readAllocator, state.access, direct, timer)) {
                    return readMetadata(dataset, state.access, timer);
                }
            }
            try (Dataset main = openDataset(generation, readAllocator, state.access, OptionalLong.empty(), timer)) {
                return readFromLatest(generation, main, state, timer);
            }
        });
    }

    /**
     * Reads the field ids and the user indexes of the version {@code metadata} holds, for planning ranges over
     * index segments. The dataset is opened with the access and at the version {@code metadata} was read with, as
     * the BE opens it, and the table is not described again: the namespace may have moved the table since, and
     * the index segments of another dataset would not cover the fragments of {@code metadata}.
     */
    LanceIndexMetadata loadIndexMetadata(String dbName, String tableName, LanceTableMetadata metadata,
            LanceMetadataMetrics metrics) {
        ReadState state = new ReadState(LanceRefSelector.version(metadata.getBranch(), metadata.getVersion()),
                dbName + "." + tableName);
        state.access = metadata.getAccess();
        state.version = OptionalLong.of(metadata.getVersion());
        // The version was selected on this branch already: a failure now is not a missing branch.
        state.branchExists = true;
        return readTable(state, metrics, (generation, readAllocator, timer) -> {
            try (Dataset dataset = openDataset(generation, readAllocator, state.access, state.version, timer)) {
                return LanceIndexMetadata.read(dataset, timer);
            }
        });
    }

    ZoneMapStatistics loadZoneMapStatistics(ConnectorSession session, LanceTableHandle handle,
            LanceTableMetadata metadata, LanceIndexMetadata indexMetadata, Set<String> pruningColumnNames,
            LanceMetadataMetrics metrics, List<ConnectorExpression> predicates) {
        long maxIndexReadBytes = zoneMapPruningMaxBytes.getAsLong();
        if (maxIndexReadBytes == 0) {
            return ZoneMapStatistics.EMPTY;
        }
        ZoneMapCache cache = LanceStatementScope.zoneMapCache(session, handle, metadata);
        Map<String, ZoneMapIndexReadPlan> plans = LanceZoneMapStatisticsReader.planIndexReads(
                indexMetadata, pruningColumnNames, maxIndexReadBytes, cache::needsRead);
        if (plans.values().stream().noneMatch(plan -> plan.needsRead)) {
            return LanceZoneMapStatisticsReader.readCachedStatistics(plans, maxIndexReadBytes, predicates, cache);
        }
        ReadState readState = new ReadState(LanceRefSelector.version(metadata.getBranch(), metadata.getVersion()),
                handle.getDbName() + "." + handle.getTableName());
        readState.access = metadata.getAccess();
        readState.version = OptionalLong.of(metadata.getVersion());
        readState.branchExists = true;
        try {
            return readTable(readState, metrics, (generation, readAllocator, timer) -> {
                try (Dataset dataset = openDataset(generation, readAllocator, readState.access,
                        readState.version, timer)) {
                    return timer.measure(Stage.ZONEMAP_STATISTICS,
                            () -> LanceZoneMapStatisticsReader.readZoneMapStatistics(dataset, metadata.getSchema(),
                                    plans, maxIndexReadBytes, predicates, (name, loader) -> cache.getOrLoad(name,
                                            () -> loadZoneMapColumn(readState, metadata, loader))));
                } catch (Exception e) {
                    // Preserve cancellation before the general metadata read sanitizes provider exceptions.
                    if (isZoneMapCancellation(e)) {
                        throw new DorisConnectorException("Lance ZoneMap statistics read cancelled",
                                new CancellationException());
                    }
                    throw e;
                }
            });
        } catch (DorisConnectorException e) {
            // Includes retirement before readTable enters the callback.
            handleZoneMapFailure(readState, metadata, e);
            return LanceZoneMapStatisticsReader.readCachedStatistics(plans, maxIndexReadBytes, predicates, cache);
        }
    }

    private Optional<ColumnZoneMapStatistics> loadZoneMapColumn(ReadState state, LanceTableMetadata metadata,
            Supplier<Optional<ColumnZoneMapStatistics>> loader) {
        try {
            return loader.get();
        } catch (Exception e) {
            // Cache the miss so node properties and scan ranges use the same statistics.
            handleZoneMapFailure(state, metadata, e);
            return Optional.empty();
        }
    }

    private static boolean isZoneMapCancellation(Exception e) {
        if (ExceptionUtils.indexOfType(e, InterruptedException.class) >= 0) {
            Thread.currentThread().interrupt();
        }
        return Thread.currentThread().isInterrupted()
                || ExceptionUtils.indexOfType(e, CancellationException.class) >= 0;
    }

    private void handleZoneMapFailure(ReadState state, LanceTableMetadata metadata, Exception e) {
        if (isZoneMapCancellation(e)) {
            throw new CancellationException("Lance ZoneMap statistics read cancelled");
        }
        LOG.warn("Failed to read Lance ZoneMap statistics for {} at version {}: {}", state.displayName(),
                metadata.getVersion(), LanceErrorMessages.sanitize(e, metadata.getDatasetUri(),
                        metadata.getLanceStorageOptions(), catalogSecrets));
    }

    /** The user indexes of the newest version of one table, as SHOW INDEX shows them. */
    List<ConnectorIndex> loadIndexesForShow(String dbName, String tableName, LanceMetadataMetrics metrics) {
        return inspectIndexes(dbName, tableName, metrics, LanceIndexInspection::readIndexesForShow);
    }

    /** The physical index entries of the newest version of one table, for {@code lance_index_entries()}. */
    List<LancePhysicalIndexEntry> loadIndexEntries(String dbName, String tableName, LanceMetadataMetrics metrics) {
        return inspectIndexes(dbName, tableName, metrics, LanceIndexInspection::readPhysicalEntries);
    }

    /**
     * Inspects the indexes of the newest version of one table in storage. Only catalogs over a Directory namespace,
     * which never manages versions, get here: SHOW INDEX and lance_index_entries() refuse REST catalogs. A
     * namespace-managed table would be read past the versions its namespace records, so it is refused.
     */
    private <T> T inspectIndexes(String dbName, String tableName, LanceMetadataMetrics metrics,
            Function<Dataset, T> inspection) {
        ReadState state = new ReadState(LanceRefSelector.latest(), dbName + "." + tableName, INDEX_METADATA_FAILURE);
        return LanceIndexInspectionExecutor.execute(INDEX_METADATA_FAILURE + state.tableName,
                () -> readTable(state, metrics, (generation, readAllocator, timer) -> {
                    state.access = timer.measure(Stage.TABLE_ACCESS,
                            () -> generation.namespaceClient.resolveTableAccessUncached(dbName, tableName));
                    if (state.access.isManagedVersioning()) {
                        throw new IllegalStateException(
                                "Lance index inspection does not support namespace-managed tables");
                    }
                    try (Dataset dataset = openDataset(generation, readAllocator, state.access, OptionalLong.empty(),
                            timer)) {
                        return inspection.apply(dataset);
                    }
                }));
    }

    /** Whether the catalog reads its tables through a REST namespace. */
    boolean isRest() {
        return properties.isRest();
    }

    /**
     * REFRESH CATALOG, DATABASE or TABLE: retires the current generation, so that the next call opens a new
     * namespace, allocator and Session, and describes every table again. Opens nothing and waits for nothing:
     * calls in flight finish on the retired generation, and the last of them releases it.
     */
    void refresh() {
        Generation idle = retireCurrent();
        if (idle != null) {
            idle.closeResources();
        }
    }

    /** Resolves the table's access, then reads it with a child allocator that this one read owns. */
    private <T> T readTable(String dbName, String tableName, ReadState state, LanceMetadataMetrics metrics,
            TableRead<T> read) {
        return readTable(state, metrics, (generation, readAllocator, timer) -> {
            state.access = timer.measure(Stage.TABLE_ACCESS,
                    () -> generation.namespaceClient.resolveTableAccess(dbName, tableName));
            return read.read(generation, readAllocator, timer);
        });
    }

    /** Reads a table with a child allocator that this one read owns; {@code read} works from {@code state}. */
    private <T> T readTable(ReadState state, LanceMetadataMetrics metrics, TableRead<T> read) {
        return call(generation -> {
            try (LanceMetadataMetrics.Timer timer = metrics.start(Operation.METADATA_READ)) {
                T result;
                try (BufferAllocator readAllocator = generation.allocator.newChildAllocator(
                        "lance-metadata-read", 0, generation.allocator.getLimit())) {
                    result = read.read(generation, readAllocator, timer);
                }
                // Successful only once the read's datasets and allocator are released.
                timer.succeeded();
                return result;
            } catch (UserFacingException e) {
                throw new DorisConnectorException(e.getMessage());
            } catch (DorisConnectorException e) {
                // Raised here with a message for the user, such as a table the namespace describes but this
                // connector cannot read; as in call(), it is not wrapped again.
                throw e;
            } catch (Exception e) {
                throw readFailure(e, state, generation);
            }
        }, "load Lance table metadata for " + state.tableName);
    }

    /** The error of a failed read, by what the read had resolved when it failed. */
    private DorisConnectorException readFailure(Exception error, ReadState state, Generation generation) {
        LanceTableAccess access = state.access;
        String uri = access == null ? null : access.getDatasetUri();
        Map<String, String> options = access == null ? generation.storageOptions : access.getStorageOptions();
        // Lance's Directory namespace reports a branch it lacks as a missing table. The table was described in
        // this read, so a missing table from a branch's version request means the branch.
        boolean namespaceLacksBranch = access != null && access.isManagedVersioning()
                && ExceptionUtils.indexOfType(error, TableNotFoundException.class) >= 0;
        if (state.branch.isPresent() && !state.branchExists
                && (namespaceLacksBranch || isBranchNotFound(error, state.branch.get()))) {
            return new DorisConnectorException("Lance branch '" + state.branch.get() + "' of " + state.tableName
                    + state.tagSuffix() + " was not found"
                    + (namespaceLacksBranch || isNamespaceMiss(error) ? " in the namespace" : ""),
                    sanitizedCause(error, uri, options));
        }
        if (isVersionNotFound(error) && state.pinned != null
                && state.pinned.manifest == LanceManifestPaths.Recorded.STAGED) {
            return new DorisConnectorException(unreadableStaged(state.pinned, state),
                    sanitizedCause(error, uri, options));
        }
        if (state.version.isPresent() && isVersionNotFound(error)) {
            return new DorisConnectorException("Lance version " + state.version.getAsLong() + " of "
                    + state.displayName() + state.tagSuffix() + " was not found"
                    + (isNamespaceMiss(error) ? " in the namespace" : ""), sanitizedCause(error, uri, options));
        }
        return LanceErrorMessages.failure(state.failure + state.displayName(), error, uri, options, catalogSecrets);
    }

    /** The version, schema and fragments of {@code dataset}, which was opened with {@code access}. */
    static LanceTableMetadata readMetadata(Dataset dataset, LanceTableAccess access,
            LanceMetadataMetrics.Timer timer) {
        Schema schema = timer.measure(Stage.SCHEMA, dataset::getSchema);
        List<LanceFragmentInfo> fragments = timer.measure(Stage.FRAGMENTS, () -> {
            List<LanceFragmentInfo> infos = new ArrayList<>();
            for (Fragment fragment : dataset.getFragments()) {
                infos.add(new LanceFragmentInfo(Integer.toUnsignedLong(fragment.getId()),
                        fragment.metadata().getNumRows(), fragment.metadata().getPhysicalRows()));
            }
            return infos;
        });
        // Read the registry from this same snapshot, not a later open of the dataset.
        List<String> basePaths = new ArrayList<>();
        for (BasePath basePath : dataset.getBasePaths()) {
            basePaths.add(basePath.getPath());
        }
        return new LanceTableMetadata(access, dataset.version(), schema, fragments, basePaths);
    }

    /** What a read has resolved so far; {@link #readFailure} reports errors against it. */
    private static final class ReadState {
        private final LanceRefSelector selector;
        private final String tableName;
        /** The start of the message a failed read reports, before the table's name. */
        private final String failure;
        /** The table's access; a branch's access is derived from it with {@code onBranch}. */
        private LanceTableAccess access;
        private Optional<String> branch;
        /**
         * Set once the branch is known to exist: the namespace recorded versions for it, or its latest version
         * was checked out. Later failures are not reported as a missing branch.
         */
        private boolean branchExists;
        private OptionalLong version = OptionalLong.empty();
        /** The managed version this read opens next, as the namespace records it. */
        private RecordedVersion pinned;
        /** The namespace's version list of the chain a FOR TIME AS OF reads ("" is main), fetched once. */
        private final Map<String, List<TableVersion>> namespaceVersions = new HashMap<>();

        private ReadState(LanceRefSelector selector, String tableName) {
            this(selector, tableName, TABLE_METADATA_FAILURE);
        }

        private ReadState(LanceRefSelector selector, String tableName, String failure) {
            this.selector = selector;
            this.tableName = tableName;
            this.failure = failure;
            this.branch = selector.getBranch();
        }

        private String displayName() {
            return tableName + branch.map(name -> "@" + name).orElse("");
        }

        private String tagSuffix() {
            return selector.getTag().map(tag -> " (tag '" + tag + "')").orElse("");
        }
    }

    /** A version of a managed chain the namespace records, and how it records its manifest. */
    private static final class RecordedVersion {
        private final Optional<String> branch;
        private final long version;
        private final LanceManifestPaths.Recorded manifest;

        private RecordedVersion(Optional<String> branch, long version, LanceManifestPaths.Recorded manifest) {
            this.branch = branch;
            this.version = version;
            this.manifest = Objects.requireNonNull(manifest, "manifest");
        }
    }

    /**
     * The main-chain version a selector names without looking at the latest manifest: an explicit version, or
     * the latest version of a managed table, which the namespace records.
     */
    private OptionalLong directMainVersion(Generation generation, ReadState state, LanceMetadataMetrics.Timer timer) {
        LanceRefSelector selector = state.selector;
        if (selector.getTag().isPresent() || selector.getBranch().isPresent() || selector.isTime()) {
            return OptionalLong.empty();
        }
        if (!selector.getVersion().isPresent()) {
            return state.access.isManagedVersioning()
                    ? OptionalLong.of(recordedHead(generation, state, Optional.empty(), timer))
                    : OptionalLong.empty();
        }
        state.version = selector.getVersion();
        requireRecorded(generation, state, Optional.empty(), state.version.getAsLong(), timer);
        return state.version;
    }

    /** Resolves the selector against the open latest main chain and reads the selected version. */
    private LanceTableMetadata readFromLatest(Generation generation, Dataset main, ReadState state,
            LanceMetadataMetrics.Timer timer) {
        LanceRefSelector selector = state.selector;
        if (selector.getTag().isPresent()) {
            // Only this tag's file is read, however many tags the table has. The SDK checks the tag out on the
            // branch of the version it points at.
            String tag = selector.getTag().get();
            state.version = OptionalLong.of(timer.measure(Stage.VERSION_RESOLVE, () -> tagVersion(main, tag, state)));
            try (Dataset target = checkout(main, Ref.ofTag(tag), timer)) {
                // The checkout reads the tag file again; the version it read is the one to check.
                state.version = OptionalLong.of(target.version());
                state.branch = branchOf(target.uri(), state.access.getDatasetUri());
                requireRecorded(generation, state, state.branch, target.version(), timer);
                return readMetadata(target, accessOf(target, state), timer);
            }
        }
        if (state.branch.isPresent()) {
            String branch = state.branch.get();
            // Check out the branch's latest version first even when a version is already known, so a missing
            // branch and a missing version inside an existing branch are told apart.
            try (Dataset latest = checkout(main, Ref.ofBranch(branch), timer)) {
                state.branchExists = true;
                LanceTableAccess branchAccess = accessOf(latest, state);
                if (selector.getVersion().isPresent() || selector.isTime()) {
                    state.version = resolveSnapshotVersion(generation, latest, branchAccess, state, timer);
                }
                if (!state.version.isPresent()) {
                    return readMetadata(latest, branchAccess, timer);
                }
                try (Dataset dataset = checkout(latest, Ref.ofBranch(branch, state.version.getAsLong()), timer)) {
                    return readMetadata(dataset, branchAccess, timer);
                }
            }
        }
        // FOR TIME AS OF on the main chain, resolved from manifest commit times.
        state.version = resolveSnapshotVersion(generation, main, state.access, state, timer);
        try (Dataset dataset = checkout(main, Ref.ofMain(state.version.getAsLong()), timer)) {
            return readMetadata(dataset, state.access, timer);
        }
    }

    /**
     * Reads a branch of a managed table from the branch's directory, by URI and version as the BE reads it. The
     * namespace answers for the branch first, so a branch it lacks is reported as missing, and the main chain
     * need not be readable. FOR TIME AS OF lists the branch's manifests from its newest version in storage and,
     * as on main, selects among the versions the namespace records.
     */
    private LanceTableMetadata readManagedBranch(Generation generation, BufferAllocator readAllocator,
            ReadState state, LanceMetadataMetrics.Timer timer) {
        String branch = state.branch.get();
        checkBranchName(branch);
        LanceTableAccess branchAccess = state.access.onBranch(branch,
                branchUri(state.access.getDatasetUri(), branch));
        LanceRefSelector selector = state.selector;
        if (selector.getVersion().isPresent()) {
            state.version = selector.getVersion();
            requireRecorded(generation, state, state.branch, state.version.getAsLong(), timer);
        } else if (selector.isTime()) {
            namespaceVersions(generation, state, state.branch, timer);
            state.branchExists = true;
            try (Dataset latest = openDataset(generation, readAllocator, branchAccess, OptionalLong.empty(),
                    timer)) {
                state.version = resolveSnapshotVersion(generation, latest, branchAccess, state, timer);
            }
        } else {
            state.version = OptionalLong.of(recordedHead(generation, state, state.branch, timer));
        }
        state.branchExists = true;
        try (Dataset dataset = openDataset(generation, readAllocator, branchAccess, state.version, timer)) {
            return readMetadata(dataset, branchAccess, timer);
        }
    }

    /**
     * Rejects a branch name that could leave the table's {@code tree/} directory or change the URI
     * {@link #branchUri} joins for a managed table, or the manifest paths {@link LanceManifestPaths} joins for it,
     * since Lance does not validate the name on that path; the object store resolves dot segments, including
     * percent-encoded ones. Other tables check a branch out through Lance, which validates the name itself.
     *
     * <p>This never rejects a name Lance's {@code check_valid_branch} accepts, whichever Unicode version either
     * side uses: ASCII allows exactly Lance's letters, digits, '.', '-', '_' and '/', and outside ASCII only
     * whitespace and control characters, which are never alphanumeric, are rejected. Lance cannot create a branch
     * with a name it would reject, and the namespace decides whether such a branch exists.
     */
    static void checkBranchName(String branch) {
        String reason = null;
        if (branch.isEmpty()) {
            reason = "it is empty";
        } else if (branch.startsWith("/") || branch.endsWith("/") || branch.contains("//")) {
            reason = "it starts or ends with '/' or contains an empty segment";
        } else if (branch.contains("..") || branch.endsWith(".lock")) {
            reason = "it contains '..' or ends with '.lock'";
        } else if (!branch.codePoints().allMatch(LanceCatalogClient::isBranchNameCharacter)) {
            reason = "only letters, digits, '.', '-', '_' and '/' between segments are allowed";
        }
        if (reason != null) {
            throw new UserFacingException("Invalid Lance branch name '" + branch + "': " + reason);
        }
    }

    private static boolean isBranchNameCharacter(int codePoint) {
        if (codePoint < 0x80) {
            return (codePoint >= 'a' && codePoint <= 'z') || (codePoint >= 'A' && codePoint <= 'Z')
                    || (codePoint >= '0' && codePoint <= '9') || codePoint == '.' || codePoint == '-'
                    || codePoint == '_' || codePoint == '/';
        }
        return !Character.isWhitespace(codePoint) && !Character.isSpaceChar(codePoint)
                && !Character.isISOControl(codePoint);
    }

    /**
     * The URI of a branch's directory, joined as Lance's {@code BranchLocation} joins it: {@code tree/<branch>}
     * under the table root, before the URI's query string.
     */
    static String branchUri(String tableUri, String branch) {
        int query = tableUri.indexOf('?');
        String path = query < 0 ? tableUri : tableUri.substring(0, query);
        String joined = path + (path.endsWith("/") ? "" : "/") + "tree/" + StringUtils.stripStart(branch, "/");
        return query < 0 ? joined : joined + tableUri.substring(query);
    }

    private static long tagVersion(Dataset main, String tag, ReadState state) {
        try {
            return main.tags().getVersion(tag);
        } catch (RuntimeException e) {
            String rootMessage = ExceptionUtils.getRootCauseMessage(e);
            if (rootMessage != null && rootMessage.contains("tag " + tag + " does not exist")) {
                throw new UserFacingException("Lance tag '" + tag + "' of " + state.tableName + " was not found");
            }
            throw e;
        }
    }

    /**
     * A dataset URI without its query and trailing slash. The query may carry credentials, which a namespace can
     * vend anew on every describe.
     */
    private static String location(String uri) {
        return StringUtils.removeEnd(StringUtils.substringBefore(uri, "?"), "/");
    }

    /**
     * The branch a dataset checked out from the table root is on, from its root directory: the table root for
     * main, {@code <root>/tree/<branch>} otherwise. Lance inserts the branch path before a URI's query string, so
     * the query is compared apart. A URI that is neither is an error rather than main, which would hand the BE the
     * wrong chain.
     */
    static Optional<String> branchOf(String checkedOutUri, String tableUri) {
        String root = location(tableUri);
        String uri = location(checkedOutUri);
        if (uri.equals(root)) {
            return Optional.empty();
        }
        String branchRoot = root + "/tree/";
        if (!uri.startsWith(branchRoot) || uri.length() == branchRoot.length()) {
            // The URIs may carry credentials in their query, so they stay out of the message.
            throw new DorisConnectorException("Cannot tell which branch a Lance tag was checked out on");
        }
        return Optional.of(uri.substring(branchRoot.length()));
    }

    /**
     * The access for a dataset checked out from the table: the main chain keeps the table access, and a branch
     * takes the directory the SDK checked out, which is what the BE opens by URI.
     */
    private static LanceTableAccess accessOf(Dataset dataset, ReadState state) {
        return state.branch.isPresent() ? state.access.onBranch(state.branch.get(), dataset.uri()) : state.access;
    }

    /**
     * The newest version the namespace records for a managed chain, which the read then opens. Doris asks for it
     * itself: opening "latest" by URI would read the newest manifest in storage, which the namespace may not have
     * published.
     */
    private long recordedHead(Generation generation, ReadState state, Optional<String> branch,
            LanceMetadataMetrics.Timer timer) {
        state.pinned = null;
        Optional<TableVersion> head = timer.measure(Stage.VERSION_RESOLVE,
                () -> generation.namespaceClient.latestManagedVersion(state.access, branch));
        if (!head.isPresent()) {
            throw new UserFacingException("Lance namespace lists no versions for " + state.tableName
                    + branch.map(name -> "@" + name).orElse(""));
        }
        long version = head.get().getVersion();
        state.pinned = new RecordedVersion(branch, version, LanceManifestPaths.check(state.access.getDatasetUri(),
                branch, version, head.get().getManifestPath(), state.tableName));
        return version;
    }

    /**
     * Requires the namespace of a managed table to record {@code version} of the chain on {@code branch}, at the
     * manifest path Doris reads; nothing for a storage-versioned table.
     */
    private void requireRecorded(Generation generation, ReadState state, Optional<String> branch, long version,
            LanceMetadataMetrics.Timer timer) {
        if (!state.access.isManagedVersioning()) {
            return;
        }
        state.pinned = null;
        TableVersion recorded = timer.measure(Stage.VERSION_RESOLVE,
                () -> generation.namespaceClient.describeManagedVersion(state.access, branch, version));
        state.pinned = new RecordedVersion(branch, version, LanceManifestPaths.check(state.access.getDatasetUri(),
                branch, version, recorded.getManifestPath(), state.tableName));
    }

    /**
     * The error for a version the namespace records at a staged manifest while its canonical manifest, which
     * Doris reads, does not exist. Either the commit reserved the version and was not finalized, which a reader
     * that uses the namespace would finish and Doris does not, or the version was finalized and cleanup later
     * removed it; the namespace's record does not tell the two apart.
     */
    private static String unreadableStaged(RecordedVersion pinned, ReadState state) {
        return "Lance version " + pinned.version + " of " + state.tableName
                + pinned.branch.map(name -> "@" + name).orElse("") + " cannot be read: " + stagedOnly();
    }

    private static String stagedOnly() {
        return "the namespace records it at a staged manifest, and its canonical manifest, which Doris reads,"
                + " does not exist (its commit was not finalized, or cleanup removed it)";
    }

    private RuntimeException sanitizedCause(Throwable error, String uri, Map<String, String> options) {
        return new RuntimeException(LanceErrorMessages.sanitize(error, uri, options, catalogSecrets));
    }

    /** Checks out a ref of an already open dataset; the SDK resolves the ref from the dataset directory. */
    private static Dataset checkout(Dataset dataset, Ref ref, LanceMetadataMetrics.Timer timer) {
        return timer.measure(Stage.VERSION_RESOLVE, () -> dataset.checkout(ref));
    }

    /**
     * Resolves the selector's {@code FOR VERSION AS OF} / {@code FOR TIME AS OF} against the chain {@code latest}
     * is checked out on: the main chain, or a branch when {@code access} is a branch access.
     */
    private OptionalLong resolveSnapshotVersion(Generation generation, Dataset latest, LanceTableAccess access,
            ReadState state, LanceMetadataMetrics.Timer timer) {
        LanceRefSelector selector = state.selector;
        if (selector.getVersion().isPresent()) {
            state.version = selector.getVersion();
            requireRecorded(generation, state, access.getBranch(), state.version.getAsLong(), timer);
            return state.version;
        }
        String requestedText = selector.getRequestedTime();
        try {
            return OptionalLong.of(resolveVersionAtOrBefore(generation, latest, access, selector.getTimestampMillis(),
                    requestedText, state, timer));
        } catch (LanceSnapshotResolver.NoVersionAtOrBeforeException e) {
            if (!access.getBranch().isPresent()) {
                throw new UserFacingException("Lance table " + state.tableName + " has no version at or before '"
                        + requestedText + "'");
            }
            // A branch's chain starts at the version it was created from and carries its own commit times, so
            // an earlier timestamp has nothing to select on the branch.
            throw new UserFacingException("Lance branch '" + access.getBranch().get() + "' of " + state.tableName
                    + " has no version at or before '" + requestedText + "'; a branch only holds the versions from"
                    + " its creation on");
        }
    }

    /**
     * Whether a failure means the branch does not exist. A checkout reports "branch <name> does not exist", or a
     * missing manifest under the branch directory when nothing was ever committed there; a namespace that reports
     * the branch itself throws {@link TableBranchNotFoundException}.
     */
    private static boolean isBranchNotFound(Throwable throwable, String branch) {
        if (ExceptionUtils.indexOfType(throwable, TableBranchNotFoundException.class) >= 0) {
            return true;
        }
        String rootMessage = ExceptionUtils.getRootCauseMessage(throwable);
        if (rootMessage == null) {
            return false;
        }
        String lower = rootMessage.toLowerCase(Locale.ROOT);
        String name = branch.toLowerCase(Locale.ROOT);
        return lower.contains("branch " + name + " does not exist")
                || (lower.contains("not found") && lower.contains("tree/" + name + "/"));
    }

    /** Whether a not-found came from the namespace client rather than storage. */
    private static boolean isNamespaceMiss(Throwable throwable) {
        return ExceptionUtils.indexOfType(throwable, TableVersionNotFoundException.class) >= 0
                || ExceptionUtils.indexOfType(throwable, TableBranchNotFoundException.class) >= 0;
    }

    /**
     * Every version the namespace records for the chain on {@code branch}, listed once per read. The whole list
     * is needed: FOR TIME AS OF selects among it, and neither the order a namespace returns nor monotonic commit
     * times can be relied on to stop early.
     */
    private List<TableVersion> namespaceVersions(Generation generation, ReadState state, Optional<String> branch,
            LanceMetadataMetrics.Timer timer) {
        return state.namespaceVersions.computeIfAbsent(branch.orElse(""), chain -> {
            List<TableVersion> versions = timer.measure(Stage.VERSION_RESOLVE,
                    () -> generation.namespaceClient.listManagedVersions(state.access, branch));
            if (versions.isEmpty()) {
                throw new UserFacingException("Lance namespace lists no versions for " + state.tableName
                        + (chain.isEmpty() ? "" : "@" + chain));
            }
            return versions;
        });
    }

    /**
     * Resolves {@code FOR TIME AS OF} to a version on the chain {@code latest} is checked out on, from the commit
     * times the manifests in storage record, over the history {@link LanceSnapshotResolver} describes. A managed
     * table only selects among the versions its namespace records. A version it no longer records between
     * recorded ones cuts the history like a removed one, and so does a recorded version storage lacks, since its
     * commit time is unknown.
     */
    private long resolveVersionAtOrBefore(Generation generation, Dataset latest, LanceTableAccess access,
            long timestamp, String requestedText, ReadState state, LanceMetadataMetrics.Timer timer) {
        state.pinned = null;
        Map<Long, LanceManifestPaths.Recorded> records = null;
        if (access.isManagedVersioning()) {
            records = new HashMap<>();
            for (TableVersion recorded : namespaceVersions(generation, state, access.getBranch(), timer)) {
                if (recorded.getVersion() != null) {
                    // Selection compares the commit times of the manifests Doris reads, so each recorded version
                    // must be at one of them, not only the selected one.
                    records.put(recorded.getVersion(), LanceManifestPaths.check(state.access.getDatasetUri(),
                            access.getBranch(), recorded.getVersion(), recorded.getManifestPath(), state.tableName));
                }
            }
        }
        Map<Long, LanceManifestPaths.Recorded> recordedById = records;
        NavigableSet<Long> recorded = records == null ? null : new TreeSet<>(records.keySet());
        long version = timer.measure(Stage.VERSION_RESOLVE, () -> {
            try {
                return LanceSnapshotResolver.versionAtOrBefore(latest.listVersions(), recorded, timestamp,
                        requestedText);
            } catch (LanceSnapshotResolver.HistoryRemovedException e) {
                // A removed version the namespace still records may only be staged; one it no longer records is
                // gone.
                boolean staged = recordedById != null
                        && recordedById.get(e.getVersion()) == LanceManifestPaths.Recorded.STAGED;
                throw historyRemoved(e.getVersion(), staged, requestedText, state);
            }
        });
        if (records != null) {
            state.pinned = new RecordedVersion(access.getBranch(), version, records.get(version));
        }
        LOG.debug("Resolved Lance FOR TIME AS OF '{}' to version {} from manifest commit times", requestedText,
                version);
        return version;
    }

    private static UserFacingException historyRemoved(long version, boolean staged, String requestedText,
            ReadState state) {
        return new UserFacingException("Lance cannot resolve FOR TIME AS OF '" + requestedText + "' on "
                + state.displayName() + ": version " + version + ", which may hold the state at that time, "
                + (staged ? "cannot be read: " + stagedOnly() : "no longer exists"));
    }

    /**
     * Opens the dataset with the generation's Session: its caches, not the dataset, decide how much metadata is
     * kept, and the next open of the same version reads it from them.
     *
     * <p>A table described with vended options is opened with a Session of its own, released with the dataset.
     * A Session keeps an object store for every distinct set of storage options, and drops an unused one only
     * when the same options are asked for again. A namespace that vends a new token on every describe would
     * leave one per read in the shared Session, outside its capacities, until the generation is retired. Such a
     * table is described again on every read anyway.
     */
    private static Dataset openDataset(Generation generation, BufferAllocator readAllocator,
            LanceTableAccess access, OptionalLong version, LanceMetadataMetrics.Timer timer) {
        ReadOptions.Builder options = access.hasVendedOptions() ? ownSessionOptions(access.getStorageOptions())
                : new ReadOptions.Builder().setStorageOptions(access.getStorageOptions())
                        .setSession(generation.session);
        if (version.isPresent()) {
            options.setVersion(version.getAsLong());
        }
        return timer.measure(Stage.DATASET_OPEN, () -> Dataset.open().allocator(readAllocator)
                .uri(access.getDatasetUri()).readOptions(options.build()).build());
    }

    /**
     * Read options that open a dataset with a Session of its own, released with the dataset, and the storage
     * options of one read: for credentials that may differ from one read to the next.
     */
    static ReadOptions.Builder ownSessionOptions(Map<String, String> storageOptions) {
        return new ReadOptions.Builder().setStorageOptions(storageOptions).setIndexCacheSizeBytes(0)
                .setMetadataCacheSizeBytes(OWN_SESSION_METADATA_CACHE_BYTES);
    }

    /**
     * Whether a failed open of an explicitly requested version means that version does not exist. A
     * namespace reports it through {@link TableVersionNotFoundException}. The storage reader reports it as
     * a missing manifest under {@code _versions/} or as Lance's own version-not-found error; a missing
     * dataset or an unreachable store fails differently and keeps its message.
     */
    private static boolean isVersionNotFound(Throwable throwable) {
        if (ExceptionUtils.indexOfType(throwable, TableVersionNotFoundException.class) >= 0) {
            return true;
        }
        String rootMessage = ExceptionUtils.getRootCauseMessage(throwable);
        if (rootMessage == null) {
            return false;
        }
        String lower = rootMessage.toLowerCase(Locale.ROOT);
        return lower.contains("version not found")
                || (lower.contains("not found") && lower.contains("_versions/"));
    }

    /**
     * Runs one operation on the current generation, opening it on first use: pins the plugin classloader for
     * it, and turns a provider failure into a sanitized connector error.
     */
    private <T> T call(GenerationCall<T> body, String operation) {
        Generation generation = enter();
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(LanceCatalogClient.class.getClassLoader());
            return body.call(generation);
        } catch (DorisConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw LanceErrorMessages.failure("Failed to " + operation, e, null, generation.storageOptions,
                    catalogSecrets);
        } catch (LinkageError e) {
            // Reading a schema goes through Arrow's C Data interface, whose own JNI library loads on first
            // use; a host that cannot load it fails here rather than at catalog initialization.
            throw new DorisConnectorException("Failed to " + operation + ": a native library Lance needs"
                    + " could not be loaded: " + e, e);
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
            leave(generation);
        }
    }

    /** Counts the calling thread in on the current generation, opening one when there is none. */
    private synchronized Generation enter() {
        if (closed) {
            throw new DorisConnectorException("Lance catalog resources have been closed");
        }
        if (current == null) {
            current = openGeneration();
        }
        current.callsInFlight++;
        return current;
    }

    private Generation openGeneration() {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        BufferAllocator allocator = null;
        LanceNamespace namespace = null;
        Session session = null;
        Map<String, String> storageOptions = Collections.emptyMap();
        try {
            Thread.currentThread().setContextClassLoader(LanceCatalogClient.class.getClassLoader());
            long limit = arrowMemoryLimitBytes.getAsLong();
            List<StorageProperties> storage = storageProperties.get();
            String implementation;
            Map<String, String> namespaceProperties;
            if (properties.isRest()) {
                // A REST namespace is reached over HTTP and reads no storage itself; every table's storage
                // options come with its description.
                implementation = "rest";
                namespaceProperties = properties.restNamespaceProperties();
            } else {
                implementation = "dir";
                LanceStorageOptions.rejectOssHdfs(storage);
                String warehouse = properties.getWarehouse();
                storageOptions = LanceStorageOptions.fromDorisStorageProperties(warehouse, storage);
                namespaceProperties = new HashMap<>();
                namespaceProperties.put("root", warehouse);
                storageOptions.forEach((key, value) -> namespaceProperties.put("storage." + key, value));
            }
            allocator = resources.newAllocator(limit);
            namespace = resources.connect(implementation, namespaceProperties, allocator);
            session = resources.newSession();
            LanceNamespaceClient namespaceClient = new LanceNamespaceClient(namespace, properties.isRest(),
                    properties.getRootDatabase(), properties.getParentNamespace(), storage,
                    properties.getTableAccessCacheTtlSeconds(), ticker, properties.getWarehouse(), storageOptions);
            return new Generation(allocator, namespace, session, namespaceClient, storageOptions);
        } catch (LinkageError e) {
            closeResource(namespace);
            closeResource(session);
            closeResource(allocator);
            throw new DorisConnectorException("Failed to load the Lance JNI library. FE loads it from"
                    + " lance-core in plugins/connector/lance/lib: " + e, e);
        } catch (RuntimeException e) {
            closeResource(namespace);
            closeResource(session);
            closeResource(allocator);
            // The options this attempt built, which the namespace may echo back in its error.
            throw LanceErrorMessages.failure("Failed to initialize Lance " + properties.getCatalogType()
                    + " catalog", e, null, storageOptions, catalogSecrets);
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    /** Counts the calling thread out; the last call to leave a retired generation releases it. */
    private void leave(Generation generation) {
        synchronized (this) {
            generation.callsInFlight--;
            if (!generation.retired || generation.callsInFlight > 0) {
                return;
            }
        }
        generation.closeResources();
    }

    /** Retires the current generation; returns it when no call runs on it, for the caller to release. */
    private synchronized Generation retireCurrent() {
        Generation retiring = current;
        current = null;
        if (retiring == null) {
            return null;
        }
        retiring.retired = true;
        return retiring.callsInFlight == 0 ? retiring : null;
    }

    /** Retires the client at once; its last call in flight, or this call when there is none, cleans up. */
    @Override
    public void close() {
        Generation idle;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            idle = retireCurrent();
        }
        if (idle != null) {
            idle.closeResources();
        }
    }

    private static void closeResource(Object resource) {
        if (resource instanceof AutoCloseable) {
            try {
                ((AutoCloseable) resource).close();
            } catch (Exception e) {
                // Provider exception messages may contain credentials.
                LOG.warn("Failed to close a Lance catalog resource ({})", resource.getClass().getSimpleName());
            }
        }
    }

    /** Creates the resources of each generation; the production factory uses Arrow's and lance-core's. */
    interface ResourceFactory {
        BufferAllocator newAllocator(long limit);

        LanceNamespace connect(String implementation, Map<String, String> properties, BufferAllocator allocator);

        Session newSession();
    }

    private static final class LanceResourceFactory implements ResourceFactory {
        @Override
        public BufferAllocator newAllocator(long limit) {
            return new RootAllocator(limit);
        }

        @Override
        public LanceNamespace connect(String implementation, Map<String, String> properties,
                BufferAllocator allocator) {
            return LanceNamespace.connect(implementation, properties, allocator);
        }

        @Override
        public Session newSession() {
            return Session.builder().metadataCacheSizeBytes(SESSION_METADATA_CACHE_BYTES)
                    .indexCacheSizeBytes(SESSION_INDEX_CACHE_BYTES).build();
        }
    }

    /** One generation's native resources, and the calls running on it; the counters are guarded by the client. */
    private static final class Generation {
        private final BufferAllocator allocator;
        private final LanceNamespace namespace;
        private final Session session;
        private final LanceNamespaceClient namespaceClient;
        /** The options a filesystem namespace reads storage with; what a failure before a describe may echo. */
        private final Map<String, String> storageOptions;
        private int callsInFlight;
        private boolean retired;

        private Generation(BufferAllocator allocator, LanceNamespace namespace, Session session,
                LanceNamespaceClient namespaceClient, Map<String, String> storageOptions) {
            this.allocator = allocator;
            this.namespace = namespace;
            this.session = session;
            this.namespaceClient = namespaceClient;
            this.storageOptions = storageOptions;
        }

        /** Closes the namespace, then the Session, then the allocator; a failure closing one skips none. */
        private void closeResources() {
            closeResource(namespace);
            closeResource(session);
            closeResource(allocator);
        }
    }

    @FunctionalInterface
    private interface GenerationCall<T> {
        T call(Generation generation) throws Exception;
    }

    @FunctionalInterface
    private interface TableRead<T> {
        T read(Generation generation, BufferAllocator readAllocator, LanceMetadataMetrics.Timer timer)
                throws Exception;
    }

    /** A failure whose message is already what the user should read; it is neither wrapped nor sanitized. */
    private static final class UserFacingException extends RuntimeException {
        private UserFacingException(String message) {
            super(message);
        }
    }
}
