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

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ScopePath;
import org.apache.doris.connector.iceberg.dlf.DLFCatalog;
import org.apache.doris.connector.metastore.DlfMetaStoreProperties;
import org.apache.doris.connector.metastore.iceberg.jdbc.IcebergJdbcMetaStoreProperties;
import org.apache.doris.connector.metastore.iceberg.rest.IcebergRestMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.AbstractHmsMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.JdbcDriverSupport;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorTestResult;
import org.apache.doris.connector.spi.ConnectorValidationContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureOps;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.kerberos.AuthType;
import org.apache.doris.kerberos.AuthenticationConfig;
import org.apache.doris.kerberos.HadoopAuthenticator;
import org.apache.doris.kerberos.KerberosAuthSpec;
import org.apache.doris.kerberos.KerberosAuthenticationConfig;
import org.apache.doris.thrift.TStorageBackendType;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.BaseViewSessionCatalog;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.HiveHadoopUtil;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.DorisRESTSessionCatalog;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.util.ThreadPools;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.S3TablesClientBuilder;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.s3tables.iceberg.S3TablesCatalog;
import software.amazon.s3tables.iceberg.S3TablesProperties;
import software.amazon.s3tables.iceberg.imports.HttpClientProperties;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * Iceberg connector implementation. Manages the lifecycle of an Iceberg SDK
 * {@link Catalog} instance for all metadata operations.
 *
 * <p>Supports all Iceberg catalog backends: REST, HMS, Glue, JDBC,
 * Hadoop, and S3Tables. The backend is determined by the {@code iceberg.catalog.type}
 * property. The per-flavor catalog-property assembly lives in the pure
 * {@link IcebergCatalogFactory} (mirroring {@code PaimonCatalogFactory}); this class drives the
 * live catalog creation: it resolves the chosen storage + Hadoop {@code Configuration} / {@code HiveConf}
 * sinks, registers the JDBC driver, and wraps {@code CatalogUtil.buildIcebergCatalog} in the FE-injected
 * authentication context with the thread-context classloader pinned to the plugin loader.</p>
 *
 * <p>Phase 1 provides read-only metadata operations (list databases, list tables,
 * get schema). Write operations, scan planning, actions (compaction, snapshot
 * management), and transaction support remain in fe-core temporarily. {@code s3tables} uses its bespoke
 * 3-arg {@code S3TablesCatalog.initialize(name, opts, client)} path (P6-T06).</p>
 */
public class IcebergConnector implements Connector {

    private static final Logger LOG = LogManager.getLogger(IcebergConnector.class);
    // Direct statement scopes and the cross-query cache share this ownership lookup. Weak keys avoid retaining
    // tables loaded by callers that never install a Doris cleanup owner.
    private static final Map<Table, FileIO> REST_TABLE_CATALOG_FILE_IO =
            Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * Caches {@link ClassLoader}s keyed by resolved driver URL so a given JDBC driver jar is loaded at
     * most once across catalogs, and tracks the (url#class) keys already registered with the
     * {@link java.sql.DriverManager}. Ported verbatim from the legacy
     * {@code IcebergJdbcMetaStoreProperties} (mirrors {@code PaimonConnector}).
     */
    private static final Map<URL, ClassLoader> DRIVER_CLASS_LOADER_CACHE = new ConcurrentHashMap<>();
    private static final Set<String> REGISTERED_DRIVER_KEYS = ConcurrentHashMap.newKeySet();

    // Guards the one-per-JVM pinning of iceberg's shared worker-pool threads to the plugin classloader (see
    // pinIcebergWorkerPoolToPluginClassLoader). The iceberg connector provider is loaded once, so every iceberg
    // catalog shares the single ThreadPools.getWorkerPool(); pinning it once covers them all.
    private static final AtomicBoolean ICEBERG_WORKER_POOL_PINNED = new AtomicBoolean(false);

    // T08 latest-snapshot cache knobs (mirror PaimonConnector). The TTL pins a STABLE snapshot across queries;
    // 0 means "no-cache catalog" (always live), -1 no expiry or refresh. Defaults mirror the legacy iceberg table cache
    // (Config.external_cache_expire_time_seconds_after_access = 24h, Config.max_external_table_cache_num).
    // The six meta-cache key names live here, next to the caches they configure: this class builds every
    // one of them, and the other readers (the CREATE-time validation on IcebergCatalogProperties, the
    // manifest-cache derivation in IcebergCatalogFactory, the manifest gate in IcebergScanPlanProvider)
    // are all in this package. They used to be spelled out in two places each.
    static final String TABLE_CACHE_ENABLE = "meta.cache.iceberg.table.enable";
    static final String TABLE_CACHE_TTL_SECOND = "meta.cache.iceberg.table.ttl-second";
    static final String TABLE_CACHE_CAPACITY = "meta.cache.iceberg.table.capacity";
    static final String MANIFEST_CACHE_ENABLE = "meta.cache.iceberg.manifest.enable";
    static final String MANIFEST_CACHE_TTL_SECOND = "meta.cache.iceberg.manifest.ttl-second";
    static final String MANIFEST_CACHE_CAPACITY = "meta.cache.iceberg.manifest.capacity";
    static final long DEFAULT_TABLE_CACHE_TTL_SECOND = 86400L;
    static final int DEFAULT_TABLE_CACHE_CAPACITY = 1000;
    // Entries whose meta.cache.iceberg.<entry>.max-weight this connector reads.
    static final String[] WEIGHTED_CACHE_ENTRIES = {"table", "partition", "manifest", "partition_view"};

    // Polaris REST catalog exposes its object-store base location under this key when the
    // "warehouse" property is a catalog name rather than an s3:// location.
    private static final String REST_DEFAULT_BASE_LOCATION = "default-base-location";

    /** The key BE looks up (case-sensitively) to learn which location to probe. */
    private static final String BE_TEST_LOCATION = "test_location";
    /** Prefix of iceberg-aws's HTTP client settings ({@code http-client.type}, proxy, timeouts). */
    private static final String HTTP_CLIENT_PROPERTY_PREFIX = "http-client.";

    private final Map<String, String> properties;
    // The bound connector-level facts (flavor, type-mapping switches, namespace level), the single
    // reader of those keys. Also handed to the metadata / scan / write providers, so all four agree.
    private final IcebergCatalogProperties catalogProps;
    private final IcebergRestMetaStoreProperties restProperties;
    private final LongSupplier credentialClock;
    private final ConnectorContext context;
    private volatile Catalog icebergCatalog;
    private boolean closed;
    // Session-aware REST catalog, built for every REST catalog (plain or iceberg.rest.session=user). A SINGLE
    // shared instance, held as the ReauthenticatingRestSessionCatalog wrapper (BaseViewSessionCatalog) that
    // recovers from a 401 on the catalog's own identity by rebuilding the client (upstream #64966). For
    // session=user the adapter attaches the querying user's delegated credential per request (#63068). Null for
    // every non-REST catalog; sessionCatalogAdapter is null unless session=user.
    private volatile BaseViewSessionCatalog restSessionCatalog;
    private volatile IcebergSessionCatalogAdapter sessionCatalogAdapter;
    // T08 connector-internal caches (D6, 0 SPI). Final per-catalog fields: a REFRESH CATALOG rebuilds the
    // connector (PluginDrivenExternalCatalog.onClose nulls + recreates it) and thus drops both caches. The
    // manifest cache is path-keyed, no-TTL, capacity-bounded; it is consumed only when
    // meta.cache.iceberg.manifest.enable is set (default off → scan uses the SDK planFiles path).
    // ATTN — authorization-sensitive cache isolation (a REVIEWED invariant; no build gate enforces it).
    // Under iceberg.rest.session=user the per-user authorization lives INSIDE the delegated loadTable, so a
    // shared, un-partitioned cross-query cache that returns metadata WITHOUT that per-user load is a
    // "list != load" disclosure. Every cross-query cache below is therefore nulled under isUserSessionEnabled()
    // (see the constructor's `? null : new ...` ternaries) except manifestCache (exempt: read only after a
    // per-user resolveTable). If you ADD a cross-query cache here or in IcebergConnectorMetadata, it MUST be
    // null under session=user and covered by IcebergConnectorCacheTest (which asserts exactly that at runtime).
    private final IcebergLatestSnapshotCache latestSnapshotCache; // null under session=user
    // The enable / ttl-second / capacity of the table entry, shared by the latest-snapshot, format and comment
    // caches (see the constructor). Also turns off the FE schema cache (schemaCacheTtlSecondOverride).
    private final CacheSpec tableFactsCacheSpec;
    private final IcebergCatalogResourceTracker catalogResourceTracker = new IcebergCatalogResourceTracker();
    // PERF-01: cross-query cache of the RAW iceberg Table (restores the legacy IcebergExternalMetaCache table
    // cache that the SPI cutover dropped). null when the catalog's credentials are query-dependent
    // (iceberg.rest.session=user / REST vended-credentials) — see the constructor. The per-statement scope
    // (ConnectorStatementScope) shares one loaded table across a statement's read/scan/write regardless of this
    // field, and is what a credential-gated catalog (this field null) relies on within a statement.
    private final IcebergTableCache tableCache; // null under session=user
    // PERF-02: cross-query partition-view cache (the raw PARTITIONS-scan result, keyed by (table, snapshotId)).
    // The value is pure metadata (no FileIO/credential), but under session=user it is an authorization-sensitive
    // projection (a shared hit would disclose one user's partitions), so it is disabled there (see constructor).
    private final IcebergPartitionCache partitionCache; // null under session=user
    // PERF-05: cross-query table-comment cache (value = the 'comment' property string). Built ONLY for a REST
    // vended-credentials catalog that is NOT session=user -- plain catalogs already reuse tableCache (PERF-01) for
    // the comment path, and session=user must stay live because the loadTable itself carries per-user
    // authorization a shared cache would bypass. null for every other flavor.
    private final IcebergCommentCache commentCache; // null under session=user
    // PERF-06: cross-query DERIVED partition-view cache ("cache A", the generic ConnectorMetadataCache from
    // fe-connector-cache), layered ABOVE the raw partitionCache (PERF-02): it memoizes the BUILT derived view
    // (transform-to-range math + overlap merge for the MTMV view; the value-map construction for listPartitions)
    // keyed by (db, table, snapshotId, schemaId), so a repeated query on a partitioned table skips the derived
    // rebuild, not just the remote scan. Two typed fields because the two SPI hooks return structurally different
    // derived types and neither derives from the other; the shared raw PARTITIONS scan underneath is already
    // deduped by partitionCache, so two derived caches never double-scan remotely. Authorization-sensitive
    // projection like partitionCache: disabled (null) under iceberg.rest.session=user so a shared
    // (no user dimension) hit cannot disclose one user's partition view; kept for every other flavor.
    private final ConnectorMetadataCache<ConnectorMvccPartitionView> // null under session=user
            mvccPartitionViewCache;
    private final ConnectorMetadataCache<List<ConnectorPartitionInfo>> // null under session=user
            listPartitionsViewCache;
    private final CatalogMetaCache metaCache;
    // Manifest content cache — pure metadata, default-off (meta.cache.iceberg.manifest.enable), and consumed
    // ONLY after a per-user resolveTable(ForRead) -- exempt: no read path without a per-user load.
    private final IcebergManifestCache manifestCache;

    // Lazily-built plugin-side Kerberos authenticator (single-owner auth; see TcclPinningConnectorContext).
    // null for a non-Kerberos catalog. Its doAs acts on the PLUGIN's UserGroupInformation copy — the one the
    // plugin's HDFS FileSystem reads — not the app-loader copy the FE-injected authenticator logs in.
    private volatile HadoopAuthenticator pluginAuth;
    private volatile boolean pluginAuthComputed;

    public IcebergConnector(Map<String, String> properties, ConnectorContext context) {
        this(properties, context, System::currentTimeMillis);
    }

    IcebergConnector(Map<String, String> properties, ConnectorContext context, LongSupplier credentialClock) {
        this.credentialClock = credentialClock;
        // Configure the SDK before any catalog/scan/commit can initialize its static worker pool.
        IcebergWorkerPool.initialize(context);
        this.properties = Collections.unmodifiableMap(properties);
        // Both before isUserSessionEnabled(), which the cache fields below gate on.
        this.catalogProps = IcebergCatalogProperties.of(this.properties);
        // CREATE and ALTER validate only the active metastore. Opaque REST options on other catalogs
        // must not become typed settings during replay or a connector rebuild.
        this.restProperties = IcebergRestMetaStoreProperties.of(
                IcebergCatalogProperties.TYPE_REST.equals(catalogProps.getFlavor()) ? this.properties : Map.of());
        // Pin the thread-context classloader to the plugin loader for the duration of every
        // executeAuthenticated call (see TcclPinningConnectorContext). The injected context is fanned out to
        // the metadata / transaction / procedure ops below; wrapping it once here is what extends the
        // "TCCL pinned to the plugin loader" guard (already applied on the scan + catalog-build paths) to the
        // write/DDL/procedure commits, whose lazy iceberg-aws S3-client build otherwise ClassCasts
        // ApacheHttpClientConfigurations across the app/child loader split. For a Kerberos catalog it ALSO runs
        // each op under a plugin-side UGI doAs (pluginAuthenticator): the plugin's FileSystem reads the plugin's
        // own UserGroupInformation copy (hadoop bundled child-first), which the FE-injected app-side
        // authenticator never logs in — so without this the DDL/read hits secured HDFS as SIMPLE auth.
        this.context = new TcclPinningConnectorContext(context, getClass().getClassLoader(),
                this::pluginAuthenticator);
        this.metaCache = CatalogMetaCache.managed(context.getCatalogId(), "iceberg", this.properties);
        this.manifestCache = new IcebergManifestCache(metaCache, this.properties);
        // The latest-snapshot, format and comment caches have no meta.cache.iceberg.<entry> keys of their own; they
        // take the table entry's enable / ttl-second / capacity (the legacy IcebergExternalMetaCache served the
        // latest snapshot from its table entry), so table.enable=false or capacity=0 turns them off with the table
        // cache, as ttl-second=0 already did. The table's max-weight bounds only the table cache; the catalog and
        // FE-global limits still bound these caches.
        CacheSpec tableSpec = cacheSpec("table");
        // Both credential modes load the table for every statement (see tableCache below), so a query reads its latest
        // metadata whatever the TTL. At -1 ("keep until REFRESH") these caches read live as well: a kept snapshot
        // would hide new data from an AUTO materialized view for good, and a kept comment or schema would not match
        // the table that queries read.
        boolean loadsTablePerStatement = isUserSessionEnabled()
                || IcebergScanPlanProvider.restVendedCredentialsEnabled(this.properties);
        long factsTtlSecond = loadsTablePerStatement && tableSpec.getTtlSecond() == CacheSpec.CACHE_NO_TTL
                ? CacheSpec.CACHE_TTL_DISABLE_CACHE : tableSpec.getTtlSecond();
        this.tableFactsCacheSpec = CacheSpec.of(tableSpec.isEnable(), factsTtlSecond, tableSpec.getCapacity());
        // Authorization-sensitive projection (snapshotId/schemaId). Under iceberg.rest.session=user the value is
        // per-user AUTHORIZED metadata that a "can-list-cannot-load" principal must not see. beginQuerySnapshot
        // reads this cache WITHOUT a preceding per-user loadTable, so a shared (table-keyed, no user dimension)
        // hit would bypass the per-user authorization that lives inside loadTable (a metadata disclosure).
        // Disabled (null) for session=user so beginQuerySnapshot re-loads live per-user every call (no stale-authz
        // window); kept for every other flavor (single static identity, no cross-user axis). Mirrors the
        // tableCache/commentCache discipline: session=user => no LIVE cross-query metadata cache.
        this.latestSnapshotCache = isUserSessionEnabled()
                ? null
                : new IcebergLatestSnapshotCache(metaCache, tableFactsCacheSpec, this::loadLatestSnapshotForRefresh);
        // PERF-01 cross-query RAW-table cache. Disabled (null) when the catalog's credentials are
        // query-dependent, because a cached raw Table carries its FileIO's credentials:
        //   - iceberg.rest.session=user: per-user delegated FileIO -> sharing across users leaks credentials.
        //   - REST vended-credentials: the FileIO carries a server-vended token that expires within ~an hour;
        //     iceberg keeps it fresh by reloading the table each query, so a 24h-TTL hit would hand BE an
        //     expired token (403 mid-scan). Both gates are independent; either one disables this layer.
        // The query-scoped fat handle stays on in all cases (its token is fresh within the one query). Same
        // enable/TTL/capacity as the snapshot cache, plus the table entry's own max-weight.
        this.tableCache = loadsTablePerStatement
                ? null
                : new IcebergTableCache(
                        metaCache, tableSpec,
                        this::cachedTableCleanup, catalogResourceTracker, this::loadTableForRefresh);
        // PERF-02: partition-view cache. Authorization-sensitive projection: a shared (table+snapshot-keyed, no
        // user dimension) hit would disclose one user's partition list. Its readers are all downstream of a
        // per-user resolveTableForRead today (so a hit cannot precede authz), but that safety rests entirely on
        // tableCache being null under session=user. Disabled (null) under session=user makes it safe by
        // construction and holds the "session=user => no live cross-query metadata cache" invariant; kept
        // otherwise (single static identity). Readers already tolerate a null cache (loadRawPartitions).
        this.partitionCache = isUserSessionEnabled()
                ? null
                : new IcebergPartitionCache(
                        metaCache, cacheSpec("partition"));
        // PERF-05: table-comment cache, built ONLY for a REST vended-credentials catalog that is NOT session=user.
        // Plain catalogs (tableCache on) already serve the comment path from tableCache; session=user is excluded
        // because a shared comment cache would bypass the per-user loadTable authorization (a metadata disclosure).
        // Comment is pure metadata (no credential) so no gate on the VALUE -- the flavor gate is an authorization
        // decision, not a credential-leak one. Same spec as the snapshot cache (a disabled one still reads live).
        this.commentCache = (IcebergScanPlanProvider.restVendedCredentialsEnabled(this.properties)
                && !isUserSessionEnabled())
                ? new IcebergCommentCache(metaCache, tableFactsCacheSpec, this::loadTableCommentForRefresh)
                : null;
        // PERF-06: derived partition-view cache A (generic ConnectorMetadataCache). Same
        // authorization-sensitive treatment as partitionCache -- disabled (null) under iceberg.rest.session=user so
        // a shared (no user dimension) hit cannot disclose one user's partition view; kept otherwise. Reads its
        // own meta.cache.iceberg.partition_view.(enable|ttl-second|capacity) from the catalog properties via the
        // framework's CacheSpec (default ON / 24h / 1000). Two typed instances (MVCC view + partition-info list).
        this.mvccPartitionViewCache = isUserSessionEnabled()
                ? null
                : new ConnectorMetadataCache<>(metaCache, "iceberg.mvcc-partition-view",
                        "iceberg", "partition_view", this.properties,
                        key -> ScopePath.table(key.getDb(), key.getTable()),
                        IcebergCacheSizeEstimator::estimateMvccPartitionViewEntry);
        this.listPartitionsViewCache = isUserSessionEnabled()
                ? null
                : new ConnectorMetadataCache<>(metaCache, "iceberg.list-partitions-view",
                        "iceberg", "partition_view", this.properties,
                        key -> ScopePath.table(key.getDb(), key.getTable()),
                        IcebergCacheSizeEstimator::estimatePartitionInfoViewEntry);
    }

    /**
     * The background refresh of {@link #tableCache}: loads the raw table from the shared, session-free catalog
     * (the cache exists only when credentials do not depend on the query), as a query's miss does.
     */
    private Table loadTableForRefresh(TableIdentifier identifier) {
        return callForRefresh(identifier,
                () -> newCatalogBackedOps().loadTable(identifier.namespace().toString(), identifier.name()));
    }

    /**
     * The background refresh of {@link #latestSnapshotCache}: the pin a query's miss would compute, from a table
     * whose FileIO (vended credentials included) is closed again after the read.
     */
    private IcebergLatestSnapshotCache.CachedSnapshot loadLatestSnapshotForRefresh(TableIdentifier identifier) {
        return callForRefresh(identifier, () -> newCatalogBackedOps().withTable(
                identifier.namespace().toString(), identifier.name(),
                table -> IcebergConnectorMetadata.latestSnapshotPin(table, catalogProps, context)));
    }

    /** The background refresh of {@link #commentCache}, closing the table's FileIO after the read. */
    private String loadTableCommentForRefresh(TableIdentifier identifier) {
        return callForRefresh(identifier, () -> newCatalogBackedOps().withTable(
                identifier.namespace().toString(), identifier.name(), IcebergConnectorMetadata::tableComment));
    }

    /**
     * Runs a background refresh load as a query's load runs: within the catalog's resource generation, under the
     * connector's authenticated, plugin-pinned context.
     */
    private <T> T callForRefresh(TableIdentifier identifier, Callable<T> load) {
        try {
            return catalogResourceTracker.call(() -> context.executeAuthenticated(load));
        } catch (Exception e) {
            throw new RuntimeException("Failed to refresh cached metadata of Iceberg table " + identifier, e);
        }
    }

    /**
     * Resolves {@code meta.cache.iceberg.table.ttl-second} (default 24h); a blank/unparseable value falls back
     * to the default rather than failing catalog creation (best-effort, mirrors PaimonConnector). {@code 0}
     * disables caching (the no-cache catalog reads the latest snapshot live every query); {@code -1} keeps
     * entries without expiry or background refresh, so they change only on REFRESH.
     */
    static long resolveTableCacheTtlSecond(Map<String, String> properties) {
        String raw = properties.get(TABLE_CACHE_TTL_SECOND);
        if (StringUtils.isBlank(raw)) {
            return DEFAULT_TABLE_CACHE_TTL_SECOND;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            LOG.warn("Invalid {}='{}', falling back to default {}s", TABLE_CACHE_TTL_SECOND, raw,
                    DEFAULT_TABLE_CACHE_TTL_SECOND);
            return DEFAULT_TABLE_CACHE_TTL_SECOND;
        }
    }

    private CacheSpec cacheSpec(String entryName) {
        CacheSpec defaults = CacheSpec.of(
                true, resolveTableCacheTtlSecond(this.properties), DEFAULT_TABLE_CACHE_CAPACITY);
        return CacheSpec.fromProperties(this.properties, "iceberg", entryName, defaults);
    }

    /**
     * Whether a metadata cache weight limit applies to this catalog: the FE-global limit, the catalog's
     * {@code meta.cache.max-weight}, or the {@code max-weight} of one of {@link #WEIGHTED_CACHE_ENTRIES}. The
     * catalog options then leave the Iceberg SDK manifest content cache off unless the user enables it, because
     * that cache keeps manifests per FileIO outside every Doris limit.
     */
    boolean hasMetaCacheWeightLimit() {
        if (metaCache.hasEnclosingWeightLimit()) {
            return true;
        }
        for (String entry : WEIGHTED_CACHE_ENTRIES) {
            if (cacheSpec(entry).isWeightBounded()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session) {
        return new IcebergConnectorMetadata(newCatalogBackedOps(session), catalogProps, context,
                latestSnapshotCache, tableCache, partitionCache, commentCache,
                mvccPartitionViewCache, listPartitionsViewCache, catalogResourceTracker);
    }

    /**
     * True for a handle this connector produced (an {@link IcebergTableHandle}). Tested against this connector's
     * OWN in-loader type, so a heterogeneous hms gateway that embeds this connector as a sibling can route a
     * foreign iceberg handle here without casting it across the plugin classloader split. Returns false for any
     * other connector's handle (e.g. a hudi sibling's), so the gateway keeps looking.
     */
    @Override
    public boolean ownsHandle(ConnectorTableHandle handle) {
        return handle instanceof IcebergTableHandle;
    }

    /**
     * Eagerly validates connectivity during CREATE CATALOG (when {@code test_connection=true}).
     * Runs two probes so bad configurations fail fast instead of at first query:
     * <ul>
     *   <li><b>Metastore</b> (any {@code iceberg.catalog.type}): lists namespaces, forcing a real
     *       round-trip that validates the URI, auth (OAuth2/SigV4, Kerberos) and warehouse config.</li>
     *   <li><b>Storage</b>: HEADs the warehouse location with the user-declared S3 credentials,
     *       mirroring fe-core's S3ConnectivityTester so wrong keys are rejected up front.</li>
     * </ul>
     */
    @Override
    public ConnectorTestResult testConnection(ConnectorSession session) {
        String catalogType = properties.getOrDefault(
                IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, "");

        // -- Metastore probe (REST, HMS, Glue, DLF, S3Tables) --
        // Listing databases forces a real round-trip that validates the URI, auth and warehouse config.
        // This used to be REST-only here, which silently dropped the HMS/Glue/S3Tables coverage the legacy
        // fe-core Iceberg{HMS,Glue,S3Tables}ConnectivityTester family provided.
        if (probesMetastore(catalogType)) {
            try {
                getMetadata(session).listDatabaseNames(session);
            } catch (Exception e) {
                LOG.warn("Iceberg metastore connectivity test failed for catalog '{}'",
                        context.getCatalogName(), e);
                return ConnectorTestResult.failure(metaFailureMessage(catalogType, e));
            }
        }

        // -- Storage probe (only when the bound S3-compatible storage has static credentials) --
        ConnectorTestResult storageResult = probeStorage(catalogType);
        if (storageResult != null) {
            return storageResult;
        }
        return ConnectorTestResult.success();
    }

    /**
     * Probes the object store with the user-declared S3 credentials. Returns a failure result if
     * the store is unreachable or the credentials are rejected, or {@code null} when the check
     * passes or is not applicable (no S3 credentials, or no resolvable s3:// location).
     */
    private ConnectorTestResult probeStorage(String catalogType) {
        Optional<S3CompatibleFileSystemProperties> chosenStorage =
                IcebergCatalogFactory.chooseS3Compatible(storage().getStorageProperties());
        if (chosenStorage.isEmpty() || !chosenStorage.get().hasStaticCredentials()
                || isBlank(chosenStorage.get().getEndpoint())) {
            // No S3 credentials supplied: nothing to probe.
            return null;
        }
        String location = resolveS3TestLocation(catalogType);
        if (location == null) {
            // Could not determine an s3:// location to probe (e.g. a non-REST catalog whose
            // warehouse is not an s3:// path). Skip rather than fail a check we cannot perform.
            LOG.info("Skipping Iceberg storage connectivity probe for catalog '{}': "
                    + "no s3:// warehouse location resolved", context.getCatalogName());
            return null;
        }

        // Map Doris s3.* keys to Iceberg S3FileIO keys and force static credentials (disable
        // remote/vended signing) so the probe validates exactly what the user configured.
        Map<String, String> ioProps = buildStorageProbeProperties(catalogType, chosenStorage.get(), properties);

        // Load S3FileIO reflectively via CatalogUtil so this module needs no compile-time AWS SDK
        // dependency; the AWS SDK is resolved from the shared runtime classpath at execution time.
        // Pin the TCCL to the plugin loader for the probe: iceberg-aws builds its S3 client lazily and
        // resolves its org.apache.iceberg.aws.*HttpClientConfigurations class via DynMethods (default loader =
        // TCCL). This CREATE-CATALOG thread runs under the default 'app' TCCL, which would return the
        // fe-core copy of the class and ClassCast against the child-loaded plugin copy the rest of the
        // iceberg-aws stack uses — the SAME split-brain TcclPinningConnectorContext guards on the commit
        // path. Unlike the metastore probe (which routes through executeAuthenticated), this path is not
        // pinned by the context, so it must pin here.
        FileIO io = null;
        ClassLoader previousTccl = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(getClass().getClassLoader());
            io = CatalogUtil.loadFileIO("org.apache.iceberg.aws.s3.S3FileIO", ioProps, null);
            // exists() issues a HEAD: a 404 (missing object) returns false and is fine, but
            // endpoint/credential failures (e.g. 403) throw — which is what we want to catch.
            io.newInputFile(location).exists();
        } catch (Exception e) {
            LOG.warn("Iceberg storage connectivity test failed for catalog '{}'",
                    context.getCatalogName(), e);
            return ConnectorTestResult.failure(storageFailureMessage(e));
        } finally {
            Thread.currentThread().setContextClassLoader(previousTccl);
            if (io != null) {
                try {
                    io.close();
                } catch (Exception ignored) {
                    // best-effort cleanup
                }
            }
        }

        // FE can reach the warehouse — now make sure BE can too. FE and BE routinely sit on different
        // networks, so a warehouse that only FE reaches would pass CREATE CATALOG and then fail every
        // scan. The engine owns the round-trip (it needs the backend registry); we only hand it the
        // BE-facing credentials and the location to try.
        return probeStorageFromBackend(location);
    }

    static Map<String, String> buildStorageProbeProperties(String catalogType,
            S3CompatibleFileSystemProperties storageProperties, Map<String, String> catalogProperties) {
        String endpoint = storageProperties.getEndpoint();
        if (IcebergCatalogProperties.TYPE_DLF.equalsIgnoreCase(catalogType)
                && "OSS".equals(storageProperties.providerName())) {
            endpoint = DLFCatalog.toS3CompatibleEndpoint(endpoint, storageProperties.getRegion());
        }
        // The storage binder is the source of truth because DLF aliases are not necessarily present as s3.* keys.
        Map<String, String> ioProps = new HashMap<>();
        ioProps.put("s3.endpoint", endpoint);
        ioProps.put("s3.access-key-id", storageProperties.getAccessKey());
        ioProps.put("s3.secret-access-key", storageProperties.getSecretKey());
        ioProps.put("s3.path-style-access", storageProperties.getUsePathStyle());
        ioProps.put("s3.remote-signing-enabled", "false");
        if (!isBlank(storageProperties.getSessionToken())) {
            ioProps.put("s3.session-token", storageProperties.getSessionToken());
        }
        if (!isBlank(storageProperties.getRegion())) {
            ioProps.put("client.region", storageProperties.getRegion());
        }
        // The probe builds its own S3FileIO, so it must reach the store the way the catalog does: same HTTP client
        // and proxy settings, and the same default client type as every other iceberg AWS client.
        for (Map.Entry<String, String> e : catalogProperties.entrySet()) {
            if (e.getKey().startsWith(HTTP_CLIENT_PROPERTY_PREFIX)) {
                ioProps.put(e.getKey(), e.getValue());
            }
        }
        IcebergCatalogFactory.applyDefaultAwsHttpClient(ioProps);
        return ioProps;
    }

    /**
     * Asks a backend to reach {@code location} with the catalog's BE-facing credentials. Returns a failure
     * result if the backend rejects it, or {@code null} when it passes (or when there is no backend to ask,
     * or the catalog has no static storage credentials to send — e.g. a REST catalog with vended ones).
     */
    ConnectorTestResult probeStorageFromBackend(String location) {
        Map<String, String> backendProps = new HashMap<>(storage().getBackendStorageProperties());
        if (backendProps.isEmpty()) {
            return null;
        }
        // BE reads the bucket out of this key and dereferences it unconditionally — never omit it.
        backendProps.put(BE_TEST_LOCATION, location);
        try {
            storage().testBackendStorageConnectivity(TStorageBackendType.S3.getValue(), backendProps);
            return null;
        } catch (Exception e) {
            LOG.warn("Iceberg storage connectivity test failed on the compute node for catalog '{}'",
                    context.getCatalogName(), e);
            return ConnectorTestResult.failure(storageBackendFailureMessage(e));
        }
    }

    /**
     * Resolves an {@code s3://} location to probe. Prefers an explicit S3 {@code warehouse} in the
     * catalog properties; for REST catalogs falls back to the server-merged warehouse location
     * (Iceberg {@code warehouse} or Polaris {@code default-base-location}).
     */
    private String resolveS3TestLocation(String catalogType) {
        String warehouse = properties.get(CatalogProperties.WAREHOUSE_LOCATION);
        if (IcebergCatalogProperties.TYPE_DLF.equalsIgnoreCase(catalogType)
                && warehouse != null && warehouse.trim().toLowerCase(Locale.ROOT).startsWith("oss://")) {
            // Reuse the selected storage binding so a virtual-hosted OSS authority is reduced to
            // its real bucket before both FE and BE probes consume the S3-compatible location.
            warehouse = storage().normalizeStorageUri(warehouse.trim());
        }
        String location = toS3Location(warehouse);
        if (location != null) {
            return location;
        }
        if (IcebergCatalogProperties.TYPE_REST.equalsIgnoreCase(catalogType)) {
            Catalog catalog = getOrCreateCatalog();
            // The server-merged config (Iceberg warehouse / Polaris default-base-location) lives on the REST
            // session catalog we now hold (the wrapped RESTSessionCatalog; its properties() delegates to the raw
            // one, exactly what RESTCatalog.properties() returned). Fall back to a bare RESTCatalog defensively.
            Map<String, String> merged = null;
            BaseViewSessionCatalog sc = restSessionCatalog;
            if (sc != null) {
                merged = sc.properties();
            } else if (catalog instanceof RESTCatalog) {
                merged = ((RESTCatalog) catalog).properties();
            }
            if (merged != null) {
                location = toS3Location(merged.get(CatalogProperties.WAREHOUSE_LOCATION));
                if (location == null) {
                    location = toS3Location(merged.get(REST_DEFAULT_BASE_LOCATION));
                }
            }
        }
        return location;
    }

    /**
     * Builds the metastore-connectivity failure message. The wording deliberately contains both
     * the catalog-type tag (e.g. {@code "Iceberg REST"}) and the phrase
     * {@code "connectivity test failed"} so CREATE CATALOG surfaces a stable, actionable error.
     */
    /**
     * True for the catalog types that talk to a remote metastore, which is exactly the set the legacy
     * fe-core coordinator built a {@code MetaConnectivityTester} for (Iceberg HMS / Glue / REST / S3Tables).
     * Filesystem-backed catalogs ({@code hadoop}, and an unset type) had no tester there and get none here:
     * their "metastore" is the warehouse itself, which the storage probe below covers.
     */
    static boolean probesMetastore(String catalogType) {
        return IcebergCatalogProperties.TYPE_REST.equalsIgnoreCase(catalogType)
                || IcebergCatalogProperties.TYPE_HMS.equalsIgnoreCase(catalogType)
                || IcebergCatalogProperties.TYPE_GLUE.equalsIgnoreCase(catalogType)
                || IcebergCatalogProperties.TYPE_S3_TABLES.equalsIgnoreCase(catalogType)
                || IcebergCatalogProperties.TYPE_DLF.equalsIgnoreCase(catalogType);
    }

    static String metaFailureMessage(String catalogType, Throwable cause) {
        String tag = isBlank(catalogType) ? "Iceberg" : "Iceberg " + catalogType.toUpperCase(Locale.ROOT);
        return tag + " connectivity test failed: " + rootCauseMessage(cause);
    }

    static String storageFailureMessage(Throwable cause) {
        return "Storage connectivity test failed: " + rootCauseMessage(cause);
    }

    /**
     * The compute-node variant. The {@code (compute node)} tag is what tells an operator the warehouse is
     * fine from FE and the problem is BE-side (a different network or credential set) — the legacy fe-core
     * coordinator drew the same distinction.
     */
    static String storageBackendFailureMessage(Throwable cause) {
        return "Storage connectivity test failed (compute node): " + rootCauseMessage(cause);
    }

    /** Normalizes and returns {@code value} if it is an s3/s3a/s3n URI, otherwise {@code null}. */
    static String toS3Location(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.matches("^(s3|s3a|s3n)://.+")) {
            return trimmed.replaceFirst("^s3[an]://", "s3://");
        }
        return null;
    }

    /** Returns the message of the deepest cause, falling back to its simple class name. */
    static String rootCauseMessage(Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String msg = root.getMessage();
        return msg != null ? msg : root.getClass().getSimpleName();
    }

    private static boolean isBlank(String s) {
        return s == null || s.trim().isEmpty();
    }

    /**
     * Build the {@link IcebergCatalogOps} seam over the lazily-built live catalog, threading the listing-parity
     * gating mirrored from legacy {@code IcebergMetadataOps} (a single per-catalog ops that carried this for ALL
     * of metadata/scan/write/procedure): nested-namespace recursion is REST-only and flag-gated; view filtering
     * is REST-flag-gated; a configured {@code external_catalog.name} roots namespaces (REST 3-level
     * {@code <db>.<table>} living under {@code [<db>, <cat>]}). ALL FOUR call sites (getMetadata + the three
     * provider getters) share this so they resolve namespaces identically — in particular {@code loadTable} (the
     * only seam method scan/write/procedure use) must honour {@code external_catalog.name} or 3-level REST
     * catalogs resolve to the wrong namespace.
     */
    private IcebergCatalogOps newCatalogBackedOps() {
        String flavor = catalogProps.getFlavor();
        boolean restFlavor = IcebergCatalogProperties.TYPE_REST.equals(flavor);
        boolean nestedNamespaceEnabled = restProperties.isNestedNamespaceEnabled();
        boolean viewEnabled = restProperties.isViewEnabled();
        Optional<String> externalCatalogName =
                catalogProps.getExternalCatalogName();
        Catalog sharedCatalog = getOrCreateCatalog();
        // Plain REST now holds the bare (wrapped) RESTSessionCatalog: its asCatalog(empty) is a Catalog +
        // SupportsNamespaces but NOT a ViewCatalog, so inject the view facet asViewCatalog(empty) explicitly (what
        // the all-in-one RESTCatalog used to carry inline). session=user routes views per-user elsewhere, so the
        // shared path keeps its existing behavior (no injection here).
        BaseViewSessionCatalog sc = restSessionCatalog;
        if (sc != null && !isUserSessionEnabled()) {
            ViewCatalog sharedViewCatalog = sc.asViewCatalog(SessionCatalog.SessionContext.createEmpty());
            return new IcebergCatalogOps.CatalogBackedIcebergCatalogOps(sharedCatalog, sharedViewCatalog,
                    restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName, this::cachedTableCleanup);
        }
        return new IcebergCatalogOps.CatalogBackedIcebergCatalogOps(sharedCatalog,
                restFlavor, nestedNamespaceEnabled, viewEnabled, externalCatalogName, this::cachedTableCleanup);
    }

    /**
     * Session-aware variant used by {@link #getMetadata}: for a {@code iceberg.rest.session=user} catalog it
     * routes through the per-request delegated catalog + view catalog (FAIL-CLOSED — a session that carries no
     * delegated credential is rejected by {@code IcebergSessionCatalogAdapter.delegatedCatalog}, never served a
     * shared identity), so metadata reads are authorized as the querying user. For every other catalog it is
     * identical to {@link #newCatalogBackedOps()} (the shared catalog). getMetadata is invoked per operation with
     * the current session, so resolving the per-user catalog here covers each metadata call (#63068 parity).
     */
    private IcebergCatalogOps newCatalogBackedOps(ConnectorSession session) {
        if (!isUserSessionEnabled()) {
            return newCatalogBackedOps();
        }
        getOrCreateCatalog();  // ensure the shared RESTSessionCatalog + adapter are built
        IcebergSessionCatalogAdapter adapter = sessionCatalogAdapter;
        Catalog perUserCatalog = adapter.delegatedCatalog(session);
        ViewCatalog perUserViewCatalog = adapter.delegatedViewCatalog(session);
        boolean nestedNamespaceEnabled = restProperties.isNestedNamespaceEnabled();
        boolean viewEnabled = restProperties.isViewEnabled();
        Optional<String> externalCatalogName =
                catalogProps.getExternalCatalogName();
        // restFlavor is unconditionally true here (isUserSessionEnabled() ⇒ a REST catalog).
        return new IcebergCatalogOps.CatalogBackedIcebergCatalogOps(perUserCatalog, perUserViewCatalog,
                true, nestedNamespaceEnabled, viewEnabled, externalCatalogName, this::cachedTableCleanup);
    }

    /**
     * REFRESH TABLE hook: drop the cached latest snapshot for one table so the next query re-pins live
     * (mirrors PaimonConnector). The names are the REMOTE db/table (RefreshManager passes remote names, the
     * same form {@link IcebergConnectorMetadata#beginQuerySnapshot} keys on). The manifest cache is path-keyed
     * and intentionally NOT cleared here (legacy IcebergExternalMetaCache parity — db/table invalidation keeps
     * manifest entries; only a REFRESH CATALOG, i.e. connector rebuild, drops them).
     */
    @Override
    public void invalidateTable(String dbName, String tableName) {
        metaCache.invalidateTable(dbName, tableName);
    }

    /**
     * REFRESH DATABASE hook (also reached by a Doris-issued {@code DROP DATABASE} via the generic
     * {@code PluginDrivenExternalCatalog} dropDb hook, and by the hive gateway's
     * {@code forEachBuiltSibling} for an iceberg-on-HMS sibling): drop the cached latest snapshot for
     * EVERY table in one database so the next query re-pins live. Db-scoped analogue of
     * {@link #invalidateTable}; the name is the REMOTE db name (RefreshManager / the dropDb hook pass
     * remote names). Without this override iceberg inherited the SPI no-op default, so REFRESH DATABASE
     * and DROP DATABASE (incl. its FORCE table cascade, which bypasses per-table invalidateTable) left
     * the snapshot pins stale up to the TTL. The path-keyed manifest cache is intentionally NOT cleared
     * (legacy parity — only REFRESH CATALOG drops manifests).
     */
    @Override
    public void invalidateDb(String dbName) {
        metaCache.invalidateDatabase(dbName);
    }

    /**
     * REFRESH CATALOG hook: drop ALL of this catalog's connector-owned caches. Clears both the latest-snapshot
     * cache and the (path-keyed) manifest cache — mirroring legacy {@code IcebergExternalMetaCache}'s
     * catalog-wide {@code group.invalidateAll()}, which dropped table (latest-snapshot projection) AND manifest
     * entries. Unlike {@link #invalidateTable} (REFRESH TABLE, which keeps manifest entries), the catalog-level
     * invalidation flushes manifests too.
     */
    @Override
    public void invalidateAll() {
        metaCache.invalidateCatalog();
        manifestCache.clearStats();
    }

    /**
     * Restore the legacy single-knob semantics: {@code meta.cache.iceberg.table.ttl-second} also governs the FE
     * schema cache (the SPI routes iceberg schema to the generic schema cache keyed by
     * {@code schema.cache.ttl-second}), so a no-cache catalog ({@code ttl-second=0}) serves FRESH schema after
     * external DDL (mirrors {@code PaimonConnector.schemaCacheTtlSecondOverride}). Absent -> no override (engine
     * default TTL). Do NOT reuse {@link #resolveTableCacheTtlSecond}, which substitutes the 24h default for a
     * blank value and would defeat the engine default. Whenever the latest snapshot is read live
     * ({@link #tableFactsCacheSpec}: also for {@code enable=false}, {@code capacity=0}, and {@code -1} in a catalog
     * that loads the table for every statement), the schema it names must not come from the name-keyed schema cache
     * either, or DESC would keep listing a column that a query no longer binds after an external rename.
     */
    @Override
    public OptionalLong schemaCacheTtlSecondOverride() {
        if (!tableFactsCacheSpec.isCacheEnabled()) {
            return OptionalLong.of(0L);
        }
        String raw = properties.get(TABLE_CACHE_TTL_SECOND);
        if (raw == null || raw.trim().isEmpty()) {
            return OptionalLong.empty();
        }
        try {
            return OptionalLong.of(Long.parseLong(raw.trim()));
        } catch (NumberFormatException e) {
            return OptionalLong.empty();
        }
    }

    /** Test-only: the manifest cache, so cache tests can assert REFRESH CATALOG ({@link #invalidateAll}) drops it. */
    IcebergManifestCache manifestCacheForTest() {
        return manifestCache;
    }

    /** Test-only: the cross-query table cache, or {@code null} when disabled by the credential gate (PERF-01). */
    IcebergTableCache tableCacheForTest() {
        return tableCache;
    }

    /** Test-only: the latest-snapshot cache, or {@code null} when disabled for a session=user catalog. */
    IcebergLatestSnapshotCache latestSnapshotCacheForTest() {
        return latestSnapshotCache;
    }

    /** Test-only: the cross-query partition-view cache (PERF-02), or {@code null} for a session=user catalog. */
    IcebergPartitionCache partitionCacheForTest() {
        return partitionCache;
    }

    /** Test-only: the table-comment cache (PERF-05), or {@code null} unless vended-credentials and non-session. */
    IcebergCommentCache commentCacheForTest() {
        return commentCache;
    }

    /** Test-only: the derived MVCC partition-view cache (PERF-06), or {@code null} for a session=user catalog. */
    ConnectorMetadataCache<ConnectorMvccPartitionView> mvccPartitionViewCacheForTest() {
        return mvccPartitionViewCache;
    }

    /** Test-only: the derived listPartitions view cache (PERF-06), or {@code null} for a session=user catalog. */
    ConnectorMetadataCache<List<ConnectorPartitionInfo>> listPartitionsViewCacheForTest() {
        return listPartitionsViewCache;
    }

    @Override
    public ConnectorScanPlanProvider getScanPlanProvider() {
        // Mirrors PaimonConnector.getScanPlanProvider: build a fresh provider per call over the lazily-built
        // live catalog. Scan planning resolves the table via catalogOps.loadTable, which honours
        // external_catalog.name (REST 3-level catalogs), so it must share getMetadata's fully-threaded ops
        // (newCatalogBackedOps) — the listing-only flags (nested-namespace / view) are inert on this path but
        // threaded for parity with the legacy single per-catalog IcebergMetadataOps.
        return new IcebergScanPlanProvider(catalogProps,
                this::newCatalogBackedOps, context, manifestCache,
                tableCache, catalogResourceTracker);
    }

    @Override
    public ConnectorWritePlanProvider getWritePlanProvider() {
        // Mirrors getScanPlanProvider: a fresh provider per call over the lazily-built live catalog. The
        // provider builds the TIcebergTableSink and binds the write to the executor-opened
        // IcebergConnectorTransaction. It resolves the target via catalogOps.loadTable, so it shares the
        // fully-threaded ops (newCatalogBackedOps) — external_catalog.name must apply to INSERT/DELETE/MERGE.
        return new IcebergWritePlanProvider(catalogProps,
                this::newCatalogBackedOps, context, catalogResourceTracker);
    }

    @Override
    public ConnectorProcedureOps getProcedureOps() {
        // Mirrors getWritePlanProvider: a fresh provider per call over the lazily-built live catalog. The
        // provider loadTable()s the target and runs the procedure body (P6.4-T03/T04). It resolves the target
        // via catalogOps.loadTable, so it shares the fully-threaded ops (newCatalogBackedOps) —
        // external_catalog.name must apply to ALTER TABLE ... EXECUTE on REST 3-level catalogs.
        return new IcebergProcedureOps(properties,
                this::newCatalogBackedOps, context, catalogResourceTracker);
    }

    /**
     * Iceberg exposes point-in-time snapshots, so it declares {@code SUPPORTS_MVCC_SNAPSHOT} (the gate for the
     * generic {@code PluginDrivenMvccExternalTable}, which drives {@code beginQuerySnapshot}/{@code
     * resolveTimeTravel}/{@code applySnapshot}). The capability is consumed only on the plugin-driven path,
     * which is how iceberg is served since its cutover.
     */
    @Override
    public Set<ConnectorCapability> getCapabilities() {
        // SUPPORTS_COLUMN_AUTO_ANALYZE: legacy IcebergExternalTable is in the auto-analyze whitelist and is
        // forced to FULL analyze; the generic statistics collector reproduces both ONLY under this capability,
        // so post-cutover iceberg keeps background per-column stats (CBO quality). Inert pre-cutover (P6.6).
        // SUPPORTS_TOPN_LAZY_MATERIALIZE: legacy IcebergExternalTable.class is in MaterializeProbeVisitor's
        // supported set; the generic probe reproduces that ONLY under this capability, so post-cutover iceberg
        // keeps Top-N lazy materialization (query latency). The BE rowid plumbing is already generic. Inert
        // pre-cutover (P6.6).
        // SUPPORTS_SHOW_CREATE_DDL: legacy IcebergExternalTable rendered LOCATION + PROPERTIES + PARTITION BY
        // + ORDER BY in SHOW CREATE TABLE (and IcebergExternalDatabase rendered LOCATION in SHOW CREATE
        // DATABASE); the generic plugin-driven render arm reproduces that ONLY under this capability
        // (the connector pre-renders the partition/sort clauses under the show.* reserved keys, and getDatabase
        // surfaces the namespace location). Inert pre-cutover (P6.6).
        // SUPPORTS_VIEW: legacy IcebergExternalTable resolves isView() from catalog.viewExists and
        // IcebergExternalCatalog merges listViewNames back into SHOW TABLES; the generic plugin-driven path
        // reproduces both ONLY under this capability (PluginDrivenExternalTable.isView() consults the connector,
        // and listTableNamesFromRemote re-merges the connector's listViewNames), so post-cutover iceberg views
        // remain visible/queryable/droppable. Inert pre-cutover (P6.6).
        // SUPPORTS_NESTED_COLUMN_PRUNE: legacy IcebergExternalTable.class returns true from
        // LogicalFileScan.supportPruneNestedColumn (and SlotTypeReplacer rewrites the nested access path to
        // iceberg field-ids); the generic plugin-driven path reproduces both ONLY under this capability, so
        // post-cutover iceberg keeps reading just the accessed STRUCT/ARRAY/MAP sub-fields (read-amplification
        // avoidance). Correct only because the connector also carries per-field ids down its column tree
        // (parseSchema withUniqueId + IcebergTypeMapping withChildrenFieldIds), which the BE field-id scan
        // path matches nested leaves by; without them a nested leaf reads NULL. Inert pre-cutover (P6.6).
        // SUPPORTS_FIELD_ID_ACCESS_PATH: those same per-field ids are what the access-path rewrite addresses by,
        // so iceberg declares BOTH bits. They are separate because a connector without field ids (paimon, fluss)
        // honours a pruned nested type while being addressed by name, and rewriting its paths to ids would emit
        // "-1" segments BE matches against nothing.
        // SUPPORTS_STORAGE_PREDICATE_PRUNING: native Iceberg data scans use the Parquet/ORC readers that can
        // consume inferred bare-column ranges for min/max pruning. PluginDrivenSysExternalTable opts metadata
        // tables out separately, so this catalog-wide declaration applies only to normal data-table scans.
        // SUPPORTS_METADATA_PRELOAD: legacy IcebergExternalTable.supportsExternalMetadataPreload returns true so
        // the planner async pre-warms schema/snapshot before taking the read lock; the generic plugin-driven
        // path reproduces this ONLY under this capability (PluginDrivenExternalTable.supportsExternalMetadataPreload),
        // so post-cutover iceberg keeps async pre-load instead of degrading to synchronous bind-time load. Pure
        // lock-latency optimization, opt-in via enable_preload_external_metadata. Inert pre-cutover (P6.6).
        // SUPPORTS_SORT_ORDER: iceberg is the only engine that accepts a create-time write sort order
        // (CREATE TABLE ... ORDER BY (...)). fe-core admits the ORDER BY clause for a plugin-driven CREATE TABLE
        // ONLY under this capability (replacing the legacy engine-name "iceberg" gate); the sort-column validation
        // (existence / type / duplicates) runs connector-side in IcebergConnectorMetadata.createTable.
        // SUPPORTS_NESTED_VARBINARY_TYPES: iceberg has a native BINARY type to store VARBINARY in.
        // SUPPORTS_WRITE_ONLY_DEFAULTS: an iceberg write-default applies to new rows only, so it lives in the
        // writer schema (IcebergWriteSchemaContext) and not in the read schema. fe-core resolves DEFAULT(column)
        // against the writer schema pinned for the write target and rejects it in a plain SELECT, instead of
        // answering NULL from the read schema.
        EnumSet<ConnectorCapability> capabilities = EnumSet.of(ConnectorCapability.SUPPORTS_MVCC_SNAPSHOT,
                ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE,
                ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE,
                ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL,
                ConnectorCapability.SUPPORTS_VIEW,
                ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE,
                ConnectorCapability.SUPPORTS_FIELD_ID_ACCESS_PATH,
                ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING,
                ConnectorCapability.SUPPORTS_METADATA_PRELOAD,
                ConnectorCapability.SUPPORTS_SORT_ORDER,
                ConnectorCapability.SUPPORTS_NESTED_VARBINARY_TYPES,
                ConnectorCapability.SUPPORTS_NESTED_COLUMN_SCHEMA_CHANGE,
                ConnectorCapability.SUPPORTS_NESTED_SPATIAL_TYPES,
                ConnectorCapability.SUPPORTS_WRITE_ONLY_DEFAULTS);
        // SUPPORTS_USER_SESSION: only a REST catalog configured iceberg.rest.session=user projects the querying
        // user's delegated credential onto a per-request Iceberg REST SessionCatalog (#63068 re-migration). This
        // gates FE credential injection + shared-cache bypass; every other flavor/config authenticates with a
        // single static catalog identity and must NOT declare it (least-privilege).
        if (isUserSessionEnabled()) {
            capabilities.add(ConnectorCapability.SUPPORTS_USER_SESSION);
        }
        // SUPPORTS_VIEW_METADATA: only iceberg.view.dialect-mode=true on a REST or HMS catalog moves view reads
        // to the engine's dialect-aware path. Without it the engine keeps reading one getViewDefinition per view.
        if (catalogProps.viewDialectModeEnabled()) {
            capabilities.add(ConnectorCapability.SUPPORTS_VIEW_METADATA);
        }
        // SUPPORTS_VIEW_DIALECT_WRITE: ALTER VIEW ... ADD/MODIFY DIALECT, only for an HMS catalog in dialect mode,
        // whose commit compares the view's metadata location (see IcebergViewDialectWriter). Decided from the catalog's
        // properties alone, so a catalog whose Hive configuration disables Iceberg's metastore lock declares it too,
        // and the write itself refuses that catalog (IcebergConnectorMetadata.alterViewDialect).
        if (catalogProps.viewDialectWritesEnabled()) {
            capabilities.add(ConnectorCapability.SUPPORTS_VIEW_DIALECT_WRITE);
        }
        return capabilities;
    }

    /**
     * Whether this catalog is a REST catalog configured {@code iceberg.rest.session=user} — the single gate for
     * the per-user session machinery (capability declaration, the shared {@code RESTSessionCatalog} build, and
     * the session-aware catalog routing). {@code IcebergRestMetaStoreProperties.validate} has already enforced
     * that {@code session=user} implies {@code security.type=oauth2}.
     */
    boolean isUserSessionEnabled() {
        return restProperties.isUserSession()
                && IcebergCatalogProperties.TYPE_REST.equals(catalogProps.getFlavor());
    }

    /**
     * Closes a table's FileIO when the cached raw table owns it. Glue and S3Tables create a per-table
     * S3FileIO; REST tables are closed only when they do not share the catalog-level FileIO. Other catalog
     * flavors are left untouched because they may share a catalog-level FileIO.
     */
    private Runnable cachedTableCleanup(Table table) {
        return cachedTableCleanup(table, catalogProps.getFlavor(), restSessionCatalog);
    }

    static Runnable cachedTableCleanup(Table table, String flavor) {
        return cachedTableCleanup(table, flavor, null);
    }

    private static Runnable cachedTableCleanup(Table table, String flavor, Object catalog) {
        if (table == null) {
            return () -> { };
        }
        boolean tableOwned = false;
        try {
            if (IcebergCatalogProperties.TYPE_GLUE.equals(flavor)
                    || IcebergCatalogProperties.TYPE_S3_TABLES.equals(flavor)) {
                tableOwned = true;
            } else if (IcebergCatalogProperties.TYPE_REST.equals(flavor)) {
                FileIO producingCatalogFileIo = takeRestTableCatalogFileIo(table);
                FileIO catalogFileIO = producingCatalogFileIo != null
                        ? producingCatalogFileIo : restCatalogFileIO(catalog);
                tableOwned = catalogFileIO != null
                        ? shouldCloseTableFileIO(flavor, table.io(), catalogFileIO)
                        : table.io() instanceof VendedS3FileIO
                                || (table.io() instanceof SupportsStorageCredentials
                                && !((SupportsStorageCredentials) table.io()).credentials().isEmpty());
            }
        } catch (Exception e) {
            LOG.warn("Failed to determine Iceberg table FileIO ownership", e);
        }
        if (!tableOwned) {
            return () -> { };
        }
        FileIO tableFileIO = table.io();
        return () -> {
            try {
                tableFileIO.close();
            } catch (Exception e) {
                LOG.warn("Failed to close Iceberg table FileIO", e);
            }
        };
    }

    static boolean shouldCloseTableFileIO(String flavor, FileIO tableFileIO, FileIO catalogFileIO) {
        if (IcebergCatalogProperties.TYPE_GLUE.equals(flavor)
                || IcebergCatalogProperties.TYPE_S3_TABLES.equals(flavor)) {
            return true;
        }
        return IcebergCatalogProperties.TYPE_REST.equals(flavor)
                && catalogFileIO != null && tableFileIO != catalogFileIO;
    }

    static void recordRestTableCatalogFileIo(Table table, FileIO fileIo) {
        REST_TABLE_CATALOG_FILE_IO.put(table, fileIo);
    }

    static FileIO takeRestTableCatalogFileIo(Table table) {
        return REST_TABLE_CATALOG_FILE_IO.remove(table);
    }

    static FileIO restCatalogFileIO(Object catalog) {
        Object current = catalog;
        try {
            if (current instanceof ReauthenticatingRestSessionCatalog) {
                current = ((ReauthenticatingRestSessionCatalog) current).currentDelegate();
            }
            if (current instanceof RESTCatalog) {
                Field sessionCatalogField = RESTCatalog.class.getDeclaredField("sessionCatalog");
                sessionCatalogField.setAccessible(true);
                current = sessionCatalogField.get(current);
            }
            if (current instanceof RESTSessionCatalog) {
                Field ioField = RESTSessionCatalog.class.getDeclaredField("io");
                ioField.setAccessible(true);
                return (FileIO) ioField.get(current);
            }
        } catch (Exception e) {
            LOG.warn("Failed to identify REST catalog FileIO; skip per-table close to protect shared IO", e);
        }
        return null;
    }

    private synchronized Catalog getOrCreateCatalog() {
        if (closed) {
            throw new IllegalStateException("Iceberg connector is already closed");
        }
        if (icebergCatalog == null) {
            icebergCatalog = createCatalog();
        }
        return icebergCatalog;
    }

    private Catalog createCatalog() {
        String flavor = catalogProps.getFlavor();
        if (flavor == null) {
            throw new DorisConnectorException(
                    "Missing '" + IcebergCatalogProperties.ICEBERG_CATALOG_TYPE + "' property");
        }

        Optional<S3CompatibleFileSystemProperties> chosenS3 =
                IcebergCatalogFactory.chooseS3Compatible(storage().getStorageProperties());
        String catalogName = IcebergCatalogFactory.resolveCatalogName(catalogProps, context.getCatalogName());

        // s3tables is bespoke: it is NOT built via CatalogUtil.buildIcebergCatalog. Legacy
        // IcebergS3TablesMetaStoreProperties hand-builds an S3TablesClient and calls the 3-arg
        // S3TablesCatalog.initialize(name, opts, client). Routed before the CatalogUtil flavor switch.
        if (IcebergCatalogProperties.TYPE_S3_TABLES.equals(flavor)) {
            return createS3TablesCatalog(catalogName, chosenS3);
        }

        if (IcebergCatalogProperties.TYPE_DLF.equals(flavor)) {
            return createDlfCatalog(catalogName, chosenS3);
        }

        Map<String, String> catalogOptions =
                IcebergCatalogFactory.buildCatalogProperties(catalogProps, chosenS3, hasMetaCacheWeightLimit());
        Map<String, String> storageHadoopConfig = buildStorageHadoopConfig();

        Configuration conf;
        switch (flavor) {
            case IcebergCatalogProperties.TYPE_HMS: {
                // Reuse the shared metastore-spi parser (Q2=B bindForType): iceberg passes its own flavor token
                // so the metastore-spi never learns iceberg.catalog.type. Only toHiveConfOverrides is used
                // (iceberg HMS does NOT call paimon's validate(); it does not require a warehouse). The external
                // hive.conf.resources hive-site.xml is resolved by the connector itself (addConfResources).
                AbstractHmsMetaStoreProperties hms = (AbstractHmsMetaStoreProperties) MetaStoreProviders
                        .bindForType(IcebergCatalogProperties.TYPE_HMS, properties, storageHadoopConfig);
                conf = IcebergCatalogFactory.assembleHiveConf(
                        hms.getConfResources(),
                        hms.toHiveConfOverrides(IcebergConf.metastoreClientTimeoutSecond(context)));
                // The SDK cache is JVM-static and URI-only by default. Use configuration-derived identities
                // instead of the current UGI so catalog/FileIO construction can stay under the storage user.
                catalogOptions.put("client-pool-cache-keys", appendHmsCacheKeys(
                        catalogOptions.get("client-pool-cache-keys")));
                break;
            }
            case IcebergCatalogProperties.TYPE_JDBC:
                maybeRegisterJdbcDriver();
                conf = IcebergCatalogFactory.buildHadoopConfiguration(properties, storageHadoopConfig);
                break;
            default:
                // rest / hadoop / glue: FileIO needs the bound storage configuration, including
                // native GCS credentials for the gs:// paths NativeGcsResolvingFileIO keeps on
                // HadoopFileIO, plus raw fs./dfs./hadoop. passthrough.
                conf = IcebergCatalogFactory.buildHadoopConfiguration(properties, storageHadoopConfig);
                break;
        }

        IcebergCatalogFactory.preserveHadoopGcsFileIO(catalogProps, catalogOptions, conf);

        // Every REST catalog (plain or iceberg.rest.session=user) is built as a session-aware RESTSessionCatalog
        // (not the all-in-one RESTCatalog) wrapped for 401 re-authentication. The default (non-delegated) catalog
        // is asCatalog(empty), identical to what a RESTCatalog exposes; wrapping it recovers a catalog-identity
        // token expiry (#64966), and for session=user the shared session catalog + adapter also drive per-request
        // asCatalog(ctx)/asViewCatalog(ctx) delegated-credential routing (#63068).
        if (IcebergCatalogProperties.TYPE_REST.equals(flavor)) {
            return buildRestSessionCatalogDefault(catalogName, catalogOptions, conf);
        }

        LOG.info("Creating Iceberg catalog '{}' flavor='{}' impl='{}'",
                catalogName, flavor, catalogOptions.get(CatalogProperties.CATALOG_IMPL));
        return buildCatalogAuthenticated(flavor, () -> {
            if (!IcebergCatalogProperties.TYPE_HMS.equals(flavor)) {
                return CatalogUtil.buildIcebergCatalog(catalogName, catalogOptions, conf);
            }
            HadoopAuthenticator hmsAuth = buildHmsAuthenticator(properties, storageHadoopConfig);
            applyHmsTableOwner(catalogOptions, hmsAuth);
            Catalog catalog = CatalogUtil.buildIcebergCatalog(catalogName, catalogOptions, conf);
            return IcebergHmsClientPool.install(catalog, hmsAuth);
        });
    }

    static String appendHmsCacheKeys(String existing) {
        String keys = appendCacheKey(existing, "conf:hadoop.username");
        keys = appendCacheKey(keys, "conf:hive.metastore.client.principal");
        keys = appendCacheKey(keys, "conf:hive.metastore.kerberos.principal");
        keys = appendCacheKey(keys, "conf:hadoop.kerberos.principal");
        // Both settings are captured by the JVM-static SDK pool and must distinguish ALTER CATALOG generations.
        return appendCacheKey(keys, "conf:hive.metastore.sasl.enabled");
    }

    private Catalog createDlfCatalog(String catalogName,
            Optional<S3CompatibleFileSystemProperties> chosenS3) {
        if (!chosenS3.isPresent() || !"OSS".equals(chosenS3.get().providerName())) {
            throw new DorisConnectorException("Iceberg dlf catalog requires OSS storage properties");
        }
        Map<String, String> storageHadoopConfig = buildStorageHadoopConfig();
        DlfMetaStoreProperties dlf = (DlfMetaStoreProperties) MetaStoreProviders.bindForType(
                IcebergCatalogProperties.TYPE_DLF, properties, storageHadoopConfig);
        Map<String, String> dlfConf = dlf.toDlfCatalogConf();
        Configuration conf;
        AbstractHmsMetaStoreProperties proxyHms;
        if ("DLF_ONLY".equals(dlfConf.get("dlf.catalog.proxyMode"))) {
            conf = IcebergCatalogFactory.buildDlfConfiguration(dlfConf);
            proxyHms = null;
        } else {
            // Proxy modes also open HMS clients: preserve their URI, resources and metadata identity
            // without running FileIO under that identity or repeating the storage overlay afterwards.
            AbstractHmsMetaStoreProperties hms = (AbstractHmsMetaStoreProperties) MetaStoreProviders.bindForType(
                    IcebergCatalogProperties.TYPE_HMS, properties, storageHadoopConfig);
            Map<String, String> overrides = hms.toHiveConfOverrides(IcebergConf.metastoreClientTimeoutSecond(context));
            dlfConf.forEach((key, value) -> {
                if (key.startsWith("dlf.")) {
                    overrides.put(key, value);
                }
            });
            conf = IcebergCatalogFactory.buildDlfConfiguration(hms.getConfResources(), overrides);
            proxyHms = hms;
        }
        Map<String, String> catalogOptions =
                IcebergCatalogFactory.buildBaseCatalogProperties(properties, hasMetaCacheWeightLimit());
        return buildCatalogAuthenticated(IcebergCatalogProperties.TYPE_DLF, () -> {
            // Authenticator construction can initialize Hadoop UGI, so it must run under the plugin TCCL.
            HadoopAuthenticator hmsAuth = proxyHms == null ? null : buildHmsAuthenticator(proxyHms);
            DLFCatalog catalog = new DLFCatalog(chosenS3.get(), hmsAuth);
            catalog.setConf(conf);
            catalog.initialize(catalogName, catalogOptions);
            return catalog;
        });
    }

    static String appendCacheKey(String existing, String required) {
        if (StringUtils.isBlank(existing)) {
            return required;
        }
        for (String element : existing.split(",")) {
            if (sameCacheKey(required, element.trim())) {
                return existing;
            }
        }
        return existing + "," + required;
    }

    private static boolean sameCacheKey(String required, String existing) {
        String prefix = "conf:";
        if (required.regionMatches(true, 0, prefix, 0, prefix.length())
                && existing.regionMatches(true, 0, prefix, 0, prefix.length())) {
            // Iceberg accepts a case-insensitive marker, but Configuration property names remain case-sensitive.
            return required.substring(prefix.length()).equals(existing.substring(prefix.length()));
        }
        return required.equalsIgnoreCase(existing);
    }

    /**
     * Builds the default catalog for a REST catalog (plain or {@code iceberg.rest.session=user}): a SINGLE shared
     * {@link RESTSessionCatalog} (built directly — NOT via {@code CatalogUtil.buildIcebergCatalog}, which returns
     * the all-in-one {@code RESTCatalog} and hides the session catalog behind a private field), wrapped in a
     * {@link ReauthenticatingRestSessionCatalog} so an expired/rejected catalog-identity token (HTTP 401) rebuilds
     * the client and retries once instead of wedging until the FE restarts (upstream #64966). Its
     * {@code asCatalog(empty)} is the default (non-delegated) catalog; for {@code session=user} its
     * {@code asCatalog(ctx)} / {@code asViewCatalog(ctx)} are used per request by {@link #sessionCatalogAdapter}.
     * Memoizes {@link #restSessionCatalog} (always) and {@link #sessionCatalogAdapter} (session=user only) as a
     * side effect. The optional {@code iceberg.rest.session-timeout} maps to the iceberg AuthSession timeout.
     */
    private Catalog buildRestSessionCatalogDefault(String catalogName, Map<String, String> catalogOptions,
            Configuration conf) {
        Map<String, String> sessionProps = new HashMap<>(catalogOptions);
        // Built directly via new RESTSessionCatalog(), so the CatalogUtil catalog-impl key is neither needed nor
        // valid here; drop it.
        sessionProps.remove(CatalogProperties.CATALOG_IMPL);
        String sessionTimeout = restProperties.getSessionTimeout();
        if (StringUtils.isNotBlank(sessionTimeout)) {
            sessionProps.put(CatalogProperties.AUTH_SESSION_TIMEOUT_MS, sessionTimeout);
        }
        boolean userSession = isUserSessionEnabled();
        IcebergSessionCatalogAdapter.DelegatedTokenMode tokenMode =
                IcebergSessionCatalogAdapter.DelegatedTokenMode.fromString(
                        restProperties.getDelegatedTokenMode());
        // Frozen catalog-identity properties for the 401-recovery rebuild: an unmodifiable copy so the rebuild
        // always re-resolves from the catalog's OWN credential and can never capture a per-user delegated token.
        Map<String, String> frozenProps = Collections.unmodifiableMap(new HashMap<>(sessionProps));
        LOG.info("Creating Iceberg REST catalog '{}' (userSession={}, delegated-token-mode={})",
                catalogName, userSession, tokenMode);
        return buildCatalogAuthenticated(IcebergCatalogProperties.TYPE_REST, () -> {
            RESTSessionCatalog rawSessionCatalog = newRestSessionCatalog(catalogName, sessionProps, conf);
            // Wrap so a 401 on the catalog's own identity rebuilds the client and retries once. The wrapper is a
            // thin BaseViewSessionCatalog: asCatalog(empty)/asViewCatalog(empty) and the per-user asCatalog(ctx)
            // all call back into it, so every path inherits recovery; per-user requests are excluded by the
            // wrapper's own request-level gate (a request carrying a delegated credential is never recovered).
            ReauthenticatingRestSessionCatalog sessionCatalog = new ReauthenticatingRestSessionCatalog(
                    rawSessionCatalog, () -> rebuildRestSessionCatalog(catalogName, frozenProps, conf),
                    catalogResourceTracker, () -> {
                        if (tableCache != null) {
                            tableCache.invalidateAll();
                        }
                    });
            Catalog defaultCatalog = sessionCatalog.asCatalog(SessionCatalog.SessionContext.createEmpty());
            this.restSessionCatalog = sessionCatalog;
            if (userSession) {
                this.sessionCatalogAdapter =
                        new IcebergSessionCatalogAdapter(defaultCatalog, sessionCatalog, tokenMode);
            }
            return defaultCatalog;
        });
    }

    /** Builds and initializes a bare Iceberg {@link RESTSessionCatalog} (fresh REST client + OAuth2 token fetch). */
    private RESTSessionCatalog newRestSessionCatalog(String catalogName, Map<String, String> props,
            Configuration conf) {
        IcebergVendedCredentials credentials = restProperties.isVendedCredentialsEnabled()
                ? new IcebergVendedCredentials(Duration.ofSeconds(restProperties.getVendedCredentialsMaxAgeSeconds()),
                        credentialClock)
                : null;
        RESTSessionCatalog sessionCatalog = new DorisRESTSessionCatalog(config -> HTTPClient.builder(config)
                .uri(config.get(CatalogProperties.URI))
                .withHeaders(RESTUtil.configHeaders(config))
                .withObjectMapper(IcebergRestSchemaCompatibility.objectMapper(
                        restProperties.isFormatVersionFenceEnabled()))
                .build(), IcebergConnector::restCatalogFileIO, credentials, IcebergPartitionCache::recordRefsResponse);
        CatalogUtil.configureHadoopConf(sessionCatalog, conf);
        sessionCatalog.initialize(catalogName, props);
        return sessionCatalog;
    }

    /**
     * Rebuilds the REST session catalog for 401 re-authentication, under the plugin classloader pin. The initial
     * build runs inside {@link #buildCatalogAuthenticated} (i.e. {@code context.executeAuthenticated}); this rebuild
     * fires later on whatever thread hit the 401, so it must re-apply the same pin or iceberg's reflective REST /
     * iceberg-aws client build split-brains against the app loader (see {@code pinIcebergWorkerPoolToPluginClassLoader}
     * and {@code TcclPinningConnectorContext}). Uses the frozen catalog-identity props, so it can never mint the
     * shared client with a per-user token.
     */
    private RESTSessionCatalog rebuildRestSessionCatalog(String catalogName, Map<String, String> props,
            Configuration conf) {
        try {
            return context.executeAuthenticated(() -> newRestSessionCatalog(catalogName, props, conf));
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to rebuild Iceberg REST client for re-authentication (catalog="
                    + catalogName + "): " + e.getMessage(), e);
        }
    }

    /**
     * Creates the bespoke {@code s3tables} catalog, mirroring legacy {@code IcebergS3TablesMetaStoreProperties}: a
     * hand-built {@link S3TablesClient} (region + credentials + optional {@code s3tables.endpoint} override + the
     * s3tables-SDK http config) is passed to the 3-arg {@code S3TablesCatalog.initialize(name, opts, client)} —
     * NOT to {@code CatalogUtil.buildIcebergCatalog}. The 2-arg {@code initialize(name, opts)} is intentionally
     * avoided: its {@code DefaultS3TablesAwsClientFactory} honors only a {@code client.credentials-provider} class
     * and would silently drop static {@code s3.access-key-id}/{@code s3.secret-access-key} (falling back to the
     * SDK default chain). A region is required (from the bound storage or the raw props); credentials come from
     * the bound storage when present, else the SDK default chain — e.g. an EC2 instance-profile s3tables catalog
     * with only region + warehouse ARN and no static creds. Only a missing region fails loud here, before any
     * AWS call (legacy IcebergS3TablesMetaStoreProperties used the DefaultCredentialsProvider chain likewise).
     */
    private Catalog createS3TablesCatalog(String catalogName, Optional<S3CompatibleFileSystemProperties> chosenS3) {
        String region = resolveS3TablesRegion(chosenS3, properties);
        Map<String, String> catalogOptions = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                catalogProps, chosenS3, hasMetaCacheWeightLimit());
        LOG.info("Creating Iceberg s3tables catalog '{}' region='{}' boundStorage={}",
                catalogName, region, chosenS3.isPresent());
        return buildCatalogAuthenticated(IcebergCatalogProperties.TYPE_S3_TABLES, () -> {
            S3TablesClient client = buildS3TablesClient(chosenS3, region);
            S3TablesCatalog catalog = new S3TablesCatalog();
            catalog.initialize(catalogName, catalogOptions, client);
            return catalog;
        });
    }

    /**
     * Resolves the s3tables control-plane region: the bound fe-filesystem storage's region when present, else
     * the raw catalog props (the widened S3 region-alias set, via {@link IcebergCatalogFactory#resolveS3Region}).
     * A region is the SOLE hard requirement for s3tables; credentials fall back to the SDK default chain when no
     * storage is bound. Fails loud only when NEITHER storage nor props supply a region. Static / package-visible
     * so the gate is unit-testable offline without a live {@link S3TablesClient}.
     */
    static String resolveS3TablesRegion(
            Optional<S3CompatibleFileSystemProperties> chosenS3, Map<String, String> props) {
        String region = chosenS3.map(S3CompatibleFileSystemProperties::getRegion)
                .filter(StringUtils::isNotBlank)
                .orElseGet(() -> IcebergCatalogFactory.resolveS3Region(props));
        if (StringUtils.isBlank(region)) {
            throw new DorisConnectorException(
                    "Iceberg s3tables catalog requires a region (set s3.region or a region-bearing endpoint)");
        }
        return region;
    }


    /**
     * Hand-builds the control-plane {@link S3TablesClient}, mirroring legacy
     * {@code IcebergS3TablesMetaStoreProperties.buildS3TablesClient}: region + credentials provider + the optional
     * {@code s3tables.endpoint} override + the s3tables-SDK http-client tuning ({@link HttpClientProperties}). The
     * credentials provider is derived from the typed fe-filesystem storage by {@link #buildAwsCredentialsProvider}
     * when one is bound, else the SDK default chain ({@link DefaultCredentialsProvider}); the region is the value
     * already resolved by {@link #resolveS3TablesRegion}.
     */
    private S3TablesClient buildS3TablesClient(Optional<S3CompatibleFileSystemProperties> chosenS3, String region) {
        AwsCredentialsProvider credentialsProvider = chosenS3
                .map(s3 -> buildAwsCredentialsProvider(s3, properties))
                .orElseGet(DefaultCredentialsProvider::create);
        S3TablesClientBuilder builder = S3TablesClient.builder()
                .region(Region.of(region))
                .credentialsProvider(credentialsProvider);
        String endpoint = properties.get(S3TablesProperties.S3TABLES_ENDPOINT);
        if (StringUtils.isNotBlank(endpoint)) {
            builder.endpointOverride(URI.create(endpoint));
        }
        new HttpClientProperties(properties).applyHttpClientConfigurations(builder);
        return builder.build();
    }

    /**
     * Derives the AWS SDK v2 credentials provider for the s3tables control-plane client from the typed
     * fe-filesystem storage, mirroring legacy
     * {@code IcebergAwsClientCredentialsProperties.createAwsCredentialsProvider}: static AK/SK ->
     * {@link StaticCredentialsProvider} (with a session token when present); a role ARN ->
     * {@link StsAssumeRoleCredentialsProvider} (role session name {@code aws-sdk-java-v2-fe}, optional external
     * id); otherwise the SDK default chain ({@link DefaultCredentialsProvider}).
     *
     * <p>F14: the no-credential (PROVIDER_CHAIN) case resolves the non-DEFAULT provider the user selected via
     * {@code s3.credentials_provider_type} through {@link AwsCredentialsProviderModes} — a self-contained twin of
     * the legacy fe-core provider-instance mapping (the connector cannot import fe-core). {@code DEFAULT}
     * (and blank / unknown) still yields {@link DefaultCredentialsProvider}. The STS base credentials for the
     * ASSUME_ROLE path stay on the default chain (matching the already-twinned assume-role case).
     */
    private static AwsCredentialsProvider buildAwsCredentialsProvider(
            S3CompatibleFileSystemProperties s3, Map<String, String> props) {
        if (s3.hasStaticCredentials()) {
            if (StringUtils.isBlank(s3.getSessionToken())) {
                return StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(s3.getAccessKey(), s3.getSecretKey()));
            }
            return StaticCredentialsProvider.create(
                    AwsSessionCredentials.create(s3.getAccessKey(), s3.getSecretKey(), s3.getSessionToken()));
        }
        if (s3.hasAssumeRole()) {
            StsClient stsClient = StsClient.builder()
                    .region(Region.of(s3.getRegion()))
                    .credentialsProvider(DefaultCredentialsProvider.create())
                    .build();
            return StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(stsClient)
                    .refreshRequest(b -> {
                        b.roleArn(s3.getRoleArn()).roleSessionName("aws-sdk-java-v2-fe");
                        if (StringUtils.isNotBlank(s3.getExternalId())) {
                            b.externalId(s3.getExternalId());
                        }
                    })
                    .build();
        }
        // F14: PROVIDER_CHAIN — the non-DEFAULT provider the user selected (DEFAULT -> DefaultCredentialsProvider).
        return AwsCredentialsProviderModes.providerFor(props, AwsCredentialsProviderModes.S3_MODE_KEYS);
    }

    // HDFS scheme constants for the warehouse -> fs.defaultFS bridge (inlined; the connector must not import
    // fe-core's HdfsResource). Values match HdfsResource.HDFS_PREFIX / HDFS_FILE_PREFIX / HADOOP_FS_NAME.
    private static final String HDFS_SCHEME_PREFIX = "hdfs:";
    private static final String HDFS_URI_PREFIX = "hdfs://";
    private static final String FS_DEFAULT_FS_KEY = "fs.defaultFS";

    /**
     * Design S8: the iceberg connector owns the {@code warehouse -> fs.defaultFS} storage derivation that used
     * to live in fe-core's {@code IcebergFileSystemMetaStoreProperties.getDerivedStorageProperties}. Only the
     * hadoop (filesystem) catalog flavor bridges the warehouse; the other flavors (rest/hms/glue/jdbc/
     * s3tables) contribute no storage derivation (empty), matching the legacy override which only the hadoop
     * flavor carried. fe-core folds the result into its storage map as defaults, feeding both the fe-filesystem
     * bind and the BE storage map identically.
     */
    @Override
    public Map<String, String> deriveStorageProperties(Map<String, String> rawCatalogProps) {
        return deriveStorageDefaults(rawCatalogProps);
    }

    /**
     * Gate + derivation for {@link #deriveStorageProperties} (static so it is unit-testable without constructing
     * a connector): only the hadoop (filesystem) catalog flavor bridges the warehouse; every other flavor
     * (rest/hms/glue/jdbc/s3tables) contributes nothing.
     */
    static Map<String, String> deriveStorageDefaults(Map<String, String> rawCatalogProps) {
        if (!IcebergCatalogProperties.TYPE_HADOOP.equalsIgnoreCase(
                rawCatalogProps.get(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE))) {
            return Collections.emptyMap();
        }
        return deriveHdfsDefaultFsFromWarehouse(rawCatalogProps.get(CatalogProperties.WAREHOUSE_LOCATION));
    }

    /**
     * Bridges a hadoop-flavor {@code warehouse=hdfs://<ns>/path} to {@code fs.defaultFS=hdfs://<ns>} so an
     * HA-nameservice catalog configured with only {@code warehouse} (relying on classpath {@code core-site.xml}/
     * {@code hdfs-site.xml} for the nameservice, no inline {@code uri}/{@code fs.defaultFS}) still binds HDFS
     * storage with the warehouse nameservice. Non-hdfs and blank warehouses derive nothing; a blank nameservice
     * fails loud. Verbatim port of the former {@code IcebergFileSystemMetaStoreProperties.getDerivedStorageProperties}.
     */
    static Map<String, String> deriveHdfsDefaultFsFromWarehouse(String warehouse) {
        if (StringUtils.isBlank(warehouse) || !StringUtils.startsWith(warehouse, HDFS_SCHEME_PREFIX)) {
            return Collections.emptyMap();
        }
        String nameService = StringUtils.substringBetween(warehouse, HDFS_URI_PREFIX, "/");
        if (StringUtils.isEmpty(nameService)) {
            throw new IllegalArgumentException("Unrecognized 'warehouse' location format"
                    + " because name service is required.");
        }
        return Collections.singletonMap(FS_DEFAULT_FS_KEY, HDFS_URI_PREFIX + nameService);
    }

    /**
     * Assembles the canonical storage Hadoop config from the FE-bound storage properties (P1-T03), mirroring
     * {@code PaimonConnector.buildStorageHadoopConfig}: object stores contribute their fs.s3a.* / fs.oss.* /
     * fs.cosn.* / fs.obs.* translation, and an HDFS-backed catalog contributes its hadoop.config.resources XML +
     * HA + auth keys (C2; the defaults-free fe-filesystem HDFS map). Empty for a catalog with no typed storage.
     */
    private Map<String, String> buildStorageHadoopConfig() {
        Map<String, String> merged = new HashMap<>();
        for (StorageProperties sp : IcebergCatalogFactory.selectEffectiveStorages(
                storage().getStorageProperties())) {
            sp.toHadoopProperties().ifPresent(h -> merged.putAll(h.toHadoopConfigurationMap()));
        }
        return merged;
    }

    /**
     * Lazily builds and memoizes the plugin-side Kerberos authenticator that {@link TcclPinningConnectorContext}
     * runs each op under, so remote HDFS access uses the PLUGIN's own {@code UserGroupInformation} copy (the one
     * the plugin's {@code FileSystem} reads). Returns {@code null} for a non-Kerberos catalog so the FE-injected
     * auth path is preserved unchanged. The Kerberos keys ride the {@code hadoop.*} passthrough in
     * {@link IcebergCatalogFactory#buildHadoopConfiguration}; {@link HadoopAuthenticator#getHadoopAuthenticator}
     * resolves the plugin (child-first) copy of fe-kerberos, so its {@code doAs} logs in / acts on the plugin
     * UGI. Construction is cheap — the keytab login is lazy in {@code getUGI()} on the first {@code doAs}.
     */
    private HadoopAuthenticator pluginAuthenticator() {
        if (!pluginAuthComputed) {
            synchronized (this) {
                if (!pluginAuthComputed) {
                    pluginAuth = buildPluginAuthenticator(properties, buildStorageHadoopConfig());
                    pluginAuthComputed = true;
                }
            }
        }
        return pluginAuth;
    }

    /**
     * Resolves only the storage-side Kerberos authenticator used by FileIO. HMS authentication is intentionally
     * resolved separately by {@link #buildHmsAuthenticator} and applied at the client-pool boundary.
     */
    static HadoopAuthenticator buildPluginAuthenticator(Map<String, String> properties,
            Map<String, String> storageHadoopConfig) {
        // Storage bindings normalize hdfs.authentication.* and XML settings into Hadoop keys.
        // Gating on the raw legacy key would leave FileIO using the plugin's unauthenticated UGI.
        Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(properties, storageHadoopConfig);
        // XML may enable Kerberos without credentials; its SIMPLE fallback must retain the engine's storage identity.
        AuthenticationConfig authConfig = AuthenticationConfig.getKerberosConfig(conf);
        if (authConfig instanceof KerberosAuthenticationConfig) {
            return HadoopAuthenticator.getHadoopAuthenticator(authConfig);
        }
        return null;
    }

    static HadoopAuthenticator buildHmsAuthenticator(Map<String, String> properties,
            Map<String, String> storageHadoopConfig) {
        if (!IcebergCatalogProperties.TYPE_HMS.equals(IcebergCatalogProperties.of(properties).getFlavor())) {
            return null;
        }
        AbstractHmsMetaStoreProperties hms = (AbstractHmsMetaStoreProperties) MetaStoreProviders.bindForType(
                IcebergCatalogProperties.TYPE_HMS, properties, storageHadoopConfig);
        return buildHmsAuthenticator(hms);
    }

    private static HadoopAuthenticator buildHmsAuthenticator(AbstractHmsMetaStoreProperties hms) {
        Optional<KerberosAuthSpec> spec = hms.kerberos();
        if (spec.isPresent() && spec.get().hasCredentials()) {
            Configuration conf = IcebergCatalogFactory.assembleHiveConf(
                    hms.getConfResources(), hms.toHiveConfOverrides(""));
            conf.set("hadoop.security.authentication", "kerberos");
            conf.set("hive.metastore.sasl.enabled", "true");
            return HadoopAuthenticator.getHadoopAuthenticator(
                    new KerberosAuthenticationConfig(spec.get().getPrincipal(), spec.get().getKeytab(), conf));
        }
        if (hms.getAuthType() == AuthType.KERBEROS) {
            return null;
        }
        Configuration conf = IcebergCatalogFactory.assembleHiveConf(
                hms.getConfResources(), hms.toHiveConfOverrides(""));
        return HadoopAuthenticator.getHadoopAuthenticator(AuthenticationConfig.getSimpleAuthenticationConfig(conf));
    }

    static void applyHmsTableOwner(Map<String, String> catalogOptions,
            HadoopAuthenticator hmsAuth) throws Exception {
        if (hmsAuth == null || catalogOptions.containsKey(HiveCatalog.HMS_TABLE_OWNER)) {
            return;
        }
        // Iceberg computes this default before entering its client pool, so capture it at the HMS boundary.
        String owner = hmsAuth.doAs(HiveHadoopUtil::currentUser);
        if (StringUtils.isNotBlank(owner)) {
            catalogOptions.put(HiveCatalog.HMS_TABLE_OWNER, owner);
        }
    }

    private Catalog buildCatalogAuthenticated(String flavor, Callable<Catalog> builder) {
        // Catalog creation needs the thread-context classloader pinned to the plugin loader (Hadoop's
        // FileSystem ServiceLoader + SecurityUtil static init, and iceberg-aws's reflective client build, all
        // resolve helper classes through the TCCL; without the pin they read the parent 'app' loader and
        // split-brain against the child-loaded classes). That pin is now applied once, for every
        // executeAuthenticated call, by TcclPinningConnectorContext (which wraps the injected context in the
        // constructor) — the single seam shared with the write/DDL/procedure commits — so it is not repeated
        // here. PaimonConnector.createCatalogFromContext still pins inline (no such wrapper).
        try {
            Catalog catalog = context.executeAuthenticated(builder);
            // iceberg's parallel data-manifest WRITE runs on its own shared worker pool, whose threads do NOT
            // inherit the per-commit TCCL pin TcclPinningConnectorContext applies on the engine thread; pin
            // those threads to the plugin loader once so that path resolves iceberg-aws on the plugin side too
            // (see pinIcebergWorkerPoolToPluginClassLoader).
            pinIcebergWorkerPoolToPluginClassLoader();
            return catalog;
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to create Iceberg catalog (flavor=" + flavor + "): " + e.getMessage(), e);
        }
    }

    /**
     * Pins the thread-context classloader of iceberg's shared worker pool to this plugin's classloader, once
     * per JVM.
     *
     * <p>iceberg fans its parallel data-manifest WRITE ({@code SnapshotProducer.writeManifests}, reached on
     * every INSERT/UPDATE/DELETE/MERGE/REWRITE commit and the snapshot procedures) onto
     * {@code ThreadPools.getWorkerPool()}. Because the iceberg connector provider is loaded once and shared by
     * every iceberg catalog, that is a single JVM-wide daemon pool. {@link TcclPinningConnectorContext} pins
     * only the engine thread that drives a commit; the worker-pool threads do NOT inherit that pin, so the lazy
     * iceberg-aws S3-client build on a worker thread resolves {@code ApacheHttpClientConfigurations} via
     * {@code DynMethods} against the parent 'app' loader and {@link ClassCastException}s the child-loaded
     * plugin copy the rest of the iceberg-aws stack uses. Setting each worker thread's TCCL to the plugin
     * loader (the loader the iceberg-aws classes are child-first-loaded from) keeps every reflective load on
     * the plugin side — the worker-pool analogue of the scan ({@code PluginDrivenScanNode.onPluginClassLoader})
     * and commit-thread ({@link TcclPinningConnectorContext}) guards.
     *
     * <p>Set explicitly (not relying on thread-creation inheritance) so it also repins any worker thread an
     * earlier unpinned use already created; a {@code ThreadPoolExecutor} never resets a worker's TCCL between
     * tasks, so the pin persists. A short-lived barrier forces every thread of the fixed pool to run a primer.
     * Best-effort: a failure or timeout is logged and never fails catalog creation (the write path then behaves
     * as before the pin), and the guard is reset so a later catalog build retries.
     */
    private void pinIcebergWorkerPoolToPluginClassLoader() {
        if (!ICEBERG_WORKER_POOL_PINNED.compareAndSet(false, true)) {
            return;
        }
        int poolSize = ThreadPools.WORKER_THREAD_POOL_SIZE;
        if (poolSize <= 0) {
            return;
        }
        try {
            if (!pinPoolThreadsToClassLoader(
                    ThreadPools.getWorkerPool(), poolSize, getClass().getClassLoader(), 30)) {
                ICEBERG_WORKER_POOL_PINNED.set(false);
                LOG.warn("Timed out pinning iceberg worker pool ({} threads) to the plugin classloader; "
                        + "iceberg-aws writes may ClassCast until a later catalog build retries", poolSize);
            }
        } catch (InterruptedException e) {
            ICEBERG_WORKER_POOL_PINNED.set(false);
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            ICEBERG_WORKER_POOL_PINNED.set(false);
            LOG.warn("Failed to pin iceberg worker pool to the plugin classloader", e);
        }
    }

    /**
     * Sets the thread-context classloader of EVERY thread of a fixed-size {@code pool} to {@code target},
     * returning whether all {@code poolSize} threads were reached within {@code timeoutSeconds}. A barrier holds
     * each primer until all have started, forcing every distinct worker thread to run a primer and set its TCCL
     * (a single fast thread could otherwise serve every submitted task, leaving the rest unpinned).
     * Package-private for {@code IcebergConnectorWorkerPoolPinTest}.
     */
    static boolean pinPoolThreadsToClassLoader(ExecutorService pool, int poolSize, ClassLoader target,
            long timeoutSeconds) throws InterruptedException {
        CountDownLatch allStarted = new CountDownLatch(poolSize);
        CountDownLatch release = new CountDownLatch(1);
        try {
            for (int i = 0; i < poolSize; i++) {
                pool.execute(() -> {
                    Thread.currentThread().setContextClassLoader(target);
                    allStarted.countDown();
                    // Park so the next task is forced onto a DISTINCT worker thread, until every thread in the
                    // fixed pool has run a primer and set its TCCL.
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            return allStarted.await(timeoutSeconds, TimeUnit.SECONDS);
        } finally {
            release.countDown();
        }
    }

    /**
     * Enforces JDBC driver-url security at CREATE CATALOG (mirrors {@code PaimonConnector.preCreateValidation}):
     * for the jdbc flavor a configured {@code iceberg.jdbc.driver_url} is routed through the engine's
     * {@link ConnectorValidationContext#validateAndResolveDriverPath} hook (the FE format /
     * {@code jdbc_driver_url_white_list} / {@code jdbc_driver_secure_path} gates), so a rejected url fails
     * CREATE CATALOG before the jar is ever loaded by {@link #maybeRegisterJdbcDriver}. Non-jdbc flavors are
     * a no-op.
     */
    @Override
    public void preCreateValidation(ConnectorValidationContext validationContext) throws Exception {
        if (!IcebergCatalogProperties.TYPE_JDBC.equals(catalogProps.getFlavor())) {
            return;
        }
        String driverUrl = IcebergJdbcMetaStoreProperties.of(properties).getDriverUrl();
        if (StringUtils.isNotBlank(driverUrl)) {
            validationContext.validateAndResolveDriverPath(driverUrl);
        }
    }

    /**
     * If an {@code iceberg.jdbc.driver_url} is configured, dynamically load + register the driver before
     * creating the catalog. {@link java.sql.DriverManager#getConnection} does not consult the thread context
     * class loader, so the driver must be registered globally. Ported from the legacy
     * {@code IcebergJdbcMetaStoreProperties.registerJdbcDriver}, with the fe-core
     * {@code JdbcResource.getFullDriverUrl} dependency replaced by the shared
     * {@link JdbcDriverSupport#resolveDriverUrl} against {@code ConnectorContext.getEnvironment()}.
     */
    private void maybeRegisterJdbcDriver() {
        IcebergJdbcMetaStoreProperties jdbc = IcebergJdbcMetaStoreProperties.of(properties);
        String driverUrl = jdbc.getDriverUrl();
        if (StringUtils.isBlank(driverUrl)) {
            return;
        }
        registerJdbcDriver(driverUrl, jdbc.getDriverClass());
        LOG.info("Using dynamic JDBC driver for Iceberg JDBC catalog from: {}", driverUrl);
    }

    /**
     * The directory a bare driver jar name resolves under, from this plugin's own {@code iceberg.conf}
     * or fe.conf's {@code jdbc_drivers_dir}. Null when neither names one — {@code JdbcDriverSupport}
     * then falls back to {@code <doris_home>/plugins/jdbc_drivers}, as before.
     *
     * <p>A null context is a direct-construction unit test, which has neither channel.
     */
    private String configuredDriversDir() {
        return IcebergConf.driversDir(context);
    }

    /** The FE install root. Engine-wide rather than this connector's, so it stays in the environment. */
    private String configuredDorisHome() {
        return context == null ? null
                : IcebergConf.dorisHome(context);
    }

    private void registerJdbcDriver(String driverUrl, String driverClassName) {
        try {
            if (StringUtils.isBlank(driverClassName)) {
                throw new IllegalArgumentException("driver_class is required when driver_url is specified");
            }
            String fullDriverUrl = JdbcDriverSupport.resolveDriverUrl(driverUrl,
                    configuredDriversDir(), configuredDorisHome());
            URL url = new URL(fullDriverUrl);
            String driverKey = fullDriverUrl + "#" + driverClassName;
            if (!REGISTERED_DRIVER_KEYS.add(driverKey)) {
                LOG.info("JDBC driver already registered for Iceberg catalog: {} from {}",
                        driverClassName, fullDriverUrl);
                return;
            }
            try {
                ClassLoader classLoader = DRIVER_CLASS_LOADER_CACHE.computeIfAbsent(url,
                        u -> URLClassLoader.newInstance(new URL[] {u}, getClass().getClassLoader()));
                Class<?> loadedDriverClass = Class.forName(driverClassName, true, classLoader);
                java.sql.Driver driver = (java.sql.Driver) loadedDriverClass.getDeclaredConstructor().newInstance();
                java.sql.DriverManager.registerDriver(new DriverShim(driver));
                LOG.info("Successfully registered JDBC driver for Iceberg catalog: {} from {}",
                        driverClassName, fullDriverUrl);
            } catch (ClassNotFoundException e) {
                REGISTERED_DRIVER_KEYS.remove(driverKey);
                throw new IllegalArgumentException("Failed to load JDBC driver class: " + driverClassName, e);
            } catch (Exception e) {
                REGISTERED_DRIVER_KEYS.remove(driverKey);
                throw new RuntimeException("Failed to register JDBC driver: " + driverClassName, e);
            }
        } catch (MalformedURLException e) {
            throw new IllegalArgumentException("Invalid driver URL: " + driverUrl, e);
        }
    }

    /**
     * A shim driver that wraps a driver loaded from a custom ClassLoader, because {@code DriverManager}
     * refuses to use a driver not loaded by the system classloader. Ported verbatim from the legacy
     * {@code IcebergJdbcMetaStoreProperties.DriverShim}.
     */
    private static class DriverShim implements java.sql.Driver {
        private final java.sql.Driver delegate;

        DriverShim(java.sql.Driver delegate) {
            this.delegate = delegate;
        }

        @Override
        public java.sql.Connection connect(String url, java.util.Properties info) throws java.sql.SQLException {
            return delegate.connect(url, info);
        }

        @Override
        public boolean acceptsURL(String url) throws java.sql.SQLException {
            return delegate.acceptsURL(url);
        }

        @Override
        public java.sql.DriverPropertyInfo[] getPropertyInfo(String url, java.util.Properties info)
                throws java.sql.SQLException {
            return delegate.getPropertyInfo(url, info);
        }

        @Override
        public int getMajorVersion() {
            return delegate.getMajorVersion();
        }

        @Override
        public int getMinorVersion() {
            return delegate.getMinorVersion();
        }

        @Override
        public boolean jdbcCompliant() {
            return delegate.jdbcCompliant();
        }

        @Override
        public java.util.logging.Logger getParentLogger() throws java.sql.SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        // Release cache-owner references first. The resource tracker keeps the catalog generation alive until
        // every table owner that was loaded through it has also released its last statement borrower.
        if (tableCache != null) {
            tableCache.close();
        }
        manifestCache.clearStats();
        metaCache.close();
        Catalog c = icebergCatalog;
        BaseViewSessionCatalog sc = restSessionCatalog;
        icebergCatalog = null;
        restSessionCatalog = null;
        sessionCatalogAdapter = null;
        catalogResourceTracker.close(() -> {
            if (c instanceof java.io.Closeable) {
                try {
                    ((java.io.Closeable) c).close();
                } catch (IOException | RuntimeException e) {
                    LOG.warn("Failed to close Iceberg catalog {}", context.getCatalogName(), e);
                }
            }
            // The REST default Catalog is a lightweight view. Close the retained session-catalog generation too.
            if (sc instanceof java.io.Closeable && sc != c) {
                try {
                    ((java.io.Closeable) sc).close();
                } catch (IOException | RuntimeException e) {
                    LOG.warn("Failed to close Iceberg REST session catalog {}", context.getCatalogName(), e);
                }
            }
        });
    }

    /** This catalog's engine-owned storage services (see {@link ConnectorContext#getStorageContext()}). */
    private ConnectorStorageContext storage() {
        return context.getStorageContext();
    }
}
