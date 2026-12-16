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

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.ScopePath;
import org.apache.doris.connector.hms.CachingHmsClient;
import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsClientConfig;
import org.apache.doris.connector.hms.HmsConfHelper;
import org.apache.doris.connector.hms.ThriftHmsClient;
import org.apache.doris.connector.hms.event.HmsEventSource;
import org.apache.doris.connector.metastore.HmsMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.AbstractHmsMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTestResult;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.SiblingConnector;
import org.apache.doris.connector.spi.event.ConnectorEventSource;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureOps;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.kerberos.AuthType;
import org.apache.doris.kerberos.AuthenticationConfig;
import org.apache.doris.kerberos.HadoopAuthenticator;
import org.apache.doris.kerberos.KerberosAuthSpec;
import org.apache.doris.kerberos.KerberosAuthenticationConfig;

import org.apache.hadoop.conf.Configuration;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Hive connector implementation. Manages the lifecycle of
 * an {@link HmsClient} for HMS operations and provides scan planning.
 */
public class HiveConnector implements Connector {

    private static final Logger LOG = LogManager.getLogger(HiveConnector.class);

    private final Map<String, String> properties;
    // Bound + validated once here: an existing HiveConnector always has usable catalog properties. Built on
    // every (re)build of the connector, including the lazy one an FE does after replaying the edit log.
    private final HiveCatalogProperties props;
    private final ConnectorContext context;
    private final CatalogMetaCache metaCache;
    private volatile HmsClient hmsClient;

    // Lazily-built plugin-side Kerberos authenticator (single-owner auth), null for a non-Kerberos catalog.
    // Its doAs acts on the PLUGIN's UserGroupInformation copy — the one the plugin's ThriftHmsClient RPC reads
    // (hadoop + fe-kerberos bundled child-first) — not the app-loader copy the FE-injected context would use.
    private volatile HadoopAuthenticator pluginAuth;
    private volatile boolean pluginAuthComputed;

    // Connector-owned directory-listing cache, shared by the (per-call) scan provider and metadata. One per
    // connector — the scan provider / metadata are rebuilt per query, so the cache
    // must live on the long-lived connector to survive across scans. Built from catalog props. Its
    // metastore-metadata sibling is the CachingHmsClient wrapping the HmsClient.
    private final HiveFileListingCache fileListingCache;

    // PERF-06 (S6): cross-query DERIVED partition-view cache ("cache A", the generic ConnectorMetadataCache
    // from fe-connector-cache), layered ABOVE the raw per-name HMS listing served by CachingHmsClient: it
    // memoizes the BUILT List<ConnectorPartitionInfo> (HiveConnectorMetadata#listPartitionsUncached's per-name
    // HiveWriteUtils.toPartitionValues parse + ConnectorPartitionInfo construction), keyed by
    // (db, table, -1, -1) — hive is snapshot-less (beginQuerySnapshot always pins -1) and its handle carries no
    // schema version, so every query for a table shares ONE entry, invalidated by the hooks below + TTL. ONE
    // typed field (like paimon): hive's getMvccPartitionView returns the SPI default (Optional.empty()) for a
    // real hive handle, so listPartitions is the only enumeration hook to wrap. Unlike iceberg, hive has NO
    // session=user / per-user credential-isolation cache-disabling convention (its per-catalog caches —
    // CachingHmsClient, HiveFileListingCache — are already built unconditionally below), so this is constructed
    // unconditionally too.
    private final ConnectorMetadataCache<List<ConnectorPartitionInfo>> partitionViewCache;

    // Publish an immutable snapshot on the first use of each format. Routing and invalidation only
    // inspect already built plugins. Construction and detachment serialize on the catalog monitor.
    private volatile Map<HiveTableType, SiblingConnector> siblings = Collections.emptyMap();
    private volatile boolean closed;

    public HiveConnector(Map<String, String> properties, ConnectorContext context) {
        HmsConfHelper.initializeHadoopConfigDir(context);
        this.props = HiveCatalogProperties.of(properties);
        this.properties = props.getRaw();
        this.context = context;
        this.metaCache = CatalogMetaCache.managed(context.getCatalogId(), "hive", this.properties);
        this.fileListingCache = new HiveFileListingCache(metaCache, props);
        // The derived view must inherit the partition-name TTL when no view TTL is specified. Otherwise
        // partition.cache.ttl-second=0 still leaves a 24h cached view, and batch scans miss new partitions.
        // A hit never reads the partition names, so the view refreshes itself, from a fresh listing.
        this.partitionViewCache = new ConnectorMetadataCache<>(metaCache, "hive-partition-view",
                "hive", "partition_view", partitionViewProperties(this.properties),
                key -> ScopePath.partitionCollection(key.getDb(), key.getTable()),
                HivePartitionViewSizeEstimator::estimateEntry, this::loadPartitionView);
    }

    /**
     * The background refresh of {@link #partitionViewCache}: the view a query would build, from the table's
     * partition keys and a FRESH partition-name listing. The cached names would be just as old as the view: a
     * view hit never reads them, so they are not refreshed on its behalf.
     */
    private List<ConnectorPartitionInfo> loadPartitionView(ConnectorTableKey key) {
        HmsClient client = getOrCreateClient();
        List<String> partKeyNames = client.getTable(key.getDb(), key.getTable()).getPartitionKeys().stream()
                .map(ConnectorColumn::getName)
                .collect(Collectors.toList());
        if (partKeyNames.isEmpty()) {
            return Collections.emptyList();
        }
        return HiveConnectorMetadata.buildPartitionView(
                client.listPartitionNamesFresh(key.getDb(), key.getTable(), -1), partKeyNames);
    }

    private static Map<String, String> partitionViewProperties(Map<String, String> properties) {
        String partitionNamesTtl = CacheSpec.metaCacheTtlKey("hive", "partition_names");
        String partitionViewTtl = CacheSpec.metaCacheTtlKey("hive", "partition_view");
        Map<String, String> withLegacyTtl = CacheSpec.applyCompatibilityMap(properties,
                Collections.singletonMap("partition.cache.ttl-second", partitionNamesTtl));
        return CacheSpec.applyCompatibilityMap(withLegacyTtl,
                Collections.singletonMap(partitionNamesTtl, partitionViewTtl));
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session) {
        return newMetadata(getOrCreateClient());
    }

    /**
     * Eagerly validates metastore connectivity during CREATE CATALOG (when {@code test_connection=true}),
     * so a wrong {@code hive.metastore.uris} or a bad Kerberos setup fails the DDL instead of surfacing at
     * the first query. Listing databases forces a real HMS round-trip through the authenticated client,
     * which is what the legacy fe-core {@code HMSBaseConnectivityTester} did with {@code getAllDatabases()}.
     *
     * <p>The message deliberately carries both the {@code "HMS"} tag and the phrase
     * {@code "connectivity test failed"} — the CREATE CATALOG regression asserts on both.</p>
     */
    @Override
    public ConnectorTestResult testConnection(ConnectorSession session) {
        try {
            getMetadata(session).listDatabaseNames(session);
            return ConnectorTestResult.success();
        } catch (Exception e) {
            LOG.warn("HMS connectivity test failed for catalog '{}'", context.getCatalogName(), e);
            return ConnectorTestResult.failure("HMS connectivity test failed: " + rootCauseMessage(e));
        }
    }

    /** Unwraps to the deepest cause so the DDL error names the actual failure (e.g. a refused connection). */
    private static String rootCauseMessage(Throwable t) {
        Throwable cause = t;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        String message = cause.getMessage();
        return message == null ? cause.toString() : message;
    }

    HiveConnectorMetadata newMetadata(HmsClient client) {
        return new HiveConnectorMetadata(client, props, context,
                this::getOrCreateSibling, this::resolveSiblingOwner, fileListingCache, partitionViewCache);
    }

    private SiblingConnector resolveSiblingOwner(ConnectorTableHandle handle) {
        for (SiblingConnector sibling : siblings.values()) {
            if (sibling.ownsHandle(handle)) {
                return sibling;
            }
        }
        throw new DorisConnectorException("Cannot route a foreign table handle in catalog '"
                + context.getCatalogName() + "': no embedded sibling connector owns it");
    }

    @Override
    public ConnectorScanPlanProvider getScanPlanProvider() {
        return new HiveScanPlanProvider(getOrCreateClient(), props, context, fileListingCache);
    }

    @Override
    public ConnectorScanPlanProvider getScanPlanProvider(ConnectorTableHandle handle) {
        if (handle instanceof HiveTableHandle) {
            ConnectorScanPlanProvider provider = getScanPlanProvider();
            if (provider instanceof HiveScanPlanProvider) {
                ((HiveScanPlanProvider) provider).recordPruningProfile((HiveTableHandle) handle);
            }
            return provider;
        }
        return resolveSiblingOwner(handle).call(owner -> owner.getScanPlanProvider(handle));
    }

    @Override
    public ConnectorWritePlanProvider getWritePlanProvider() {
        return new HiveWritePlanProvider(getOrCreateClient(), props, context);
    }

    @Override
    public ConnectorWritePlanProvider getWritePlanProvider(ConnectorTableHandle handle) {
        if (handle instanceof HiveTableHandle) {
            return getWritePlanProvider();
        }
        return resolveSiblingOwner(handle).call(owner -> owner.getWritePlanProvider(handle));
    }

    @Override
    public ConnectorProcedureOps getProcedureOps(ConnectorTableHandle handle) {
        if (handle instanceof HiveTableHandle) {
            return getProcedureOps();
        }
        return resolveSiblingOwner(handle).call(owner -> owner.getProcedureOps(handle));
    }

    @Override
    public Set<ConnectorCapability> getCapabilities() {
        // Connector-wide capabilities for the flipped hms catalog, each a faithful port of a legacy
        // HMSExternalTable/HMS admission.
        //  - SUPPORTS_VIEW: legacy resolves isView() from the remote table's view text; the plugin path then
        //    consults viewExists, routes a view DROP to dropView, and merges listViewNames into SHOW TABLES —
        //    hive returns an EMPTY listViewNames (its listTableNames already includes views), so the merge is a
        //    no-op and each view is listed once (legacy parity).
        //  - SUPPORTS_METADATA_PRELOAD: legacy HMSExternalTable.supportsExternalMetadataPreload() returned true;
        //    the capability replaces the legacy engine-name "jdbc" gate. Opt-in via enable_preload_external_
        //    metadata (default off), a pure lock-latency optimization with no correctness effect.
        //  - SUPPORTS_MVCC_SNAPSHOT: the heterogeneous hms catalog needs it (its iceberg/hudi-on-HMS tables are
        //    MvccTable, and the GSON single-row maps "HMSExternalTable" -> PluginDrivenMvccExternalTable, so
        //    buildTableInternal selects the Mvcc subclass from this catalog-level capability). Declared HERE
        //    together with its MTMV freshness machinery: HiveConnectorMetadata.getTableFreshness /
        //    getPartitionFreshnessMillis surface hive's last-modified freshness (transient_lastDdlTime), which
        //    PluginDrivenMvccExternalTable wraps into MTMVMaxTimestampSnapshot / MTMVTimestampSnapshot on the
        //    MTMV refresh path (byte-parity with legacy HiveDlaTable) — so a plain-hive base table's MV detects
        //    change instead of pinning a constant. Plain-hive stays non-MVCC per table (beginQuerySnapshot
        //    default-empty -> empty pin -> scan reads current); iceberg/hudi-on-HMS keep their snapshot-id
        //    freshness through the sibling delegation substep. (Fixes the earlier "hive is non-MVCC" note: hive
        //    is non-MVCC per table, but the catalog-level flag is required for the mixed catalog.)
        //
        // Deliberately NOT declared here:
        //  - SUPPORTS_SHOW_CREATE_DDL: the connector must first emit the table location (show.location) and a
        //    generic-vs-hive-specific SHOW CREATE rendering must be decided — its own substep.
        //  - SUPPORTS_PARTITION_STATS: legacy SHOW PARTITIONS lists names only. (Passthrough SQL is not a
        //    capability at all: hive simply does not implement ConnectorPassthroughSqlOps.)
        //  - SUPPORTS_TOPN_LAZY_MATERIALIZE: a per-table marker emitted in getTableSchema (orc/parquet only),
        //    never a connector-wide flag.
        //  - SUPPORTS_COLUMN_AUTO_ANALYZE: legacy StatisticsUtil.supportAutoAnalyze admitted HMS tables of dlaType
        //    HIVE and ICEBERG (NOT hudi) into background per-column auto-analyze. A connector-wide flag here would
        //    over-admit hudi-on-HMS (which legacy excluded), so it is NOT declared connector-wide: getTableSchema
        //    emits it per-table for every plain-hive table, and the sibling-delegation branch reflects the iceberg
        //    sibling's connector-wide capability set onto an iceberg-on-HMS table's schema (so it survives the
        //    delegation) — hudi-on-HMS, whose connector declares neither, is thereby correctly withheld.
        //  - SUPPORTS_NESTED_COLUMN_PRUNE: NOT emitted for plain-hive yet — a genuine deferral like MVCC. Legacy
        //    parquet/orc pruned nested columns, but the connector must first carry stable nested field-ids down its
        //    column tree (SlotTypeReplacer rewrites nested access to field-ids; without them BE reads NULL leaves).
        //    Restore it as a per-table marker once hive field-ids are verified. (An iceberg-on-HMS table DOES get
        //    it, via the sibling-capability reflection above, because the iceberg sibling carries field-ids.)
        //  - SUPPORTS_VIEW_METADATA: only with iceberg.view.dialect-mode=true, which moves view reads to the
        //    engine's dialect-aware path; an Iceberg view is then read through the iceberg sibling.
        EnumSet<ConnectorCapability> capabilities = EnumSet.of(
                ConnectorCapability.SUPPORTS_VIEW,
                ConnectorCapability.SUPPORTS_METADATA_PRELOAD,
                ConnectorCapability.SUPPORTS_MVCC_SNAPSHOT);
        if (props.viewDialectModeEnabled()) {
            capabilities.add(ConnectorCapability.SUPPORTS_VIEW_METADATA);
        }
        return capabilities;
    }

    /**
     * REFRESH TABLE hook: drop this table's connector-owned scan caches. Clears BOTH cache layers for the table —
     * the metastore-metadata entries (table meta, partition names, partition
     * objects, column stats) AND the {@link HiveFileListingCache} directory listings — because a hive table's
     * schema, partitions AND files are all mutable, so a REFRESH must re-read all of them (unlike iceberg, whose
     * manifests are immutable and kept across REFRESH TABLE). fe-core already routes {@code REFRESH TABLE} to
     * {@code connector.invalidateTable} for a plugin-driven catalog.
     * Also forwarded to the already-built embedded siblings — see {@link #forEachBuiltSibling}.
     */
    @Override
    public void invalidateTable(String dbName, String tableName) {
        metaCache.invalidateTable(dbName, tableName);
        forEachBuiltSibling(sibling -> sibling.invalidateTable(dbName, tableName));
    }

    /**
     * REFRESH DATABASE hook: drop the connector-owned scan caches for EVERY table in this database — both cache
     * layers (metastore-metadata + {@link HiveFileListingCache#invalidateDb}
     * directory listings). Same no-force-build read of the client as {@link #invalidateTable(String, String)}.
     * fe-core routes {@code REFRESH DATABASE} to {@code connector.invalidateDb} for a plugin-driven catalog.
     * Also forwarded to the already-built embedded siblings — see {@link #forEachBuiltSibling}.
     */
    @Override
    public void invalidateDb(String dbName) {
        metaCache.invalidateDatabase(dbName);
        forEachBuiltSibling(sibling -> sibling.invalidateDb(dbName));
    }

    /**
     * REFRESH CATALOG hook: drop ALL of this catalog's connector-owned scan caches — every metastore-metadata
     * entry and every directory listing.
     * Also forwarded to the already-built embedded siblings — see {@link #forEachBuiltSibling}.
     */
    @Override
    public void invalidateAll() {
        metaCache.invalidateCatalog();
        forEachBuiltSibling(Connector::invalidateAll);
    }

    /**
     * Invalidates exactly the named partitions on a partition add/drop/alter, mirroring legacy
     * {@code HiveExternalMetaCache}'s per-partition invalidation. The partition NAMES are parsed into VALUES
     * purely ({@link HiveWriteUtils#toPartitionValues}, no metastore round-trip), which key both connector
     * caches: the directory-listing cache ({@link HiveFileListingCache#invalidatePartitions}) and the metastore
     * partition-metadata cache. Deriving values from the name
     * (rather than looking the partition up) is exactly what stops an evicted partition-metadata entry from
     * leaving a stale file listing — the #65334 failure mode. Table-level column stats and the table object are
     * intentionally left intact (legacy did not drop them on a partition-level refresh). Also forwarded to the
     * already-built embedded siblings.
     */
    @Override
    public void invalidatePartition(String dbName, String tableName, List<String> partitionNames) {
        Set<List<String>> partitionValues = new HashSet<>();
        for (String name : partitionNames) {
            partitionValues.add(HiveWriteUtils.toPartitionValues(name));
        }
        metaCache.invalidatePartitions(dbName, tableName, partitionValues);
        forEachBuiltSibling(sibling -> sibling.invalidatePartition(dbName, tableName, partitionNames));
    }

    /**
     * The catalog's incremental metadata-change source, or {@code null} when this catalog does not opt into
     * HMS notification-event sync. The per-catalog opt-in is the connector's concern (fe-core does not parse
     * hive properties): a source is returned only when the
     * {@code hive.enable_hms_events_incremental_sync} property is set, and the engine's role-aware event
     * driver skips connectors whose source is null. A value that is not {@code true} reads as disabled,
     * mirroring the legacy poller's skip-on-throw; a malformed <em>batch size</em>, in contrast, now fails
     * when the catalog properties are bound rather than being silently replaced by the default.
     */
    @Override
    public ConnectorEventSource getEventSource() {
        if (!props.isHmsEventsIncrementalSyncEnabled()) {
            return null;
        }
        return new HmsEventSource(getOrCreateClient(), props.getHmsEventsBatchSizePerRpc());
    }

    private void forEachBuiltSibling(Consumer<Connector> action) {
        for (SiblingConnector sibling : siblings.values()) {
            sibling.run(action);
        }
    }

    /** The connector-owned directory-listing cache, exposed for unit tests (mirrors iceberg manifestCacheForTest). */
    HiveFileListingCache fileListingCacheForTest() {
        return fileListingCache;
    }

    /** Test-only: one of this catalog's metadata caches, by its name. */
    MetaCache<?, ?> metaCacheEntryForTest(String name) {
        return metaCache.entries().get(name);
    }

    /** Test-only: the derived listPartitions view cache (PERF-06). Never null (hive has no session=user gate). */
    ConnectorMetadataCache<List<ConnectorPartitionInfo>> partitionViewCacheForTest() {
        return partitionViewCache;
    }

    private HmsClient getOrCreateClient() {
        if (hmsClient == null) {
            synchronized (this) {
                // Re-checked INSIDE the monitor, which is what makes it exclusive with close(): either this
                // build completes and close() (which takes the same monitor before it detaches anything)
                // finds the client and closes it, or close() wins and this throws. See the `closed` field.
                throwIfClosed();
                if (hmsClient == null) {
                    hmsClient = createClient();
                }
            }
        }
        return hmsClient;
    }

    /**
     * Fails a lazy build that arrived after {@link #close()}. Called under {@code this} by every holder, so
     * the check cannot pass while close() is detaching. The message is deliberately actionable: the only way
     * to reach it is a statement that outlived the catalog definition it resolved against, and re-running it
     * resolves the replacement connector.
     */
    private void throwIfClosed() {
        if (closed) {
            throw new DorisConnectorException("catalog '" + context.getCatalogName()
                    + "' was closed (dropped or altered) while this statement was running; retry the statement");
        }
    }

    /** A missing plugin is only an error when that format is used. Failed builds can be retried. */
    SiblingConnector getOrCreateSibling(HiveTableType format) {
        SiblingConnector existing = siblings.get(format);
        if (existing != null) {
            return existing;
        }
        synchronized (this) {
            throwIfClosed();
            existing = siblings.get(format);
            if (existing != null) {
                return existing;
            }
            String type = format.connectorType();
            Connector connector = context.createSiblingConnector(type,
                    format.siblingProperties(props.getHmsClientProperties()));
            if (connector == null) {
                throw new DorisConnectorException("Cannot serve " + type + "-on-HMS tables in catalog '"
                        + context.getCatalogName() + "': the " + type + " connector plugin is not available");
            }
            SiblingConnector sibling = new SiblingConnector(type, connector);
            // The engine only consults the gateway when deciding to bypass shared name/schema caches.
            if (sibling.call(Connector::getCapabilities).contains(ConnectorCapability.SUPPORTS_USER_SESSION)) {
                DorisConnectorException failure = new DorisConnectorException(type + "-on-HMS sibling in catalog '"
                        + context.getCatalogName() + "' unexpectedly declares SUPPORTS_USER_SESSION");
                try {
                    sibling.close();
                } catch (Exception e) {
                    failure.addSuppressed(e);
                }
                throw failure;
            }
            Map<HiveTableType, SiblingConnector> updated = new EnumMap<>(HiveTableType.class);
            updated.putAll(siblings);
            updated.put(format, sibling);
            siblings = Collections.unmodifiableMap(updated);
            return sibling;
        }
    }

    private HmsClient createClient() {
        // No removed-type / required-URI check here: both are invariants of HiveCatalogProperties, which this
        // connector's constructor built. A catalog created before the type was removed, or one carrying no
        // metastore URI, fails when the connector is (re)built — including on the lazy build an FE does for a
        // catalog it loaded from the image — with the same messages this method used to produce.
        HmsClientConfig config = buildHmsClientConfig();
        int poolSize = config.getPoolSize();
        LOG.info("Creating Hive connector client for catalog='{}', uri={}, type={}, poolSize={}",
                context.getCatalogName(), config.getMetastoreUri(),
                config.getMetastoreType(), poolSize);

        // Run the metastore RPC under the PLUGIN's UGI doAs (buildPluginAuthenticator), NOT the FE-injected
        // context: after the catalog flip that context resolves to NOOP auth and loses both the configured simple
        // user and Kerberos login. AuthAction.execute is a generic method (<T> T execute(...)),
        // so it cannot be a lambda — use an anonymous class. ThriftHmsClient.doAs pins the RPC's TCCL to the
        // plugin (child-first) classloader (so SecurityUtil.<clinit> resolves hadoop from the plugin copy, not a
        // split-brain against fe-core's copy); the plugin's HadoopAuthenticator only wraps it in a UGI doAs.
        HadoopAuthenticator auth = pluginAuthenticator();
        ThriftHmsClient.AuthAction authAction;
        if (auth != null) {
            authAction = new ThriftHmsClient.AuthAction() {
                @Override
                public <T> T execute(Callable<T> callable) throws Exception {
                    return auth.doAs(callable::call);
                }
            };
        } else if (HmsClientConfig.isDlfOnlyMetastore(props.getHmsClientProperties())) {
            // DLF-only calls must not inherit storage authentication from the catalog context.
            authAction = Callable::call;
        } else {
            authAction = context::executeAuthenticated;
        }
        // Feed the catalog's type-mapping options (enable.mapping.varbinary / enable.mapping.timestamp_tz) to
        // the LIVE client: ThriftHmsClient.convertFieldSchemas maps hive column types with the client's own
        // options, so the 2-arg ctor (HmsTypeMapping.Options.DEFAULT) would ignore the catalog toggles and
        // always map hive BINARY -> STRING / timestamp -> non-TZ. Commit 5672d7c0209 read the dot-keys but only
        // into a dead metadata field; the fix is to build the options here where the client is constructed.
        return wrapWithCache(new ThriftHmsClient(config, authAction,
                HiveConnectorMetadata.buildTypeMappingOptions(props)));
    }

    HmsClientConfig buildHmsClientConfig() {
        // Use canonical properties so the URI short alias and deployment timeout both reach HiveConf.
        AbstractHmsMetaStoreProperties hms = (AbstractHmsMetaStoreProperties) MetaStoreProviders.bindForType(
                HmsClientConfig.METASTORE_TYPE_HMS, props.getHmsClientProperties(), Collections.emptyMap());
        return new HmsClientConfig(hms.getConfResources(), HmsConfHelper.mergeCatalogProperties(
                props.getHmsClientProperties(),
                hms.toHiveConfOverrides(HmsConfHelper.metastoreClientTimeoutSecond(context))),
                props.getHmsClientPoolSize());
    }

    /**
     * Wraps the raw pooled metastore client in the connector-owned {@link CachingHmsClient} so this connector
     * keeps caching its scan-side metastore reads AFTER the hms cutover. Once a hive catalog becomes plugin-driven
     * the fe-core engine-side {@code HiveExternalMetaCache} stops routing to it, so without this wrap every
     * {@code getTable} / {@code listPartitionNames} / {@code getPartitions} / column-stats read would regress to a
     * fresh Thrift RPC on every scan. This single wrap makes ALL {@code hmsClient.*} reads in
     * {@link HiveConnectorMetadata} cache-backed transparently — including the
     * {@link HiveConnectorMetadata#getTableFreshness}/{@link HiveConnectorMetadata#getPartitionFreshnessMillis}
     * MTMV probes (both read {@code hmsClient.getPartitions}), so the periodic SQL-dictionary / MV freshness poll
     * stays cheap instead of hitting the metastore every tick.
     *
     * <p>The decorator reads its per-entry knobs from this catalog's own {@code meta.cache.hive.*} properties; a
     * disabled entry (or {@code ttl-second}/{@code capacity} &lt;= 0) makes it a transparent pass-through. The
     * cache lives on the {@code HmsClient} (rebuilt on connector init / {@code ADD}/{@code MODIFY CATALOG}), never
     * on a handle or the GSON edit log.
     *
     * <p>Extracted (package-private) so a unit test can verify the wrap + caching WITHOUT {@link #createClient()}
     * building a real {@code ThriftHmsClient} (whose Hadoop stack is absent from connector unit tests) — mirrors
     * {@link #newMetadata(HmsClient)}. Live since the hms flip: every live hms catalog builds a
     * {@code HiveConnector}, and {@link #createClient()} wraps its {@code ThriftHmsClient} here.
     */
    HmsClient wrapWithCache(HmsClient raw) {
        return new CachingHmsClient(metaCache, raw, properties);
    }

    /**
     * Lazily builds and memoizes the plugin-side authenticator that {@link #createClient()} wraps the
     * metastore RPC under, so the RPC uses the PLUGIN's own {@code UserGroupInformation} copy (hadoop +
     * fe-kerberos are bundled child-first in the hive plugin). Construction is cheap — the keytab login is lazy
     * in {@code getUGI()} on the first {@code doAs}.
     */
    private HadoopAuthenticator pluginAuthenticator() {
        if (!pluginAuthComputed) {
            synchronized (this) {
                if (!pluginAuthComputed) {
                    pluginAuth = buildPluginAuthenticator(properties);
                    pluginAuthComputed = true;
                }
            }
        }
        return pluginAuth;
    }

    /**
     * Resolves the plugin-side authenticator for the catalog. Authentication modes are covered in precedence
     * order, mirroring the legacy {@code HMSBaseProperties.initHadoopAuthenticator}:
     * <ol>
     *   <li><b>Explicit HMS mode</b> — SIMPLE selects the configured metastore user even when storage is
     *       Kerberos; KERBEROS uses the HMS client principal/keytab facts
     *       ({@link HmsMetaStoreProperties#kerberos()}, resolved through the shared metastore-spi parser) feed a
     *       {@link KerberosAuthenticationConfig}, so the {@code doAs} logs in the same client identity fe-core
     *       used.</li>
     *   <li><b>Storage fallback</b> — only when HMS mode is absent, storage Kerberos may supply the HMS login;
     *       otherwise the configured simple user or legacy {@code hadoop} default drives {@code set_ugi}.</li>
     * </ol>
     * Package-visible + static for KDC-free unit testing.
     */
    static HadoopAuthenticator buildPluginAuthenticator(Map<String, String> properties) {
        // Pin the TCCL to the plugin (child-first) classloader for the whole resolution. A catalog that declares
        // hadoop.security.authentication=kerberos WITHOUT a principal/keytab falls back to a
        // HadoopSimpleAuthenticator whose ctor EAGERLY calls UserGroupInformation.createRemoteUser ->
        // SecurityUtil.<clinit>, whose internal `new Configuration()` captures the current TCCL. This runs on the
        // (unpinned) createClient thread, so without the pin it would resolve hadoop's DNSDomainNameResolver from
        // fe-core's system-loader copy and split-brain-poison SecurityUtil against the plugin copy (the same
        // failure ThriftHmsClient.doAs guards). buildHmsConf pins only the OUTER conf's loader, not the TCCL
        // that SecurityUtil's own Configuration reads — so the thread pin is required here too.
        // (HadoopKerberosAuthenticator's keytab login is lazy in getUGI, already under doAs's pin.)
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(HiveConnector.class.getClassLoader());
            // DLF_ONLY signs requests without HMS login; other proxy modes also open a Thrift client.
            if (HmsClientConfig.isDlfOnlyMetastore(properties)) {
                return null;
            }
            AbstractHmsMetaStoreProperties hms = (AbstractHmsMetaStoreProperties) MetaStoreProviders.bindForType(
                    HmsClientConfig.METASTORE_TYPE_HMS, properties, Collections.emptyMap());
            Optional<KerberosAuthSpec> spec = hms.kerberos();
            if (spec.isPresent() && spec.get().hasCredentials()) {
                Configuration conf = buildHmsConf(hms);
                conf.set("hadoop.security.authentication", "kerberos");
                conf.set("hive.metastore.sasl.enabled", "true");
                return HadoopAuthenticator.getHadoopAuthenticator(
                        new KerberosAuthenticationConfig(spec.get().getPrincipal(), spec.get().getKeytab(), conf));
            }
            if (hms.getAuthType() == AuthType.KERBEROS) {
                return null;
            }
            Configuration conf = buildHmsConf(hms);
            // HMS set_ugi reads the current UGI; resolve it from the HMS configuration without changing the
            // separate storage identity used by the connector's file operations.
            return HadoopAuthenticator.getHadoopAuthenticator(
                    AuthenticationConfig.getSimpleAuthenticationConfig(conf));
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    /**
     * Builds a plain Hadoop {@link Configuration} from the catalog properties for the authenticator. A plain
     * {@code new Configuration()} (NOT {@code HiveConf}) is used deliberately: HiveConf static-init would drag
     * hadoop-mapreduce onto the unit-test classpath. The classloader is pinned to the plugin loader so the
     * child-first (plugin) copy of the auth classes is resolved.
     */
    private static Configuration buildHmsConf(AbstractHmsMetaStoreProperties hms) {
        return HmsConfHelper.createHadoopConfWithResources(hms.getConfResources(), hms.toHiveConfOverrides(""));
    }

    /** Detach under the monitor and close outside it. A failed close must not strand other plugins. */
    @Override
    public void close() throws IOException {
        HmsClient client;
        Map<HiveTableType, SiblingConnector> detached;
        synchronized (this) {
            closed = true;
            client = hmsClient;
            hmsClient = null;
            detached = siblings;
            siblings = Collections.emptyMap();
        }
        IOException failure = closeStage(metaCache, "metadata cache", null);
        failure = closeStage(client, "hive metastore client", failure);
        for (SiblingConnector sibling : detached.values()) {
            failure = closeStage(sibling, sibling.type() + "-on-HMS sibling connector", failure);
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Closes one stage of {@link #close()} and folds its failure into the running one, so that a failing
     * stage never costs the stages after it. Returns {@code running} unchanged when the stage was never built
     * or closed cleanly; otherwise the first failure, naming the stage, with every later one attached to it
     * as suppressed.
     *
     * <p>{@code LinkageError} is caught alongside {@code Exception} for the same reason
     * {@code HudiConnector.releaseFileSystemScope} catches it: a sibling closes classes loaded child-first by
     * its own plugin loader, so a loader split surfaces as an {@code Error} rather than an exception, and
     * that must not be the thing that strands a filesystem scope. Harder errors (OOM, StackOverflow) are left
     * to propagate — at that point the FE has bigger problems than an orderly catalog teardown.
     */
    private IOException closeStage(AutoCloseable stage, String what, IOException running) {
        if (stage == null) {
            return running;
        }
        try {
            stage.close();
            return running;
        } catch (Exception | LinkageError t) {
            IOException named = new IOException("failed to close the " + what + " of hive catalog '"
                    + context.getCatalogName() + "'", t);
            if (running == null) {
                return named;
            }
            running.addSuppressed(named);
            return running;
        }
    }
}
