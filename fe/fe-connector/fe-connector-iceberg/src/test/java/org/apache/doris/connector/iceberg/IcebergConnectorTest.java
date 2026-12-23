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

import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorContractValidator;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageProperties;

import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Connector-level tests for {@link IcebergConnector} that can run offline (no live catalog / no AWS call). The
 * live s3tables catalog construction (hand-built {@code S3TablesClient} + {@code S3TablesCatalog.initialize}) is
 * exercised only at the P6.6 docker plugin-zip gate; here we lock the FAIL-LOUD routing invariants that guard it.
 * No Mockito — the {@link RecordingConnectorContext} fail-loud fake is used.
 */
public class IcebergConnectorTest {

    @Test
    public void rootedRestDiscoveryUsesServerNamespaceSeparator() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        registerRestConfig(server, ConfigResponse.builder().withOverride("namespace-separator", "%2E").build());
        server.start();
        try (IcebergConnector connector = rootedRestConnector(server, "r.s", false)) {
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> connector.getMetadata(null).listDatabaseNames(null));
            Assertions.assertTrue(failure.getMessage().contains("cannot address configured root namespace [r.s]"),
                    failure::getMessage);
        } finally {
            server.stop(0);
        }
    }

    @Test
    public void rootedRestCreateProbesExactAliasWhenListEndpointIsOmitted() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        registerRestConfig(server, ConfigResponse.builder()
                .withEndpoints(List.of(Endpoint.V1_NAMESPACE_EXISTS, Endpoint.V1_CREATE_NAMESPACE)).build());
        AtomicInteger writes = new AtomicInteger();
        server.createContext("/v1/namespaces", exchange -> {
            try {
                if ("POST".equals(exchange.getRequestMethod())) {
                    writes.incrementAndGet();
                    exchange.sendResponseHeaders(500, -1);
                } else if ("HEAD".equals(exchange.getRequestMethod())
                        && "/v1/namespaces/root%1Fr.s".equals(exchange.getRequestURI().getRawPath())) {
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    exchange.sendResponseHeaders(404, -1);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (IcebergConnector connector = rootedRestConnector(server, "root", true)) {
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> connector.getMetadata(null).createDatabase(null, "root.r.s", Collections.emptyMap()));
            Assertions.assertTrue(failure.getMessage().contains("Iceberg database 'root.r.s' is ambiguous"),
                    failure::getMessage);
            Assertions.assertEquals(0, writes.get());
        } finally {
            server.stop(0);
        }
    }

    private static void registerRestConfig(HttpServer server, ConfigResponse config) {
        byte[] response = ConfigResponseParser.toJson(config).getBytes(StandardCharsets.UTF_8);
        server.createContext("/v1/config", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) {
                output.write(response);
            }
        });
    }

    private static IcebergConnector rootedRestConnector(HttpServer server, String root, boolean formatFenceEnabled) {
        return new IcebergConnector(Map.of("iceberg.catalog.type", "rest", "rest.auth.type", "none",
                "iceberg.rest.nested-namespace-enabled", "true", "external_catalog.name", root,
                "iceberg.rest.enable-format-version-fence", Boolean.toString(formatFenceEnabled),
                "uri", "http://127.0.0.1:" + server.getAddress().getPort()), new RecordingConnectorContext());
    }

    @Test
    public void s3TablesWithoutStorageOrRegionFailsLoud() {
        // WHY: a bound S3-compatible storage is NO LONGER required (M6): an EC2 instance-profile s3tables catalog
        // carries only region + warehouse ARN and uses the SDK DefaultCredentialsProvider chain, mirroring legacy
        // IcebergS3TablesMetaStoreProperties. The sole hard requirement is a REGION. With NEITHER a bound storage
        // NOR a region alias in the props, the connector must still fail loud naming the missing region, before
        // any AWS call. MUTATION: reinstating the chosenS3-presence throw -> the storage-worded message (which
        // does not contain "requires a region") -> red.
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        IcebergConnector connector = new IcebergConnector(
                Map.of("iceberg.catalog.type", "s3tables",
                        "warehouse", "arn:aws:s3tables:us-east-1:1:bucket/b"),
                ctx);
        DorisConnectorException ex =
                Assertions.assertThrows(DorisConnectorException.class, () -> connector.getMetadata(null));
        Assertions.assertTrue(ex.getMessage().contains("requires a region"),
                "expected a fail-loud message naming the missing region, got: " + ex.getMessage());
    }

    @Test
    public void s3TablesRegionResolvesFromPropsWhenNoStorageBound() {
        // WHY: the M6 unblock — an EC2 instance-profile s3tables catalog (no bound storage) resolves its region
        // from the raw props (s3.region here) instead of hard-failing, then uses the SDK default credential chain.
        // MUTATION: reinstating the storage gate / removing the props fallback -> throws instead of resolving.
        Assertions.assertEquals("us-east-1",
                IcebergConnector.resolveS3TablesRegion(Optional.empty(), Map.of("s3.region", "us-east-1")));
    }

    @Test
    public void s3TablesRegionResolvesFromWidenedAliasWhenNoStorageBound() {
        // WHY: the props fallback scans the SAME widened S3 region-alias set as the vended-cred FileIO path (M7),
        // so a region supplied only via AWS_REGION resolves. MUTATION: narrowing the alias set -> null -> throws.
        Assertions.assertEquals("eu-west-1",
                IcebergConnector.resolveS3TablesRegion(Optional.empty(), Map.of("AWS_REGION", "eu-west-1")));
    }

    @Test
    public void s3TablesRegionPrefersBoundStorageRegion() {
        // WHY: when a storage IS bound its typed region wins over a conflicting raw prop (parity with the bound-
        // storage path). MUTATION: reading the props first -> us-east-1 instead of eu-west-1.
        Optional<S3CompatibleFileSystemProperties> bound =
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("eu-west-1"));
        Assertions.assertEquals("eu-west-1",
                IcebergConnector.resolveS3TablesRegion(bound, Map.of("s3.region", "us-east-1")));
    }

    @Test
    public void s3TablesRegionFailsLoudWhenNeitherStorageNorRegion() {
        // WHY: a region is the sole hard requirement; neither a bound storage nor a props alias -> fail loud
        // naming the region (Region.of("") would otherwise blow up deep in the SDK). MUTATION: returning "" /
        // null instead of throwing -> no exception -> red.
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergConnector.resolveS3TablesRegion(Optional.empty(), Map.of()));
        Assertions.assertTrue(ex.getMessage().contains("requires a region"),
                "expected a fail-loud message naming the missing region, got: " + ex.getMessage());
    }

    @Test
    public void s3TablesWithoutRegionFailsLoud() {
        // WHY: Region.of("") would yield an invalid AWS region that only blows up deep in the SDK; the connector
        // must reject a region-less s3tables storage up front (legacy getRegion() is validated non-blank at
        // property-binding time). MUTATION: passing a blank region straight to Region.of -> a cryptic SDK error
        // instead of this message -> red.
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        List<StorageProperties> storages = Collections.singletonList(
                new FakeS3CompatibleStorageProperties("S3").accessKey("AK").secretKey("SK"));
        ctx.storageProperties = storages;
        IcebergConnector connector = new IcebergConnector(
                Map.of("iceberg.catalog.type", "s3tables",
                        "warehouse", "arn:aws:s3tables:us-east-1:1:bucket/b"),
                ctx);
        DorisConnectorException ex =
                Assertions.assertThrows(DorisConnectorException.class, () -> connector.getMetadata(null));
        Assertions.assertTrue(ex.getMessage().contains("region"),
                "expected a fail-loud message naming the missing region, got: " + ex.getMessage());
    }

    @Test
    public void dlfFlavorRequiresOssStorage() {
        // DLF metadata and table data must use the same OSS-backed catalog path; rejecting a missing OSS
        // binding here avoids constructing a catalog that can reach metadata but cannot open table files.
        RecordingConnectorContext ctx = new RecordingConnectorContext();
        IcebergConnector connector = new IcebergConnector(
                Map.of("iceberg.catalog.type", "dlf", "warehouse", "oss://b/wh"), ctx);
        DorisConnectorException ex =
                Assertions.assertThrows(DorisConnectorException.class, () -> connector.getMetadata(null));
        Assertions.assertTrue(ex.getMessage().contains("requires OSS storage properties"),
                "expected the OSS storage rejection, got: " + ex.getMessage());
    }

    @Test
    public void declaresMvccSnapshotCapability() {
        // WHY: SUPPORTS_MVCC_SNAPSHOT is the gate PluginDrivenExternalDatabase checks to build the MVCC/MTMV
        // table subclass (so beginQuerySnapshot/resolveTimeTravel/applySnapshot fire). MUTATION: leaving the
        // default empty capability set -> iceberg tables build as plain non-MVCC tables, time-travel silently
        // reads latest -> red. (getCapabilities does not touch the catalog, so this needs no live connection.)
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Set<ConnectorCapability> caps = connector.getCapabilities();
        Assertions.assertTrue(caps.contains(ConnectorCapability.SUPPORTS_MVCC_SNAPSHOT));
    }

    @Test
    public void declaresNestedSpatialTypesCapability() {
        // Without this opt-in, generic column validation rejects ARRAY<GEOMETRY> before connector DDL runs.
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_NESTED_SPATIAL_TYPES));
    }

    @Test
    public void declaresViewDialectWritesOnlyForHmsCatalogsInDialectMode() {
        // WHY: fe-core admits ALTER VIEW ... ADD/MODIFY DIALECT only under SUPPORTS_VIEW_DIALECT_WRITE. An Iceberg
        // REST commit asserts only the view's UUID, which every version of the view shares, so a REST catalog must not
        // declare it even in dialect mode. MUTATION: declare it with SUPPORTS_VIEW_METADATA -> the REST case is red;
        // declare it for every HMS catalog -> the case without dialect mode is red.
        Set<ConnectorCapability> hmsDialect = new IcebergConnector(Map.of("iceberg.catalog.type", "hms",
                "iceberg.view.dialect-mode", "true"), new RecordingConnectorContext()).getCapabilities();
        Assertions.assertTrue(hmsDialect.contains(ConnectorCapability.SUPPORTS_VIEW_DIALECT_WRITE));
        Assertions.assertTrue(hmsDialect.contains(ConnectorCapability.SUPPORTS_VIEW_METADATA));

        Set<ConnectorCapability> hms = new IcebergConnector(Map.of("iceberg.catalog.type", "hms"),
                new RecordingConnectorContext()).getCapabilities();
        Assertions.assertFalse(hms.contains(ConnectorCapability.SUPPORTS_VIEW_DIALECT_WRITE));

        Set<ConnectorCapability> restDialect = new IcebergConnector(Map.of("iceberg.catalog.type", "rest",
                "iceberg.view.dialect-mode", "true"), new RecordingConnectorContext()).getCapabilities();
        Assertions.assertTrue(restDialect.contains(ConnectorCapability.SUPPORTS_VIEW_METADATA));
        Assertions.assertFalse(restDialect.contains(ConnectorCapability.SUPPORTS_VIEW_DIALECT_WRITE));
    }

    @Test
    public void ownsHandleOnlyForIcebergTableHandle() {
        // WHY (hms 3-way sibling routing): a flipped hms gateway embeds this connector as a sibling and asks it
        // "is this foreign handle yours?" to route a scan/metadata call, because the concrete handle type is
        // invisible across the plugin classloader split. ownsHandle must be TRUE for this connector's own
        // IcebergTableHandle and FALSE for any other connector's handle (e.g. a hudi sibling's), so the gateway
        // routes correctly. MUTATION: returning true unconditionally -> the gateway sends hudi handles here -> red.
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.ownsHandle(new IcebergTableHandle("db", "t")),
                "an IcebergTableHandle is owned by the iceberg connector");
        Assertions.assertFalse(connector.ownsHandle(new ConnectorTableHandle() {
        }), "a foreign (non-iceberg) handle is NOT owned by the iceberg connector");
    }

    @Test
    public void declaresMetadataPreloadCapability() {
        // WHY (F11): legacy IcebergExternalTable.supportsExternalMetadataPreload returns true so the planner
        // async pre-warms schema/snapshot before taking the read lock. Post-cutover PluginDrivenExternalTable
        // reproduces this ONLY when the connector declares SUPPORTS_METADATA_PRELOAD (replacing the legacy
        // engine-name "jdbc" gate). MUTATION: dropping the capability -> flipped iceberg degrades to synchronous
        // bind-time metadata load (longer lock hold on slow metastores) -> red. (getCapabilities does not
        // touch the catalog, so this needs no live connection.)
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(
                connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_METADATA_PRELOAD),
                "iceberg must declare SUPPORTS_METADATA_PRELOAD so post-flip async metadata pre-load survives");
    }

    @Test
    public void declaresNestedVarbinaryTypesCapability() {
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(
                connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_NESTED_VARBINARY_TYPES),
                "iceberg must declare SUPPORTS_NESTED_VARBINARY_TYPES so CREATE TABLE accepts nested VARBINARY");
    }

    @Test
    public void declaresColumnAutoAnalyzeAndTopNLazyMaterializeCapabilities() {
        // WHY: legacy IcebergExternalTable is in StatisticsUtil.supportAutoAnalyze's whitelist and is forced to
        // FULL analyze, and IcebergExternalTable.class is in MaterializeProbeVisitor's lazy-top-N supported set.
        // Post-cutover the generic fe-core gates reproduce both ONLY when the connector declares these
        // capabilities; omitting them silently regresses CBO stats quality (auto-analyze stalls) and Top-N
        // latency (lazy materialization skipped). MUTATION: dropping either capability -> the corresponding
        // fe-core gate excludes flipped iceberg -> red.
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Set<ConnectorCapability> caps = connector.getCapabilities();
        Assertions.assertTrue(caps.contains(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE),
                "iceberg must declare SUPPORTS_COLUMN_AUTO_ANALYZE so post-flip background auto-analyze keeps "
                        + "collecting per-column stats");
        Assertions.assertTrue(caps.contains(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE),
                "iceberg must declare SUPPORTS_TOPN_LAZY_MATERIALIZE so post-flip Top-N queries keep lazy "
                        + "materialization");
    }

    @Test
    public void declaresWriteOnlyDefaultsCapability() {
        // WHY: an iceberg write-default is carried by the writer schema only, so the read schema's columns have no
        // default. fe-core resolves DEFAULT(column) against the pinned writer schema (and rejects it in a plain
        // SELECT) ONLY under this capability. MUTATION: dropping the capability -> INSERT ... SELECT DEFAULT(c)
        // writes NULL and UPDATE ... WHERE c = DEFAULT(c) silently matches nothing -> red.
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.getCapabilities()
                        .contains(ConnectorCapability.SUPPORTS_WRITE_ONLY_DEFAULTS),
                "iceberg must declare SUPPORTS_WRITE_ONLY_DEFAULTS so DEFAULT(column) resolves to the write default");
    }

    @Test
    public void declaresShowCreateDdlCapability() {
        // WHY: legacy IcebergExternalTable rendered LOCATION + PROPERTIES + PARTITION BY + ORDER BY in SHOW
        // CREATE TABLE, and IcebergExternalDatabase rendered LOCATION in SHOW CREATE DATABASE. Post-cutover the
        // generic plugin-driven render arm reproduces these ONLY when the connector declares
        // SUPPORTS_SHOW_CREATE_DDL (the capability also replaces the legacy paimon-only engine-name gate that
        // doubled as the JDBC/ES credential-leak guard). MUTATION: dropping the capability -> flipped iceberg
        // SHOW CREATE TABLE degrades to a comment-only shell -> red. (Inert pre-cutover.)
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.getCapabilities()
                        .contains(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL),
                "iceberg must declare SUPPORTS_SHOW_CREATE_DDL so post-flip SHOW CREATE TABLE/DATABASE keeps "
                        + "rendering LOCATION/PROPERTIES/PARTITION BY/ORDER BY");
    }

    @Test
    public void declaresViewCapability() {
        // WHY: legacy IcebergExternalTable resolves isView() from catalog.viewExists and IcebergExternalCatalog
        // merges listViewNames back into SHOW TABLES (its listTableNames subtracts views). Post-cutover the
        // generic plugin path reproduces both ONLY when the connector declares SUPPORTS_VIEW
        // (PluginDrivenExternalTable.isView() consults the connector, and listTableNamesFromRemote re-merges the
        // connector's listViewNames). MUTATION: dropping the capability -> flipped iceberg views vanish from
        // SHOW TABLES and report isView()==false (scanned as tables) -> red. (Inert pre-cutover.)
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.getCapabilities()
                        .contains(ConnectorCapability.SUPPORTS_VIEW),
                "iceberg must declare SUPPORTS_VIEW so post-flip views stay visible/queryable/droppable");
    }

    @Test
    public void declaresStoragePredicatePruningCapability() {
        // Native Iceberg data scans use the Parquet/ORC readers that consume inferred bare-column ranges for
        // min/max pruning. Without this opt-in, every standalone Iceberg PhysicalFileScan skips the inference.
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.getCapabilities()
                        .contains(ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING),
                "iceberg data scans must expose storage predicate pruning to the generic planner gate");
    }

    @Test
    public void declaresNestedColumnPruneCapability() {
        // WHY: legacy IcebergExternalTable returns true from LogicalFileScan.supportPruneNestedColumn and the
        // SlotTypeReplacer rewrites the nested access path to iceberg field-ids. Post-cutover the generic
        // plugin-driven path reproduces both ONLY when the connector declares SUPPORTS_NESTED_COLUMN_PRUNE; it
        // is correct only because parseSchema/IcebergTypeMapping also carry the per-field ids the BE field-id
        // scan path matches nested leaves by. MUTATION: dropping the capability -> flipped iceberg stops pruning
        // STRUCT/ARRAY/MAP sub-fields (reads the whole complex column = read amplification) -> regression.
        IcebergConnector connector = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertTrue(connector.getCapabilities()
                        .contains(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE),
                "iceberg must declare SUPPORTS_NESTED_COLUMN_PRUNE so post-flip nested sub-field queries keep "
                        + "reading only the accessed leaves");
    }

    // ------------------------------------------------------------------------------------------------------
    // H-2: REST 3-level namespace (external_catalog.name) must reach scan/write/procedure, not just metadata.
    //
    // Legacy IcebergMetadataOps was a SINGLE per-catalog ops carrying external_catalog.name, so ALL of
    // metadata/scan/write/procedure resolved tables under the configured root. The SPI split built the three
    // provider getters with the 1-arg CatalogBackedIcebergCatalogOps (external_catalog.name dropped), so
    // post-flip SELECT/INSERT/EXECUTE on a 3-level REST catalog resolved the WRONG namespace ([<db>] only).
    // Each provider resolves its table exclusively via catalogOps.loadTable, so we assert that loadTable on
    // the ops the connector hands each provider resolves the 3-level table. MUTATION: revert any one provider
    // to the 1-arg ctor -> that ops resolves [mydb].t (missing) -> NoSuchTableException -> red.
    // ------------------------------------------------------------------------------------------------------

    private static final Schema H2_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

    /**
     * Build a connector whose lazily-created catalog is replaced (reflection) with an offline in-memory
     * catalog holding {@code [cat, mydb].t}, and configured with {@code external_catalog.name=cat}.
     */
    private static IcebergConnector connectorOver3LevelCatalog() throws Exception {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("cat"));
        catalog.createNamespace(Namespace.of("cat", "mydb"));
        catalog.createTable(TableIdentifier.of(Namespace.of("cat", "mydb"), "t"), H2_SCHEMA);
        return connectorWithCatalog(
                Map.of("iceberg.catalog.type", "rest", "external_catalog.name", "cat"), catalog);
    }

    private static IcebergConnector connectorWithCatalog(Map<String, String> props, Catalog catalog)
            throws Exception {
        IcebergConnector connector = new IcebergConnector(props, new RecordingConnectorContext());
        Field f = IcebergConnector.class.getDeclaredField("icebergCatalog");
        f.setAccessible(true);
        f.set(connector, catalog);
        return connector;
    }

    /**
     * Reflect out the per-request ops the connector built each provider with. Since P6.6-C6 each provider holds a
     * {@code Function<ConnectorSession, IcebergCatalogOps>} resolver (not a bare ops); these catalogs are NOT
     * {@code iceberg.rest.session=user}, so the resolver ignores the session and yields the shared session-less
     * ops (the same object the pre-resolver provider held) — apply it with a null session to obtain it.
     */
    private static IcebergCatalogOps catalogOpsOf(Object provider) throws Exception {
        Field f = provider.getClass().getDeclaredField("catalogOpsResolver");
        f.setAccessible(true);
        @SuppressWarnings("unchecked")
        Function<ConnectorSession, IcebergCatalogOps> resolver =
                (Function<ConnectorSession, IcebergCatalogOps>) f.get(provider);
        return resolver.apply(null);
    }

    @Test
    public void scanProviderThreadsExternalCatalogNameInto3LevelNamespace() throws Exception {
        IcebergCatalogOps ops = catalogOpsOf(connectorOver3LevelCatalog().getScanPlanProvider());
        Assertions.assertDoesNotThrow(() -> ops.loadTable("mydb", "t"),
                "scan provider must build ops that thread external_catalog.name so the REST 3-level namespace "
                        + "[cat, mydb] resolves; the 1-arg ops drops it and loadTable hits [mydb].t -> NoSuchTable");
    }

    @Test
    public void writeProviderThreadsExternalCatalogNameInto3LevelNamespace() throws Exception {
        IcebergCatalogOps ops = catalogOpsOf(connectorOver3LevelCatalog().getWritePlanProvider());
        Assertions.assertDoesNotThrow(() -> ops.loadTable("mydb", "t"),
                "write provider must thread external_catalog.name so INSERT/DELETE/MERGE resolve [cat, mydb].t");
    }

    @Test
    public void procedureProviderThreadsExternalCatalogNameInto3LevelNamespace() throws Exception {
        IcebergCatalogOps ops = catalogOpsOf(connectorOver3LevelCatalog().getProcedureOps());
        Assertions.assertDoesNotThrow(() -> ops.loadTable("mydb", "t"),
                "procedure provider must thread external_catalog.name so ALTER TABLE ... EXECUTE resolves "
                        + "[cat, mydb].t");
    }

    @Test
    public void scanProviderResolvesTwoLevelNamespaceWithoutExternalCatalogName() throws Exception {
        // Sanity / reverse-mutation guard: without external_catalog.name the 2-level namespace [mydb] must
        // still resolve (no spurious extra level appended). MUTATION: unconditionally appending a level -> red.
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("mydb"));
        catalog.createTable(TableIdentifier.of(Namespace.of("mydb"), "t"), H2_SCHEMA);
        IcebergConnector connector = connectorWithCatalog(Map.of("iceberg.catalog.type", "rest"), catalog);
        IcebergCatalogOps ops = catalogOpsOf(connector.getScanPlanProvider());
        Assertions.assertDoesNotThrow(() -> ops.loadTable("mydb", "t"),
                "without external_catalog.name a plain 2-level namespace [mydb] must resolve unchanged");
    }

    // ------------------------------------------------------------------------------------------------------
    // Task 6 (write-capability unification, P2): the per-connector expected-set assertion (the pragmatic
    // "declaration == implementation" check for the write-capability invariant the removed
    // ConnectorContractValidator#1 runtime probe is NOT safe to make) plus the structural contract validator,
    // exercised against a real IcebergConnector (not just IcebergWritePlanProvider in isolation, which
    // declaresFullWriteOperationSet in IcebergWritePlanProviderTest already pins) so this also proves
    // Connector's null-safe write delegators route the provider's declarations through unchanged. The catalog
    // is injected offline (reflection, same seam as the H-2 tests above) so getWritePlanProvider() never
    // attempts a live catalog connection.
    // ------------------------------------------------------------------------------------------------------

    @Test
    public void declaredWriteCapabilitiesMatchAndPassContractValidator() throws Exception {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        IcebergConnector connector = connectorWithCatalog(Collections.emptyMap(), catalog);

        ConnectorWritePlanProvider writeProvider = connector.getWritePlanProvider();
        Assertions.assertNotNull(writeProvider, "iceberg connector must expose a write plan provider");
        Assertions.assertEquals(
                EnumSet.of(WriteOperation.INSERT, WriteOperation.OVERWRITE, WriteOperation.DELETE,
                        WriteOperation.UPDATE, WriteOperation.MERGE, WriteOperation.REWRITE),
                writeProvider.supportedOperations());
        Assertions.assertTrue(writeProvider.supportsWriteBranch());
        Assertions.assertTrue(writeProvider.requiresParallelWrite());
        Assertions.assertFalse(writeProvider.requiresPartitionLocalSort(),
                "iceberg does NOT require partition-local sort (unlike MaxCompute)");
        Assertions.assertTrue(writeProvider.requiresFullSchemaWriteOrder());
        Assertions.assertTrue(writeProvider.requiresMaterializeStaticPartitionValues());

        ConnectorContractValidator.validate(connector, "iceberg");
    }
}
