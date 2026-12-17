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

package org.apache.doris.datasource;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.JdbcResource;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.ConnectorPluginManager;
import org.apache.doris.connector.jdbc.JdbcConnectorProvider;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTestResult;
import org.apache.doris.datasource.log.CatalogLog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.fs.FileSystemPluginManager;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;

import com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * How {@link CatalogFactory} decides which catalog type is served by what.
 *
 * <p>The engine holds no list of accepted catalog types: a type is creatable because some registered connector
 * provider claims it, or because the engine implements that type itself. These tests pin the consequences of
 * that: a type the engine has never heard of is creatable, a sibling-only connector still is not, a typo fails
 * loud, and edit-log replay of an unserved type does not take FE down with it.
 *
 * <p>Routing is asserted by counting whether the provider was actually consulted; the catalog class alone
 * cannot tell "built from its plugin" apart from "registered degraded", since both are plugin-driven catalogs.
 */
public class CatalogFactoryPluginRoutingTest {

    private static final String THIRD_PARTY_TYPE = "acme-lake";
    private static final ConnectorSecuritySurface MYSQL_URL_SURFACE = ConnectorSecuritySurface.EMPTY
            .withMysqlJdbcUrlKeys("x.url", "x.legacy_url");

    private ConnectorPluginManager connectorManager;

    @BeforeEach
    void setUp() {
        // The plugin manager is a static singleton shared with every other test in the fork: start from a known
        // empty one rather than inheriting whatever the previous test class registered.
        connectorManager = new ConnectorPluginManager();
        ConnectorFactory.initPluginManager(connectorManager);
    }

    @AfterEach
    void tearDown() {
        ConnectorFactory.initPluginManager(new ConnectorPluginManager());
        FileSystemFactory.initPluginManager(null);
    }

    @Test
    void typeUnknownToTheEngineIsCreatableViaItsPlugin() throws Exception {
        // The whole point of dropping the catalog type allow-list. Before it was dropped this type could not be
        // created no matter how correctly its plugin was written, installed and loaded: CREATE CATALOG never
        // reached the provider, because the type name was not one of seven strings compiled into fe-core.
        AtomicInteger consulted = registerProvider(THIRD_PARTY_TYPE, true);

        CatalogIf<?> catalog = CatalogFactory.createFromLog(catalogLog("acme_ctl", props(THIRD_PARTY_TYPE)));

        Assertions.assertEquals(1, consulted.get(),
                "the provider claiming this type must be asked to build the connector");
        Assertions.assertInstanceOf(PluginDrivenExternalCatalog.class, catalog);
    }

    @Test
    void declaredMysqlRestrictionsRunBeforePluginCreationAndSkipReplay() throws Exception {
        AtomicInteger consulted = registerProvider(THIRD_PARTY_TYPE, true, MYSQL_URL_SURFACE, ignored -> {});
        AtomicInteger siblingConsulted = registerProvider(THIRD_PARTY_TYPE, false);
        Map<String, String> properties = props(THIRD_PARTY_TYPE);
        String url = "jdbc:mysql://db.example/app?allowLoadLocalInfile=true";
        properties.put("x.legacy_url", url);

        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> CatalogFactory.createFromCommand(1L, command("acme_ctl", properties)));
        Assertions.assertEquals("MySQL jdbc_url disallows allowLoadLocalInfile", error.getDetailMessage());
        Assertions.assertEquals(0, consulted.get());

        CatalogIf<?> replayed = CatalogFactory.createFromLog(catalogLog("acme_ctl", properties));
        Assertions.assertEquals(url, replayed.getProperties().get("x.legacy_url"));
        Assertions.assertEquals(1, consulted.get());
        Assertions.assertEquals(0, siblingConsulted.get());
    }

    @Test
    void mysqlCreatePassesThePreparedEffectiveUrlToThePluginAndCatalog() throws Exception {
        Map<String, String> connectorProperties = Maps.newHashMap();
        AtomicInteger consulted = registerProvider(THIRD_PARTY_TYPE, true, MYSQL_URL_SURFACE,
                connectorProperties::putAll);
        Map<String, String> properties = props(THIRD_PARTY_TYPE);
        String url = "jdbc:mysql://db.example/app?password=example value#catalog-note";
        String aliasUrl = "jdbc:mysql://alias.example/app";
        properties.put("x.url", url);
        properties.put("x.legacy_url", aliasUrl);

        CatalogIf<?> created = CatalogFactory.createFromCommand(1L, command("acme_ctl", properties));

        String expected = "jdbc:mysql://db.example/app?allowLoadLocalInfile=false&"
                + "password=example value#catalog-note";
        Assertions.assertEquals(expected, connectorProperties.get("x.url"));
        Assertions.assertEquals(aliasUrl, connectorProperties.get("x.legacy_url"));
        Map<String, String> persistedProperties = created.constructEditLog().getProps();
        Assertions.assertEquals(expected, persistedProperties.get("x.url"));
        Assertions.assertEquals(aliasUrl, persistedProperties.get("x.legacy_url"));
        Assertions.assertEquals(1, consulted.get());
    }

    @Test
    void mysqlCreateWithoutADeclarationLeavesTheUrlAsWritten() throws Exception {
        AtomicInteger consulted = registerProvider("jdbc", true);
        Map<String, String> properties = props("jdbc");
        String url = "jdbc:mysql://db.example/app";
        properties.put("jdbc_url", url);

        CatalogIf<?> created = CatalogFactory.createFromCommand(1L, command("jdbc_ctl", properties));

        Assertions.assertEquals(url, created.getProperties().get("jdbc_url"));
        Assertions.assertEquals(1, consulted.get());
    }

    @Test
    void legacyResourceCreateRunsDeclaredMysqlRestrictions() {
        AtomicInteger consulted = registerProvider("jdbc", true, MYSQL_URL_SURFACE, ignored -> {});
        Env env = Mockito.mock(Env.class);
        ResourceMgr resources = Mockito.mock(ResourceMgr.class);
        Mockito.when(env.getResourceMgr()).thenReturn(resources);
        Mockito.when(resources.getResource("legacy_jdbc")).thenReturn(new JdbcResource("legacy_jdbc"));
        Map<String, String> properties = Maps.newHashMap();
        properties.put("x.url", "jdbc:mysql://db.example/app?allowLoadLocalInfile=true");

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            CreateCatalogCommand create = new CreateCatalogCommand("jdbc_ctl", false, "legacy_jdbc", "", properties);
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> CatalogFactory.createFromCommand(1L, create));
            Assertions.assertEquals("MySQL jdbc_url disallows allowLoadLocalInfile", error.getDetailMessage());
        }
        Assertions.assertEquals("jdbc", properties.get(CatalogMgr.CATALOG_TYPE_PROP));
        Assertions.assertEquals(0, consulted.get());
    }

    @Test
    void mysqlAlterJournalsPreparedEffectiveUrl() throws Exception {
        connectorManager.registerProvider(new JdbcConnectorProvider());
        CatalogMgr manager = new CatalogMgr();
        List<CatalogLog> journal = new ArrayList<>();
        Env env = journalEnv(journal);
        String aliasUrl = "jdbc:mysql://alias.example/app?connectTimeout=1000";
        String shortUrl = "jdbc:mysql://db.example/app";
        Map<String, String> submitted = Map.of("jdbc_url", shortUrl, "jdbc.jdbc_url", aliasUrl,
                "connection_pool_max_size", "12");
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            manager.replayCreateCatalog(jdbcCatalogLog("jdbc:mysql://old.example/app"));

            manager.alterCatalogProps("jdbc_ctl", Map.of("jdbc.jdbc_url", aliasUrl));
            String preparedAlias = aliasUrl + "&allowLoadLocalInfile=false";
            Assertions.assertEquals(Map.of("jdbc.jdbc_url", preparedAlias), journal.get(0).getNewProps());
            Assertions.assertEquals(preparedAlias, manager.getCatalog("jdbc_ctl").getProperties().get("jdbc.jdbc_url"));

            manager.alterCatalogProps("jdbc_ctl", submitted);
            String preparedShort = shortUrl + "?allowLoadLocalInfile=false";
            Map<String, String> expected = Map.of("jdbc_url", preparedShort, "jdbc.jdbc_url", aliasUrl,
                    "connection_pool_max_size", "12");
            Assertions.assertEquals(2, journal.size());
            Assertions.assertEquals(expected, journal.get(1).getNewProps());
            Assertions.assertTrue(manager.getCatalog("jdbc_ctl").getProperties().entrySet()
                    .containsAll(expected.entrySet()));
            Assertions.assertEquals(shortUrl, submitted.get("jdbc_url"));
        }
    }

    @Test
    void mysqlAlterSkipsStoredUrlUntilSubmittedAndReplayKeepsTheRecord() throws Exception {
        connectorManager.registerProvider(new JdbcConnectorProvider());
        CatalogMgr manager = new CatalogMgr();
        List<CatalogLog> journal = new ArrayList<>();
        Env env = journalEnv(journal);
        String legacyUrl = "jdbc:mysql://old.example/app?connectTimeout=1000";
        String[] savedOptions = Config.jdbc_mysql_restricted_url_parameters;
        Config.jdbc_mysql_restricted_url_parameters = new String[] {"allowLoadLocalInfile", "connectTimeout"};
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            manager.replayCreateCatalog(jdbcCatalogLog(legacyUrl));
            CatalogIf<?> catalog = manager.getCatalog("jdbc_ctl");

            Map<String, String> unrelatedUpdate = Map.of("connection_pool_max_size", "12");
            manager.alterCatalogProps("jdbc_ctl", unrelatedUpdate);
            Assertions.assertEquals(unrelatedUpdate, journal.get(0).getNewProps());
            Assertions.assertEquals(legacyUrl, catalog.getProperties().get("jdbc.jdbc_url"));

            Map<String, String> previous = Map.copyOf(catalog.getProperties());
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> manager.alterCatalogProps("jdbc_ctl", Map.of("jdbc.jdbc_url", legacyUrl,
                            "connection_pool_max_size", "13")));
            Assertions.assertEquals("MySQL jdbc_url disallows connectTimeout", error.getDetailMessage());
            Assertions.assertEquals(previous, catalog.getProperties());
            Assertions.assertEquals(1, journal.size());

            String replayedUrl = "jdbc:mysql://replay.example/app?connectTimeout=2000";
            CatalogLog replayed = new CatalogLog();
            replayed.setCatalogId(catalog.getId());
            replayed.setNewProps(Map.of("jdbc_url", replayedUrl));
            manager.replayAlterCatalogProps(replayed, null, true);
            Assertions.assertEquals(replayedUrl, catalog.getProperties().get("jdbc_url"));
            Assertions.assertEquals(Map.of("jdbc_url", replayedUrl), replayed.getNewProps());
            Assertions.assertEquals(1, journal.size());
        } finally {
            Config.jdbc_mysql_restricted_url_parameters = savedOptions;
        }
    }

    @Test
    void mysqlAlterRetryReevaluatesAliasPrecedence() throws Exception {
        CatalogMgr manager = new CatalogMgr();
        String aliasUrl = "jdbc:mysql://alias.example/app";
        String shortUrl = "jdbc:mysql://db.example/app";
        AtomicBoolean firstAliasValidation = new AtomicBoolean(true);
        connectorManager.registerProvider(new JdbcConnectorProvider() {
            @Override
            public void validatePropertiesForUpdate(Map<String, String> currentProperties,
                    Map<String, String> updatedProperties) {
                super.validatePropertiesForUpdate(currentProperties, updatedProperties);
                if (updatedProperties.containsKey("jdbc.jdbc_url") && firstAliasValidation.getAndSet(false)) {
                    Assertions.assertEquals(aliasUrl + "?allowLoadLocalInfile=false",
                            updatedProperties.get("jdbc.jdbc_url"));
                    // Change the stored snapshot before the outer ALTER takes the write lock.
                    Assertions.assertDoesNotThrow(() -> manager.alterCatalogProps("jdbc_ctl",
                            Map.of("jdbc_url", shortUrl)));
                }
            }
        });
        List<CatalogLog> journal = new ArrayList<>();
        Env env = journalEnv(journal);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            manager.replayCreateCatalog(jdbcCatalogLog("jdbc:mysql://old.example/app"));

            manager.alterCatalogProps("jdbc_ctl", Map.of("jdbc.jdbc_url", aliasUrl));

            Assertions.assertEquals(2, journal.size());
            Assertions.assertEquals(Map.of("jdbc_url", shortUrl + "?allowLoadLocalInfile=false"),
                    journal.get(0).getNewProps());
            Assertions.assertEquals(Map.of("jdbc.jdbc_url", aliasUrl), journal.get(1).getNewProps());
            Assertions.assertEquals(aliasUrl, manager.getCatalog("jdbc_ctl").getProperties().get("jdbc.jdbc_url"));
        }
    }

    @Test
    void siblingOnlyTypeStillCannotBeCreatedAsACatalog() {
        // A sibling-only connector (hudi is the real one) serves tables parasitic on another connector's
        // metastore and has no catalog class behind it in the engine. Dropping the allow-list must not turn its
        // internal lookup key into a user-facing catalog type — that would build a catalog with no semantics.
        AtomicInteger consulted = registerProvider("sibling_only", false);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> CatalogFactory.createFromCommand(1L, command("sib_ctl", props("sibling_only"))));

        Assertions.assertEquals(0, consulted.get(), "a sibling-only provider must not be asked to back a catalog");
        Assertions.assertTrue(e.getMessage().contains("No connector plugin claimed"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("Installed connector types: []"),
                "a sibling-only type must not be advertised as a creatable catalog type: " + e.getMessage());
    }

    @Test
    void anUnclaimedTypeFailsLoudAndNamesTheInstalledTypes() {
        // Without this, dropping the allow-list would degrade into "any typo silently builds a broken catalog".
        // The installed-type list is what tells a user whether they mistyped or forgot to install the plugin.
        registerProvider("iceberg", true);

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> CatalogFactory.createFromCommand(1L, command("typo_ctl", props("icebrg"))));

        Assertions.assertTrue(e.getMessage().contains("icebrg"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("Installed connector types: [iceberg]"),
                "the installed types must be named so a typo is self-diagnosing: " + e.getMessage());
    }

    @Test
    void replayOfAnUnservedTypeDegradesInsteadOfKillingFe() throws Exception {
        // Replaying an edit log must never throw here: EditLog's fallback catch turns any exception from a
        // replayed operation into System.exit(-1) unless its op code is listed in
        // skip_operation_types_on_replay_exception (empty by default). So a plugin removed from the plugin
        // directory would keep the whole FE from starting instead of making one catalog unusable. Registering it
        // degraded defers the failure to first access, where it is a normal query error.
        AtomicInteger consulted = registerProvider("iceberg", true);

        CatalogIf<?> catalog = CatalogFactory.createFromLog(catalogLog("gone_ctl", props(THIRD_PARTY_TYPE)));

        Assertions.assertEquals(0, consulted.get(), "no registered provider claims this type");
        Assertions.assertInstanceOf(PluginDrivenExternalCatalog.class, catalog,
                "the catalog must still be registered, so that only accessing it fails");
    }

    @Test
    void everyReservedTypeNameIsStillServedByTheEngineItself() throws Exception {
        // CatalogFactory.BUILTIN_CATALOG_TYPES is what makes those names unclaimable by a plugin. If a name were
        // listed there but had no case in the switch, it would silently stop being a catalog type at all and
        // start reporting "no connector plugin claimed" — this loop is the guard against that drift.
        boolean savedRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            for (String builtin : CatalogFactory.BUILTIN_CATALOG_TYPES) {
                Map<String, String> props = props(builtin);
                // TestExternalCatalog reads its provider from this property; harmless for the other types.
                props.put("catalog_provider.class",
                        "org.apache.doris.datasource.RefreshCatalogTest$RefreshCatalogProvider");
                try {
                    CatalogIf<?> catalog = CatalogFactory.createFromLog(catalogLog("builtin_" + builtin, props));
                    Assertions.assertFalse(catalog instanceof PluginDrivenExternalCatalog,
                            "reserved type '" + builtin + "' must be served by the engine, not routed to plugins");
                } catch (DdlException e) {
                    // A reserved type may legitimately refuse (lakesoul is retired), but it must refuse as
                    // itself, not as an unknown type.
                    Assertions.assertFalse(e.getMessage().contains("No connector plugin claimed"),
                            "reserved type '" + builtin + "' has no case in the built-in switch: "
                                    + e.getMessage());
                }
            }
        } finally {
            FeConstants.runningUnitTest = savedRunningUnitTest;
        }
    }

    @Test
    void createConnectivityTestSeesRawStorageProperties() throws Exception {
        FileSystemPluginManager fileSystemManager = new FileSystemPluginManager();
        fileSystemManager.loadBuiltins();
        FileSystemFactory.initPluginManager(fileSystemManager);

        AtomicInteger connectivityTests = new AtomicInteger();
        ConnectorPluginManager connectorManager = new ConnectorPluginManager();
        connectorManager.registerProvider(new ConnectorProvider() {
            @Override
            public String getType() {
                return THIRD_PARTY_TYPE;
            }

            @Override
            public boolean isStandaloneCatalogType() {
                return true;
            }

            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                return new Connector() {
                    @Override
                    public ConnectorMetadata getMetadata(ConnectorSession session) {
                        return null;
                    }

                    @Override
                    public boolean defaultTestConnection() {
                        return true;
                    }

                    @Override
                    public ConnectorTestResult testConnection(ConnectorSession session) {
                        connectivityTests.incrementAndGet();
                        boolean found = context.getStorageContext().getStorageProperties().stream()
                                .filter(S3CompatibleFileSystemProperties.class::isInstance)
                                .map(S3CompatibleFileSystemProperties.class::cast)
                                .anyMatch(storage -> "OSS".equals(storage.providerName())
                                        && "create-ak".equals(storage.getAccessKey())
                                        && "create-sk".equals(storage.getSecretKey()));
                        return found ? ConnectorTestResult.success()
                                : ConnectorTestResult.failure("CREATE context did not expose raw storage props");
                    }
                };
            }
        });
        ConnectorFactory.initPluginManager(connectorManager);

        Map<String, String> properties = props(THIRD_PARTY_TYPE);
        properties.put("oss.endpoint", "https://oss-cn-beijing.aliyuncs.com");
        properties.put("oss.region", "cn-beijing");
        properties.put("oss.access_key", "create-ak");
        properties.put("oss.secret_key", "create-sk");
        CatalogIf<?> catalog = CatalogFactory.createFromCommand(
                1L, command("storage_ctx_ctl", properties));

        Assertions.assertInstanceOf(PluginDrivenExternalCatalog.class, catalog);
        Assertions.assertEquals(1, connectivityTests.get());
    }

    /** Registers a single fake provider and returns a counter of how often it was asked to build a connector. */
    private AtomicInteger registerProvider(String type, boolean standalone) {
        return registerProvider(type, standalone, ConnectorSecuritySurface.EMPTY, ignored -> {});
    }

    private AtomicInteger registerProvider(String type, boolean standalone,
            ConnectorSecuritySurface surface, Consumer<Map<String, String>> onCreate) {
        AtomicInteger consulted = new AtomicInteger();
        connectorManager.registerProvider(new ConnectorProvider() {
            @Override
            public String getType() {
                return type;
            }

            @Override
            public boolean isStandaloneCatalogType() {
                return standalone;
            }

            @Override
            public ConnectorSecuritySurface securitySurface() {
                return surface;
            }

            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                consulted.incrementAndGet();
                onCreate.accept(properties);
                return new Connector() {
                    @Override
                    public ConnectorMetadata getMetadata(ConnectorSession session) {
                        return null;
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        });
        return consulted;
    }

    private static Map<String, String> props(String type) {
        Map<String, String> props = Maps.newHashMap();
        props.put(CatalogMgr.CATALOG_TYPE_PROP, type);
        return props;
    }

    private static CatalogLog catalogLog(String name, Map<String, String> props) {
        CatalogLog log = new CatalogLog();
        log.setCatalogId(1L);
        log.setCatalogName(name);
        log.setResource("");
        log.setComment("");
        log.setProps(props);
        return log;
    }

    private static CatalogLog jdbcCatalogLog(String url) {
        Map<String, String> properties = props("jdbc");
        properties.put("jdbc.jdbc_url", url);
        properties.put("driver_url", "mysql-example.jar");
        properties.put("driver_class", "com.mysql.cj.jdbc.Driver");
        return catalogLog("jdbc_ctl", properties);
    }

    private static Env journalEnv(List<CatalogLog> journal) {
        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        ExternalMetaCacheMgr cacheMgr = Mockito.mock(ExternalMetaCacheMgr.class);
        AccessControllerManager accessManager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(env.getExtMetaCacheMgr()).thenReturn(cacheMgr);
        Mockito.when(env.getAccessManager()).thenReturn(accessManager);
        Mockito.when(accessManager.detachAccessController(Mockito.anyString(), Mockito.anyLong()))
                .thenReturn(() -> { });
        Mockito.doAnswer(invocation -> {
            CatalogLog log = invocation.getArgument(1);
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            log.write(new DataOutputStream(bytes));
            journal.add(CatalogLog.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
            return null;
        }).when(editLog).logCatalogLog(Mockito.eq(OperationType.OP_ALTER_CATALOG_PROPS), Mockito.any());
        return env;
    }

    private static CreateCatalogCommand command(String name, Map<String, String> props) {
        return new CreateCatalogCommand(name, false, "", "", props);
    }
}
